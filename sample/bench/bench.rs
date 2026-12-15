// proxydb-bench: the load scenario behind docs/plan/lean-runtime.md's
// budgets (L0). It seeds tenant files, runs a read/write mix against a few
// active tenants for a while, and finally asks for one oversized result.
// It prints throughput, latency percentiles and errors.
//
//   proxydb-bench --addr 127.0.0.1:8443 --tenants 100 --active 30 \
//     --concurrency 32 --duration 30 --read-ratio 0.8 --rows 2000 --big-result-mb 200
//
// TLS from the same variables as proxydb-client: PROXYDB_TLS_CLIENT_CERT,
// PROXYDB_TLS_CLIENT_KEY, PROXYDB_TLS_SERVER_CA, PROXYDB_TLS_SERVER_NAME.
// docs/bench.md runs it against a memory- and CPU-limited container.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::Context as _;
use proxydb::client::{connect_mtls, TlsConfig};
use proxydb::{DatabaseProxyClient, ProxyValue};
use tarpc::context;

#[derive(Debug, Clone)]
struct Args {
    addr: std::net::SocketAddr,
    tenants: usize,
    active: usize,
    concurrency: usize,
    duration: Duration,
    read_ratio: f64,
    rows: usize,
    big_result_mb: usize,
    skip_setup: bool,
    connections: usize,
    // Total operations per second to aim for; 0 = as fast as possible.
    rate: f64,
}

fn parse_args() -> anyhow::Result<Args> {
    let mut a = Args {
        addr: "127.0.0.1:8443".parse()?,
        tenants: 100,
        active: 30,
        concurrency: 32,
        duration: Duration::from_secs(30),
        read_ratio: 0.8,
        rows: 2000,
        big_result_mb: 0,
        skip_setup: false,
        connections: 1,
        rate: 0.0,
    };
    let mut it = std::env::args().skip(1);
    while let Some(flag) = it.next() {
        if flag == "--skip-setup" {
            a.skip_setup = true;
            continue;
        }
        let v = it.next().with_context(|| format!("{flag} needs a value"))?;
        match flag.as_str() {
            "--addr" => a.addr = v.parse()?,
            "--tenants" => a.tenants = v.parse()?,
            "--active" => a.active = v.parse()?,
            "--concurrency" => a.concurrency = v.parse()?,
            "--duration" => a.duration = Duration::from_secs(v.parse()?),
            "--read-ratio" => a.read_ratio = v.parse()?,
            "--rows" => a.rows = v.parse()?,
            "--big-result-mb" => a.big_result_mb = v.parse()?,
            "--connections" => a.connections = v.parse::<usize>()?.max(1),
            "--rate" => a.rate = v.parse()?,
            other => anyhow::bail!("unknown flag {other}"),
        }
    }
    a.active = a.active.clamp(1, a.tenants.max(1));
    Ok(a)
}

fn tenant(i: usize) -> String {
    format!("bench_{i:04}")
}

fn ctx(secs: u64) -> context::Context {
    let mut c = context::current();
    c.deadline = Instant::now() + Duration::from_secs(secs);
    c
}

// xorshift64*: enough randomness for picking tenants and rows.
struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n.max(1) as u64) as usize
    }
    fn unit(&mut self) -> f64 {
        (self.next() >> 11) as f64 / (1u64 << 53) as f64
    }
}

const SCHEMA: &str = "CREATE TABLE IF NOT EXISTS items (
    id INTEGER PRIMARY KEY, sku TEXT NOT NULL UNIQUE, name TEXT NOT NULL,
    qty INTEGER NOT NULL, price REAL NOT NULL, note TEXT);
CREATE INDEX IF NOT EXISTS items_name ON items (name);";

async fn setup(client: &DatabaseProxyClient, args: &Args) -> anyhow::Result<()> {
    let started = Instant::now();
    for i in 0..args.tenants {
        let t = tenant(i);
        client.execute_script(ctx(60), t.clone(), SCHEMA.into()).await?.map_err(anyhow::Error::msg)?;
        let have = client
            .execute_query(ctx(60), t.clone(), "SELECT count(*) FROM items".into(), vec![])
            .await?
            .map_err(anyhow::Error::msg)?;
        let have = match have.rows.first().and_then(|r| r.first()) {
            Some(ProxyValue::Integer(n)) => *n as usize,
            _ => 0,
        };
        let mut next = have;
        while next < args.rows {
            let upto = (next + 500).min(args.rows);
            let batch = (next..upto)
                .map(|n| {
                    (
                        "INSERT INTO items (sku, name, qty, price, note) VALUES (?, ?, ?, ?, ?)".to_string(),
                        vec![
                            ProxyValue::Text(format!("SKU-{n:06}")),
                            ProxyValue::Text(format!("Item {n} {}", ["kopi", "teh", "susu", "gula", "roti"][n % 5])),
                            ProxyValue::Integer((n % 97) as i64),
                            ProxyValue::Real(1000.0 + (n % 500) as f64 * 250.0),
                            ProxyValue::Text("x".repeat(40 + n % 60)),
                        ],
                    )
                })
                .collect();
            client.execute_batch(ctx(120), t.clone(), batch).await?.map_err(anyhow::Error::msg)?;
            next = upto;
        }
    }
    println!("setup: {} tenants × {} rows in {:.1}s", args.tenants, args.rows, started.elapsed().as_secs_f64());
    Ok(())
}

#[derive(Default)]
struct Stats {
    latencies: BTreeMap<&'static str, Vec<u32>>,
    errors: BTreeMap<&'static str, (u64, String)>,
}

async fn one_op(client: &DatabaseProxyClient, rng: &mut Rng, args: &Args) -> (&'static str, Result<(), String>) {
    let t = tenant(rng.below(args.active));
    let id = 1 + rng.below(args.rows) as i64;
    let rpc = |e: tarpc::client::RpcError| e.to_string();
    if rng.unit() < args.read_ratio {
        let pick = rng.below(10);
        let (kind, sql, params) = if pick < 4 {
            ("read_point", "SELECT * FROM items WHERE id = ?", vec![ProxyValue::Integer(id)])
        } else if pick < 8 {
            ("read_range", "SELECT id, sku, name, qty, price FROM items WHERE id >= ? ORDER BY id LIMIT 50", vec![ProxyValue::Integer(id)])
        } else {
            ("read_aggregate", "SELECT name, sum(qty), avg(price) FROM items GROUP BY substr(name, -4) ", vec![])
        };
        let r = client.execute_query(ctx(30), t, sql.into(), params).await.map_err(rpc).and_then(|r| r.map(|_| ()));
        (kind, r)
    } else {
        let pick = rng.below(10);
        if pick < 6 {
            let r = client
                .execute(ctx(30), t, "UPDATE items SET qty = qty + 1 WHERE id = ?".into(), vec![ProxyValue::Integer(id)])
                .await
                .map_err(rpc)
                .and_then(|r| r.map(|_| ()));
            ("write_update", r)
        } else if pick < 9 {
            let sku = format!("NEW-{:016x}", rng.next());
            let r = client
                .execute(
                    ctx(30),
                    t,
                    "INSERT INTO items (sku, name, qty, price, note) VALUES (?, 'new', 1, 1000.0, NULL)".into(),
                    vec![ProxyValue::Text(sku)],
                )
                .await
                .map_err(rpc)
                .and_then(|r| r.map(|_| ()));
            ("write_insert", r)
        } else {
            let r = async {
                let tx = client.begin_transaction(ctx(30), t).await.map_err(rpc)??;
                let step = async {
                    client
                        .tx_execute(ctx(30), tx.clone(), "UPDATE items SET qty = qty - 1 WHERE id = ?".into(), vec![ProxyValue::Integer(id)])
                        .await
                        .map_err(rpc)??;
                    client
                        .tx_query(ctx(30), tx.clone(), "SELECT qty FROM items WHERE id = ?".into(), vec![ProxyValue::Integer(id)])
                        .await
                        .map_err(rpc)??;
                    Ok::<(), String>(())
                }
                .await;
                match step {
                    Ok(()) => client.commit_transaction(ctx(30), tx).await.map_err(rpc)?,
                    Err(e) => {
                        let _ = client.rollback_transaction(ctx(30), tx).await;
                        Err(e)
                    }
                }
            }
            .await;
            ("write_transaction", r)
        }
    }
}

fn pct(sorted: &[u32], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let i = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[i] as f64 / 1000.0
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = parse_args()?;
    let tls = TlsConfig {
        client_cert_path: std::env::var("PROXYDB_TLS_CLIENT_CERT").context("PROXYDB_TLS_CLIENT_CERT must be set")?,
        client_key_path: std::env::var("PROXYDB_TLS_CLIENT_KEY").context("PROXYDB_TLS_CLIENT_KEY must be set")?,
        server_ca_path: std::env::var("PROXYDB_TLS_SERVER_CA").context("PROXYDB_TLS_SERVER_CA must be set")?,
        server_name: std::env::var("PROXYDB_TLS_SERVER_NAME").unwrap_or_else(|_| "localhost".into()),
    };
    let addr = (args.addr.ip(), args.addr.port());
    let mut clients = Vec::new();
    for _ in 0..args.connections {
        clients.push(connect_mtls(addr, &tls).await?);
    }
    if !args.skip_setup {
        setup(&clients[0], &args).await?;
    }

    let stats = Arc::new(Mutex::new(Stats::default()));
    let stop = Arc::new(AtomicBool::new(false));
    let done = Arc::new(AtomicU64::new(0));
    let started = Instant::now();
    let mut workers = Vec::new();
    for w in 0..args.concurrency {
        let client = clients[w % clients.len()].clone();
        let (stats, stop, done, args) = (stats.clone(), stop.clone(), done.clone(), args.clone());
        workers.push(tokio::spawn(async move {
            let mut rng = Rng(0x9E37_79B9_7F4A_7C15 ^ (w as u64 + 1).wrapping_mul(0xBF58_476D_1CE4_E5B9));
            let mut local: BTreeMap<&'static str, Vec<u32>> = BTreeMap::new();
            let mut errs: BTreeMap<&'static str, (u64, String)> = BTreeMap::new();
            // With --rate, each worker takes its share of the ticks.
            let mut pace = (args.rate > 0.0).then(|| {
                let mut i = tokio::time::interval(Duration::from_secs_f64(args.concurrency as f64 / args.rate));
                i.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                i
            });
            while !stop.load(Ordering::Relaxed) {
                if let Some(p) = pace.as_mut() {
                    p.tick().await;
                }
                let t0 = Instant::now();
                let (kind, r) = one_op(&client, &mut rng, &args).await;
                let us = t0.elapsed().as_micros().min(u32::MAX as u128) as u32;
                match r {
                    Ok(()) => local.entry(kind).or_default().push(us),
                    Err(e) => {
                        let slot = errs.entry(kind).or_insert((0, e));
                        slot.0 += 1;
                    }
                }
                done.fetch_add(1, Ordering::Relaxed);
            }
            let mut s = stats.lock().unwrap();
            for (k, v) in local {
                s.latencies.entry(k).or_default().extend(v);
            }
            for (k, (n, e)) in errs {
                let slot = s.errors.entry(k).or_insert((0, e));
                slot.0 += n;
            }
        }));
    }
    tokio::time::sleep(args.duration).await;
    stop.store(true, Ordering::Relaxed);
    for w in workers {
        let _ = w.await;
    }
    let elapsed = started.elapsed().as_secs_f64();
    let total = done.load(Ordering::Relaxed);

    let s = stats.lock().unwrap();
    println!(
        "load: {} tenants active of {}, concurrency {}, {} connection(s), rate {}, {:.0}s: {} ops, {:.0} ops/s",
        args.active,
        args.tenants,
        args.concurrency,
        args.connections,
        if args.rate > 0.0 { format!("{}/s", args.rate) } else { "max".into() },
        elapsed,
        total,
        total as f64 / elapsed
    );
    let mut all_reads = Vec::new();
    for (kind, v) in s.latencies.iter() {
        let mut v = v.clone();
        v.sort_unstable();
        if kind.starts_with("read") {
            all_reads.extend_from_slice(&v);
        }
        println!(
            "  {kind:<18} n={:<7} p50={:>7.2}ms p99={:>8.2}ms max={:>8.2}ms",
            v.len(),
            pct(&v, 0.5),
            pct(&v, 0.99),
            pct(&v, 1.0)
        );
    }
    all_reads.sort_unstable();
    println!("  reads (all)        p50={:.2}ms p99={:.2}ms", pct(&all_reads, 0.5), pct(&all_reads, 0.99));
    if s.errors.is_empty() {
        println!("errors: none");
    }
    for (kind, (n, e)) in s.errors.iter() {
        println!("errors: {kind} ×{n}, e.g. {}", e.chars().take(160).collect::<String>());
    }
    drop(s);

    if args.big_result_mb > 0 {
        // Rows of 2 KiB of text (hex of 1 KiB), until about the size asked.
        let n = args.big_result_mb * 512;
        let sql = format!(
            "WITH RECURSIVE r(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM r WHERE i < {n}) \
             SELECT i, hex(randomblob(1024)) AS payload FROM r"
        );
        let t0 = Instant::now();
        let r = clients[0].execute_query(ctx(120), tenant(0), sql, vec![]).await;
        let secs = t0.elapsed().as_secs_f64();
        match r {
            Ok(Ok(rs)) => println!("big result ({} MB asked): returned {} rows, ~{} MB, in {secs:.1}s", args.big_result_mb, rs.rows.len(), rs.approx_bytes() / (1 << 20)),
            Ok(Err(e)) => println!("big result ({} MB asked): refused in {secs:.1}s: {}", args.big_result_mb, e.chars().take(160).collect::<String>()),
            Err(e) => println!("big result ({} MB asked): transport error after {secs:.1}s: {e}", args.big_result_mb),
        }
        // Is the server still there?
        let alive = match connect_mtls(addr, &tls).await {
            Ok(c) => c.execute_query(ctx(10), tenant(0), "SELECT 1".into(), vec![]).await.map(|r| r.is_ok()).unwrap_or(false),
            Err(_) => false,
        };
        println!("after the big result the server is {}", if alive { "up" } else { "DOWN" });
    }
    Ok(())
}
