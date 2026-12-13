// The Postgres engine against a real Postgres (docs/plan/postgres.md Phase 1).
//
//   docker run -d --name proxydb-pg-primary -p 5433:5432 \
//     -e POSTGRES_USER=proxydb -e POSTGRES_PASSWORD=proxydb-dev -e POSTGRES_DB=proxydb \
//     -e POSTGRES_INITDB_ARGS="--locale=C --encoding=UTF8" postgres:17-alpine
//   PROXYDB_TEST_PG_URL=postgres://proxydb:proxydb-dev@localhost:5433/proxydb \
//     cargo test --features pg-tests --test postgres
//
// Each test gets its own database, so tests run in parallel and leave the
// server's own database untouched.
#![cfg(feature = "pg-tests")]

use std::time::Duration;

use proxydb::{DatabaseProxyClient, PgSettings, ProxyServer, ProxyValue, UnknownTenant};
use tarpc::{client, context, server};

fn admin_url() -> String {
    std::env::var("PROXYDB_TEST_PG_URL").expect("PROXYDB_TEST_PG_URL must name a Postgres to test against")
}

fn unique(prefix: &str) -> String {
    format!("{prefix}_{}", uuid::Uuid::new_v4().simple())
}

async fn fresh_database() -> String {
    let (client, conn) = tokio_postgres::connect(&admin_url(), tokio_postgres::NoTls).await.expect("connect admin");
    tokio::spawn(conn);
    let db = unique("pxt");
    client
        .batch_execute(&format!("CREATE DATABASE {db} TEMPLATE template0 ENCODING 'UTF8' LC_COLLATE 'C' LC_CTYPE 'C'"))
        .await
        .expect("create test database");
    let base = admin_url();
    let (head, _) = base.rsplit_once('/').expect("url has a database");
    format!("{head}/{db}")
}

fn settings(url: String, translate: bool) -> PgSettings {
    PgSettings {
        primary_url: url,
        write_pool_max: 8,
        tenant_concurrency: 4,
        statement_timeout_ms: 30_000,
        idle_in_transaction_timeout_ms: 35_000,
        translate,
        replica_urls: vec![],
        read_pool_max: 4,
        max_replica_lag_ms: 2000,
        read_routing: proxydb::ReadRouting::Fenced,
        replica_read_timeout_ms: 2000,
    }
}

struct Harness {
    client: DatabaseProxyClient,
    server: ProxyServer,
    _dir: tempfile::TempDir,
}

async fn harness_with(unknown: UnknownTenant, translate: bool) -> Harness {
    let dir = tempfile::tempdir().unwrap();
    let url = fresh_database().await;
    let server = ProxyServer::with_postgres(dir.path(), settings(url, translate), unknown).await.expect("server");
    let (ct, st) = tarpc::transport::channel::unbounded();
    tokio::spawn(proxydb::serve_connection(server::BaseChannel::with_defaults(st), server.clone()));
    let client = DatabaseProxyClient::new(client::Config::default(), ct).spawn();
    Harness { client, server, _dir: dir }
}

async fn harness() -> Harness {
    harness_with(UnknownTenant::Refuse, false).await
}

fn ctx() -> context::Context {
    let mut c = context::current();
    c.deadline = std::time::Instant::now() + Duration::from_secs(60);
    c
}

impl Harness {
    async fn tenant(&self, prefix: &str) -> String {
        let t = unique(prefix);
        self.client.provision_tenant(ctx(), t.clone()).await.unwrap().expect("provision");
        t
    }
    async fn script(&self, t: &str, sql: &str) {
        self.client.execute_script(ctx(), t.into(), sql.into()).await.unwrap().expect(sql);
    }
    async fn exec(&self, t: &str, sql: &str, p: Vec<ProxyValue>) -> Result<u64, String> {
        self.client.execute(ctx(), t.into(), sql.into(), p).await.unwrap().map(|r| r.rows_affected)
    }
    async fn query(&self, t: &str, sql: &str, p: Vec<ProxyValue>) -> Result<Vec<Vec<ProxyValue>>, String> {
        self.client.execute_query(ctx(), t.into(), sql.into(), p).await.unwrap().map(|r| r.rows)
    }
}

#[tokio::test]
async fn every_rpc_round_trips_on_postgres() {
    let h = harness().await;
    let t = h.tenant("rt").await;

    let info = h.client.tenant_info(ctx(), t.clone()).await.unwrap().unwrap();
    assert_eq!((info.backend.as_str(), info.dialect.as_str()), ("postgres", "postgres"));
    // Provisioning twice changes nothing.
    h.client.provision_tenant(ctx(), t.clone()).await.unwrap().unwrap();

    h.script(&t, "CREATE TABLE items (id bigint PRIMARY KEY, name text NOT NULL); CREATE INDEX ix ON items (name);").await;
    assert_eq!(h.exec(&t, "INSERT INTO items (id, name) VALUES (?, ?)", vec![1.into(), "kopi".into()]).await, Ok(1));

    let batch = h
        .client
        .execute_batch(
            ctx(),
            t.clone(),
            vec![
                ("INSERT INTO items VALUES (?, ?)".into(), vec![2.into(), "teh".into()]),
                ("SELECT count(*) FROM items".into(), vec![]),
            ],
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(batch.results[1].rows, vec![vec![ProxyValue::Integer(2)]]);

    // A batch that fails part-way leaves nothing behind, and says where.
    let err = h
        .client
        .execute_batch(
            ctx(),
            t.clone(),
            vec![
                ("INSERT INTO items VALUES (?, ?)".into(), vec![3.into(), "susu".into()]),
                ("INSERT INTO nope VALUES (1)".into(), vec![]),
            ],
        )
        .await
        .unwrap()
        .unwrap_err();
    assert!(err.starts_with(proxydb::ERR_SQL) && err.ends_with("(statement 2 of 2)"), "{err}");

    // Interactive: commit keeps, rollback discards.
    let tx = h.client.begin_transaction(ctx(), t.clone()).await.unwrap().unwrap();
    h.client.tx_execute(ctx(), tx.clone(), "INSERT INTO items VALUES (?, ?)".into(), vec![4.into(), "air".into()]).await.unwrap().unwrap();
    let seen = h.client.tx_query(ctx(), tx.clone(), "SELECT name FROM items WHERE id = ?".into(), vec![4.into()]).await.unwrap().unwrap();
    assert_eq!(seen.rows, vec![vec![ProxyValue::Text("air".into())]]);
    h.client.commit_transaction(ctx(), tx).await.unwrap().unwrap();

    let tx = h.client.begin_transaction(ctx(), t.clone()).await.unwrap().unwrap();
    h.client.tx_execute(ctx(), tx.clone(), "INSERT INTO items VALUES (?, ?)".into(), vec![5.into(), "es".into()]).await.unwrap().unwrap();
    h.client.rollback_transaction(ctx(), tx).await.unwrap().unwrap();

    let ids = h.query(&t, "SELECT id FROM items ORDER BY id", vec![]).await.unwrap();
    assert_eq!(ids, vec![vec![1.into()], vec![2.into()], vec![4.into()]]);
}

#[tokio::test]
async fn a_tenant_cannot_reach_another_tenants_tables_even_by_name() {
    let h = harness().await;
    let a = h.tenant("iso_a").await;
    let b = h.tenant("iso_b").await;
    h.script(&a, "CREATE TABLE secrets (v text); INSERT INTO secrets VALUES ('a-only');").await;

    let schema_a = format!("t_{a}");
    let err = h.query(&b, &format!("SELECT v FROM \"{schema_a}\".secrets"), vec![]).await.unwrap_err();
    assert!(err.contains("permission denied"), "{err}");
    // Nor by listing: B's search_path holds only its own schema.
    let err = h.query(&b, "SELECT v FROM secrets", vec![]).await.unwrap_err();
    assert!(err.contains("does not exist"), "{err}");
    // A still sees its own.
    assert_eq!(h.query(&a, "SELECT v FROM secrets", vec![]).await.unwrap(), vec![vec![ProxyValue::Text("a-only".into())]]);
}

#[tokio::test]
async fn values_are_coerced_both_ways() {
    let h = harness().await;
    let t = h.tenant("co").await;
    h.script(
        &t,
        "CREATE TABLE v (i bigint, s text, n numeric(15,5), f smallint CHECK (f IN (0,1)), b bytea, d double precision, j jsonb, ts timestamp, dt date);",
    )
    .await;
    // SQLite-style loose binding: '5' into bigint, 7 into text, 0.1 into numeric.
    h.exec(
        &t,
        "INSERT INTO v VALUES (?, ?, ?, ?, ?, ?, ?, '2026-11-03 10:20:30', '2026-11-03')",
        vec!["5".into(), 7.into(), 0.1.into(), 1.into(), ProxyValue::Blob(vec![0, 255]), 2.into(), "{\"k\":1}".into()],
    )
    .await
    .unwrap();
    let rows = h.query(&t, "SELECT i, s, n, f, b, d, j, ts, dt, SUM(i) OVER () FROM v", vec![]).await.unwrap();
    assert_eq!(
        rows[0],
        vec![
            ProxyValue::Integer(5),
            ProxyValue::Text("7".into()),
            ProxyValue::Decimal("0.10000".into()),
            ProxyValue::Integer(1),
            ProxyValue::Blob(vec![0, 255]),
            ProxyValue::Real(2.0),
            ProxyValue::Text("{\"k\":1}".into()),
            ProxyValue::Text("2026-11-03 10:20:30".into()),
            ProxyValue::Text("2026-11-03".into()),
            // SUM over bigint is numeric in Postgres (§6a).
            ProxyValue::Decimal("5".into()),
        ]
    );
    // A whole REAL into text reads the way SQLite prints it.
    h.exec(&t, "INSERT INTO v (s) VALUES (?)", vec![ProxyValue::Real(3.0)]).await.unwrap();
    assert_eq!(h.query(&t, "SELECT s FROM v WHERE i IS NULL", vec![]).await.unwrap(), vec![vec![ProxyValue::Text("3.0".into())]]);
    // A value that cannot be read as the column's type is refused, by name.
    let err = h.exec(&t, "INSERT INTO v (i) VALUES (?)", vec!["five".into()]).await.unwrap_err();
    assert!(err.starts_with(proxydb::ERR_SQL) && err.contains("$1"), "{err}");
    // Postgres cannot infer `? IS NULL` (42P18): the cast fallback declares it.
    assert_eq!(h.query(&t, "SELECT ? IS NULL", vec![ProxyValue::Null]).await.unwrap(), vec![vec![ProxyValue::Integer(1)]]);
    // A known difference (§5): a bare `SELECT ?` is resolved to text when it
    // is prepared, so an integer comes back as text, where SQLite returns it
    // as it was bound. Any context — a column, a cast — types it.
    assert_eq!(h.query(&t, "SELECT ?", vec![9.into()]).await.unwrap(), vec![vec![ProxyValue::Text("9".into())]]);
    assert_eq!(h.query(&t, "SELECT CAST(? AS bigint)", vec![9.into()]).await.unwrap(), vec![vec![ProxyValue::Integer(9)]]);
}

#[tokio::test]
async fn text_sorts_byte_by_byte_and_time_is_utc() {
    let h = harness().await;
    let t = h.tenant("cz").await;
    h.script(&t, "CREATE TABLE w (s text); INSERT INTO w VALUES ('b'), ('B'), ('a'), ('_x'), ('Banana'), ('apple');").await;
    let sorted: Vec<ProxyValue> = h.query(&t, "SELECT s FROM w ORDER BY s", vec![]).await.unwrap().into_iter().map(|mut r| r.remove(0)).collect();
    // SQLite's BINARY order: uppercase before underscore before lowercase.
    let want: Vec<ProxyValue> = ["B", "Banana", "_x", "a", "apple", "b"].iter().map(|s| ProxyValue::Text((*s).into())).collect();
    assert_eq!(sorted, want);

    let rows = h.query(&t, "SELECT current_setting('TimeZone'), proxydb_now_text()", vec![]).await.unwrap();
    assert_eq!(rows[0][0], ProxyValue::Text("UTC".into()));
    let now = rows[0][1].as_text().unwrap().to_string();
    let utc = chrono::Utc::now().format("%Y-%m-%d %H:").to_string();
    assert!(now.len() == 19 && now.starts_with(&utc[..13]), "{now} vs {utc}");
}

#[tokio::test]
async fn writes_to_one_tenant_serialize_and_other_tenants_do_not_wait() {
    let h = harness().await;
    let a = h.tenant("lk_a").await;
    let b = h.tenant("lk_b").await;
    h.script(&a, "CREATE TABLE n (v int)").await;
    h.script(&b, "CREATE TABLE n (v int)").await;

    let first = h.client.begin_transaction(ctx(), a.clone()).await.unwrap().unwrap();

    // A second writer on A waits for the first.
    let c2 = h.client.clone();
    let a2 = a.clone();
    let mut second = tokio::spawn(async move { c2.begin_transaction(ctx(), a2).await.unwrap() });
    assert!(tokio::time::timeout(Duration::from_millis(500), &mut second).await.is_err(), "second writer on A did not wait");

    // A writer on B does not.
    let other = tokio::time::timeout(Duration::from_secs(5), h.client.begin_transaction(ctx(), b.clone())).await;
    let other = other.expect("B waited on A's lock").unwrap().unwrap();
    h.client.commit_transaction(ctx(), other).await.unwrap().unwrap();

    // Reads on A do not wait either.
    tokio::time::timeout(Duration::from_secs(5), h.query(&a, "SELECT count(*) FROM n", vec![])).await.expect("read waited").unwrap();

    h.client.commit_transaction(ctx(), first).await.unwrap().unwrap();
    let second = tokio::time::timeout(Duration::from_secs(5), second).await.expect("second never got the lock").unwrap().unwrap();
    h.client.commit_transaction(ctx(), second).await.unwrap().unwrap();
}

#[tokio::test]
async fn a_swept_transaction_releases_the_tenant() {
    let h = harness().await;
    let t = h.tenant("sw").await;
    h.script(&t, "CREATE TABLE n (v int)").await;
    let tx = h.client.begin_transaction(ctx(), t.clone()).await.unwrap().unwrap();
    h.client.tx_execute(ctx(), tx, "INSERT INTO n VALUES (1)".into(), vec![]).await.unwrap().unwrap();

    assert_eq!(h.server.evict_expired_transactions(Duration::ZERO).await, 1);
    // The lock is free, and the abandoned write is gone.
    let done = tokio::time::timeout(Duration::from_secs(5), h.exec(&t, "INSERT INTO n VALUES (2)", vec![])).await;
    done.expect("tenant still locked after the sweep").unwrap();
    assert_eq!(h.query(&t, "SELECT v FROM n", vec![]).await.unwrap(), vec![vec![ProxyValue::Integer(2)]]);
}

#[tokio::test]
async fn a_failed_statement_inside_a_transaction_does_not_abort_it() {
    let h = harness().await;
    let t = h.tenant("sp").await;
    h.script(&t, "CREATE TABLE u (k text PRIMARY KEY)").await;
    let tx = h.client.begin_transaction(ctx(), t.clone()).await.unwrap().unwrap();
    h.client.tx_execute(ctx(), tx.clone(), "INSERT INTO u VALUES ('a')".into(), vec![]).await.unwrap().unwrap();
    // A duplicate fails on its own, as it does in SQLite…
    assert!(h.client.tx_execute(ctx(), tx.clone(), "INSERT INTO u VALUES ('a')".into(), vec![]).await.unwrap().is_err());
    // …and the transaction carries on.
    h.client.tx_execute(ctx(), tx.clone(), "INSERT INTO u VALUES ('b')".into(), vec![]).await.unwrap().unwrap();
    h.client.commit_transaction(ctx(), tx).await.unwrap().unwrap();
    assert_eq!(h.query(&t, "SELECT k FROM u ORDER BY k", vec![]).await.unwrap(), vec![vec!["a".into()], vec!["b".into()]]);
}

#[tokio::test]
async fn an_unknown_tenant_is_refused_unless_provisioned() {
    let h = harness().await;
    let stranger = unique("nobody");
    let err = h.query(&stranger, "SELECT 1", vec![]).await.unwrap_err();
    assert!(err.starts_with(proxydb::ERR_INVALID_TENANT), "{err}");
    let err = h.client.tenant_info(ctx(), stranger).await.unwrap().unwrap_err();
    assert!(err.starts_with(proxydb::ERR_INVALID_TENANT), "{err}");
}

#[tokio::test]
async fn auto_provision_creates_a_tenant_on_first_contact() {
    let h = harness_with(UnknownTenant::Postgres, false).await;
    let t = unique("auto");
    h.script(&t, "CREATE TABLE z (v int)").await;
    let info = h.client.tenant_info(ctx(), t).await.unwrap().unwrap();
    assert_eq!(info.backend, "postgres");
}

#[tokio::test]
async fn the_bridge_rewrites_sqlite_only_sql() {
    let h = harness_with(UnknownTenant::Refuse, true).await;
    let t = h.tenant("br").await;
    h.script(&t, "CREATE TABLE s (k text PRIMARY KEY, v int); INSERT OR IGNORE INTO s VALUES ('a', 1); INSERT OR IGNORE INTO s VALUES ('a', 2);").await;
    assert_eq!(h.exec(&t, "INSERT OR IGNORE INTO s VALUES (?, ?)", vec!["a".into(), 3.into()]).await, Ok(0));
    let rows = h.query(&t, "SELECT IFNULL(v, 0) FROM s", vec![]).await.unwrap();
    assert_eq!(rows, vec![vec![ProxyValue::Integer(1)]]);
}

// Phase 1's performance gate (§10): p95 of a point read and a single-row
// write, SQLite vs Postgres, over the same in-process RPC path. Ignored by
// default; run with `-- --ignored --nocapture` and read the printed table.
#[tokio::test]
#[ignore]
async fn bench_point_read_and_write_against_sqlite() {
    async fn measure(client: &DatabaseProxyClient, t: &str) -> (f64, f64) {
        let sql = "CREATE TABLE IF NOT EXISTS b (id bigint PRIMARY KEY, name text, qty bigint)";
        client.execute_script(ctx(), t.into(), sql.into()).await.unwrap().unwrap();
        for i in 0..200i64 {
            client.execute(ctx(), t.into(), "INSERT INTO b VALUES (?, ?, ?)".into(), vec![i.into(), "x".into(), i.into()]).await.unwrap().unwrap();
        }
        let p95 = |mut v: Vec<f64>| {
            v.sort_by(f64::total_cmp);
            v[v.len() * 95 / 100]
        };
        let mut reads = Vec::new();
        for i in 0..2000i64 {
            let s = std::time::Instant::now();
            client.execute_query(ctx(), t.into(), "SELECT name, qty FROM b WHERE id = ?".into(), vec![(i % 200).into()]).await.unwrap().unwrap();
            reads.push(s.elapsed().as_secs_f64() * 1000.0);
        }
        let mut writes = Vec::new();
        for i in 0..1000i64 {
            let s = std::time::Instant::now();
            client.execute(ctx(), t.into(), "UPDATE b SET qty = qty + 1 WHERE id = ?".into(), vec![(i % 200).into()]).await.unwrap().unwrap();
            writes.push(s.elapsed().as_secs_f64() * 1000.0);
        }
        (p95(reads), p95(writes))
    }

    let dir = tempfile::tempdir().unwrap();
    let sqlite = ProxyServer::new(dir.path());
    let (ct, st) = tarpc::transport::channel::unbounded();
    tokio::spawn(proxydb::serve_connection(server::BaseChannel::with_defaults(st), sqlite));
    let sc = DatabaseProxyClient::new(client::Config::default(), ct).spawn();
    let (sr, sw) = measure(&sc, "bench_sqlite").await;

    let h = harness().await;
    let t = h.tenant("bench").await;
    let (pr, pw) = measure(&h.client, &t).await;

    println!("p95 ms     read    write");
    println!("sqlite   {sr:6.3}  {sw:6.3}");
    println!("postgres {pr:6.3}  {pw:6.3}");
    println!("delta    {:+6.3}  {:+6.3}", pr - sr, pw - sw);
}

#[tokio::test]
async fn constraint_violations_read_as_sqlite_words_them() {
    let h = harness().await;
    let t = h.tenant("cv").await;
    h.script(&t, "CREATE TABLE c (id text PRIMARY KEY, code text NOT NULL UNIQUE, n bigint CHECK (n > 0));").await;
    h.exec(&t, "INSERT INTO c VALUES ('1', 'A', 1)", vec![]).await.unwrap();
    let dup = h.exec(&t, "INSERT INTO c VALUES ('2', 'A', 1)", vec![]).await.unwrap_err();
    assert_eq!(dup, format!("{}UNIQUE constraint failed: c.code", proxydb::ERR_SQL));
    let null = h.exec(&t, "INSERT INTO c VALUES ('3', NULL, 1)", vec![]).await.unwrap_err();
    assert_eq!(null, format!("{}NOT NULL constraint failed: c.code", proxydb::ERR_SQL));
    let check = h.exec(&t, "INSERT INTO c VALUES ('4', 'B', 0)", vec![]).await.unwrap_err();
    assert!(check.starts_with(&format!("{}CHECK constraint failed: ", proxydb::ERR_SQL)), "{check}");
}

// Lean-runtime phase R: a request waiting for a pooled connection gives up
// after the checkout timeout with a proxydb error, instead of waiting for the
// caller's deadline.
async fn harness_with_pool(write_pool_max: usize, tenant_concurrency: usize) -> Harness {
    let dir = tempfile::tempdir().unwrap();
    let url = fresh_database().await;
    let settings = PgSettings { write_pool_max, tenant_concurrency, ..settings(url, false) };
    let server = ProxyServer::with_postgres(dir.path(), settings, UnknownTenant::Refuse)
        .await
        .expect("server")
        .with_pg_checkout_timeout(Duration::from_millis(300));
    let (ct, st) = tarpc::transport::channel::unbounded();
    tokio::spawn(proxydb::serve_connection(server::BaseChannel::with_defaults(st), server.clone()));
    let client = DatabaseProxyClient::new(client::Config::default(), ct).spawn();
    Harness { client, server, _dir: dir }
}

#[tokio::test]
async fn a_full_pool_refuses_after_the_checkout_timeout() {
    // A pool of two: provisioning needs two at once, and the engine never
    // builds a smaller one.
    let h = harness_with_pool(1, 4).await;
    let a = h.tenant("ckpa").await;
    let b = h.tenant("ckpb").await;

    // Two open transactions hold both connections.
    let tx = h.client.begin_transaction(ctx(), a.clone()).await.unwrap().expect("begin a");
    let tx_b = h.client.begin_transaction(ctx(), b.clone()).await.unwrap().expect("begin b");
    let started = std::time::Instant::now();
    let err = h
        .client
        .execute_query(ctx(), b.clone(), "SELECT 1".into(), vec![])
        .await
        .unwrap()
        .expect_err("no connection is free");
    assert!(err.starts_with(proxydb::ERR_DB_CONNECT) && err.contains("pool busy"), "{err}");
    assert!(started.elapsed() < Duration::from_secs(5), "refused after the timeout, not the deadline");

    // Freed, it serves again.
    h.client.rollback_transaction(ctx(), tx).await.unwrap().expect("rollback");
    h.client.rollback_transaction(ctx(), tx_b).await.unwrap().expect("rollback b");
    h.client.execute_query(ctx(), b, "SELECT 1".into(), vec![]).await.unwrap().expect("query");
}

#[tokio::test]
async fn a_tenant_at_its_concurrency_limit_refuses_after_the_checkout_timeout() {
    let h = harness_with_pool(4, 1).await;
    let a = h.tenant("ckta").await;
    let b = h.tenant("cktb").await;

    let tx = h.client.begin_transaction(ctx(), a.clone()).await.unwrap().expect("begin");
    let err = h
        .client
        .execute_query(ctx(), a.clone(), "SELECT 1".into(), vec![])
        .await
        .unwrap()
        .expect_err("the tenant's only permit is taken");
    assert!(err.starts_with(proxydb::ERR_DB_CONNECT) && err.contains("connections busy"), "{err}");
    // Another tenant is not held up.
    h.client.execute_query(ctx(), b, "SELECT 1".into(), vec![]).await.unwrap().expect("other tenant");
    h.client.rollback_transaction(ctx(), tx).await.unwrap().expect("rollback");
}

// Lean-runtime L1: rows stream in and stop at PROXYDB_MAX_RESULT_MB.
#[tokio::test]
async fn a_result_over_the_cap_is_refused_on_postgres() {
    let dir = tempfile::tempdir().unwrap();
    let url = fresh_database().await;
    let mut tuning = proxydb::Tuning::for_profile(proxydb::Profile::Standard);
    tuning.sqlite.max_result_bytes = 1 << 20;
    let server = ProxyServer::with_postgres(dir.path(), settings(url, false), UnknownTenant::Refuse)
        .await
        .expect("server")
        .with_tuning(&tuning);
    let (ct, st) = tarpc::transport::channel::unbounded();
    tokio::spawn(proxydb::serve_connection(server::BaseChannel::with_defaults(st), server.clone()));
    let h = Harness { client: DatabaseProxyClient::new(client::Config::default(), ct).spawn(), server, _dir: dir };
    let t = h.tenant("cap").await;
    h.script(&t, "CREATE TABLE x (v integer)").await;

    let small = "SELECT g, repeat('x', 1000) FROM generate_series(1, 200) g";
    let rs = h.client.execute_query(ctx(), t.clone(), small.into(), vec![]).await.unwrap().expect("200 KB fits");
    assert_eq!(rs.rows.len(), 200);

    let big = "SELECT g, repeat('x', 1000) FROM generate_series(1, 20000) g";
    let err = h.client.execute_query(ctx(), t.clone(), big.into(), vec![]).await.unwrap().expect_err("20 MB does not");
    assert!(err.starts_with(proxydb::ERR_SQL) && err.contains("exceeds the 1 MiB limit"), "{err}");

    // Inside a transaction: that statement fails, the transaction goes on.
    let tx = h.client.begin_transaction(ctx(), t.clone()).await.unwrap().unwrap();
    h.client.tx_execute(ctx(), tx.clone(), "INSERT INTO x VALUES (1)".into(), vec![]).await.unwrap().unwrap();
    let err = h.client.tx_query(ctx(), tx.clone(), big.into(), vec![]).await.unwrap().expect_err("too big");
    assert!(err.contains("exceeds"), "{err}");
    h.client.commit_transaction(ctx(), tx).await.unwrap().expect("commit after a refused read");
    let n = h.client.execute_query(ctx(), t, "SELECT count(*) FROM x".into(), vec![]).await.unwrap().unwrap();
    assert_eq!(n.rows[0][0], ProxyValue::Integer(1));
}

// Lean-runtime L1: a pool that grew in a burst shrinks once its
// connections sit idle.
#[tokio::test]
async fn idle_pooled_connections_are_closed() {
    let h = harness().await;
    let t = h.tenant("reap").await;
    let calls: Vec<_> = (0..4)
        .map(|_| {
            let c = h.client.clone();
            let t = t.clone();
            tokio::spawn(async move { c.execute_query(ctx(), t, "SELECT 1 FROM pg_sleep(0.2)".into(), vec![]).await })
        })
        .collect();
    for c in calls {
        c.await.unwrap().unwrap().unwrap();
    }
    assert_eq!(h.server.reap_idle_pg(Duration::from_secs(600)), 0, "nothing is idle that long");
    tokio::time::sleep(Duration::from_millis(50)).await;
    let closed = h.server.reap_idle_pg(Duration::from_millis(10));
    assert!(closed >= 4, "the burst's connections close: {closed}");
    // And the pool opens new ones when asked.
    h.client.execute_query(ctx(), t, "SELECT 1".into(), vec![]).await.unwrap().expect("query after reaping");
}

// Lean-runtime C on Postgres: the commit table lives in the tenant's schema.
#[tokio::test]
async fn commit_keys_work_on_postgres() {
    let h = harness().await;
    let t = h.tenant("keys").await;
    h.script(&t, "CREATE TABLE n (v bigint UNIQUE)").await;
    let status = |key: &'static str| {
        let (c, t) = (h.client.clone(), t.clone());
        async move { c.commit_status(ctx(), t, key.into()).await.unwrap().unwrap() }
    };
    assert_eq!(status("k1").await, proxydb::CommitStatus::Unknown, "no table yet");

    let ins = |v: i64| ("INSERT INTO n VALUES ($1)".to_string(), vec![ProxyValue::Integer(v)]);
    let b = h.client.execute_batch_keyed(ctx(), t.clone(), vec![ins(1)], "k1".into()).await.unwrap().unwrap();
    assert_eq!(b.results.len(), 1);
    assert!(matches!(status("k1").await, proxydb::CommitStatus::Committed { .. }));

    let err = h.client.execute_batch_keyed(ctx(), t.clone(), vec![ins(2)], "k1".into()).await.unwrap().unwrap_err();
    assert!(err.starts_with(proxydb::ERR_SQL) && err.contains("already used"), "{err}");
    let err = h.client.execute_batch_keyed(ctx(), t.clone(), vec![ins(3), ins(1)], "k2".into()).await.unwrap().unwrap_err();
    assert!(err.contains("(statement 2 of 2)"), "{err}");
    assert_eq!(status("k2").await, proxydb::CommitStatus::Unknown);
    let n = h.client.execute_query(ctx(), t, "SELECT count(*) FROM n".into(), vec![]).await.unwrap().unwrap();
    assert_eq!(n.rows[0][0], ProxyValue::Integer(1));
}
