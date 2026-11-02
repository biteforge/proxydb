// The read/write split against a real streaming replica (docs/plan/postgres.md
// Phase 3). Needs the primary of tests/postgres.rs and a hot standby of it:
//
//   docker network create proxydb-pg && docker network connect proxydb-pg proxydb-pg-primary
//   (a replication role and pg_hba line on the primary; see CLAUDE.md)
//   docker run -d --name proxydb-pg-replica --network proxydb-pg -p 5434:5432 … pg_basebackup -R …
//   PROXYDB_TEST_PG_URL=postgres://proxydb:proxydb-dev@localhost:5433/proxydb \
//   PROXYDB_TEST_PG_REPLICA_URL=postgres://proxydb:proxydb-dev@localhost:5434/proxydb \
//     cargo test --features pg-tests --test replica
//
// Where a read went is visible in SQL: pg_is_in_recovery() is true only on
// the replica. Pausing replay affects every database on it, so these tests
// take one lock and run one at a time.
#![cfg(feature = "pg-tests")]

use std::sync::Mutex;
use std::time::{Duration, Instant};

use proxydb::{DatabaseProxyClient, PgSettings, ProxyServer, ProxyValue, ReadRouting, UnknownTenant};
use tarpc::{client, context, server};

static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());

const MAX_LAG_MS: u64 = 400;

fn primary_url() -> String {
    std::env::var("PROXYDB_TEST_PG_URL").expect("PROXYDB_TEST_PG_URL")
}

fn replica_url() -> String {
    std::env::var("PROXYDB_TEST_PG_REPLICA_URL").expect("PROXYDB_TEST_PG_REPLICA_URL must name a hot standby of the primary")
}

fn with_db(url: &str, db: &str) -> String {
    format!("{}/{db}", url.rsplit_once('/').unwrap().0)
}

async fn connect(url: &str) -> tokio_postgres::Client {
    let (c, conn) = tokio_postgres::connect(url, tokio_postgres::NoTls).await.expect("connect");
    tokio::spawn(conn);
    c
}

fn ctx() -> context::Context {
    let mut c = context::current();
    c.deadline = std::time::Instant::now() + Duration::from_secs(60);
    c
}

struct Harness {
    client: DatabaseProxyClient,
    replica_admin: tokio_postgres::Client,
    _dir: tempfile::TempDir,
}

// A fresh database on the primary, seen through proxydb with the replica as
// its read pool, once the replica has replayed the database's creation.
async fn harness(replicas: Vec<String>) -> Harness {
    let db = format!("pxr_{}", uuid::Uuid::new_v4().simple());
    connect(&primary_url())
        .await
        .batch_execute(&format!("CREATE DATABASE {db} TEMPLATE template0 ENCODING 'UTF8' LC_COLLATE 'C' LC_CTYPE 'C'"))
        .await
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    let replica_admin = loop {
        if let Ok((c, conn)) = tokio_postgres::connect(&with_db(&replica_url(), &db), tokio_postgres::NoTls).await {
            tokio::spawn(conn);
            break c;
        }
        assert!(Instant::now() < deadline, "the replica never replayed CREATE DATABASE");
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    let replica_urls = replicas.into_iter().map(|u| if u.is_empty() { with_db(&replica_url(), &db) } else { u }).collect();
    let settings = PgSettings {
        primary_url: with_db(&primary_url(), &db),
        write_pool_max: 4,
        tenant_concurrency: 4,
        statement_timeout_ms: 30_000,
        idle_in_transaction_timeout_ms: 35_000,
        translate: false,
        replica_urls,
        read_pool_max: 4,
        max_replica_lag_ms: MAX_LAG_MS,
        read_routing: ReadRouting::Fenced,
        replica_read_timeout_ms: 2000,
    };
    let dir = tempfile::tempdir().unwrap();
    let server = ProxyServer::with_postgres(dir.path(), settings, UnknownTenant::Refuse).await.expect("server");
    let (ct, st) = tarpc::transport::channel::unbounded();
    tokio::spawn(proxydb::serve_connection(server::BaseChannel::with_defaults(st), server));
    let client = DatabaseProxyClient::new(client::Config::default(), ct).spawn();
    Harness { client, replica_admin, _dir: dir }
}

impl Harness {
    async fn tenant(&self, prefix: &str) -> String {
        let t = format!("{prefix}_{}", uuid::Uuid::new_v4().simple());
        self.client.provision_tenant(ctx(), t.clone()).await.unwrap().unwrap();
        self.client
            .execute_script(ctx(), t.clone(), "CREATE TABLE n (v bigint)".into())
            .await
            .unwrap()
            .unwrap();
        t
    }

    async fn on_replica(&self, t: &str) -> bool {
        let rows = self.client.execute_query(ctx(), t.into(), "SELECT pg_is_in_recovery()".into(), vec![]).await.unwrap().unwrap();
        rows.rows[0][0] == ProxyValue::Integer(1)
    }

    // Until a read for `t` lands where `want` says, or the deadline.
    async fn settles_on_replica(&self, t: &str, want: bool, within: Duration) -> bool {
        let deadline = Instant::now() + within;
        loop {
            if self.on_replica(t).await == want {
                return true;
            }
            if Instant::now() > deadline {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    async fn pause_replay(&self) {
        self.replica_admin.batch_execute("SELECT pg_wal_replay_pause()").await.unwrap();
    }

    async fn resume_replay(&self) {
        self.replica_admin.batch_execute("SELECT pg_wal_replay_resume()").await.unwrap();
    }
}

#[tokio::test]
async fn reads_go_to_the_replica_once_nothing_was_written_recently() {
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let h = harness(vec![String::new()]).await;
    let t = h.tenant("quiet").await;
    // Its CREATE TABLE fenced it; after max lag + 1 s that no longer matters.
    assert!(h.settles_on_replica(&t, true, Duration::from_secs(5)).await, "reads never moved to the replica");
}

#[tokio::test]
async fn a_write_is_read_back_at_once_even_while_the_replica_is_paused() {
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let h = harness(vec![String::new()]).await;
    let a = h.tenant("writer").await;
    let b = h.tenant("bystander").await;
    assert!(h.settles_on_replica(&b, true, Duration::from_secs(5)).await);

    h.pause_replay().await;
    let result = async {
        h.client.execute(ctx(), a.clone(), "INSERT INTO n VALUES ($1)".into(), vec![42.into()]).await.unwrap().unwrap();
        // A, fenced past the replica, reads its own write from the primary.
        let rows = h.client.execute_query(ctx(), a.clone(), "SELECT v FROM n".into(), vec![]).await.unwrap().unwrap();
        assert_eq!(rows.rows, vec![vec![ProxyValue::Integer(42)]]);
        assert!(!h.on_replica(&a).await, "a fenced read went to a replica that has not replayed it");
        // B wrote nothing and still reads from the replica — unless the
        // paused replica has fallen past the lag limit, which the next test
        // covers; so look straight away.
    }
    .await;
    h.resume_replay().await;
    result
}

#[tokio::test]
async fn a_lagging_replica_leaves_rotation_and_comes_back() {
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let h = harness(vec![String::new()]).await;
    let quiet = h.tenant("quiet").await;
    let busy = h.tenant("busy").await;
    assert!(h.settles_on_replica(&quiet, true, Duration::from_secs(5)).await);

    h.pause_replay().await;
    // The primary moves on; the replica does not.
    for i in 0..20 {
        h.client.execute(ctx(), busy.clone(), "INSERT INTO n VALUES ($1)".into(), vec![(i as i64).into()]).await.unwrap().unwrap();
    }
    let left = h.settles_on_replica(&quiet, false, Duration::from_secs(5)).await;
    h.resume_replay().await;
    assert!(left, "a replica past the lag limit stayed in rotation");
    assert!(h.settles_on_replica(&quiet, true, Duration::from_secs(5)).await, "the replica never came back");
}

#[tokio::test]
async fn a_replica_that_is_down_is_skipped() {
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    // Nothing listens on 5999.
    let h = harness(vec!["postgres://proxydb:proxydb-dev@localhost:5999/none".into()]).await;
    let t = h.tenant("lonely").await;
    tokio::time::sleep(Duration::from_millis(MAX_LAG_MS + 1100)).await;
    for _ in 0..5 {
        assert!(!h.on_replica(&t).await);
    }
    let rows = h.client.execute_query(ctx(), t, "SELECT count(*) FROM n".into(), vec![]).await.unwrap().unwrap();
    assert_eq!(rows.rows, vec![vec![ProxyValue::Integer(0)]]);
}

#[tokio::test]
async fn a_write_through_execute_query_never_lands_on_the_replica() {
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let h = harness(vec![String::new()]).await;
    let t = h.tenant("sneaky").await;
    assert!(h.settles_on_replica(&t, true, Duration::from_secs(5)).await);
    // Not SELECT/WITH/VALUES: straight to the primary.
    let rows = h
        .client
        .execute_query(ctx(), t.clone(), "INSERT INTO n VALUES (7) RETURNING v".into(), vec![])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rows.rows, vec![vec![ProxyValue::Integer(7)]]);
    // A WITH that writes passes the keyword check; the replica refuses it
    // (25006) and the primary runs it.
    let rows = h
        .client
        .execute_query(ctx(), t.clone(), "WITH w AS (INSERT INTO n VALUES (8) RETURNING v) SELECT v FROM w".into(), vec![])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rows.rows, vec![vec![ProxyValue::Integer(8)]]);
    let rows = h.client.execute_query(ctx(), t, "SELECT count(*) FROM n".into(), vec![]).await.unwrap().unwrap();
    // Read back from wherever: both rows exist exactly once.
    assert_eq!(rows.rows, vec![vec![ProxyValue::Integer(2)]]);
}

// Every write, read straight back, many times: the fence must hold for each
// one, whether the read lands on the replica or the primary. Run against a
// primary with synchronous_commit=off, this caught the fence reading
// pg_current_wal_lsn() (written) instead of the insert position.
#[tokio::test]
async fn every_write_is_read_back_at_once_three_hundred_times() {
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let h = harness(vec![String::new()]).await;
    let t = h.tenant("loop").await;
    assert!(h.settles_on_replica(&t, true, Duration::from_secs(5)).await);
    for i in 1..=300i64 {
        h.client.execute(ctx(), t.clone(), "INSERT INTO n VALUES ($1)".into(), vec![i.into()]).await.unwrap().unwrap();
        let rows = h.client.execute_query(ctx(), t.clone(), "SELECT count(*) FROM n".into(), vec![]).await.unwrap().unwrap();
        assert_eq!(rows.rows, vec![vec![ProxyValue::Integer(i)]], "write {i} was not read back");
        // Every tenth write, let the replica catch up, so reads go there.
        if i % 10 == 0 {
            tokio::time::sleep(Duration::from_millis(60)).await;
        }
    }
}

#[tokio::test]
async fn a_slow_replica_read_is_answered_by_the_primary_and_the_replica_rests() {
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let h = harness(vec![String::new()]).await;
    let t = h.tenant("slow").await;
    assert!(h.settles_on_replica(&t, true, Duration::from_secs(5)).await);
    // Longer than the 2 s replica read timeout: abandoned there, run again
    // on the primary, and answered.
    let rows = h
        .client
        .execute_query(ctx(), t.clone(), "SELECT 1 FROM pg_sleep(2.5)".into(), vec![])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rows.rows, vec![vec![ProxyValue::Integer(1)]]);
    // The replica rests for a while: reads skip it.
    assert!(!h.on_replica(&t).await, "a replica that just timed out was used again at once");
    assert!(h.settles_on_replica(&t, true, Duration::from_secs(8)).await, "the replica never came back after resting");
}

// Phase 3's performance gate (§10): point-read p95 through a replica against
// the primary, same data, same RPC path. Ignored by default:
//   cargo test --release --features pg-tests --test replica bench -- --ignored --nocapture
#[tokio::test]
#[ignore]
async fn bench_point_read_on_the_replica_against_the_primary() {
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let h = harness(vec![String::new()]).await;
    let t = h.tenant("bench").await;
    for i in 0..200i64 {
        h.client.execute(ctx(), t.clone(), "INSERT INTO n VALUES ($1)".into(), vec![i.into()]).await.unwrap().unwrap();
    }
    assert!(h.settles_on_replica(&t, true, Duration::from_secs(5)).await);
    let p95 = |mut v: Vec<f64>| {
        v.sort_by(f64::total_cmp);
        v[v.len() * 95 / 100]
    };
    let mut replica = Vec::new();
    for i in 0..2000i64 {
        let s = Instant::now();
        h.client.execute_query(ctx(), t.clone(), "SELECT v FROM n WHERE v = $1".into(), vec![(i % 200).into()]).await.unwrap().unwrap();
        replica.push(s.elapsed().as_secs_f64() * 1000.0);
    }
    // The same reads, fenced onto the primary by a write before each.
    let mut primary = Vec::new();
    for i in 0..500i64 {
        h.client.execute(ctx(), t.clone(), "UPDATE n SET v = v WHERE v = $1".into(), vec![(i % 200).into()]).await.unwrap().unwrap();
        let s = Instant::now();
        h.client.execute_query(ctx(), t.clone(), "SELECT v FROM n WHERE v = $1".into(), vec![(i % 200).into()]).await.unwrap().unwrap();
        primary.push(s.elapsed().as_secs_f64() * 1000.0);
    }
    println!("p95 ms point read: replica {:.3}, primary {:.3}", p95(replica), p95(primary));
}
