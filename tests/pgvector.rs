// pgvector through proxydb (works-core docs/plan/native-agents.md §8.2, V7):
//   PROXYDB_TEST_PG_URL=…            a stock Postgres (no pgvector)
//   PROXYDB_TEST_PGVECTOR_URL=…      a pgvector/pgvector:pg17 one
//   cargo test --features pg-tests --test pgvector
// The vector test skips, saying so, without PROXYDB_TEST_PGVECTOR_URL.
#![cfg(feature = "pg-tests")]

use std::time::Duration;

use proxydb::{DatabaseProxyClient, PgSettings, ProxyServer, ProxyValue, ReadRouting, UnknownTenant};
use tarpc::{client, context, server};

fn settings(url: &str) -> PgSettings {
    PgSettings {
        primary_url: url.to_string(),
        write_pool_max: 4,
        tenant_concurrency: 4,
        statement_timeout_ms: 60_000,
        idle_in_transaction_timeout_ms: 65_000,
        translate: true,
        replica_urls: vec![],
        read_pool_max: 2,
        max_replica_lag_ms: 2000,
        read_routing: ReadRouting::Fenced,
        replica_read_timeout_ms: 2000,
    }
}

async fn fresh_db(base: &str) -> String {
    let db = format!("pxv_{}", uuid::Uuid::new_v4().simple());
    let (c, conn) = tokio_postgres::connect(base, tokio_postgres::NoTls).await.unwrap();
    tokio::spawn(conn);
    c.batch_execute(&format!("CREATE DATABASE {db} TEMPLATE template0 ENCODING 'UTF8'")).await.unwrap();
    format!("{}/{db}", base.rsplit_once('/').unwrap().0)
}

fn connect(server: ProxyServer) -> DatabaseProxyClient {
    let (ct, st) = tarpc::transport::channel::unbounded();
    tokio::spawn(proxydb::serve_connection(server::BaseChannel::with_defaults(st), server));
    DatabaseProxyClient::new(client::Config::default(), ct).spawn()
}

fn ctx() -> context::Context {
    let mut c = context::current();
    c.deadline = std::time::Instant::now() + Duration::from_secs(60);
    c
}

#[tokio::test]
async fn a_tenant_uses_the_vector_type_through_proxydb_fn() {
    let Ok(base) = std::env::var("PROXYDB_TEST_PGVECTOR_URL") else {
        eprintln!("skipped: PROXYDB_TEST_PGVECTOR_URL is not set");
        return;
    };
    let url = fresh_db(&base).await;
    let dir = tempfile::tempdir().unwrap();
    let server = ProxyServer::with_postgres(dir.path(), settings(&url), UnknownTenant::Postgres).await.unwrap();
    let c = connect(server);
    let t = format!("vx_{}", uuid::Uuid::new_v4().simple());
    c.provision_tenant(ctx(), t.clone()).await.unwrap().unwrap();
    let run = |sql: &str, params: Vec<ProxyValue>| {
        let (c, t, sql) = (c.clone(), t.clone(), sql.to_string());
        async move { c.execute_query(ctx(), t, sql, params).await.unwrap() }
    };
    // Untranslated Postgres SQL: the tenant reaches `vector` through its
    // search_path (its own schema, then proxydb_fn). A vector parameter is
    // sent as text and cast through text (`$1::text::vector`): bound straight
    // to `$1::vector`, the driver takes the parameter's type to be `vector`
    // and sends the text's bytes as its binary form ("more than 16000
    // dimensions").
    run("CREATE TABLE chunks (id bigint PRIMARY KEY, emb vector(3))", vec![]).await.unwrap();
    for (id, v) in [(1, "[1,0,0]"), (2, "[0,1,0]"), (3, "[0.9,0.1,0]")] {
        run("INSERT INTO chunks (id, emb) VALUES ($1, $2::text::vector)", vec![ProxyValue::Integer(id), ProxyValue::Text(v.into())]).await.unwrap();
    }
    run("CREATE INDEX chunks_hnsw ON chunks USING hnsw (emb vector_cosine_ops)", vec![]).await.unwrap();
    let r = run("SELECT id FROM chunks ORDER BY emb <=> $1::text::vector LIMIT 2", vec![ProxyValue::Text("[1,0,0]".into())]).await.unwrap();
    assert_eq!(r.rows, vec![vec![ProxyValue::Integer(1)], vec![ProxyValue::Integer(3)]]);
    // And a tenant cannot install extensions itself.
    assert!(run("CREATE EXTENSION IF NOT EXISTS hstore", vec![]).await.is_err());
}

#[tokio::test]
async fn the_postgres_engine_refuses_to_boot_without_pgvector_when_required() {
    let base = std::env::var("PROXYDB_TEST_PG_URL").expect("PROXYDB_TEST_PG_URL");
    let url = fresh_db(&base).await;
    let (c, conn) = tokio_postgres::connect(&url, tokio_postgres::NoTls).await.unwrap();
    tokio::spawn(conn);
    if c.query_opt("SELECT 1 FROM pg_available_extensions WHERE name = 'vector'", &[]).await.unwrap().is_some() {
        eprintln!("skipped: PROXYDB_TEST_PG_URL carries pgvector; this needs a stock Postgres");
        return;
    }
    let _ = proxydb::PGVECTOR_REQUIRED_ENV; // the variable `with_postgres` reads
    {
    }
    // Not required: boots, warning.
    let dir = tempfile::tempdir().unwrap();
    assert!(ProxyServer::with_postgres_requiring(dir.path(), settings(&url), UnknownTenant::Sqlite, false).await.is_ok());
    // Required: refuses, and says what to do.
    let dir = tempfile::tempdir().unwrap();
    let err = ProxyServer::with_postgres_requiring(dir.path(), settings(&url), UnknownTenant::Sqlite, true).await.err().expect("refused");
    assert!(err.contains("no pgvector") && err.contains("pgvector/pgvector:pg17"), "{err}");
}

#[tokio::test]
async fn the_sqlite_engine_boots_without_postgres_at_all() {
    let dir = tempfile::tempdir().unwrap();
    let c = connect(ProxyServer::new(dir.path()));
    let r = c.execute_query(ctx(), "t".into(), "SELECT 1".into(), vec![]).await.unwrap().unwrap();
    assert_eq!(r.rows, vec![vec![ProxyValue::Integer(1)]]);
}
