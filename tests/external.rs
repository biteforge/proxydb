// A tenant on a customer's own Postgres (lean-runtime L7, §7a, D7).
//   PROXYDB_TEST_PG_URL=… PROXYDB_TEST_PG_TLS_URL=postgres://proxydb:proxydb-dev@localhost:5437/proxydb \
//   cargo test --features pg-tests --test external
// The TLS server is a hand-made container (CLAUDE.md); its CA is
// certs/pg-tls/ca.crt unless PROXYDB_TEST_PG_TLS_CA names another. Each test
// plays the customer with a login that owns one database and nothing else.
// Without PROXYDB_TEST_PG_TLS_URL these tests say so and pass.
#![cfg(feature = "pg-tests")]

use std::time::{Duration, Instant};

use proxydb::{
    AccessPolicy, DatabaseProxyClient, ExternalRequest, PgSettings, ProxyServer, ProxyValue, ReadRouting, TargetSchema, UnknownTenant,
};
use tarpc::{client, context, server};

const ADMIN: &str = "spiffe://worksh.io/works-admin";
const SERVICE: &str = "spiffe://worksh.io/works-server";
const KEY: &str = "0f1e2d3c4b5a69788796a5b4c3d2e1f00f1e2d3c4b5a69788796a5b4c3d2e1f0";

fn tls_admin_url() -> Option<String> {
    let url = std::env::var("PROXYDB_TEST_PG_TLS_URL").ok();
    if url.is_none() {
        eprintln!("PROXYDB_TEST_PG_TLS_URL is not set: skipping the external database tests");
    }
    url
}

fn ca(name: &str) -> String {
    let path = std::env::var("PROXYDB_TEST_PG_TLS_CA")
        .ok()
        .filter(|_| name == "ca.crt")
        .unwrap_or_else(|| format!("{}/certs/pg-tls/{name}", env!("CARGO_MANIFEST_DIR")));
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{path}: {e}"))
}

fn with_db(url: &str, db: &str) -> String {
    format!("{}/{db}", url.rsplit_once('/').unwrap().0)
}

async fn pg(url: &str) -> tokio_postgres::Client {
    let (c, conn) = tokio_postgres::connect(url, tokio_postgres::NoTls).await.unwrap();
    tokio::spawn(conn);
    c
}

fn ctx() -> context::Context {
    let mut c = context::current();
    c.deadline = Instant::now() + Duration::from_secs(120);
    c
}

fn settings(url: String) -> PgSettings {
    PgSettings {
        primary_url: url,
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

fn connect(server: ProxyServer) -> DatabaseProxyClient {
    let (ct, st) = tarpc::transport::channel::unbounded();
    tokio::spawn(proxydb::serve_connection(server::BaseChannel::with_defaults(st), server));
    DatabaseProxyClient::new(client::Config::default(), ct).spawn()
}

// The customer: a login owning one database on the TLS server.
struct Customer {
    login: String,
    password: String,
    admin_url: String,
}

impl Customer {
    async fn new(admin_url: &str) -> Customer {
        let login = format!("ext_{}", &uuid::Uuid::new_v4().simple().to_string()[..12]);
        let password = format!("pw-{}", uuid::Uuid::new_v4().simple());
        let su = pg(admin_url).await;
        su.batch_execute(&format!("CREATE ROLE {login} LOGIN PASSWORD '{password}' NOSUPERUSER NOCREATEDB NOCREATEROLE"))
            .await
            .unwrap();
        su.batch_execute(&format!("CREATE DATABASE {login} OWNER {login}")).await.unwrap();
        Customer { login, password, admin_url: admin_url.to_string() }
    }
    fn url(&self) -> String {
        format!("postgres://{}:{}@localhost:5437/{}", self.login, self.password, self.login)
    }
    // Their database, as them.
    async fn own(&self) -> tokio_postgres::Client {
        pg(&format!("postgres://{}:{}@localhost:5437/{}", self.login, self.password, self.login)).await
    }
    async fn can_log_in(&self, yes: bool) {
        pg(&self.admin_url).await.batch_execute(&format!("ALTER ROLE {} {}", self.login, if yes { "LOGIN" } else { "NOLOGIN" })).await.unwrap();
    }
}

struct Harness {
    server: ProxyServer,
    service: DatabaseProxyClient,
    admin: DatabaseProxyClient,
    registry_db: String,
    _dir: tempfile::TempDir,
}

async fn build(registry_db: &str, dir: &std::path::Path, key: Option<&str>) -> ProxyServer {
    let base = std::env::var("PROXYDB_TEST_PG_URL").expect("PROXYDB_TEST_PG_URL");
    let policy = AccessPolicy { admin_clients: vec![ADMIN.into()], control_plane_tenant: "works-main-db".into(), ..Default::default() };
    let mut s = ProxyServer::with_postgres(dir, settings(with_db(&base, registry_db)), UnknownTenant::Sqlite)
        .await
        .unwrap()
        .with_external_backoff(Duration::from_millis(800))
        .with_access_policy(policy);
    if let Some(k) = key {
        s = s.with_secret_key(k).unwrap();
    }
    s
}

async fn harness() -> Harness {
    let base = std::env::var("PROXYDB_TEST_PG_URL").expect("PROXYDB_TEST_PG_URL");
    let db = format!("pxe_{}", uuid::Uuid::new_v4().simple());
    pg(&base).await.batch_execute(&format!("CREATE DATABASE {db} TEMPLATE template0 ENCODING 'UTF8' LC_COLLATE 'C' LC_CTYPE 'C'")).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let server = build(&db, dir.path(), Some(KEY)).await;
    Harness {
        service: connect(server.for_caller(Some(SERVICE.into()))),
        admin: connect(server.for_caller(Some(ADMIN.into()))),
        server,
        registry_db: db,
        _dir: dir,
    }
}

fn request(url: String, ca_pem: String, check_only: bool) -> ExternalRequest {
    ExternalRequest { url, ca_pem, check_only }
}

const TABLES: &str = "
CREATE TABLE schema_migrations (version bigint PRIMARY KEY);
CREATE TABLE items (id bigint GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, name text NOT NULL, qty numeric(15,5));
CREATE TABLE notes (body text);";

fn target() -> TargetSchema {
    TargetSchema { version: 3, tables: TABLES.into(), views: "".into(), triggers: "".into() }
}

impl Harness {
    async fn pg_tenant(&self) -> String {
        let t = format!("x{}", &uuid::Uuid::new_v4().simple().to_string()[..12]);
        self.service.provision_tenant(ctx(), t.clone()).await.unwrap().unwrap();
        self.script(&t, &format!("{TABLES} INSERT INTO schema_migrations VALUES (3);")).await;
        self.script(&t, "INSERT INTO items (name, qty) SELECT 'item ' || g, g / 4.0 FROM generate_series(1, 1200) g; INSERT INTO notes VALUES ('kopi');").await;
        t
    }
    async fn script(&self, t: &str, sql: &str) {
        self.service.execute_script(ctx(), t.into(), sql.into()).await.unwrap().expect(sql);
    }
    async fn count(&self, t: &str, table: &str) -> Result<i64, String> {
        let rs = self.service.execute_query(ctx(), t.into(), format!("SELECT count(*) FROM {table}"), vec![]).await.unwrap()?;
        Ok(rs.rows[0][0].as_i64().unwrap())
    }
    async fn move_to(&self, t: &str, target_name: &str) -> proxydb::EngineJob {
        let pre = self.admin.engine_preflight(ctx(), t.into(), target_name.into(), target()).await.unwrap().unwrap();
        assert!(pre.report.blockers.is_empty(), "{:?}", pre.report.blockers);
        let job = self.admin.engine_migrate(ctx(), t.into(), target_name.into(), target(), pre.preflight_hash).await.unwrap().unwrap();
        for _ in 0..600 {
            let j = self.admin.engine_job(ctx(), job.clone()).await.unwrap().unwrap();
            if j.state != "running" {
                return j;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        panic!("the move never finished");
    }
}

#[tokio::test]
async fn a_check_reports_the_server_and_saves_nothing() {
    let Some(su) = tls_admin_url() else { return };
    let h = harness().await;
    let c = Customer::new(&su).await;
    let t = h.pg_tenant().await;
    let r = h.admin.external_register(ctx(), t.clone(), request(c.url(), ca("ca.crt"), true)).await.unwrap().unwrap();
    assert!(r.problems.is_empty(), "{:?}", r.problems);
    assert!(r.server_version >= 140000, "{}", r.server_version);
    assert_eq!(r.cluster, format!("ext:{t}"));
    assert_eq!(r.display, format!("{0}@localhost:5437/{0}", c.login));
    assert!(!r.registered && !r.tenant_here);
    let err = h.admin.external_status(ctx(), t.clone()).await.unwrap().unwrap_err();
    assert!(err.contains("no external database registered"), "{err}");
    // And only an admin may ask.
    let err = h.service.external_register(ctx(), t, request(c.url(), ca("ca.crt"), true)).await.unwrap().unwrap_err();
    assert!(err.starts_with(proxydb::ERR_FORBIDDEN), "{err}");
}

#[tokio::test]
async fn an_unverified_plain_or_powerless_server_is_refused() {
    let Some(su) = tls_admin_url() else { return };
    let h = harness().await;
    let c = Customer::new(&su).await;
    let t = h.pg_tenant().await;
    let problems = |r: proxydb::ExternalReport| {
        assert!(!r.registered);
        r.problems.join("; ")
    };
    // A certificate from a CA the customer didn't give.
    let r = h.admin.external_register(ctx(), t.clone(), request(c.url(), ca("other-ca.crt"), false)).await.unwrap().unwrap();
    let p = problems(r);
    assert!(p.contains("can't connect") && p.to_lowercase().contains("certificate"), "{p}");
    // A server without TLS: never plain text.
    let base = std::env::var("PROXYDB_TEST_PG_URL").unwrap();
    let r = h.admin.external_register(ctx(), t.clone(), request(base, ca("ca.crt"), false)).await.unwrap().unwrap();
    let p = problems(r);
    assert!(p.contains("can't connect"), "{p}");
    // A login that may connect but not create a schema.
    let weak = format!("{}_ro", c.login);
    pg(&su).await.batch_execute(&format!("CREATE ROLE {weak} LOGIN PASSWORD 'pw'; GRANT CONNECT ON DATABASE {} TO {weak}", c.login)).await.unwrap();
    let r = h
        .admin
        .external_register(ctx(), t.clone(), request(format!("postgres://{weak}:pw@localhost:5437/{}", c.login), ca("ca.crt"), false))
        .await
        .unwrap()
        .unwrap();
    assert!(problems(r).contains("may not create a schema"));
    // A CA that is no certificate at all.
    let r = h.admin.external_register(ctx(), t.clone(), request(c.url(), "not a pem".into(), false)).await.unwrap().unwrap();
    assert!(problems(r).contains("no PEM certificate"));
    assert!(h.admin.external_status(ctx(), t).await.unwrap().is_err(), "nothing registered");
}

#[tokio::test]
async fn a_tenant_moves_onto_its_own_server_and_back() {
    let Some(su) = tls_admin_url() else { return };
    let h = harness().await;
    let c = Customer::new(&su).await;
    let t = h.pg_tenant().await;
    let ext = format!("postgres:ext:{t}");
    // Not before it's registered.
    let err = h.admin.engine_preflight(ctx(), t.clone(), ext.clone(), target()).await.unwrap().unwrap_err();
    assert!(err.contains("not registered"), "{err}");

    let r = h.admin.external_register(ctx(), t.clone(), request(c.url(), ca("ca.crt"), false)).await.unwrap().unwrap();
    assert!(r.registered, "{:?}", r.problems);
    // The registry holds no password.
    let row = pg(&with_db(&std::env::var("PROXYDB_TEST_PG_URL").unwrap(), &h.registry_db))
        .await
        .query_one("SELECT display, sealed_url FROM proxydb.external_clusters WHERE tenant_id = $1", &[&t])
        .await
        .unwrap();
    let (display, sealed): (String, Vec<u8>) = (row.get(0), row.get(1));
    assert!(!display.contains(&c.password));
    assert!(!String::from_utf8_lossy(&sealed).contains(&c.password));

    // Another tenant can't move onto this one's server.
    let other = h.pg_tenant().await;
    let err = h.admin.engine_preflight(ctx(), other, ext.clone(), target()).await.unwrap().unwrap_err();
    assert!(err.contains("holds another tenant"), "{err}");

    let job = h.move_to(&t, &ext).await;
    assert_eq!(job.state, "done", "{:?}", job.error);
    assert_eq!(h.count(&t, "items").await, Ok(1200));
    // It's in their database, in a schema their login owns.
    let schema: String = c
        .own()
        .await
        .query_one("SELECT nspname::text FROM pg_namespace n JOIN pg_roles r ON r.oid = n.nspowner WHERE r.rolname = current_user AND nspname LIKE 't\\_%'", &[])
        .await
        .unwrap()
        .get(0);
    let n: i64 = c.own().await.query_one(&format!("SELECT count(*) FROM \"{schema}\".items"), &[]).await.unwrap().get(0);
    assert_eq!(n, 1200);
    // Writes, a transaction and a batch, there.
    h.script(&t, "INSERT INTO items (name) VALUES ('on their server')").await;
    let tx = h.service.begin_transaction(ctx(), t.clone()).await.unwrap().unwrap();
    h.service.tx_execute(ctx(), tx.clone(), "INSERT INTO notes VALUES ('tx')".into(), vec![]).await.unwrap().unwrap();
    h.service.commit_transaction(ctx(), tx).await.unwrap().unwrap();
    h.service.execute_batch(ctx(), t.clone(), vec![("INSERT INTO notes VALUES (?)".into(), vec![ProxyValue::from("b")])]).await.unwrap().unwrap();
    assert_eq!(h.count(&t, "notes").await, Ok(3));
    let st = h.admin.external_status(ctx(), t.clone()).await.unwrap().unwrap();
    assert!(st.tenant_here && st.registered && !st.breaker_open && st.server_version >= 140000, "{st:?}");

    // After a restart it is found again from the registry; without the key
    // its credentials stay shut, and the error says why.
    let dir = tempfile::tempdir().unwrap();
    let again = connect(build(&h.registry_db, dir.path(), Some(KEY)).await.for_caller(Some(SERVICE.into())));
    let rs = again.execute_query(ctx(), t.clone(), "SELECT count(*) FROM items".into(), vec![]).await.unwrap().unwrap();
    assert_eq!(rs.rows[0][0], ProxyValue::Integer(1201));
    let keyless = connect(build(&h.registry_db, dir.path(), None).await.for_caller(Some(SERVICE.into())));
    let err = keyless.execute_query(ctx(), t.clone(), "SELECT 1".into(), vec![]).await.unwrap().unwrap_err();
    assert!(err.starts_with(proxydb::ERR_DB_CONNECT) && err.contains("PROXYDB_SECRET_KEY"), "{err}");

    // Removing it is refused while the tenant lives there; moving off is
    // how a customer leaves.
    let err = h.admin.external_remove(ctx(), t.clone()).await.unwrap().unwrap_err();
    assert!(err.contains("move it off first"), "{err}");
    assert_eq!(h.move_to(&t, "postgres:default").await.state, "done");
    assert_eq!(h.count(&t, "items").await, Ok(1201));
    h.admin.external_remove(ctx(), t.clone()).await.unwrap().unwrap();
    assert!(h.admin.external_status(ctx(), t).await.unwrap().is_err());
}

#[tokio::test]
async fn a_sqlite_tenant_moves_straight_to_its_server() {
    let Some(su) = tls_admin_url() else { return };
    let h = harness().await;
    let c = Customer::new(&su).await;
    // A SQLite tenant (its file exists before it is provisioned).
    let t = format!("s{}", &uuid::Uuid::new_v4().simple().to_string()[..12]);
    h.script(&t, "CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY); INSERT INTO schema_migrations VALUES (3);
                  CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT NOT NULL, qty REAL); CREATE TABLE notes (body TEXT);
                  INSERT INTO items (name, qty) VALUES ('a', 1.5), ('b', 2.25); INSERT INTO notes VALUES ('kopi');").await;
    h.service.provision_tenant(ctx(), t.clone()).await.unwrap().unwrap();
    assert_eq!(h.service.tenant_info(ctx(), t.clone()).await.unwrap().unwrap().backend, "sqlite");
    assert!(h.admin.external_register(ctx(), t.clone(), request(c.url(), ca("ca.crt"), false)).await.unwrap().unwrap().registered);
    let job = h.move_to(&t, &format!("postgres:ext:{t}")).await;
    assert_eq!(job.state, "done", "{:?}", job.error);
    assert_eq!(h.service.tenant_info(ctx(), t.clone()).await.unwrap().unwrap().backend, "postgres");
    assert_eq!(h.count(&t, "items").await, Ok(2));
    let st = h.admin.external_status(ctx(), t).await.unwrap().unwrap();
    assert!(st.tenant_here);
}

// One customer's server going away fails only that tenant, and fast once
// the breaker opens; it heals by itself when the server is back.
#[tokio::test]
async fn an_unreachable_server_fails_only_its_tenant_and_fast() {
    let Some(su) = tls_admin_url() else { return };
    let h = harness().await;
    let c = Customer::new(&su).await;
    let t = h.pg_tenant().await;
    let neighbour = h.pg_tenant().await;
    assert!(h.admin.external_register(ctx(), t.clone(), request(c.url(), ca("ca.crt"), false)).await.unwrap().unwrap().registered);
    assert_eq!(h.move_to(&t, &format!("postgres:ext:{t}")).await.state, "done");
    assert_eq!(h.count(&t, "items").await, Ok(1200));

    // Their server stops letting us in; pooled connections are gone.
    c.can_log_in(false).await;
    h.server.reap_idle_pg(Duration::ZERO);
    for _ in 0..3 {
        let err = h.count(&t, "items").await.unwrap_err();
        assert!(err.starts_with(proxydb::ERR_DB_CONNECT) && err.contains("external database unreachable"), "{err}");
    }
    // Open: refused at once, saying why.
    let started = Instant::now();
    let err = h.count(&t, "items").await.unwrap_err();
    assert!(started.elapsed() < Duration::from_millis(50), "{:?}", started.elapsed());
    assert!(err.contains("external database unreachable") && err.contains("not permitted to log in"), "{err}");
    let st = h.admin.external_status(ctx(), t.clone()).await.unwrap().unwrap();
    assert!(st.breaker_open && st.last_error.is_some(), "{st:?}");
    // The neighbour on our cluster doesn't notice.
    assert_eq!(h.count(&neighbour, "items").await, Ok(1200));

    // Back: after the back-off one request tries again, and succeeds.
    c.can_log_in(true).await;
    tokio::time::sleep(Duration::from_millis(900)).await;
    assert_eq!(h.count(&t, "items").await, Ok(1200));
}
