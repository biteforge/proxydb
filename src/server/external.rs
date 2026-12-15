// A tenant on a customer's own Postgres server (lean-runtime L7, §7a, D7).
//
// Each external server is a cluster named `ext:<tenant_id>`, holding that
// one tenant. Its URL is sealed in `proxydb.external_clusters` with
// PROXYDB_SECRET_KEY, and its engine is built the first time it's needed,
// so a proxydb starts the same whether or not those servers answer. The
// engine has no replicas, a small pool (PROXYDB_PG_EXTERNAL_POOL_MAX), TLS
// verified against the customer's CA, and a circuit breaker: one
// customer's dead server fails only that tenant's requests, and fast.

use std::sync::Arc;
use std::time::Duration;

use super::ProxyServer;
use crate::engine::postgres::{external_pool, PgSettings, PostgresEngine, EXTERNAL_CONNECT_TIMEOUT};
use crate::registry::{external_cluster, is_external, Backend, CLUSTER_SQL, DEFAULT_CLUSTER, PGVECTOR_SQL, PGVECTOR_VERSION_SQL, SQLITE_COMPAT_SQL};
use crate::secret::{Sealer, SECRET_KEY_ENV};
use crate::{ExternalReport, ExternalRequest, ERR_DB_CONNECT, ERR_INVALID_TENANT, ERR_VALIDATION};

/// The oldest Postgres an external tenant may live on.
const MIN_SERVER_VERSION: i32 = 140000;

pub(crate) struct ExternalConfig {
    sealer: Option<Sealer>,
    settings: Option<PgSettings>,
    pool_max: usize,
    backoff: Duration,
}

impl Default for ExternalConfig {
    fn default() -> Self {
        ExternalConfig { sealer: None, settings: None, pool_max: 3, backoff: Duration::from_secs(30) }
    }
}

impl ExternalConfig {
    pub(crate) fn from_env(settings: &PgSettings) -> Result<Self, String> {
        let env_num = |name: &str, default: u64| std::env::var(name).ok().and_then(|v| v.parse().ok()).unwrap_or(default);
        Ok(ExternalConfig {
            sealer: Sealer::from_env().transpose()?,
            settings: Some(settings.clone()),
            pool_max: env_num("PROXYDB_PG_EXTERNAL_POOL_MAX", 3) as usize,
            backoff: Duration::from_secs(env_num("PROXYDB_PG_EXTERNAL_BACKOFF_SECS", 30)),
        })
    }
}

// `login@host:port/database`, never the password; and the part of it that
// names the database, which a new password must not change.
fn describe(url: &str) -> Result<(String, String), String> {
    let cfg: tokio_postgres::Config = url.parse().map_err(|e| format!("{ERR_VALIDATION}the URL: {e}"))?;
    let host = match cfg.get_hosts().first() {
        Some(tokio_postgres::config::Host::Tcp(h)) => h.clone(),
        _ => return Err(format!("{ERR_VALIDATION}the URL names no TCP host")),
    };
    let port = cfg.get_ports().first().copied().unwrap_or(5432);
    let db = cfg.get_dbname().unwrap_or("").to_string();
    let user = cfg.get_user().unwrap_or("").to_string();
    let place = format!("{host}:{port}/{db}");
    Ok((format!("{user}@{place}"), place))
}

impl ProxyServer {
    /// Changes the key that seals external servers' credentials (tests;
    /// the server reads PROXYDB_SECRET_KEY). Call it while building the
    /// server.
    pub fn with_secret_key(mut self, hex: &str) -> Result<Self, String> {
        let cfg = Arc::get_mut(&mut self.external).expect("with_secret_key is called before the server is shared");
        cfg.sealer = Some(Sealer::from_hex(hex)?);
        Ok(self)
    }

    /// How long requests to an unreachable external server fail fast before
    /// one tries again (PROXYDB_PG_EXTERNAL_BACKOFF_SECS, 30 s).
    pub fn with_external_backoff(mut self, backoff: Duration) -> Self {
        Arc::get_mut(&mut self.external).expect("with_external_backoff is called before the server is shared").backoff = backoff;
        self
    }

    /// The engine of one Postgres cluster: the default, a configured one
    /// (L6), or a customer's (L7), built from the registry on first use.
    pub(crate) async fn cluster_engine(&self, name: &str) -> Result<Arc<PostgresEngine>, String> {
        if name == DEFAULT_CLUSTER {
            return self.postgres.clone().ok_or_else(|| format!("{ERR_VALIDATION}the postgres engine is not enabled"));
        }
        if !is_external(name) {
            return self
                .pg_clusters
                .get(name)
                .cloned()
                .ok_or_else(|| format!("{ERR_VALIDATION}cluster {name} is not configured on this proxydb"));
        }
        if let Some(e) = self.externals.get(name) {
            return Ok(e.clone());
        }
        let tenant = &name[crate::registry::EXTERNAL_PREFIX.len()..];
        let (sealed, ca_pem) = self
            .external_row(tenant)
            .await?
            .map(|(_, sealed, ca, _)| (sealed, ca))
            .ok_or_else(|| format!("{ERR_VALIDATION}{name} is not registered on this proxydb"))?;
        let sealer = self.external.sealer.as_ref().ok_or_else(|| {
            format!("{ERR_DB_CONNECT}external database unreachable: {SECRET_KEY_ENV} is not set, so its credentials can't be opened")
        })?;
        let url = sealer
            .open(&sealed)
            .map_err(|e| format!("{ERR_DB_CONNECT}external database unreachable: its credentials: {e}"))?;
        let engine = Arc::new(self.build_external(&url, &ca_pem)?);
        let engine = self.externals.entry(name.to_string()).or_insert(engine).clone();
        self.registry_ref().set_external_pool(name, Some(engine.pool().clone()));
        Ok(engine)
    }

    fn build_external(&self, url: &str, ca_pem: &str) -> Result<PostgresEngine, String> {
        let settings = self.external.settings.as_ref().ok_or_else(|| format!("{ERR_VALIDATION}the postgres engine is not enabled"))?;
        let pool = external_pool(url, ca_pem, self.external.pool_max, settings)?;
        let engine = PostgresEngine::external(pool, settings, self.external.backoff)?;
        if let Some(default) = &self.postgres {
            engine.copy_limits_from(default);
        }
        Ok(engine)
    }

    // display, sealed URL, CA, pgvector
    async fn external_row(&self, tenant_id: &str) -> Result<Option<(String, Vec<u8>, String, bool)>, String> {
        let client = self.registry_ref().registry_pool()?.get().await.map_err(|e| format!("{ERR_DB_CONNECT}{e}"))?;
        let row = client
            .query_opt(
                "SELECT display, sealed_url, ca_pem, pgvector FROM proxydb.external_clusters WHERE tenant_id = $1",
                &[&tenant_id],
            )
            .await
            .map_err(|e| format!("{ERR_DB_CONNECT}{e}"))?;
        Ok(row.map(|r| (r.get(0), r.get(1), r.get(2), r.get(3))))
    }

    // Forgets a built engine, so the next request builds it again.
    fn drop_external_engine(&self, cluster: &str) {
        self.externals.remove(cluster);
        self.registry_ref().set_external_pool(cluster, None);
    }

    /// Checks a customer's server and, if it passes and `check_only` is
    /// off, saves it as the tenant's external cluster.
    pub(crate) async fn register_external(&self, tenant_id: &str, request: &ExternalRequest) -> Result<ExternalReport, String> {
        if self.postgres.is_none() {
            return Err(format!("{ERR_VALIDATION}an external database needs the Postgres registry"));
        }
        let sealer = self.external.sealer.as_ref().ok_or_else(|| {
            format!("{ERR_VALIDATION}{SECRET_KEY_ENV} is not set: proxydb has no way to keep an external server's credentials")
        })?;
        let t = self.registry_ref().resolve(tenant_id).await?;
        if !self.registry_ref().has_row(tenant_id).await? {
            return Err(format!("{ERR_INVALID_TENANT}{tenant_id} is not provisioned"));
        }
        let cluster = external_cluster(tenant_id);
        let (display, place) = describe(&request.url)?;
        let mut report = ExternalReport {
            tenant_id: tenant_id.to_string(),
            cluster: cluster.clone(),
            display,
            tenant_here: t.backend == Backend::Postgres && t.cluster == cluster,
            ..Default::default()
        };
        // While the tenant lives there, only the credentials and CA may
        // change: another database is a move.
        if report.tenant_here {
            if let Some((old, ..)) = self.external_row(tenant_id).await? {
                if describe_place(&old) != place {
                    report.problems.push(format!(
                        "{tenant_id} lives on {old}; this names another database. Move it off first"
                    ));
                    return Ok(report);
                }
            }
        }
        let settings = self.external.settings.clone().unwrap_or_else(|| unreachable!("checked above"));
        let pool = match external_pool(&request.url, &request.ca_pem, 1, &settings) {
            Ok(p) => p,
            Err(e) => {
                report.problems.push(strip_prefix(&e));
                return Ok(report);
            }
        };
        let client = match tokio::time::timeout(EXTERNAL_CONNECT_TIMEOUT * 2, pool.get()).await {
            Ok(Ok(c)) => c,
            Ok(Err(e)) => {
                report.problems.push(format!("can't connect: {}", pool_error(&e)));
                return Ok(report);
            }
            Err(_) => {
                report.problems.push("can't connect: no answer in time".into());
                return Ok(report);
            }
        };
        let look = async {
            let version: String = client.query_one("SHOW server_version_num", &[]).await?.get(0);
            let can_create: bool = client.query_one("SELECT has_database_privilege(current_database(), 'CREATE')", &[]).await?.get(0);
            let pgvector = client.query_opt(PGVECTOR_VERSION_SQL, &[]).await?.is_some()
                || client.query_opt("SELECT 1 FROM pg_available_extensions WHERE name = 'vector'", &[]).await?.is_some();
            Ok::<_, tokio_postgres::Error>((version.parse().unwrap_or(0), can_create, pgvector))
        }
        .await;
        let (version, can_create, pgvector) = look.map_err(|e| crate::engine::postgres::pg_err(ERR_DB_CONNECT, e))?;
        report.server_version = version;
        report.pgvector = pgvector;
        if version < MIN_SERVER_VERSION {
            report.problems.push(format!("Postgres {} is older than 14", version / 10000));
        }
        if !can_create {
            report.problems.push("the login may not create a schema in its database".into());
        }
        if !report.problems.is_empty() || request.check_only {
            return Ok(report);
        }
        // What every cluster has, minus anything that would change the
        // customer's own `public` schema.
        let prepare = CLUSTER_SQL.replace("REVOKE ALL ON SCHEMA public FROM PUBLIC;", "");
        for sql in [prepare.as_str(), SQLITE_COMPAT_SQL, PGVECTOR_SQL] {
            client
                .batch_execute(sql)
                .await
                .map_err(|e| crate::engine::postgres::pg_err(&format!("{ERR_DB_CONNECT}preparing the database: "), e))?;
        }
        report.pgvector = client.query_opt(PGVECTOR_VERSION_SQL, &[]).await.map_err(|e| crate::engine::postgres::pg_err(ERR_DB_CONNECT, e))?.is_some();
        drop(client);
        let reg = self.registry_ref().registry_pool()?.get().await.map_err(|e| format!("{ERR_DB_CONNECT}{e}"))?;
        reg.execute(
            "INSERT INTO proxydb.external_clusters (tenant_id, display, sealed_url, ca_pem, pgvector) VALUES ($1, $2, $3, $4, $5)
             ON CONFLICT (tenant_id) DO UPDATE SET display = excluded.display, sealed_url = excluded.sealed_url,
                ca_pem = excluded.ca_pem, pgvector = excluded.pgvector, registered_at = now()",
            &[&tenant_id, &report.display, &sealer.seal(&request.url), &request.ca_pem, &report.pgvector],
        )
        .await
        .map_err(|e| format!("{ERR_DB_CONNECT}saving the registration: {e}"))?;
        self.drop_external_engine(&cluster);
        report.registered = true;
        tracing::info!(tenant_id, server = %report.display, "external database registered");
        Ok(report)
    }

    /// The registration, and how its server is doing now.
    pub(crate) async fn external_report(&self, tenant_id: &str) -> Result<ExternalReport, String> {
        let (display, _, _, pgvector) =
            self.external_row(tenant_id).await?.ok_or_else(|| format!("{ERR_VALIDATION}{tenant_id} has no external database registered"))?;
        let t = self.registry_ref().resolve(tenant_id).await?;
        let cluster = external_cluster(tenant_id);
        let mut report = ExternalReport {
            tenant_id: tenant_id.to_string(),
            tenant_here: t.backend == Backend::Postgres && t.cluster == cluster,
            cluster: cluster.clone(),
            display,
            pgvector,
            registered: true,
            ..Default::default()
        };
        let engine = match self.cluster_engine(&cluster).await {
            Ok(e) => e,
            Err(e) => {
                report.last_error = Some(strip_prefix(&e));
                return Ok(report);
            }
        };
        if let Some(b) = engine.breaker() {
            report.breaker_open = b.is_open();
            report.last_error = b.last_error();
        }
        // A look at the server, unless the breaker is already failing fast.
        if !report.breaker_open {
            match tokio::time::timeout(EXTERNAL_CONNECT_TIMEOUT * 2, engine.pool().get()).await {
                Ok(Ok(c)) => {
                    if let Ok(r) = c.query_one("SHOW server_version_num", &[]).await {
                        report.server_version = r.get::<_, String>(0).parse().unwrap_or(0);
                    }
                }
                Ok(Err(e)) => report.last_error = Some(pool_error(&e)),
                Err(_) => report.last_error = Some("no answer in time".into()),
            }
        }
        Ok(report)
    }

    /// Forgets a registration. The tenant's schema on that server, if a
    /// move off left one, is the customer's to drop.
    pub(crate) async fn remove_external(&self, tenant_id: &str) -> Result<(), String> {
        let t = self.registry_ref().resolve(tenant_id).await?;
        let cluster = external_cluster(tenant_id);
        if t.backend == Backend::Postgres && t.cluster == cluster {
            return Err(format!("{ERR_VALIDATION}{tenant_id} lives on its external database; move it off first"));
        }
        let reg = self.registry_ref().registry_pool()?.get().await.map_err(|e| format!("{ERR_DB_CONNECT}{e}"))?;
        reg.execute("DELETE FROM proxydb.external_clusters WHERE tenant_id = $1", &[&tenant_id])
            .await
            .map_err(|e| format!("{ERR_DB_CONNECT}{e}"))?;
        self.drop_external_engine(&cluster);
        Ok(())
    }
}

fn describe_place(display: &str) -> String {
    display.split_once('@').map_or(display, |(_, p)| p).to_string()
}

fn strip_prefix(e: &str) -> String {
    for p in [ERR_VALIDATION, ERR_DB_CONNECT] {
        if let Some(rest) = e.strip_prefix(p) {
            return rest.to_string();
        }
    }
    e.to_string()
}

fn pool_error(e: &deadpool_postgres::PoolError) -> String {
    use std::error::Error as _;
    let mut text = e.to_string();
    let mut cause = e.source();
    while let Some(c) = cause {
        let more = c.to_string();
        if !text.contains(&more) {
            text = format!("{text}: {more}");
        }
        cause = c.source();
    }
    text
}
