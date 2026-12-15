// ---------------------------------------------------------
// Tenant registry (docs/plan/postgres.md §2)
// ---------------------------------------------------------
// Which engine holds a tenant, and — for Postgres — the schema, the role and
// the advisory-lock key that belong to it. The registry's home is the
// `proxydb` schema on the Postgres primary. With only the SQLite engine
// enabled there is no registry table, and every tenant is a file.

use std::path::PathBuf;
use std::time::{Duration, Instant};

use dashmap::DashMap;
#[cfg(feature = "postgres")]
use deadpool_postgres::Pool;

use crate::{Maintenance, ERR_DB_CONNECT, ERR_INVALID_TENANT, ERR_VALIDATION};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Backend {
    Sqlite,
    Postgres,
}

impl Backend {
    pub fn as_str(self) -> &'static str {
        match self {
            Backend::Sqlite => "sqlite",
            Backend::Postgres => "postgres",
        }
    }

    fn parse(s: &str) -> Result<Self, String> {
        match s {
            "sqlite" => Ok(Backend::Sqlite),
            "postgres" => Ok(Backend::Postgres),
            other => Err(format!("unknown backend {other:?} in the registry")),
        }
    }
}

/// What happens to a tenant that has neither a registry row nor a SQLite file
/// (`PROXYDB_UNKNOWN_TENANT`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnknownTenant {
    /// Today's behaviour: the SQLite file is created on first use.
    Sqlite,
    /// Provisioned on Postgres on first contact (`PROXYDB_PG_AUTO_PROVISION`).
    Postgres,
    /// Refused with `ERR_INVALID_TENANT`: only `provision_tenant` creates one.
    Refuse,
}

impl UnknownTenant {
    pub fn parse(s: &str) -> Result<Self, String> {
        match s {
            "sqlite" => Ok(UnknownTenant::Sqlite),
            "postgres" => Ok(UnknownTenant::Postgres),
            "refuse" => Ok(UnknownTenant::Refuse),
            other => Err(format!("PROXYDB_UNKNOWN_TENANT must be sqlite, postgres or refuse, not {other:?}")),
        }
    }
}

/// A tenant as an engine needs to see it.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct TenantRef {
    pub id: String,
    pub backend: Backend,
    /// Postgres only: the tenant's schema, which is also the name of its role.
    pub schema: String,
    /// Postgres only: the second key of the tenant's advisory lock (§7).
    pub lock_key: i32,
    /// `active`, `migrating` or `suspended`.
    pub state: String,
    pub maintenance: Option<Maintenance>,
    /// Postgres only: the cluster holding the schema (lean-runtime L6).
    /// [`DEFAULT_CLUSTER`] is the primary the registry lives on.
    pub cluster: String,
}

/// The cluster the registry lives on, and where every tenant was before L6
/// (the column's default).
pub const DEFAULT_CLUSTER: &str = "default";

/// An external cluster (L7) is named `ext:<tenant_id>`: a customer's own
/// server, holding that one tenant.
pub(crate) fn is_external(cluster: &str) -> bool {
    cluster.starts_with(EXTERNAL_PREFIX)
}

pub(crate) const EXTERNAL_PREFIX: &str = "ext:";

pub(crate) fn external_cluster(tenant_id: &str) -> String {
    format!("{EXTERNAL_PREFIX}{tenant_id}")
}

/// Where a new Postgres tenant goes (`PROXYDB_PG_PLACE`, D11).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Placement {
    /// The configured cluster holding the fewest Postgres tenants; a tie
    /// goes to `default`, then to the first by name.
    Fewest,
    /// Always this cluster.
    Pinned(String),
}

impl Placement {
    pub fn parse(s: &str) -> Placement {
        match s.trim() {
            "" | "fewest" => Placement::Fewest,
            name => Placement::Pinned(name.to_string()),
        }
    }
}

/// The tenant's schema and role name: `t_<tenant_id>`, unless that would pass
/// Postgres's 63-byte identifier limit, in which case it is shortened with a
/// hash so it stays unique.
pub(crate) fn schema_name(tenant_id: &str) -> String {
    let name = format!("t_{tenant_id}");
    if name.len() <= 63 {
        return name;
    }
    // FNV-1a: stable across builds, which `DefaultHasher` does not promise.
    let hash = tenant_id.bytes().fold(0xcbf29ce484222325u64, |h, b| (h ^ b as u64).wrapping_mul(0x100000001b3));
    format!("t_{}_{hash:016x}", &tenant_id[..44])
}

// Created once per cluster at boot. The registry is readable only by
// proxydb's own login role; the function schema is usable by every tenant
// role, because `proxydb_now_text()` is every timestamp column's default.
pub(crate) const BOOTSTRAP_SQL: &str = "
CREATE SCHEMA IF NOT EXISTS proxydb;
REVOKE ALL ON SCHEMA proxydb FROM PUBLIC;
CREATE TABLE IF NOT EXISTS proxydb.tenants (
  tenant_id   text PRIMARY KEY,
  lock_key    integer GENERATED ALWAYS AS IDENTITY UNIQUE,
  schema_name text NOT NULL UNIQUE,
  backend     text NOT NULL CHECK (backend IN ('sqlite', 'postgres')),
  cluster     text NOT NULL DEFAULT 'default',
  state       text NOT NULL DEFAULT 'active' CHECK (state IN ('active', 'migrating', 'suspended')),
  created_at  timestamptz NOT NULL DEFAULT now()
);
-- Maintenance set by an operator (§8b): at most one window per tenant.
CREATE TABLE IF NOT EXISTS proxydb.tenant_maintenance (
  tenant_id   text PRIMARY KEY REFERENCES proxydb.tenants ON DELETE CASCADE,
  mode        text NOT NULL CHECK (mode IN ('read_only', 'offline')),
  starts_at   timestamptz NOT NULL,
  ends_at     timestamptz,
  reason      text NOT NULL,
  set_by      text NOT NULL,
  set_at      timestamptz NOT NULL DEFAULT now()
);
-- Customers' own servers (lean-runtime L7): one per tenant, the URL sealed
-- with PROXYDB_SECRET_KEY, `display` without the password.
CREATE TABLE IF NOT EXISTS proxydb.external_clusters (
  tenant_id     text PRIMARY KEY,
  display       text NOT NULL,
  sealed_url    bytea NOT NULL,
  ca_pem        text NOT NULL,
  pgvector      boolean NOT NULL,
  registered_at timestamptz NOT NULL DEFAULT now()
);
-- Moves between engines (§8a): one row per job, kept.
CREATE TABLE IF NOT EXISTS proxydb.engine_migrations (
  job_id      text PRIMARY KEY,
  tenant_id   text NOT NULL,
  target      text NOT NULL,
  state       text NOT NULL CHECK (state IN ('running', 'done', 'failed', 'interrupted')),
  report      jsonb,
  error       text,
  started_at  timestamptz NOT NULL DEFAULT now(),
  finished_at timestamptz
);
";

/// What every cluster's database needs, the registry's included: the
/// function schema every tenant's `search_path` reaches, and no public
/// schema to write in. [`SQLITE_COMPAT_SQL`] and [`PGVECTOR_SQL`] follow.
pub(crate) const CLUSTER_SQL: &str = "
CREATE SCHEMA IF NOT EXISTS proxydb_fn;
GRANT USAGE ON SCHEMA proxydb_fn TO PUBLIC;
CREATE OR REPLACE FUNCTION proxydb_fn.proxydb_now_text() RETURNS text
  LANGUAGE sql STABLE AS $$ SELECT to_char(now() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS') $$;
REVOKE ALL ON SCHEMA public FROM PUBLIC;
";

/// pgvector in `proxydb_fn`, where every tenant's `search_path` already
/// reaches (works-core docs/plan/native-agents.md §8.2, V7): tenants use the
/// `vector` type and build HNSW indexes in their own schema, and none of them
/// can create an extension. Conditional, so a Postgres without pgvector still
/// boots; a login role that may not create it leaves it to an operator, who
/// creates it once per database. Whether boot then *requires* it is
/// [`PGVECTOR_REQUIRED_ENV`].
pub(crate) const PGVECTOR_SQL: &str = "
DO $$ BEGIN
  IF EXISTS (SELECT 1 FROM pg_available_extensions WHERE name = 'vector') THEN
    BEGIN
      CREATE EXTENSION IF NOT EXISTS vector WITH SCHEMA proxydb_fn;
    EXCEPTION WHEN insufficient_privilege THEN
      RAISE NOTICE 'pgvector is available but this role may not create it; an operator must';
    END;
  END IF;
END $$;
";

/// Set to `1`/`true` and the Postgres engine refuses to boot without pgvector
/// installed. Off by default until every environment's Postgres image carries
/// it; switched on before works-core's migration 0161 (knowledge, search
/// columns) ships, which cannot run without it.
pub const PGVECTOR_REQUIRED_ENV: &str = "PROXYDB_REQUIRE_PGVECTOR";

/// The installed pgvector version, if any.
pub(crate) const PGVECTOR_VERSION_SQL: &str = "SELECT extversion FROM pg_extension WHERE extname = 'vector'";

/// SQLite's scalar functions on Postgres, in `proxydb_fn` (§5). Created with
/// the registry at boot, after BOOTSTRAP_SQL.
pub(crate) const SQLITE_COMPAT_SQL: &str = include_str!("sql/sqlite_compat.sql");

const CACHE_TTL: Duration = Duration::from_secs(30);

pub(crate) struct Registry {
    #[cfg(feature = "postgres")]
    pg: Option<Pool>,
    // The other clusters' primaries, by name (L6), for creating and
    // dropping schemas there. The registry itself stays on `pg`.
    #[cfg(feature = "postgres")]
    clusters: std::collections::BTreeMap<String, Pool>,
    #[cfg(feature = "postgres")]
    place: Placement,
    // External clusters' pools (L7), added as their engines are built.
    #[cfg(feature = "postgres")]
    externals: DashMap<String, Pool>,
    sqlite_dir: PathBuf,
    unknown: UnknownTenant,
    cache: DashMap<String, (TenantRef, Instant)>,
}

impl Registry {
    pub(crate) fn sqlite_only(sqlite_dir: PathBuf) -> Self {
        Registry {
            #[cfg(feature = "postgres")]
            pg: None,
            #[cfg(feature = "postgres")]
            clusters: Default::default(),
            #[cfg(feature = "postgres")]
            place: Placement::Fewest,
            #[cfg(feature = "postgres")]
            externals: DashMap::new(),
            sqlite_dir,
            unknown: UnknownTenant::Sqlite,
            cache: DashMap::new(),
        }
    }

    #[cfg(feature = "postgres")]
    pub(crate) fn with_postgres(pg: Pool, sqlite_dir: PathBuf, unknown: UnknownTenant) -> Self {
        Registry {
            pg: Some(pg),
            clusters: Default::default(),
            place: Placement::Fewest,
            externals: DashMap::new(),
            sqlite_dir,
            unknown,
            cache: DashMap::new(),
        }
    }

    /// Adds the other clusters and the placement rule (L6). A pinned
    /// cluster must be one of them, or `default`.
    #[cfg(feature = "postgres")]
    pub(crate) fn set_clusters(&mut self, clusters: Vec<(String, Pool)>, place: Placement) -> Result<(), String> {
        if let Some((bad, _)) = clusters.iter().find(|(n, _)| is_external(n)) {
            return Err(format!("{ERR_VALIDATION}cluster name {bad}: {EXTERNAL_PREFIX} is for customers' servers"));
        }
        self.clusters = clusters.into_iter().collect();
        if let Placement::Pinned(name) = &place {
            if name != DEFAULT_CLUSTER && !self.clusters.contains_key(name) {
                return Err(format!("{ERR_VALIDATION}PROXYDB_PG_PLACE names {name}, which is not a configured cluster"));
            }
        }
        self.place = place;
        Ok(())
    }

    /// A cluster's primary pool.
    #[cfg(feature = "postgres")]
    pub(crate) fn cluster_pool(&self, name: &str) -> Result<Pool, String> {
        if name == DEFAULT_CLUSTER {
            return self.pg.clone().ok_or_else(|| format!("{ERR_VALIDATION}no Postgres registry"));
        }
        if is_external(name) {
            return self
                .externals
                .get(name)
                .map(|p| p.clone())
                .ok_or_else(|| format!("{ERR_VALIDATION}{name} is not registered on this proxydb"));
        }
        self.clusters.get(name).cloned().ok_or_else(|| format!("{ERR_VALIDATION}cluster {name} is not configured on this proxydb"))
    }

    #[cfg(feature = "postgres")]
    pub(crate) fn set_external_pool(&self, name: &str, pool: Option<Pool>) {
        match pool {
            Some(p) => {
                self.externals.insert(name.to_string(), p);
            }
            None => {
                self.externals.remove(name);
            }
        }
    }

    /// Whether the tenant has a registry row (it was provisioned).
    #[cfg(feature = "postgres")]
    pub(crate) async fn has_row(&self, tenant_id: &str) -> Result<bool, String> {
        match &self.pg {
            Some(pg) => Ok(lookup(pg, tenant_id).await?.is_some()),
            None => Ok(false),
        }
    }

    /// The registry's pool, for the external registrations.
    #[cfg(feature = "postgres")]
    pub(crate) fn registry_pool(&self) -> Result<Pool, String> {
        self.pg.clone().ok_or_else(|| format!("{ERR_VALIDATION}this needs the Postgres registry"))
    }

    /// Where a new Postgres tenant goes under the placement rule (D11).
    #[cfg(feature = "postgres")]
    pub(crate) async fn place_new(&self) -> Result<String, String> {
        if let Placement::Pinned(name) = &self.place {
            return Ok(name.clone());
        }
        if self.clusters.is_empty() {
            return Ok(DEFAULT_CLUSTER.into());
        }
        let pg = self.pg.as_ref().ok_or_else(|| format!("{ERR_VALIDATION}no Postgres registry"))?;
        let client = pg.get().await.map_err(|e| format!("{ERR_DB_CONNECT}{e}"))?;
        let rows = client
            .query("SELECT cluster, count(*) FROM proxydb.tenants WHERE backend = 'postgres' GROUP BY cluster", &[])
            .await
            .map_err(|e| format!("{ERR_DB_CONNECT}counting tenants per cluster: {e}"))?;
        let count = |name: &str| rows.iter().find(|r| r.get::<_, &str>(0) == name).map_or(0, |r| r.get::<_, i64>(1));
        let mut best = (count(DEFAULT_CLUSTER), DEFAULT_CLUSTER);
        for name in self.clusters.keys() {
            let n = count(name);
            if n < best.0 {
                best = (n, name);
            }
        }
        Ok(best.1.to_string())
    }

    pub(crate) fn sqlite_ref(tenant_id: &str) -> TenantRef {
        TenantRef {
            id: tenant_id.to_string(),
            backend: Backend::Sqlite,
            schema: String::new(),
            lock_key: 0,
            state: "active".into(),
            maintenance: None,
            cluster: DEFAULT_CLUSTER.into(),
        }
    }

    /// Gives every SQLite file without a row a `backend='sqlite'` row
    /// (§8 Phase 4), so maintenance and moves can name it. Idempotent; run at
    /// boot. Returns how many it recorded.
    #[cfg(feature = "postgres")]
    pub(crate) async fn backfill_sqlite_files(&self) -> Result<usize, String> {
        let Some(pg) = &self.pg else { return Ok(0) };
        let mut recorded = 0;
        let entries = match std::fs::read_dir(&self.sqlite_dir) {
            Ok(e) => e,
            Err(_) => return Ok(0),
        };
        let client = pg.get().await.map_err(|e| format!("{ERR_DB_CONNECT}{e}"))?;
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().to_string();
            let Some(tenant) = name.strip_suffix(".db") else { continue };
            if crate::validate_tenant_id(tenant).is_err() {
                continue;
            }
            recorded += client
                .execute(
                    "INSERT INTO proxydb.tenants (tenant_id, schema_name, backend) VALUES ($1, $2, 'sqlite')
                     ON CONFLICT (tenant_id) DO NOTHING",
                    &[&tenant, &schema_name(tenant)],
                )
                .await
                .map_err(|e| format!("{ERR_DB_CONNECT}backfilling {tenant}: {e}"))? as usize;
        }
        Ok(recorded)
    }

    /// The Postgres home for a tenant that has a registry row: its role and
    /// schema, created if missing, and the coordinates to reach them. The
    /// row's backend is untouched (the move switches it when it is done).
    #[cfg(feature = "postgres")]
    pub(crate) async fn create_pg_home(&self, tenant_id: &str, cluster: &str) -> Result<TenantRef, String> {
        let pg = self.pg.as_ref().ok_or_else(|| format!("{ERR_VALIDATION}moving a tenant needs the Postgres registry"))?;
        let existing = lookup(pg, tenant_id).await?.ok_or_else(|| format!("{ERR_INVALID_TENANT}{tenant_id} has no registry row"))?;
        let schema = existing.schema.clone();
        let client = self.cluster_pool(cluster)?.get().await.map_err(|e| format!("{ERR_DB_CONNECT}{e}"))?;
        // On a customer's server the login owns the schema: there is no
        // other tenant there, and it may not create roles.
        let ddl = if is_external(cluster) {
            format!("CREATE SCHEMA IF NOT EXISTS \"{schema}\"")
        } else {
            format!(
                "DO $$ BEGIN
                   IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{schema}') THEN
                     CREATE ROLE \"{schema}\" NOLOGIN;
                   END IF;
                 END $$;
                 GRANT \"{schema}\" TO CURRENT_USER WITH INHERIT FALSE, SET TRUE;
                 CREATE SCHEMA IF NOT EXISTS \"{schema}\" AUTHORIZATION \"{schema}\";"
            )
        };
        client
            .batch_execute(&ddl)
            .await
            .map_err(|e| format!("{ERR_DB_CONNECT}creating {tenant_id}'s schema: {e}"))?;
        self.forget(tenant_id);
        Ok(TenantRef { backend: Backend::Postgres, cluster: cluster.to_string(), ..existing })
    }

    /// Drops a tenant's Postgres schema: a failed or cancelled move, or the
    /// other half of a move back.
    #[cfg(feature = "postgres")]
    pub(crate) async fn drop_pg_home(&self, tenant_id: &str, cluster: &str) -> Result<(), String> {
        let schema = schema_name(tenant_id);
        let client = self.cluster_pool(cluster)?.get().await.map_err(|e| format!("{ERR_DB_CONNECT}{e}"))?;
        if is_external(cluster) {
            client
                .batch_execute(&format!("DROP SCHEMA IF EXISTS \"{schema}\" CASCADE"))
                .await
                .map_err(|e| crate::engine::postgres::pg_err(&format!("{ERR_DB_CONNECT}dropping {tenant_id}'s schema: "), e))?;
            self.forget(tenant_id);
            return Ok(());
        }
        // Nothing to drop if the move never got as far as making the role.
        let has_role = client
            .query_opt("SELECT 1 FROM pg_roles WHERE rolname = $1", &[&schema])
            .await
            .map_err(|e| crate::engine::postgres::pg_err(ERR_DB_CONNECT, e))?
            .is_some();
        if !has_role {
            return Ok(());
        }
        let result = client
            .batch_execute(&format!("BEGIN; SET LOCAL ROLE \"{schema}\"; DROP SCHEMA IF EXISTS \"{schema}\" CASCADE; COMMIT"))
            .await;
        if let Err(e) = result {
            // A failed statement skips the rest of the batch, COMMIT included:
            // end the transaction before the connection goes back to the pool.
            let _ = client.batch_execute("ROLLBACK").await;
            return Err(crate::engine::postgres::pg_err(&format!("{ERR_DB_CONNECT}dropping {tenant_id}'s schema: "), e));
        }
        self.forget(tenant_id);
        Ok(())
    }

    #[cfg(feature = "postgres")]
    pub(crate) async fn set_backend_state(&self, tenant_id: &str, backend: Backend, state: &str) -> Result<(), String> {
        let pg = self.pg.as_ref().ok_or_else(|| format!("{ERR_VALIDATION}no Postgres registry"))?;
        let client = pg.get().await.map_err(|e| format!("{ERR_DB_CONNECT}{e}"))?;
        client
            .execute(
                "UPDATE proxydb.tenants SET backend = $2, state = $3 WHERE tenant_id = $1",
                &[&tenant_id, &backend.as_str(), &state],
            )
            .await
            .map_err(|e| crate::engine::postgres::pg_err(&format!("{ERR_DB_CONNECT}updating {tenant_id}: "), e))?;
        self.forget(tenant_id);
        Ok(())
    }

    /// Records which cluster holds a Postgres tenant: the flip at the end
    /// of a move between clusters, or the target of a move from SQLite.
    #[cfg(feature = "postgres")]
    pub(crate) async fn set_cluster(&self, tenant_id: &str, cluster: &str) -> Result<(), String> {
        let pg = self.pg.as_ref().ok_or_else(|| format!("{ERR_VALIDATION}no Postgres registry"))?;
        let client = pg.get().await.map_err(|e| format!("{ERR_DB_CONNECT}{e}"))?;
        client
            .execute("UPDATE proxydb.tenants SET cluster = $2 WHERE tenant_id = $1", &[&tenant_id, &cluster])
            .await
            .map_err(|e| crate::engine::postgres::pg_err(&format!("{ERR_DB_CONNECT}updating {tenant_id}: "), e))?;
        self.forget(tenant_id);
        Ok(())
    }

    /// Opens (or replaces) a tenant's maintenance window. The tenant must
    /// have a registry row.
    #[cfg(feature = "postgres")]
    pub(crate) async fn set_maintenance(
        &self,
        tenant_id: &str,
        req: &crate::MaintenanceRequest,
    ) -> Result<(), String> {
        let pg = self.pg.as_ref().ok_or_else(|| format!("{ERR_VALIDATION}maintenance needs the Postgres registry"))?;
        if !matches!(req.mode.as_str(), "read_only" | "offline") {
            return Err(format!("{ERR_VALIDATION}mode must be read_only or offline"));
        }
        if req.reason.trim().is_empty() {
            return Err(format!("{ERR_VALIDATION}a reason is required"));
        }
        let now = crate::util::now_millis() as i64;
        let starts = req.starts_at_ms.unwrap_or(now);
        if starts < now - 60_000 {
            return Err(format!("{ERR_VALIDATION}starts_at is in the past; leave it empty for now"));
        }
        if req.ends_at_ms.is_some_and(|e| e <= starts) {
            return Err(format!("{ERR_VALIDATION}ends_at must be after starts_at"));
        }
        let client = pg.get().await.map_err(|e| format!("{ERR_DB_CONNECT}{e}"))?;
        let n = client
            .execute(
                "INSERT INTO proxydb.tenant_maintenance (tenant_id, mode, starts_at, ends_at, reason, set_by)
                 SELECT $1, $2, to_timestamp($3::float8 / 1000), to_timestamp($4::float8 / 1000), $5, $6
                 WHERE EXISTS (SELECT 1 FROM proxydb.tenants WHERE tenant_id = $1)
                 ON CONFLICT (tenant_id) DO UPDATE SET mode = excluded.mode, starts_at = excluded.starts_at,
                    ends_at = excluded.ends_at, reason = excluded.reason, set_by = excluded.set_by, set_at = now()",
                &[&tenant_id, &req.mode, &(starts as f64), &req.ends_at_ms.map(|e| e as f64), &req.reason, &req.actor],
            )
            .await
            .map_err(|e| format!("{ERR_DB_CONNECT}setting maintenance: {e}"))?;
        if n == 0 {
            return Err(format!("{ERR_INVALID_TENANT}{tenant_id} has no registry row"));
        }
        self.forget(tenant_id);
        Ok(())
    }

    #[cfg(feature = "postgres")]
    pub(crate) async fn clear_maintenance(&self, tenant_id: &str) -> Result<(), String> {
        let pg = self.pg.as_ref().ok_or_else(|| format!("{ERR_VALIDATION}maintenance needs the Postgres registry"))?;
        let client = pg.get().await.map_err(|e| format!("{ERR_DB_CONNECT}{e}"))?;
        client
            .execute("DELETE FROM proxydb.tenant_maintenance WHERE tenant_id = $1", &[&tenant_id])
            .await
            .map_err(|e| format!("{ERR_DB_CONNECT}clearing maintenance: {e}"))?;
        self.forget(tenant_id);
        Ok(())
    }

    fn has_sqlite_file(&self, tenant_id: &str) -> bool {
        self.sqlite_dir.join(format!("{tenant_id}.db")).exists()
    }

    pub(crate) fn forget(&self, tenant_id: &str) {
        self.cache.remove(tenant_id);
    }

    /// The engine and coordinates for a tenant. A registry row wins; without
    /// one, an existing SQLite file means SQLite (until the Phase 4 backfill
    /// gives every file a row); without either, `PROXYDB_UNKNOWN_TENANT`
    /// decides.
    #[cfg(feature = "postgres")]
    pub(crate) async fn resolve(&self, tenant_id: &str) -> Result<TenantRef, String> {
        let Some(pg) = &self.pg else {
            return Ok(Self::sqlite_ref(tenant_id));
        };
        if let Some(hit) = self.cache.get(tenant_id) {
            if hit.1.elapsed() < CACHE_TTL {
                return Ok(hit.0.clone());
            }
        }
        let found = lookup(pg, tenant_id).await?;
        let from_row = found.is_some();
        let tenant = match found {
            Some(t) => t,
            None if self.has_sqlite_file(tenant_id) => Self::sqlite_ref(tenant_id),
            None => match self.unknown {
                UnknownTenant::Sqlite => Self::sqlite_ref(tenant_id),
                UnknownTenant::Postgres => self.provision(tenant_id, Backend::Postgres).await?,
                UnknownTenant::Refuse => {
                    return Err(format!("{ERR_INVALID_TENANT}{tenant_id} is not provisioned"));
                }
            },
        };
        // File-backed answers are cached too (lean-runtime L2): without that,
        // every request for a SQLite tenant with no row cost a registry query
        // and a stat. Such an answer turns into a row only through this
        // process (provision, a move, a maintenance window), and each of those
        // writers calls `forget` first. CACHE_TTL bounds anything else.
        let _ = from_row;
        self.cache.insert(tenant_id.to_string(), (tenant.clone(), Instant::now()));
        Ok(tenant)
    }

    /// Records a tenant, creating its role and schema on Postgres. Idempotent:
    /// a tenant that already has a row keeps it.
    #[cfg(feature = "postgres")]
    pub(crate) async fn provision(&self, tenant_id: &str, backend: Backend) -> Result<TenantRef, String> {
        let Some(pg) = &self.pg else {
            return Ok(Self::sqlite_ref(tenant_id));
        };
        if let Some(existing) = lookup(pg, tenant_id).await? {
            return Ok(existing);
        }
        let schema = schema_name(tenant_id);
        let cluster = if backend == Backend::Postgres { self.place_new().await? } else { DEFAULT_CLUSTER.to_string() };
        let client = pg.get().await.map_err(|e| format!("{ERR_DB_CONNECT}{e}"))?;
        if backend == Backend::Postgres {
            // The role owns the schema; proxydb's login role may SET ROLE to
            // it but does not inherit its privileges, so a statement run as
            // one tenant cannot reach another tenant's tables by naming them.
            let ddl = format!(
                "DO $$ BEGIN
                   IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{schema}') THEN
                     CREATE ROLE \"{schema}\" NOLOGIN;
                   END IF;
                 END $$;
                 GRANT \"{schema}\" TO CURRENT_USER WITH INHERIT FALSE, SET TRUE;
                 CREATE SCHEMA IF NOT EXISTS \"{schema}\" AUTHORIZATION \"{schema}\";"
            );
            let home = self.cluster_pool(&cluster)?.get().await.map_err(|e| format!("{ERR_DB_CONNECT}{e}"))?;
            home.batch_execute(&ddl).await.map_err(|e| format!("{ERR_DB_CONNECT}provisioning {tenant_id}: {e}"))?;
        }
        client
            .execute(
                "INSERT INTO proxydb.tenants (tenant_id, schema_name, backend, cluster) VALUES ($1, $2, $3, $4)
                 ON CONFLICT (tenant_id) DO NOTHING",
                &[&tenant_id, &schema, &backend.as_str(), &cluster],
            )
            .await
            .map_err(|e| format!("{ERR_DB_CONNECT}recording {tenant_id}: {e}"))?;
        self.forget(tenant_id);
        lookup(pg, tenant_id).await?.ok_or_else(|| format!("{ERR_DB_CONNECT}{tenant_id} vanished after provisioning"))
    }
}

// The lite build (no `postgres` feature): every tenant is a SQLite file, and
// whatever needs the Postgres registry is refused as it is when Postgres is
// not enabled.
#[cfg(not(feature = "postgres"))]
impl Registry {
    pub(crate) async fn backfill_sqlite_files(&self) -> Result<usize, String> {
        Ok(0)
    }
    pub(crate) async fn set_maintenance(&self, _tenant_id: &str, _request: &crate::MaintenanceRequest) -> Result<(), String> {
        Err(format!("{ERR_VALIDATION}maintenance needs the Postgres registry"))
    }
    pub(crate) async fn clear_maintenance(&self, _tenant_id: &str) -> Result<(), String> {
        Err(format!("{ERR_VALIDATION}maintenance needs the Postgres registry"))
    }
    pub(crate) async fn resolve(&self, tenant_id: &str) -> Result<TenantRef, String> {
        let _ = (&self.sqlite_dir, &self.unknown, &self.cache, ERR_DB_CONNECT, ERR_INVALID_TENANT, CACHE_TTL);
        Ok(Self::sqlite_ref(tenant_id))
    }
    pub(crate) async fn provision(&self, tenant_id: &str, _backend: Backend) -> Result<TenantRef, String> {
        Ok(Self::sqlite_ref(tenant_id))
    }
}

#[cfg(feature = "postgres")]
async fn lookup(pg: &Pool, tenant_id: &str) -> Result<Option<TenantRef>, String> {
    let client = pg.get().await.map_err(|e| format!("{ERR_DB_CONNECT}{e}"))?;
    let row = client
        .query_opt(
            "SELECT t.backend, t.schema_name, t.lock_key, t.state, m.mode,
                    (extract(epoch FROM m.starts_at) * 1000)::int8, (extract(epoch FROM m.ends_at) * 1000)::int8, t.cluster
             FROM proxydb.tenants t LEFT JOIN proxydb.tenant_maintenance m ON m.tenant_id = t.tenant_id
             WHERE t.tenant_id = $1",
            &[&tenant_id],
        )
        .await
        .map_err(|e| format!("{ERR_DB_CONNECT}registry lookup: {e}"))?;
    let Some(row) = row else { return Ok(None) };
    let maintenance = row.get::<_, Option<String>>(4).map(|mode| Maintenance {
        mode,
        starts_at_ms: row.get(5),
        ends_at_ms: row.get(6),
    });
    Ok(Some(TenantRef {
        id: tenant_id.to_string(),
        backend: Backend::parse(row.get::<_, &str>(0))?,
        schema: row.get(1),
        lock_key: row.get(2),
        state: row.get(3),
        maintenance,
        cluster: row.get(7),
    }))
}
