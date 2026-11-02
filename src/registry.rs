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
use deadpool_postgres::Pool;

use crate::{ERR_DB_CONNECT, ERR_INVALID_TENANT};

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
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TenantRef {
    pub id: String,
    pub backend: Backend,
    /// Postgres only: the tenant's schema, which is also the name of its role.
    pub schema: String,
    /// Postgres only: the second key of the tenant's advisory lock (§7).
    pub lock_key: i32,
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
CREATE SCHEMA IF NOT EXISTS proxydb_fn;
GRANT USAGE ON SCHEMA proxydb_fn TO PUBLIC;
CREATE OR REPLACE FUNCTION proxydb_fn.proxydb_now_text() RETURNS text
  LANGUAGE sql STABLE AS $$ SELECT to_char(now() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS') $$;
REVOKE ALL ON SCHEMA public FROM PUBLIC;
";

/// SQLite's scalar functions on Postgres, in `proxydb_fn` (§5). Created with
/// the registry at boot, after BOOTSTRAP_SQL.
pub(crate) const SQLITE_COMPAT_SQL: &str = include_str!("sql/sqlite_compat.sql");

const CACHE_TTL: Duration = Duration::from_secs(30);

pub(crate) struct Registry {
    pg: Option<Pool>,
    sqlite_dir: PathBuf,
    unknown: UnknownTenant,
    cache: DashMap<String, (TenantRef, Instant)>,
}

impl Registry {
    pub(crate) fn sqlite_only(sqlite_dir: PathBuf) -> Self {
        Registry { pg: None, sqlite_dir, unknown: UnknownTenant::Sqlite, cache: DashMap::new() }
    }

    pub(crate) fn with_postgres(pg: Pool, sqlite_dir: PathBuf, unknown: UnknownTenant) -> Self {
        Registry { pg: Some(pg), sqlite_dir, unknown, cache: DashMap::new() }
    }

    fn sqlite_ref(tenant_id: &str) -> TenantRef {
        TenantRef { id: tenant_id.to_string(), backend: Backend::Sqlite, schema: String::new(), lock_key: 0 }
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
        // Only a registry row is cached: a file-backed answer may turn into a
        // row when the tenant is provisioned or moved.
        if tenant.backend == Backend::Postgres {
            self.cache.insert(tenant_id.to_string(), (tenant.clone(), Instant::now()));
        }
        Ok(tenant)
    }

    /// Records a tenant, creating its role and schema on Postgres. Idempotent:
    /// a tenant that already has a row keeps it.
    pub(crate) async fn provision(&self, tenant_id: &str, backend: Backend) -> Result<TenantRef, String> {
        let Some(pg) = &self.pg else {
            return Ok(Self::sqlite_ref(tenant_id));
        };
        if let Some(existing) = lookup(pg, tenant_id).await? {
            return Ok(existing);
        }
        let schema = schema_name(tenant_id);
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
            client.batch_execute(&ddl).await.map_err(|e| format!("{ERR_DB_CONNECT}provisioning {tenant_id}: {e}"))?;
        }
        client
            .execute(
                "INSERT INTO proxydb.tenants (tenant_id, schema_name, backend) VALUES ($1, $2, $3)
                 ON CONFLICT (tenant_id) DO NOTHING",
                &[&tenant_id, &schema, &backend.as_str()],
            )
            .await
            .map_err(|e| format!("{ERR_DB_CONNECT}recording {tenant_id}: {e}"))?;
        self.forget(tenant_id);
        lookup(pg, tenant_id).await?.ok_or_else(|| format!("{ERR_DB_CONNECT}{tenant_id} vanished after provisioning"))
    }
}

async fn lookup(pg: &Pool, tenant_id: &str) -> Result<Option<TenantRef>, String> {
    let client = pg.get().await.map_err(|e| format!("{ERR_DB_CONNECT}{e}"))?;
    let row = client
        .query_opt(
            "SELECT backend, schema_name, lock_key FROM proxydb.tenants WHERE tenant_id = $1",
            &[&tenant_id],
        )
        .await
        .map_err(|e| format!("{ERR_DB_CONNECT}registry lookup: {e}"))?;
    let Some(row) = row else { return Ok(None) };
    Ok(Some(TenantRef {
        id: tenant_id.to_string(),
        backend: Backend::parse(row.get::<_, &str>(0))?,
        schema: row.get(1),
        lock_key: row.get(2),
    }))
}
