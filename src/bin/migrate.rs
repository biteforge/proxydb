//! `proxydb-migrate`: move one SQLite tenant to Postgres from the command line
//! (docs/plan/postgres.md §8). The break-glass and scripting path; operators
//! normally move tenants from works-admin, which uses the same code through
//! proxydb's admin RPCs while the server keeps running.
//!
//!   PROXYDB_PG_PRIMARY_URL=postgres://… PROXYDB_DATA_DIR=./data \
//!   proxydb-migrate --tenant <id> --schema-dir <works-core>/migrations/pg --version 195 \
//!                   [--dry-run] --proxydb-is-stopped
//!
//! **Only with proxydb-server stopped.** A running server caches the registry
//! and holds the tenant's SQLite file open; moved underneath it, it would keep
//! writing to the renamed file. --proxydb-is-stopped is that acknowledgement:
//! the *process* has exited, which after SIGTERM takes up to
//! PROXYDB_SHUTDOWN_GRACE_SECS while clients are still connected; a closed
//! port alone does not mean it.

use anyhow::{bail, Context};
use proxydb::{PgSettings, ProxyServer, ReadRouting, TargetSchema, UnknownTenant};

fn arg(args: &[String], name: &str) -> Option<String> {
    args.iter().position(|a| a == name).and_then(|i| args.get(i + 1)).cloned()
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let tenant = arg(&args, "--tenant").context("--tenant <id> is required")?;
    let dir = std::path::PathBuf::from(arg(&args, "--schema-dir").context("--schema-dir <works-core>/migrations/pg is required")?);
    let version: i64 = arg(&args, "--version").context("--version <n> is required")?.parse()?;
    let dry_run = args.iter().any(|a| a == "--dry-run");
    if !dry_run && !args.iter().any(|a| a == "--proxydb-is-stopped") {
        bail!("refusing: a move needs proxydb-server stopped (it caches the registry and holds the file open). Pass --proxydb-is-stopped, or use works-admin");
    }
    let read = |p: &str| std::fs::read_to_string(dir.join(p)).with_context(|| format!("reading {}", dir.join(p).display()));
    let schema = TargetSchema {
        version,
        tables: read("0000_schema.sql")?,
        views: read("hand/views.sql")?,
        triggers: read("hand/triggers.sql")?,
    };
    let settings = PgSettings {
        primary_url: std::env::var("PROXYDB_PG_PRIMARY_URL").context("PROXYDB_PG_PRIMARY_URL must be set")?,
        write_pool_max: 4,
        tenant_concurrency: 4,
        statement_timeout_ms: 600_000,
        idle_in_transaction_timeout_ms: 605_000,
        translate: true,
        replica_urls: vec![],
        read_pool_max: 1,
        max_replica_lag_ms: 2000,
        read_routing: ReadRouting::Primary,
        replica_read_timeout_ms: 2000,
    };
    let data_dir = std::env::var("PROXYDB_DATA_DIR").unwrap_or_else(|_| "./data".into());
    let server = ProxyServer::with_postgres(&data_dir, settings, UnknownTenant::Refuse).await.map_err(anyhow::Error::msg)?;
    let report = server.move_to_postgres(&tenant, &schema, !dry_run).await.map_err(anyhow::Error::msg)?;
    println!("{}", serde_json::to_string_pretty(&report)?);
    if !report.blockers.is_empty() {
        bail!("{} blocker(s): nothing was moved", report.blockers.len());
    }
    println!("{} {tenant}: {} rows in {} ms", if dry_run { "rehearsed" } else { "moved" }, report.rows, report.millis);
    Ok(())
}
