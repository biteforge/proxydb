// ---------------------------------------------------------
// Moving a tenant from SQLite to Postgres (docs/plan/postgres.md §8, §8a)
// ---------------------------------------------------------
// One Postgres transaction, as the tenant's own role: the schema works-core
// supplies (tables and indexes), every row copied with the same coercion
// queries use, the rowid sequences brought up to date, the views and
// triggers, then a verification of every table against the SQLite file. A
// dry run (the preflight) does all of it and rolls back, which gives exact
// blockers and a measured pause rather than estimates. A real run commits,
// switches the registry and keeps the SQLite file as `<tenant>.db.migrated`.
//
// The SQLite side is read through the SQLite engine's own connection, so no
// second writer ever opens the file.

use std::str::FromStr;
use std::time::Instant;


use crate::engine::postgres::{pg_err, run_query};
use crate::engine::Engine;
use crate::registry::{Backend, TenantRef};
use crate::server::ProxyServer;
use crate::{MoveReport, ProxyValue, TableCopy, TargetSchema, ERR_DB_CONNECT, ERR_SQL, ERR_VALIDATION};

// The page size for reading a SQLite table, and how many inserts are in
// flight at once on the Postgres connection (pipelined).
const PAGE: i64 = 1000;
const IN_FLIGHT: usize = 200;

fn sqlite_ref(t: &TenantRef) -> TenantRef {
    TenantRef { backend: Backend::Sqlite, ..t.clone() }
}

// A value as the target column should hold it: rendered for the column's
// type the way binding renders it, numbers normalised (2.5 = 2.50000 = 5/2).
// The SQLite side and the Postgres side must produce the same text for every
// value, or the copy changed something.
fn canonical(v: &ProxyValue, pg_type: &str) -> String {
    fn number(text: &str) -> Option<String> {
        rust_decimal::Decimal::from_str(text.trim()).ok().map(|d| d.normalize().to_string())
    }
    match v {
        ProxyValue::Null => "∅".into(),
        _ if pg_type == "bytea" => match v {
            ProxyValue::Blob(b) => format!("b:{}", hex(b)),
            ProxyValue::Text(s) => format!("b:{}", hex(s.as_bytes())),
            other => format!("?:{other:?}"),
        },
        _ if matches!(pg_type, "text" | "character varying" | "character" | "json" | "jsonb") => match v {
            ProxyValue::Integer(i) => format!("t:{i}"),
            ProxyValue::Real(f) => format!("t:{}", crate::engine::postgres::real_text(*f)),
            ProxyValue::Text(s) | ProxyValue::Decimal(s) => format!("t:{s}"),
            ProxyValue::Blob(b) => format!("t:{}", String::from_utf8_lossy(b)),
            ProxyValue::Null => unreachable!(),
        },
        // bigint, smallint, integer, numeric, double precision
        _ => {
            let text = match v {
                ProxyValue::Integer(i) => i.to_string(),
                ProxyValue::Real(f) => format!("{f}"),
                ProxyValue::Text(s) | ProxyValue::Decimal(s) => s.clone(),
                ProxyValue::Blob(b) => String::from_utf8_lossy(b).into_owned(),
                ProxyValue::Null => unreachable!(),
            };
            match number(&text) {
                Some(n) => format!("n:{n}"),
                None => format!("x:{text}"),
            }
        }
    }
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

// FNV-1a over a row's canonical values; a table's checksum is the wrapping
// sum of its rows', so row order does not matter.
fn row_hash(values: &[ProxyValue], types: &[String]) -> u64 {
    let mut h = 0xcbf29ce484222325u64;
    for (v, t) in values.iter().zip(types) {
        for b in canonical(v, t).bytes().chain(std::iter::once(0x1f)) {
            h = (h ^ b as u64).wrapping_mul(0x100000001b3);
        }
    }
    h
}

impl ProxyServer {
    /// Moves (or, with `commit = false`, rehearses moving) a SQLite tenant to
    /// Postgres. A real move freezes the tenant (`migrating`: writes refused)
    /// for its length.
    pub async fn move_to_postgres(
        &self,
        tenant_id: &str,
        schema: &TargetSchema,
        commit: bool,
    ) -> Result<MoveReport, String> {
        let t = self.registry_ref().resolve(tenant_id).await?;
        if t.backend != Backend::Sqlite {
            return Err(format!("{ERR_VALIDATION}{tenant_id} is not on SQLite"));
        }
        let pg_engine = self.postgres_ref().ok_or_else(|| format!("{ERR_VALIDATION}the postgres engine is not enabled"))?;
        if commit {
            self.registry_ref().set_backend_state(tenant_id, Backend::Sqlite, "migrating").await?;
            self.drain_transactions(tenant_id).await;
        }
        let started = Instant::now();
        let outcome = self.copy_and_verify(&t, schema, pg_engine.pool(), commit).await;
        let report = match outcome {
            Ok(mut report) => {
                report.millis = started.elapsed().as_millis() as u64;
                report
            }
            Err(e) => {
                if commit {
                    let _ = self.registry_ref().drop_pg_home(tenant_id).await;
                    self.registry_ref().set_backend_state(tenant_id, Backend::Sqlite, "active").await?;
                }
                return Err(e);
            }
        };
        if !commit || !report.blockers.is_empty() {
            if commit {
                let _ = self.registry_ref().drop_pg_home(tenant_id).await;
                self.registry_ref().set_backend_state(tenant_id, Backend::Sqlite, "active").await?;
            }
            return Ok(report);
        }
        // Switched: Postgres from now on. The file stays, renamed, for the
        // rollback window (§8), and its connection is closed first.
        self.registry_ref().set_backend_state(tenant_id, Backend::Postgres, "active").await?;
        self.sqlite_ref().evict(tenant_id);
        let path = self.sqlite_ref().db_path(tenant_id);
        let kept = path.with_extension("db.migrated");
        if let Err(e) = std::fs::rename(&path, &kept) {
            tracing::warn!(tenant_id, error = %e, "moved, but the SQLite file could not be renamed");
        }
        for suffix in ["-wal", "-shm"] {
            let side = std::path::PathBuf::from(format!("{}{suffix}", path.display()));
            if side.exists() {
                let _ = std::fs::rename(&side, format!("{}{suffix}", kept.display()));
            }
        }
        metrics::counter!("proxydb_tenant_moves_total", "to" => "postgres").increment(1);
        Ok(report)
    }

    async fn copy_and_verify(
        &self,
        t: &TenantRef,
        schema: &TargetSchema,
        pool: &deadpool_postgres::Pool,
        commit: bool,
    ) -> Result<MoveReport, String> {
        let sqlite = self.sqlite_ref();
        let src = sqlite_ref(t);
        let mut blockers = Vec::new();

        // The file must be at the version the schema was built for.
        let version = sqlite
            .query(&src, "SELECT COALESCE(MAX(version), 0) FROM schema_migrations", &[])
            .await
            .map_err(|e| format!("{ERR_SQL}reading the tenant's schema version: {e}"))?
            .rows
            .first()
            .and_then(|r| r[0].as_i64())
            .unwrap_or(0);
        if version != schema.version {
            blockers.push(format!(
                "the tenant's SQLite file is at schema version {version}; the Postgres schema is for {}. Migrate the file first",
                schema.version
            ));
            return Ok(MoveReport { version, tables: vec![], rows: 0, millis: 0, blockers });
        }

        let home = self.registry_ref().create_pg_home(&t.id).await?;
        let client = pool.get().await.map_err(|e| format!("{ERR_DB_CONNECT}{e}"))?;
        client
            .batch_execute(&format!(
                "BEGIN; SET LOCAL ROLE \"{0}\"; SET LOCAL search_path TO \"{0}\", proxydb_fn",
                home.schema
            ))
            .await
            .map_err(|e| pg_err(ERR_SQL, e))?;
        let result = async {
            client.batch_execute(&schema.tables).await.map_err(|e| pg_err(&format!("{ERR_SQL}creating the tables: "), e))?;
            let tables: Vec<String> = sqlite
                .query(&src, "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name", &[])
                .await?
                .rows
                .into_iter()
                .filter_map(|mut r| match r.remove(0) {
                    ProxyValue::Text(s) => Some(s),
                    _ => None,
                })
                .collect();
            let mut copies = Vec::new();
            let mut total = 0;
            for table in &tables {
                let (rows, mismatch) = self.copy_table(&client, &src, table).await?;
                if let Some(m) = mismatch {
                    blockers.push(m);
                }
                total += rows;
                copies.push(TableCopy { table: table.clone(), rows });
            }
            client
                .batch_execute(&schema.views)
                .await
                .map_err(|e| pg_err(&format!("{ERR_SQL}creating the views: "), e))?;
            client
                .batch_execute(&schema.triggers)
                .await
                .map_err(|e| pg_err(&format!("{ERR_SQL}creating the triggers: "), e))?;
            Ok::<_, String>(MoveReport { version, tables: copies, rows: total, millis: 0, blockers: vec![] })
        }
        .await;
        let finish = if commit && result.is_ok() && blockers.is_empty() { "COMMIT" } else { "ROLLBACK" };
        let ended = client.batch_execute(finish).await.map_err(|e| pg_err(ERR_SQL, e));
        let mut report = match result {
            Ok(r) => r,
            Err(e) => {
                // A row Postgres refused (a value over its numeric's precision,
                // say) is a blocker to report, not a crash.
                blockers.push(e);
                MoveReport { version, tables: vec![], rows: 0, millis: 0, blockers: vec![] }
            }
        };
        ended?;
        if finish == "ROLLBACK" {
            let _ = self.registry_ref().drop_pg_home(&t.id).await;
        }
        report.blockers = blockers;
        Ok(report)
    }

    // Copies one table and verifies it. Returns the rows copied, and a
    // blocker if what Postgres holds differs from the SQLite file.
    async fn copy_table(
        &self,
        client: &deadpool_postgres::Object,
        src: &TenantRef,
        table: &str,
    ) -> Result<(u64, Option<String>), String> {
        let sqlite = self.sqlite_ref();
        let cols: Vec<(String, String)> = client
            .query(
                "SELECT column_name::text, data_type::text FROM information_schema.columns
                 WHERE table_schema = current_schema() AND table_name = $1 ORDER BY ordinal_position",
                &[&table],
            )
            .await
            .map_err(|e| pg_err(ERR_SQL, e))?
            .iter()
            .map(|r| (r.get(0), r.get(1)))
            .collect();
        if cols.is_empty() {
            return Ok((0, Some(format!("{table} is in the SQLite file but not in the Postgres schema"))));
        }
        let names: Vec<&str> = cols.iter().map(|(n, _)| n.as_str()).collect();
        let types: Vec<String> = cols.iter().map(|(_, t)| t.clone()).collect();
        // `rowid` on Postgres is the stand-in for SQLite's implicit one.
        let select_list = names.iter().map(|n| if *n == "rowid" { "rowid".to_string() } else { format!("\"{n}\"") }).collect::<Vec<_>>().join(", ");
        let insert = format!(
            "INSERT INTO \"{table}\" ({}) {} VALUES ({})",
            names.iter().map(|n| format!("\"{n}\"")).collect::<Vec<_>>().join(", "),
            if names.contains(&"rowid") { "OVERRIDING SYSTEM VALUE" } else { "" },
            (1..=names.len()).map(|i| format!("${i}")).collect::<Vec<_>>().join(", ")
        );

        let mut copied = 0u64;
        let mut src_sum = 0u64;
        let mut offset = 0i64;
        loop {
            let page = sqlite
                .query(src, &format!("SELECT {select_list} FROM \"{table}\" ORDER BY rowid LIMIT ? OFFSET ?"), &[PAGE.into(), offset.into()])
                .await?;
            if page.rows.is_empty() {
                break;
            }
            for chunk in page.rows.chunks(IN_FLIGHT) {
                // Pipelined on the one connection: tokio-postgres sends them
                // back to back.
                let inserts = chunk.iter().map(|row| run_query(client, &insert, row));
                for r in futures::future::join_all(inserts).await {
                    r.map_err(|e| format!("{table}: {e}"))?;
                }
                for row in chunk {
                    src_sum = src_sum.wrapping_add(row_hash(row, &types));
                }
            }
            copied += page.rows.len() as u64;
            offset += PAGE;
        }
        if names.contains(&"rowid") && copied > 0 {
            client
                .batch_execute(&format!(
                    "SELECT setval(pg_get_serial_sequence('\"{table}\"', 'rowid'), (SELECT max(rowid) FROM \"{table}\"))"
                ))
                .await
                .map_err(|e| pg_err(ERR_SQL, e))?;
        }

        // Read it back and compare: same rows, same values, any order.
        let back = run_query(client, &format!("SELECT {} FROM \"{table}\"", names.iter().map(|n| format!("\"{n}\"")).collect::<Vec<_>>().join(", ")), &[])
            .await?;
        let pg_sum = back.rows.iter().fold(0u64, |s, r| s.wrapping_add(row_hash(r, &types)));
        let mismatch = if back.rows.len() as u64 != copied {
            Some(format!("{table}: {copied} rows in SQLite, {} on Postgres", back.rows.len()))
        } else if pg_sum != src_sum {
            Some(format!("{table}: a value changed on the way (a number rounded to its column's scale, or text recoded)"))
        } else {
            None
        };
        Ok((copied, mismatch))
    }

    /// The SQLite file's fingerprint: version, row count per table, size.
    /// Cheap, and changes with any write.
    pub(crate) async fn sqlite_fingerprint(&self, tenant_id: &str) -> Result<String, String> {
        let t = sqlite_ref(&self.registry_ref().resolve(tenant_id).await?);
        let sqlite = self.sqlite_ref();
        let mut text = String::new();
        let version = sqlite.query(&t, "SELECT COALESCE(MAX(version), 0) FROM schema_migrations", &[]).await?;
        text.push_str(&format!("{:?};", version.rows));
        let tables = sqlite
            .query(&t, "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name", &[])
            .await?;
        for r in &tables.rows {
            if let ProxyValue::Text(name) = &r[0] {
                let n = sqlite.query(&t, &format!("SELECT count(*) FROM \"{name}\""), &[]).await?;
                text.push_str(&format!("{name}={:?};", n.rows));
            }
        }
        let size = std::fs::metadata(sqlite.db_path(tenant_id)).map(|m| m.len()).unwrap_or(0);
        text.push_str(&format!("size={size}"));
        let h = text.bytes().fold(0xcbf29ce484222325u64, |h, b| (h ^ b as u64).wrapping_mul(0x100000001b3));
        Ok(format!("{h:016x}"))
    }

    // Waits up to the drain period for the tenant's open transactions, then
    // rolls back whatever is still open (§8a "freezing").
    async fn drain_transactions(&self, tenant_id: &str) {
        let deadline = Instant::now() + std::time::Duration::from_secs(30);
        while self.open_transactions_for(tenant_id) > 0 && Instant::now() < deadline {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        self.rollback_transactions_for(tenant_id).await;
    }
}
