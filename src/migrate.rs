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
        self.move_to_postgres_on(tenant_id, schema, None, commit).await
    }

    /// [`Self::move_to_postgres`] onto a named cluster (L6/L7), or where the
    /// placement rule says when `None`.
    pub(crate) async fn move_to_postgres_on(
        &self,
        tenant_id: &str,
        schema: &TargetSchema,
        cluster: Option<&str>,
        commit: bool,
    ) -> Result<MoveReport, String> {
        let t = self.registry_ref().resolve(tenant_id).await?;
        if t.backend != Backend::Sqlite {
            return Err(format!("{ERR_VALIDATION}{tenant_id} is not on SQLite"));
        }
        self.postgres_ref().ok_or_else(|| format!("{ERR_VALIDATION}the postgres engine is not enabled"))?;
        // The cluster it goes to (L6): the placement rule's choice, recorded
        // now so a restart mid-move knows where to clean up.
        let cluster = match cluster {
            Some(c) => c.to_string(),
            None => self.registry_ref().place_new().await?,
        };
        let pool = self.cluster_engine(&cluster).await?.pool().clone();
        if commit {
            self.registry_ref().set_cluster(tenant_id, &cluster).await?;
            self.registry_ref().set_backend_state(tenant_id, Backend::Sqlite, "migrating").await?;
            self.drain_transactions(tenant_id).await;
        }
        let started = Instant::now();
        let outcome = self.copy_and_verify(&t, schema, &cluster, &pool, commit).await;
        let report = match outcome {
            Ok(mut report) => {
                report.millis = started.elapsed().as_millis() as u64;
                report
            }
            Err(e) => {
                if commit {
                    let _ = self.registry_ref().drop_pg_home(tenant_id, &cluster).await;
                    self.registry_ref().set_backend_state(tenant_id, Backend::Sqlite, "active").await?;
                }
                return Err(e);
            }
        };
        if !commit || !report.blockers.is_empty() {
            if commit {
                let _ = self.registry_ref().drop_pg_home(tenant_id, &cluster).await;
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
        cluster: &str,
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

        let home = self.registry_ref().create_pg_home(&t.id, cluster).await?;
        let client = pool.get().await.map_err(|e| format!("{ERR_DB_CONNECT}{e}"))?;
        client
            .batch_execute(&format!(
                "BEGIN; {1}SET LOCAL search_path TO \"{0}\", proxydb_fn",
                home.schema,
                crate::engine::postgres::set_role(&home.schema, cluster)
            ))
            .await
            .map_err(|e| pg_err(ERR_SQL, e))?;
        let result = async {
            client.batch_execute(&schema.tables).await.map_err(|e| pg_err(&format!("{ERR_SQL}creating the tables: "), e))?;
            let (tables, skipped) = self.copyable_tables(&src).await?;
            if !skipped.is_empty() {
                // Derived indexes are rebuilt by their owner on the new
                // engine (works-core native-agents.md §6); MoveReport crosses
                // the wire, so they are logged rather than reported.
                tracing::info!(tenant_id = %t.id, ?skipped, "move skips derived tables");
            }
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
            let _ = self.registry_ref().drop_pg_home(&t.id, cluster).await;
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
        // Every Postgres column, with what a copy needs to know about it.
        let pg_cols: Vec<(String, String, bool, bool)> = client
            .query(
                "SELECT column_name::text, data_type::text, is_generated::text <> 'NEVER',
                        is_nullable::text = 'YES' OR column_default IS NOT NULL OR is_identity::text = 'YES'
                   FROM information_schema.columns
                  WHERE table_schema = current_schema() AND table_name = $1 ORDER BY ordinal_position",
                &[&table],
            )
            .await
            .map_err(|e| pg_err(ERR_SQL, e))?
            .iter()
            .map(|r| (r.get(0), r.get(1), r.get(2), r.get(3)))
            .collect();
        if pg_cols.is_empty() {
            return Ok((0, Some(format!("{table} is in the SQLite file but not in the Postgres schema"))));
        }
        // Copy only the columns both sides have, and never a generated one
        // (works-core native-agents.md §8.3, D4): a Postgres-only column such
        // as a tsvector or a vector is computed there or filled by its owner.
        // `rowid` stands in for SQLite's implicit one, which pragma does not list.
        let sqlite_cols: Vec<String> = sqlite
            .query(src, "SELECT name FROM pragma_table_info(?)", &[ProxyValue::Text(table.to_string())])
            .await?
            .rows
            .into_iter()
            .filter_map(|mut r| match r.remove(0) {
                ProxyValue::Text(s) => Some(s),
                _ => None,
            })
            .collect();
        let mut cols: Vec<(String, String)> = Vec::new();
        for (name, ty, generated, can_be_empty) in &pg_cols {
            let on_sqlite = name == "rowid" || sqlite_cols.iter().any(|c| c == name);
            if *generated {
                continue;
            }
            if on_sqlite {
                cols.push((name.clone(), ty.clone()));
            } else if !can_be_empty {
                return Ok((0, Some(format!("{table}.{name} is NOT NULL on Postgres with no default, and the SQLite file has no such column"))));
            }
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
                let inserts = chunk.iter().map(|row| run_query(client, &insert, row, 0));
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
        let back = run_query(client, &format!("SELECT {} FROM \"{table}\"", names.iter().map(|n| format!("\"{n}\"")).collect::<Vec<_>>().join(", ")), &[], 0)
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

    /// The tables a move copies, and the ones it leaves behind (works-core
    /// docs/plan/native-agents.md §8.3): virtual tables and their FTS5
    /// shadows, libsql's vector-index shadows, and `dx_*`, the derived-table
    /// contract. Their owners rebuild them on the new engine from canonical
    /// rows. A real table that merely ends in `_data` is still copied: shadow
    /// names are derived from the virtual table's own name, never matched by
    /// suffix alone.
    pub(crate) async fn copyable_tables(&self, src: &TenantRef) -> Result<(Vec<String>, Vec<String>), String> {
        let sqlite = self.sqlite_ref();
        let rows = sqlite
            .query(src, "SELECT name, COALESCE(sql, '') FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' AND name <> '_proxydb_commits' ORDER BY name", &[])
            .await?
            .rows;
        let all: Vec<(String, String)> = rows
            .into_iter()
            .filter_map(|r| match (&r[0], &r[1]) {
                (ProxyValue::Text(n), ProxyValue::Text(sql)) => Some((n.clone(), sql.clone())),
                _ => None,
            })
            .collect();
        let mut derived: std::collections::HashSet<String> = std::collections::HashSet::new();
        for (name, sql) in &all {
            if sql.trim_start().to_ascii_uppercase().starts_with("CREATE VIRTUAL TABLE") {
                derived.insert(name.clone());
                for suffix in ["_data", "_idx", "_content", "_docsize", "_config"] {
                    derived.insert(format!("{name}{suffix}"));
                }
            }
            if name.starts_with("dx_") {
                derived.insert(name.clone());
            }
        }
        if all.iter().any(|(n, _)| n == "libsql_vector_meta_shadow") {
            derived.insert("libsql_vector_meta_shadow".to_string());
            let idx = sqlite.query(src, "SELECT name FROM libsql_vector_meta_shadow", &[]).await?;
            for r in idx.rows {
                if let ProxyValue::Text(n) = &r[0] {
                    derived.insert(format!("{n}_shadow"));
                }
            }
        }
        let (skipped, copied): (Vec<_>, Vec<_>) = all.into_iter().map(|(n, _)| n).partition(|n| derived.contains(n));
        Ok((copied, skipped))
    }

    /// The SQLite file's fingerprint: version, row count per table, size.
    /// Cheap, and changes with any write.
    pub(crate) async fn sqlite_fingerprint(&self, tenant_id: &str) -> Result<String, String> {
        let t = sqlite_ref(&self.registry_ref().resolve(tenant_id).await?);
        let sqlite = self.sqlite_ref();
        let mut text = String::new();
        let version = sqlite.query(&t, "SELECT COALESCE(MAX(version), 0) FROM schema_migrations", &[]).await?;
        text.push_str(&format!("{:?};", version.rows));
        let (tables, _) = self.copyable_tables(&t).await?;
        for name in &tables {
            let n = sqlite.query(&t, &format!("SELECT count(*) FROM \"{name}\""), &[]).await?;
            text.push_str(&format!("{name}={:?};", n.rows));
        }
        let size = std::fs::metadata(sqlite.db_path(tenant_id)).map(|m| m.len()).unwrap_or(0);
        text.push_str(&format!("size={size}"));
        let h = text.bytes().fold(0xcbf29ce484222325u64, |h, b| (h ^ b as u64).wrapping_mul(0x100000001b3));
        Ok(format!("{h:016x}"))
    }

    // Waits up to the drain period for the tenant's open transactions, then
    // rolls back whatever is still open (§8a "freezing").
    pub(crate) async fn drain_transactions(&self, tenant_id: &str) {
        let deadline = Instant::now() + std::time::Duration::from_secs(30);
        while self.open_transactions_for(tenant_id) > 0 && Instant::now() < deadline {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        self.rollback_transactions_for(tenant_id).await;
    }
}
