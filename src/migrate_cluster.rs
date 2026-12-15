// ---------------------------------------------------------
// Moving a Postgres tenant to another cluster (lean-runtime L6, §7)
// ---------------------------------------------------------
// The same shape as a move from SQLite (migrate.rs): the tenant is frozen
// (`migrating`: reads go on, writes are refused), the target schema that
// works-core supplies is built in one transaction on the target cluster,
// every table is streamed across with COPY, each one is verified (row count
// and a content hash on both sides), then the views and triggers, and only
// a clean copy commits and flips the registry's `cluster`. A preflight does
// all of it and rolls back.
//
// The source reads in one REPEATABLE READ snapshot. Its schema is kept after
// the flip, as the SQLite file is (`.db.migrated`): a way back while the
// operator checks the new home. A later move back to that cluster drops the
// leftover first.

use std::time::Instant;

use futures::{SinkExt, StreamExt};

use crate::engine::postgres::pg_err;
use crate::registry::Backend;
use crate::server::{ProxyServer, COMMITS_TABLE_SQL};
use crate::{MoveReport, TableCopy, TargetSchema, ERR_DB_CONNECT, ERR_SQL, ERR_VALIDATION};

/// `engine_preflight`/`engine_migrate`'s target for a move between
/// clusters: `postgres:<cluster>`.
pub(crate) fn cluster_target(target: &str) -> Option<&str> {
    target.strip_prefix("postgres:").filter(|c| !c.is_empty())
}

fn enter(schema: &str, cluster: &str, read_only: bool) -> String {
    format!(
        "BEGIN ISOLATION LEVEL REPEATABLE READ{}; {}SET LOCAL search_path TO \"{schema}\", proxydb_fn",
        if read_only { " READ ONLY" } else { "" },
        crate::engine::postgres::set_role(schema, cluster)
    )
}

// Row count and an order-free hash of a table's rows, as text.
fn digest_sql(table: &str, cols: &str) -> String {
    format!(
        "SELECT count(*)::int8, COALESCE(sum(('x' || substr(md5(r::text), 1, 15))::bit(60)::int8), 0)::text
           FROM (SELECT {cols} FROM \"{table}\") r"
    )
}

async fn digest(client: &deadpool_postgres::Object, table: &str, cols: &str) -> Result<(i64, String), String> {
    let row = client.query_one(&digest_sql(table, cols), &[]).await.map_err(|e| pg_err(&format!("{ERR_SQL}{table}: "), e))?;
    Ok((row.get(0), row.get(1)))
}

impl ProxyServer {
    /// Moves (or, with `commit = false`, rehearses moving) a Postgres
    /// tenant to cluster `target`.
    pub(crate) async fn move_to_cluster(&self, tenant_id: &str, target: &str, schema: &TargetSchema, commit: bool) -> Result<MoveReport, String> {
        let t = self.registry_ref().resolve(tenant_id).await?;
        if t.backend != Backend::Postgres {
            return Err(format!("{ERR_VALIDATION}{tenant_id} is not on Postgres; move it to postgres first"));
        }
        if t.cluster == target {
            return Err(format!("{ERR_VALIDATION}{tenant_id} is already on cluster {target}"));
        }
        let src_pool = self.cluster_engine(&t.cluster).await?.pool().clone();
        let dst_pool = self.cluster_engine(target).await?.pool().clone();
        if commit {
            self.registry_ref().set_backend_state(tenant_id, Backend::Postgres, "migrating").await?;
            self.drain_transactions(tenant_id).await;
        }
        let started = Instant::now();
        // A schema left on the target by an earlier move away goes first.
        let _ = self.registry_ref().drop_pg_home(tenant_id, target).await;
        let outcome = self.copy_between(&t.schema, tenant_id, (&t.cluster, target), schema, (&src_pool, &dst_pool), commit).await;
        let switched = matches!(&outcome, Ok(r) if commit && r.blockers.is_empty());
        if switched {
            self.registry_ref().set_cluster(tenant_id, target).await?;
            tracing::info!(tenant_id, from = %t.cluster, to = target, "moved; the old schema stays on the source cluster until a move back");
        } else {
            let _ = self.registry_ref().drop_pg_home(tenant_id, target).await;
        }
        if commit {
            self.registry_ref().set_backend_state(tenant_id, Backend::Postgres, "active").await?;
        }
        let mut report = outcome?;
        report.millis = started.elapsed().as_millis() as u64;
        Ok(report)
    }

        async fn copy_between(
        &self,
        schema_name: &str,
        tenant_id: &str,
        (source, target): (&str, &str),
        schema: &TargetSchema,
        (src_pool, dst_pool): (&deadpool_postgres::Pool, &deadpool_postgres::Pool),
        commit: bool,
    ) -> Result<MoveReport, String> {
        let src = src_pool.get().await.map_err(|e| format!("{ERR_DB_CONNECT}{e}"))?;
        src.batch_execute(&enter(schema_name, source, true)).await.map_err(|e| pg_err(ERR_SQL, e))?;
        let result = async {
            let version: i64 = src
                .query_opt("SELECT COALESCE(MAX(version), 0)::int8 FROM schema_migrations", &[])
                .await
                .map_err(|e| pg_err(&format!("{ERR_SQL}reading the tenant's schema version: "), e))?
                .map_or(0, |r| r.get(0));
            if version != schema.version {
                let blocker = format!(
                    "the tenant is at schema version {version}; the target schema is for {}. Migrate the tenant first",
                    schema.version
                );
                return Ok(MoveReport { version, tables: vec![], rows: 0, millis: 0, blockers: vec![blocker] });
            }
            self.registry_ref().create_pg_home(tenant_id, target).await?;
            let dst = dst_pool.get().await.map_err(|e| format!("{ERR_DB_CONNECT}{e}"))?;
            dst.batch_execute(&enter(schema_name, target, false)).await.map_err(|e| pg_err(ERR_SQL, e))?;
            let copied = self.copy_tables(&src, &dst, schema, version).await;
            let finish = match &copied {
                Ok(r) if commit && r.blockers.is_empty() => "COMMIT",
                _ => "ROLLBACK",
            };
            let ended = dst.batch_execute(finish).await.map_err(|e| pg_err(ERR_SQL, e));
            let report = match copied {
                Ok(r) => r,
                // A row the target refused is a blocker to report.
                Err(e) => MoveReport { version, tables: vec![], rows: 0, millis: 0, blockers: vec![e] },
            };
            ended?;
            Ok(report)
        }
        .await;
        let _ = src.batch_execute("ROLLBACK").await;
        result
    }

    async fn copy_tables(
        &self,
        src: &deadpool_postgres::Object,
        dst: &deadpool_postgres::Object,
        schema: &TargetSchema,
        version: i64,
    ) -> Result<MoveReport, String> {
        dst.batch_execute(&schema.tables).await.map_err(|e| pg_err(&format!("{ERR_SQL}creating the tables: "), e))?;
        let tables: Vec<String> = src
            .query(
                "SELECT table_name::text FROM information_schema.tables
                  WHERE table_schema = current_schema() AND table_type = 'BASE TABLE' ORDER BY 1",
                &[],
            )
            .await
            .map_err(|e| pg_err(ERR_SQL, e))?
            .iter()
            .map(|r| r.get(0))
            .collect();
        // Commit keys follow the tenant (lean-runtime C).
        if tables.iter().any(|t| t == "_proxydb_commits") {
            dst.batch_execute(COMMITS_TABLE_SQL).await.map_err(|e| pg_err(ERR_SQL, e))?;
        }
        let mut blockers = Vec::new();
        let mut copies = Vec::new();
        let mut total = 0u64;
        for table in &tables {
            // The columns the target has, generated ones left to it.
            let cols: Vec<String> = dst
                .query(
                    "SELECT column_name::text FROM information_schema.columns
                      WHERE table_schema = current_schema() AND table_name = $1 AND is_generated = 'NEVER'
                      ORDER BY ordinal_position",
                    &[table],
                )
                .await
                .map_err(|e| pg_err(ERR_SQL, e))?
                .iter()
                .map(|r| r.get(0))
                .collect();
            if cols.is_empty() {
                blockers.push(format!("{table} is on the source but not in the target schema"));
                continue;
            }
            let list = cols.iter().map(|c| format!("\"{c}\"")).collect::<Vec<_>>().join(", ");
            let out = src
                .copy_out(&format!("COPY (SELECT {list} FROM \"{table}\") TO STDOUT"))
                .await
                .map_err(|e| pg_err(&format!("{ERR_SQL}{table}: "), e))?;
            let sink = dst
                .copy_in::<_, bytes::Bytes>(&format!("COPY \"{table}\" ({list}) FROM STDIN"))
                .await
                .map_err(|e| pg_err(&format!("{ERR_SQL}{table}: "), e))?;
            futures::pin_mut!(out);
            futures::pin_mut!(sink);
            while let Some(chunk) = out.next().await {
                let chunk = chunk.map_err(|e| pg_err(&format!("{ERR_SQL}reading {table}: "), e))?;
                sink.send(chunk).await.map_err(|e| pg_err(&format!("{ERR_SQL}{table}: "), e))?;
            }
            let rows = sink.as_mut().finish().await.map_err(|e| pg_err(&format!("{ERR_SQL}{table}: "), e))?;
            let (a, b) = (digest(src, table, &list).await?, digest(dst, table, &list).await?);
            if a.0 != b.0 {
                blockers.push(format!("{table}: {} rows on the source, {} on the target", a.0, b.0));
            } else if a.1 != b.1 {
                blockers.push(format!("{table}: a value changed on the way"));
            }
            total += rows;
            copies.push(TableCopy { table: table.clone(), rows });
        }
        // Sequences carry on where the source's are.
        let seqs = src
            .query(
                "SELECT sequencename::text, last_value FROM pg_sequences WHERE schemaname = current_schema() AND last_value IS NOT NULL",
                &[],
            )
            .await
            .map_err(|e| pg_err(ERR_SQL, e))?;
        for s in &seqs {
            let (name, last): (String, i64) = (s.get(0), s.get(1));
            dst.execute("SELECT setval(format('%I', $1::text)::regclass, $2, true)", &[&name, &last])
                .await
                .map_err(|e| pg_err(&format!("{ERR_SQL}sequence {name}: "), e))?;
        }
        dst.batch_execute(&schema.views).await.map_err(|e| pg_err(&format!("{ERR_SQL}creating the views: "), e))?;
        dst.batch_execute(&schema.triggers).await.map_err(|e| pg_err(&format!("{ERR_SQL}creating the triggers: "), e))?;
        Ok(MoveReport { version, tables: copies, rows: total, millis: 0, blockers })
    }

    /// The fingerprint of a Postgres tenant (its preflight hash): version,
    /// and each table's row count and content hash.
    pub(crate) async fn pg_fingerprint(&self, tenant_id: &str) -> Result<String, String> {
        let t = self.registry_ref().resolve(tenant_id).await?;
        if t.backend != Backend::Postgres {
            return Err(format!("{ERR_VALIDATION}{tenant_id} is not on Postgres"));
        }
        let client = self.cluster_engine(&t.cluster).await?.pool().get().await.map_err(|e| format!("{ERR_DB_CONNECT}{e}"))?;
        client.batch_execute(&enter(&t.schema, &t.cluster, true)).await.map_err(|e| pg_err(ERR_SQL, e))?;
        let result = async {
            let mut text = String::new();
            let tables: Vec<String> = client
                .query(
                    "SELECT table_name::text FROM information_schema.tables
                      WHERE table_schema = current_schema() AND table_type = 'BASE TABLE' ORDER BY 1",
                    &[],
                )
                .await
                .map_err(|e| pg_err(ERR_SQL, e))?
                .iter()
                .map(|r| r.get(0))
                .collect();
            for table in &tables {
                let (n, h) = digest(&client, table, "*").await?;
                text.push_str(&format!("{table}={n}:{h};"));
            }
            let hash = text.bytes().fold(0xcbf29ce484222325u64, |h, b| (h ^ b as u64).wrapping_mul(0x100000001b3));
            Ok(format!("{hash:016x}"))
        }
        .await;
        let _ = client.batch_execute("ROLLBACK").await;
        result
    }
}

// The verification's digest: order doesn't matter, one changed value does.
#[cfg(all(test, feature = "pg-tests"))]
mod tests {
    #[tokio::test]
    async fn the_digest_sees_a_changed_value_but_not_the_order() {
        let url = std::env::var("PROXYDB_TEST_PG_URL").expect("PROXYDB_TEST_PG_URL");
        let mut cfg = deadpool_postgres::Config::new();
        cfg.url = Some(url);
        let pool = cfg.create_pool(Some(deadpool_postgres::Runtime::Tokio1), tokio_postgres::NoTls).unwrap();
        let c = pool.get().await.unwrap();
        c.batch_execute(
            "CREATE TEMP TABLE a (id int, v numeric(10,2), s text); CREATE TEMP TABLE b (LIKE a); CREATE TEMP TABLE d (LIKE a);
             INSERT INTO a VALUES (1, 1.50, 'x'), (2, NULL, 'y'), (3, 3, NULL);
             INSERT INTO b VALUES (3, 3, NULL), (1, 1.50, 'x'), (2, NULL, 'y');
             INSERT INTO d VALUES (1, 1.50, 'x'), (2, NULL, 'y'), (3, 3.01, NULL);",
        )
        .await
        .unwrap();
        let cols = "\"id\", \"v\", \"s\"";
        let (a, b, d) = (super::digest(&c, "a", cols).await.unwrap(), super::digest(&c, "b", cols).await.unwrap(), super::digest(&c, "d", cols).await.unwrap());
        assert_eq!(a, b);
        assert_eq!(a.0, d.0);
        assert_ne!(a.1, d.1);
    }
}
