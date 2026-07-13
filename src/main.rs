use dashmap::DashMap;
use futures::{future, prelude::*};
use libsql::{Builder, Connection, Value};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tarpc::{context, server, server::Channel};
use tokio_serde::formats::Bincode;

// ---------------------------------------------------------
// 1. Optimized Data Structures
// ---------------------------------------------------------
// SPEED UPGRADE: We dropped `HashMap` entirely. 
// Returning arrays (Vec) eliminates the massive CPU overhead 
// required to hash column names repeatedly for every single row.
#[derive(Serialize, Deserialize, Debug)]
pub struct ResultSet {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<String>>,
}

// ---------------------------------------------------------
// 2. The RPC Contract
// ---------------------------------------------------------
#[tarpc::service]
pub trait DatabaseProxy {
    async fn execute_query(tenant_id: String, sql: String) -> Result<ResultSet, String>;
}

// ---------------------------------------------------------
// 3. Server Implementation
// ---------------------------------------------------------
#[derive(Clone)]
struct ProxyServer {
    connection_cache: Arc<DashMap<String, Connection>>,
}

impl DatabaseProxy for ProxyServer {
    async fn execute_query(
        self,
        _ctx: context::Context,
        tenant_id: String,
        sql: String,
    ) -> Result<ResultSet, String> {
        
        let conn = if let Some(cached_conn) = self.connection_cache.get(&tenant_id) {
            cached_conn.clone()
        } else {
            let db_path = format!("./data/{}.db", tenant_id);
            let db = Builder::new_local(&db_path)
                .build()
                .await
                .map_err(|e| format!("DB Build Error: {}", e))?;

            let new_conn = db
                .connect()
                .map_err(|e| format!("DB Connect Error: {}", e))?;

            // ✨ PURE SPEED OPTIMIZATIONS ✨
            // 1. WAL: Readers don't block writers, writers don't block readers.
            new_conn.execute("PRAGMA journal_mode = WAL;", ()).await.ok();
            // 2. NORMAL: Faster disk syncing. Safe to use with WAL.
            new_conn.execute("PRAGMA synchronous = NORMAL;", ()).await.ok();
            // 3. MEMORY: Keep temp tables and indices in RAM, never write to disk.
            new_conn.execute("PRAGMA temp_store = MEMORY;", ()).await.ok();
            // 4. CACHE: Reserve ~20MB of RAM per active tenant database.
            new_conn.execute("PRAGMA cache_size = -20000;", ()).await.ok();
            // 5. BUSY TIMEOUT: Allow 5000ms queueing for massive bursts instead of crashing.
            new_conn.execute("PRAGMA busy_timeout = 5000;", ()).await.ok();

            self.connection_cache.insert(tenant_id.clone(), new_conn.clone());
            new_conn
        };

        let mut rows = conn
            .query(&sql, ())
            .await
            .map_err(|e| format!("SQL Error: {}", e))?;

        let mut columns = Vec::new();
        let mut result_rows = Vec::new();
        let mut is_first = true;

        while let Ok(Some(row)) = rows.next().await {
            let col_count = row.column_count() as usize;
            
            // Extract column names ONLY on the first row
            if is_first {
                columns.reserve(col_count);
                for i in 0..col_count as i32 {
                    columns.push(row.column_name(i).unwrap_or("").to_string());
                }
                is_first = false;
            }

            // SPEED UPGRADE: Pre-allocate the exact capacity to prevent memory resizing!
            let mut row_data = Vec::with_capacity(col_count);
            for i in 0..col_count as i32 {
                let val_str = match row.get_value(i).unwrap_or(Value::Null) {
                    Value::Null => String::new(), // Empty string is faster than allocating "null"
                    Value::Integer(i) => i.to_string(),
                    Value::Real(f) => f.to_string(),
                    Value::Text(t) => t,
                    Value::Blob(b) => format!("<blob:{}b>", b.len()),
                };
                row_data.push(val_str);
            }
            result_rows.push(row_data);
        }

        Ok(ResultSet {
            columns,
            rows: result_rows,
        })
    }
}

// ---------------------------------------------------------
// 4. Application Entry
// ---------------------------------------------------------
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    std::fs::create_dir_all("./data")?;

    let server_addr = (std::net::IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED), 8000);
    
    let mut listener = tarpc::serde_transport::tcp::listen(&server_addr, Bincode::default)
        .await
        .unwrap();
        
    println!("🚀 [OPTIMIZED] tarpc Turso Proxy listening on {:?}", server_addr);
    
    let server_state = ProxyServer {
        connection_cache: Arc::new(DashMap::new()),
    };

    listener.config_mut().max_frame_length(usize::MAX);

    listener
        .filter_map(|r| future::ready(r.ok()))
        .map(server::BaseChannel::with_defaults)
        // Bound active channel handlers to avoid overload during bursts.
        .for_each_concurrent(500, |channel| {
            let server = server_state.clone();
            async move {
                channel
                    .execute(server.serve())
                    .for_each(|request| async move {
                        request.await;
                    })
                    .await;
            }
        })
        .await;

    Ok(())
}