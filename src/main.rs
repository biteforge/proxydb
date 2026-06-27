use dashmap::DashMap;
use futures::{future, prelude::*};
use libsql::{Builder, Connection, Value};
use std::{collections::HashMap, net::SocketAddr, sync::Arc};
use tarpc::{
    context,
    server::{self, Channel},
};
use tokio_serde::formats::Bincode;

// ---------------------------------------------------------
// 1. Define the RPC Trait (The Contract)
// ---------------------------------------------------------
// This macro automatically generates the Client struct and Server bindings.
// We return a Vec<HashMap<String, String>> which is easily serialized into 
// fast binary via Bincode to send across the wire.
#[tarpc::service]
pub trait DatabaseProxy {
    async fn execute_query(tenant_id: String, sql: String) -> Result<Vec<HashMap<String, String>>, String>;
}

// ---------------------------------------------------------
// 2. The Server Implementation
// ---------------------------------------------------------
#[derive(Clone)]
struct ProxyServer {
    // Thread-safe cache holding active Turso/libSQL connections
    connection_cache: Arc<DashMap<String, Connection>>,
}

impl DatabaseProxy for ProxyServer {
    async fn execute_query(
        self,
        _ctx: context::Context,
        tenant_id: String,
        sql: String,
    ) -> Result<Vec<HashMap<String, String>>, String> {
        
        // Fast Path: Fetch existing connection from DashMap cache
        let conn = if let Some(cached_conn) = self.connection_cache.get(&tenant_id) {
            cached_conn.clone()
        } else {
            // Slow Path: Open the local file (or connect to remote Turso)
            let db_path = format!("./data/{}.db", tenant_id);
            let db = Builder::new_local(&db_path)
                .build()
                .await
                .map_err(|e| format!("DB Build Error: {}", e))?;

            let new_conn = db
                .connect()
                .map_err(|e| format!("DB Connect Error: {}", e))?;

            self.connection_cache.insert(tenant_id.clone(), new_conn.clone());
            new_conn
        };

        // Execute the SQL statement
        let mut rows = conn
            .query(&sql, ())
            .await
            .map_err(|e| format!("SQL Error: {}", e))?;

        // Map libSQL rows into standard HashMaps for easy binary serialization
        let mut results = Vec::new();
        while let Ok(Some(row)) = rows.next().await {
            let mut row_map = HashMap::new();
            for col_idx in 0..row.column_count() {
                let col_name = row.column_name(col_idx).unwrap_or("unknown_col");
                
                let val_str = match row.get_value(col_idx).unwrap_or(Value::Null) {
                    Value::Null => "null".to_string(),
                    Value::Integer(i) => i.to_string(),
                    Value::Real(f) => f.to_string(),
                    Value::Text(t) => t.clone(),
                    Value::Blob(b) => format!("<blob: {} bytes>", b.len()),
                };
                row_map.insert(col_name.to_string(), val_str);
            }
            results.push(row_map);
        }

        println!("✅ Executed SQL for tenant '{}': {}", tenant_id, sql);

        Ok(results)
    }
}

// ---------------------------------------------------------
// 3. Application Entry (tarpc server only)
// ---------------------------------------------------------
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Ensure data directory exists
    std::fs::create_dir_all("./data")?;

    let server_addr: SocketAddr = "0.0.0.0:8000".parse()?;

    // We use Bincode for fast binary TCP transmission.
    let mut listener = tarpc::serde_transport::tcp::listen(&server_addr, Bincode::default).await?;
    println!("tarpc Turso Proxy listening on {}", server_addr);

    let server_state = ProxyServer {
        connection_cache: Arc::new(DashMap::new()),
    };

    listener.config_mut().max_frame_length(usize::MAX);
    listener
        .filter_map(|r| future::ready(r.ok()))
        .map(server::BaseChannel::with_defaults)
        .for_each(|channel| {
            let server = server_state.clone();
            async move {
                tokio::spawn(channel.execute(server.serve()).for_each(|response| response));
            }
        })
        .await;

    Ok(())
}