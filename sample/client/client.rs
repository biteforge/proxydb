use serde::{Deserialize, Serialize};
use tarpc::{client, context};
use tokio_serde::formats::Bincode;

// ---------------------------------------------------------
// 1. Define the RPC Trait (The Contract)
// ---------------------------------------------------------
// This MUST match the trait defined in your proxy server exactly.
// In a production environment, you would typically place this trait
// in a shared library crate (e.g., `src/lib.rs`) that both the
// server and client binaries import.
#[derive(Serialize, Deserialize, Debug)]
pub struct ResultSet {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<String>>,
}

#[tarpc::service]
pub trait DatabaseProxy {
    async fn execute_query(tenant_id: String, sql: String) -> Result<ResultSet, String>;
}

async fn run_query(
    client: &DatabaseProxyClient,
    tenant_id: String,
    sql: &str,
) -> anyhow::Result<ResultSet> {
    client
        .execute_query(context::current(), tenant_id, sql.to_string())
        .await?
        .map_err(anyhow::Error::msg)
}

// ---------------------------------------------------------
// 2. Standalone Client Application
// ---------------------------------------------------------
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let server_addr = (std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST), 8000);
    
    println!("⏳ Connecting to tarpc Turso Proxy at {}:{}...", server_addr.0, server_addr.1);
    
    // Connect to the proxy server using Bincode serialization over TCP
    let transport = tarpc::serde_transport::tcp::connect(server_addr, Bincode::default).await?;
    
    // Instantiate the auto-generated Client struct
    let client = DatabaseProxyClient::new(client::Config::default(), transport).spawn();
    
    // We'll use a new tenant for this test
    let tenant = "tenant_beta".to_string();

    println!("--------------------------------------------------");
    println!("👤 Connected! Executing queries for: {}", tenant);
    println!("--------------------------------------------------");

    // // Query 1: Create a table
    println!("➤ Sending Query 1 (CREATE TABLE)...");
    let _ = run_query(
        &client,
        tenant.clone(),
        "CREATE TABLE IF NOT EXISTS users (id INTEGER PRIMARY KEY, name TEXT, role TEXT);",
    )
    .await?;

    let limit = 1000;

    let client_insert = client.clone();
    let tenant_insert = tenant.clone();
    let insert_task = tokio::spawn(async move {
        for i in 1..=limit {
            let sql = format!(
                "INSERT INTO users (name, role) VALUES ('User{}', 'Role{}');",
                i, i
            );
            println!("➤ Sending Query 2 (INSERT) for User{}...", i);
            if let Err(err) = run_query(&client_insert, tenant_insert.clone(), &sql).await {
                eprintln!("INSERT failed for User{}: {}", i, err);
                break;
            }
        }
    });

    let client_select = client.clone();
    let tenant_select = tenant.clone();
    let select_task = tokio::spawn(async move {
        for i in 1..=limit {
            println!("➤ Sending Query {} (SELECT)...", i);
            if let Err(err) = run_query(&client_select, tenant_select.clone(), "SELECT * FROM users;").await {
                eprintln!("SELECT failed at iteration {}: {}", i, err);
                break;
            }
        }
    });

    let _ = tokio::join!(insert_task, select_task);

    Ok(())
}