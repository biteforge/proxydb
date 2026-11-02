use anyhow::Context as _;
use proxydb::ProxyValue;
use proxydb::client::{ProxyClient, TlsConfig, connect_mtls};

// ---------------------------------------------------------
// 1. Interactive transaction walkthrough
// ---------------------------------------------------------
// Demonstrates the thing execute_batch can't do: reading a row mid-
// transaction and branching on it before deciding the next statement, using
// the proxydb::client ergonomic wrapper (begin/query/get/select/execute/
// commit/rollback).
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let server_addr = (std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST), 8443);

    println!(
        "⏳ Connecting (mTLS) to proxydb at {}:{}...",
        server_addr.0, server_addr.1
    );
    // Reads PROXYDB_TLS_CLIENT_CERT / _CLIENT_KEY / _SERVER_CA / _SERVER_NAME
    // — the same env vars sample/client/client.rs uses.
    let tls_config = TlsConfig {
        client_cert_path: std::env::var("PROXYDB_TLS_CLIENT_CERT")
            .context("PROXYDB_TLS_CLIENT_CERT must be set")?,
        client_key_path: std::env::var("PROXYDB_TLS_CLIENT_KEY")
            .context("PROXYDB_TLS_CLIENT_KEY must be set")?,
        server_ca_path: std::env::var("PROXYDB_TLS_SERVER_CA")
            .context("PROXYDB_TLS_SERVER_CA must be set")?,
        server_name: std::env::var("PROXYDB_TLS_SERVER_NAME")
            .unwrap_or_else(|_| "localhost".to_string()),
    };
    let raw_client = connect_mtls(server_addr, &tls_config).await?;
    let client = ProxyClient::new(raw_client, "tenant_tx_example");
    println!("👤 Connected!");

    client
        .execute(
            "CREATE TABLE IF NOT EXISTS accounts (id INTEGER PRIMARY KEY, name TEXT UNIQUE, balance INTEGER NOT NULL);",
            &[],
        )
        .await
        .context("create table")?;

    // Bound parameters (new in this example): `?` placeholders + a
    // `&[ProxyValue]` slice, instead of interpolating the value into the SQL
    // string — the same pattern `books-core`'s `DbExecutor` uses.
    if client
        .get(
            "SELECT id FROM accounts WHERE name = ?;",
            &[ProxyValue::from("alice")],
        )
        .await
        .context("check seed row")?
        .is_none()
    {
        client
            .execute(
                "INSERT INTO accounts (name, balance) VALUES (?, ?);",
                &[ProxyValue::from("alice"), ProxyValue::from(100i64)],
            )
            .await
            .context("seed alice")?;
        println!("🌱 seeded alice with balance = 100");
    }

    // --- Commit path: read a row inside the transaction, branch on it ---
    println!("--------------------------------------------------");
    println!("➤ begin() -> get() a row -> conditional execute() -> commit()");
    println!("--------------------------------------------------");

    let tx = client.begin().await.context("begin transaction")?;

    let balance: i64 = tx
        .get(
            "SELECT balance FROM accounts WHERE name = ?;",
            &[ProxyValue::from("alice")],
        )
        .await
        .context("read balance inside transaction")?
        .and_then(|row| row.get("balance").and_then(ProxyValue::as_i64))
        .context("alice row missing")?;
    println!("  read balance = {balance} (this read happened inside the open transaction)");

    if balance >= 10 {
        let result = tx
            .execute(
                "UPDATE accounts SET balance = balance - 10 WHERE name = ?;",
                &[ProxyValue::from("alice")],
            )
            .await
            .context("debit alice")?;
        println!(
            "  balance >= 10, so debiting 10 -> rows_affected = {}",
            result.rows_affected
        );
    } else {
        println!("  balance < 10, skipping debit");
    }

    tx.commit().await.context("commit transaction")?;
    println!("✅ committed");

    let after_commit: i64 = client
        .get(
            "SELECT balance FROM accounts WHERE name = ?;",
            &[ProxyValue::from("alice")],
        )
        .await
        .context("read balance after commit")?
        .and_then(|row| row.get("balance").and_then(ProxyValue::as_i64))
        .context("alice row missing after commit")?;
    println!("  balance after commit = {after_commit}");

    // --- Rollback path: an uncommitted write is visible inside its own
    //     transaction, but disappears once rolled back ---
    println!("--------------------------------------------------");
    println!("➤ begin() -> execute() an insert -> rollback()");
    println!("--------------------------------------------------");

    let tx = client.begin().await.context("begin transaction")?;
    tx.execute(
        "INSERT INTO accounts (name, balance) VALUES (?, 0);",
        &[ProxyValue::from("temp_should_not_persist")],
    )
    .await
    .context("insert inside transaction")?;

    let seen_inside = tx
        .get(
            "SELECT name FROM accounts WHERE name = ?;",
            &[ProxyValue::from("temp_should_not_persist")],
        )
        .await
        .context("read inside transaction")?;
    println!(
        "  visible inside the open transaction: {}",
        seen_inside.is_some()
    );

    tx.rollback().await.context("rollback transaction")?;
    println!("✅ rolled back");

    let seen_after = client
        .get(
            "SELECT name FROM accounts WHERE name = ?;",
            &[ProxyValue::from("temp_should_not_persist")],
        )
        .await
        .context("read after rollback")?;
    println!("  visible after rollback: {}", seen_after.is_some());

    Ok(())
}
