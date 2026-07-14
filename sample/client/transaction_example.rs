use anyhow::Context as _;
use proxydb::client::ProxyClient;
use proxydb::{DatabaseProxyClient, ProxyValue};
use std::sync::Arc;
use tarpc::tokio_util::codec::length_delimited::LengthDelimitedCodec;
use tarpc::{client, serde_transport};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use tokio_rustls::rustls::{
    self,
    pki_types::{CertificateDer, PrivateKeyDer, ServerName},
};
use tokio_serde::formats::Bincode;

// ---------------------------------------------------------
// 1. mTLS connection helpers
// ---------------------------------------------------------
// Same shape as sample/client/client.rs's connect_tls, duplicated here
// rather than shared — each sample/client/*.rs binary is meant to be a
// standalone, discoverable reference on its own. Unlike client.rs, this
// example imports proxydb::client directly (it's demonstrating that
// library), so it does pull in the DatabaseProxyClient type from the crate
// rather than hand-duplicating the DatabaseProxy trait.
fn load_certs(path: &str) -> anyhow::Result<Vec<CertificateDer<'static>>> {
    let data = std::fs::read(path).with_context(|| format!("reading TLS cert file {path}"))?;
    let certs = rustls_pemfile::certs(&mut data.as_slice())
        .collect::<Result<Vec<_>, _>>()
        .with_context(|| format!("parsing TLS cert file {path}"))?;
    if certs.is_empty() {
        anyhow::bail!("no certificates found in {path}");
    }
    Ok(certs)
}

fn load_private_key(path: &str) -> anyhow::Result<PrivateKeyDer<'static>> {
    let data = std::fs::read(path).with_context(|| format!("reading TLS key file {path}"))?;
    let mut reader = data.as_slice();
    loop {
        match rustls_pemfile::read_one(&mut reader)
            .with_context(|| format!("parsing TLS key file {path}"))?
        {
            Some(rustls_pemfile::Item::Pkcs1Key(key)) => return Ok(key.into()),
            Some(rustls_pemfile::Item::Pkcs8Key(key)) => return Ok(key.into()),
            Some(rustls_pemfile::Item::Sec1Key(key)) => return Ok(key.into()),
            None => break,
            _ => continue,
        }
    }
    anyhow::bail!("no private key found in {path}")
}

// Reads PROXYDB_TLS_CLIENT_CERT / _CLIENT_KEY / _SERVER_CA / _SERVER_NAME —
// the same env vars sample/client/client.rs uses — and opens an mTLS
// connection to the proxy, returning a ready-to-use raw client.
async fn connect_tls(server_addr: (std::net::IpAddr, u16)) -> anyhow::Result<DatabaseProxyClient> {
    let client_cert_path =
        std::env::var("PROXYDB_TLS_CLIENT_CERT").context("PROXYDB_TLS_CLIENT_CERT must be set")?;
    let client_key_path =
        std::env::var("PROXYDB_TLS_CLIENT_KEY").context("PROXYDB_TLS_CLIENT_KEY must be set")?;
    let server_ca_path =
        std::env::var("PROXYDB_TLS_SERVER_CA").context("PROXYDB_TLS_SERVER_CA must be set")?;
    let server_name =
        std::env::var("PROXYDB_TLS_SERVER_NAME").unwrap_or_else(|_| "localhost".to_string());

    let mut root_store = rustls::RootCertStore::empty();
    for root in load_certs(&server_ca_path)? {
        root_store
            .add(root)
            .context("adding server CA certificate to trust store")?;
    }

    let client_certs = load_certs(&client_cert_path)?;
    let client_key = load_private_key(&client_key_path)?;

    let config = rustls::ClientConfig::builder()
        .with_root_certificates(root_store)
        .with_client_auth_cert(client_certs, client_key)
        .context("invalid client TLS certificate/key pair")?;

    let domain = ServerName::try_from(server_name).context("invalid PROXYDB_TLS_SERVER_NAME")?;
    let connector = TlsConnector::from(Arc::new(config));

    let stream = TcpStream::connect(server_addr).await?;
    let tls_stream = connector.connect(domain, stream).await?;

    let mut codec_builder = LengthDelimitedCodec::builder();
    codec_builder.max_frame_length(usize::MAX);
    let transport = serde_transport::new(codec_builder.new_framed(tls_stream), Bincode::default());

    Ok(DatabaseProxyClient::new(client::Config::default(), transport).spawn())
}

// ---------------------------------------------------------
// 2. Interactive transaction walkthrough
// ---------------------------------------------------------
// Demonstrates the thing execute_batch can't do: reading a row mid-
// transaction and branching on it before deciding the next statement, using
// the proxydb::client ergonomic wrapper (begin/query/get/select/execute/
// commit/rollback).
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let server_addr = (std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST), 8000);

    println!(
        "⏳ Connecting (mTLS) to proxydb at {}:{}...",
        server_addr.0, server_addr.1
    );
    let raw_client = connect_tls(server_addr).await?;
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
