mod common;

use common::{spawn_test_server, spawn_test_server_with_handle};
use proxydb::client::ProxyClient;
use proxydb::{ERR_TX_NOT_FOUND, ProxyValue};
use std::time::Duration;
use tarpc::context;

async fn create_table(client: &proxydb::DatabaseProxyClient, tenant: &str) {
    client
        .execute_query(
            context::current(),
            tenant.to_string(),
            "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT);".to_string(),
            vec![],
        )
        .await
        .expect("rpc call")
        .expect("create table");
}

async fn row_count(client: &proxydb::DatabaseProxyClient, tenant: &str) -> i64 {
    let result = client
        .execute_query(
            context::current(),
            tenant.to_string(),
            "SELECT COUNT(*) FROM t;".to_string(),
            vec![],
        )
        .await
        .expect("rpc call")
        .expect("select count");
    result.rows[0][0].as_i64().expect("count is an integer")
}

#[tokio::test]
async fn commit_persists_writes() {
    let (client, _data_dir) = spawn_test_server().await;
    create_table(&client, "tenant").await;

    let tx_id = client
        .begin_transaction(context::current(), "tenant".to_string())
        .await
        .expect("rpc call")
        .expect("begin transaction");

    client
        .tx_execute(
            context::current(),
            tx_id.clone(),
            "INSERT INTO t (name) VALUES ('a');".to_string(),
            vec![],
        )
        .await
        .expect("rpc call")
        .expect("insert inside transaction");

    client
        .commit_transaction(context::current(), tx_id)
        .await
        .expect("rpc call")
        .expect("commit");

    assert_eq!(row_count(&client, "tenant").await, 1);
}

#[tokio::test]
async fn rollback_discards_writes() {
    let (client, _data_dir) = spawn_test_server().await;
    create_table(&client, "tenant").await;

    let tx_id = client
        .begin_transaction(context::current(), "tenant".to_string())
        .await
        .expect("rpc call")
        .expect("begin transaction");

    client
        .tx_execute(
            context::current(),
            tx_id.clone(),
            "INSERT INTO t (name) VALUES ('should-not-persist');".to_string(),
            vec![],
        )
        .await
        .expect("rpc call")
        .expect("insert inside transaction");

    client
        .rollback_transaction(context::current(), tx_id)
        .await
        .expect("rpc call")
        .expect("rollback");

    assert_eq!(row_count(&client, "tenant").await, 0);
}

#[tokio::test]
async fn tx_query_sees_own_uncommitted_writes() {
    let (client, _data_dir) = spawn_test_server().await;
    create_table(&client, "tenant").await;

    let tx_id = client
        .begin_transaction(context::current(), "tenant".to_string())
        .await
        .expect("rpc call")
        .expect("begin transaction");

    client
        .tx_execute(
            context::current(),
            tx_id.clone(),
            "INSERT INTO t (name) VALUES ('a');".to_string(),
            vec![],
        )
        .await
        .expect("rpc call")
        .expect("insert inside transaction");

    let result = client
        .tx_query(
            context::current(),
            tx_id.clone(),
            "SELECT COUNT(*) FROM t;".to_string(),
            vec![],
        )
        .await
        .expect("rpc call")
        .expect("select inside transaction");
    assert_eq!(result.rows[0][0], ProxyValue::Integer(1));

    client
        .rollback_transaction(context::current(), tx_id)
        .await
        .expect("rpc call")
        .expect("rollback");
}

#[tokio::test]
async fn tx_query_and_tx_execute_accept_bound_parameters() {
    let (client, _data_dir) = spawn_test_server().await;
    create_table(&client, "tenant").await;

    let tx_id = client
        .begin_transaction(context::current(), "tenant".to_string())
        .await
        .expect("rpc call")
        .expect("begin transaction");

    client
        .tx_execute(
            context::current(),
            tx_id.clone(),
            "INSERT INTO t (name) VALUES (?);".to_string(),
            vec![ProxyValue::Text("a".to_string())],
        )
        .await
        .expect("rpc call")
        .expect("parameterized insert inside transaction");

    let result = client
        .tx_query(
            context::current(),
            tx_id.clone(),
            "SELECT name FROM t WHERE name = ?;".to_string(),
            vec![ProxyValue::Text("a".to_string())],
        )
        .await
        .expect("rpc call")
        .expect("parameterized select inside transaction");
    assert_eq!(result.rows, vec![vec![ProxyValue::Text("a".to_string())]]);

    client
        .commit_transaction(context::current(), tx_id)
        .await
        .expect("rpc call")
        .expect("commit");
}

#[tokio::test]
async fn open_transaction_does_not_block_other_tenants() {
    let (client, _data_dir) = spawn_test_server().await;
    create_table(&client, "tenant_a").await;
    create_table(&client, "tenant_b").await;

    let tx_id = client
        .begin_transaction(context::current(), "tenant_a".to_string())
        .await
        .expect("rpc call")
        .expect("begin transaction");

    // tenant_b's connection lock is independent of tenant_a's, so this must
    // complete promptly even with tenant_a's transaction still open — it
    // would hang until timeout if the per-tenant lock were actually global.
    let insert = tokio::time::timeout(
        Duration::from_secs(5),
        client.execute_query(
            context::current(),
            "tenant_b".to_string(),
            "INSERT INTO t (name) VALUES ('b');".to_string(),
            vec![],
        ),
    )
    .await
    .expect("tenant_b request should not be blocked by tenant_a's open transaction")
    .expect("rpc call");
    insert.expect("insert into tenant_b");

    client
        .rollback_transaction(context::current(), tx_id)
        .await
        .expect("rpc call")
        .expect("rollback");
}

#[tokio::test]
async fn unknown_tx_id_errors() {
    let (client, _data_dir) = spawn_test_server().await;

    let bogus = "not-a-real-tx-id".to_string();

    let err = client
        .tx_query(
            context::current(),
            bogus.clone(),
            "SELECT 1;".to_string(),
            vec![],
        )
        .await
        .expect("rpc call")
        .expect_err("tx_query on unknown tx_id should fail");
    assert!(err.starts_with(ERR_TX_NOT_FOUND), "unexpected error: {err}");

    let err = client
        .commit_transaction(context::current(), bogus.clone())
        .await
        .expect("rpc call")
        .expect_err("commit on unknown tx_id should fail");
    assert!(err.starts_with(ERR_TX_NOT_FOUND), "unexpected error: {err}");

    let err = client
        .rollback_transaction(context::current(), bogus)
        .await
        .expect("rpc call")
        .expect_err("rollback on unknown tx_id should fail");
    assert!(err.starts_with(ERR_TX_NOT_FOUND), "unexpected error: {err}");
}

#[tokio::test]
async fn commit_after_commit_errors() {
    let (client, _data_dir) = spawn_test_server().await;
    create_table(&client, "tenant").await;

    let tx_id = client
        .begin_transaction(context::current(), "tenant".to_string())
        .await
        .expect("rpc call")
        .expect("begin transaction");

    client
        .commit_transaction(context::current(), tx_id.clone())
        .await
        .expect("rpc call")
        .expect("first commit");

    let err = client
        .commit_transaction(context::current(), tx_id)
        .await
        .expect("rpc call")
        .expect_err("second commit on the same tx_id should fail");
    assert!(err.starts_with(ERR_TX_NOT_FOUND), "unexpected error: {err}");
}

#[tokio::test]
async fn expired_transaction_is_force_rolled_back() {
    let (client, proxy, _data_dir) = spawn_test_server_with_handle().await;
    create_table(&client, "tenant").await;

    let tx_id = client
        .begin_transaction(context::current(), "tenant".to_string())
        .await
        .expect("rpc call")
        .expect("begin transaction");

    client
        .tx_execute(
            context::current(),
            tx_id.clone(),
            "INSERT INTO t (name) VALUES ('should-not-persist');".to_string(),
            vec![],
        )
        .await
        .expect("rpc call")
        .expect("insert inside transaction");

    // A zero timeout means "anything not touched in the last 0ms", i.e.
    // force-expire everything currently open.
    let expired = proxy.evict_expired_transactions(Duration::ZERO).await;
    assert_eq!(expired, 1);
    assert_eq!(proxy.open_transaction_count(), 0);

    // The tenant lock the transaction was holding is now free — this must
    // complete promptly, not hang, and the insert must not have persisted.
    tokio::time::timeout(Duration::from_secs(5), async {
        assert_eq!(row_count(&client, "tenant").await, 0);
    })
    .await
    .expect("tenant lock should have been released by the expired transaction");

    let err = client
        .tx_query(context::current(), tx_id, "SELECT 1;".to_string(), vec![])
        .await
        .expect("rpc call")
        .expect_err("expired tx_id should no longer be usable");
    assert!(err.starts_with(ERR_TX_NOT_FOUND), "unexpected error: {err}");
}

#[tokio::test]
async fn execute_returns_rows_affected_and_last_insert_rowid() {
    let (client, _data_dir) = spawn_test_server().await;
    create_table(&client, "tenant").await;

    let insert = client
        .execute(
            context::current(),
            "tenant".to_string(),
            "INSERT INTO t (name) VALUES ('a');".to_string(),
            vec![],
        )
        .await
        .expect("rpc call")
        .expect("insert");
    assert_eq!(insert.rows_affected, 1);
    assert!(insert.last_insert_rowid > 0);

    let update = client
        .execute(
            context::current(),
            "tenant".to_string(),
            "UPDATE t SET name = 'b' WHERE name = 'a';".to_string(),
            vec![],
        )
        .await
        .expect("rpc call")
        .expect("update");
    assert_eq!(update.rows_affected, 1);
}

#[tokio::test]
async fn tx_execute_returns_rows_affected_and_last_insert_rowid() {
    let (client, _data_dir) = spawn_test_server().await;
    create_table(&client, "tenant").await;

    let tx_id = client
        .begin_transaction(context::current(), "tenant".to_string())
        .await
        .expect("rpc call")
        .expect("begin transaction");

    let insert = client
        .tx_execute(
            context::current(),
            tx_id.clone(),
            "INSERT INTO t (name) VALUES ('a');".to_string(),
            vec![],
        )
        .await
        .expect("rpc call")
        .expect("insert inside transaction");
    assert_eq!(insert.rows_affected, 1);
    assert!(insert.last_insert_rowid > 0);

    client
        .commit_transaction(context::current(), tx_id)
        .await
        .expect("rpc call")
        .expect("commit");
}

#[tokio::test]
async fn proxy_client_ergonomic_wrapper_commit_and_rollback() {
    let (raw_client, _data_dir) = spawn_test_server().await;
    let client = ProxyClient::new(raw_client, "tenant");

    client
        .execute("CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT);", &[])
        .await
        .expect("create table");

    // Commit path: a write inside the transaction is visible to a read on
    // the same transaction before commit, and to the outer client after.
    let tx = client.begin().await.expect("begin");
    tx.execute("INSERT INTO t (name) VALUES (?);", &[ProxyValue::from("a")])
        .await
        .expect("insert inside transaction");
    let seen_inside = tx
        .get(
            "SELECT name FROM t WHERE name = ?;",
            &[ProxyValue::from("a")],
        )
        .await
        .expect("get inside transaction");
    assert_eq!(
        seen_inside.expect("row visible inside tx").get("name"),
        Some(&ProxyValue::Text("a".to_string()))
    );
    tx.commit().await.expect("commit");

    let row = client
        .get(
            "SELECT name FROM t WHERE name = ?;",
            &[ProxyValue::from("a")],
        )
        .await
        .expect("get after commit")
        .expect("row should exist after commit");
    assert_eq!(row.get("name"), Some(&ProxyValue::Text("a".to_string())));

    // Rollback path: the write never becomes visible outside the
    // transaction.
    let tx = client.begin().await.expect("begin");
    tx.execute("INSERT INTO t (name) VALUES (?);", &[ProxyValue::from("b")])
        .await
        .expect("insert inside transaction");
    tx.rollback().await.expect("rollback");

    let row = client
        .get(
            "SELECT name FROM t WHERE name = ?;",
            &[ProxyValue::from("b")],
        )
        .await
        .expect("get after rollback");
    assert!(row.is_none(), "rolled-back insert should not be visible");

    let rows = client
        .select("SELECT name FROM t;", &[])
        .await
        .expect("select all");
    assert_eq!(rows.len(), 1);
}

/// One client connection carries many callers (works-server multiplexes every
/// HTTP request over one channel). A caller that queries a tenant while another
/// caller on the *same connection* holds a transaction on it must wait for that
/// transaction — and must not stop the transaction's own statements from
/// running. Served one request at a time, the query blocked the channel, the
/// transaction's next statement queued behind it, and both stalled until the
/// idle-transaction sweep rolled the transaction back.
#[tokio::test]
async fn a_query_waiting_on_a_transaction_does_not_block_that_transaction() {
    // Without readers (lean-runtime L4), so the query does wait for the lock:
    // with them it would read beside the transaction instead.
    let (client, _proxy, _data_dir) = common::spawn_test_server_with(|t| t.sqlite.readers = 0).await;
    create_table(&client, "tenant").await;

    let tx_id = client
        .begin_transaction(context::current(), "tenant".to_string())
        .await
        .expect("rpc call")
        .expect("begin transaction");
    client
        .tx_execute(context::current(), tx_id.clone(), "INSERT INTO t (name) VALUES ('a');".to_string(), vec![])
        .await
        .expect("rpc call")
        .expect("insert in tx");

    // Another caller, same connection, same tenant: it has to wait for the lock.
    let waiting = tokio::spawn({
        let client = client.clone();
        async move { row_count(&client, "tenant").await }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!waiting.is_finished(), "the query must wait for the open transaction");

    // The transaction carries on and commits promptly despite the waiting query.
    let finish = async {
        client
            .tx_execute(context::current(), tx_id.clone(), "INSERT INTO t (name) VALUES ('b');".to_string(), vec![])
            .await
            .expect("rpc call")
            .expect("second insert in tx");
        client.commit_transaction(context::current(), tx_id.clone()).await.expect("rpc call").expect("commit");
    };
    tokio::time::timeout(Duration::from_secs(3), finish)
        .await
        .expect("the transaction was blocked behind a query waiting on it");

    // Then the waiting query runs, and sees the committed rows.
    let seen = tokio::time::timeout(Duration::from_secs(3), waiting).await.expect("the query finished").expect("task");
    assert_eq!(seen, 2);
}
