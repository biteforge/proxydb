mod common;

use common::spawn_test_server;
use proxydb::{ERR_SQL, ProxyValue};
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
async fn commits_all_statements_atomically() {
    let (client, _data_dir) = spawn_test_server().await;
    create_table(&client, "tenant").await;

    let batch = client
        .execute_batch(
            context::current(),
            "tenant".to_string(),
            vec![
                ("INSERT INTO t (name) VALUES ('a');".to_string(), vec![]),
                ("INSERT INTO t (name) VALUES ('b');".to_string(), vec![]),
            ],
        )
        .await
        .expect("rpc call")
        .expect("batch should succeed");

    assert_eq!(batch.results.len(), 2);
    assert_eq!(row_count(&client, "tenant").await, 2);
}

#[tokio::test]
async fn commits_bound_parameters_atomically() {
    let (client, _data_dir) = spawn_test_server().await;
    create_table(&client, "tenant").await;

    let batch = client
        .execute_batch(
            context::current(),
            "tenant".to_string(),
            vec![
                (
                    "INSERT INTO t (name) VALUES (?);".to_string(),
                    vec![ProxyValue::Text("a".to_string())],
                ),
                (
                    "INSERT INTO t (name) VALUES (?);".to_string(),
                    vec![ProxyValue::Text("b".to_string())],
                ),
            ],
        )
        .await
        .expect("rpc call")
        .expect("batch should succeed");

    assert_eq!(batch.results.len(), 2);
    assert_eq!(row_count(&client, "tenant").await, 2);
}

#[tokio::test]
async fn rolls_back_whole_batch_on_failure() {
    let (client, _data_dir) = spawn_test_server().await;
    create_table(&client, "tenant").await;

    let err = client
        .execute_batch(
            context::current(),
            "tenant".to_string(),
            vec![
                (
                    "INSERT INTO t (name) VALUES ('should-be-rolled-back');".to_string(),
                    vec![],
                ),
                ("INSERT INTO not_a_table VALUES (1);".to_string(), vec![]),
            ],
        )
        .await
        .expect("rpc call")
        .expect_err("batch should fail");

    assert!(err.starts_with(ERR_SQL), "unexpected error: {err}");
    assert!(
        err.contains("statement 2 of 2"),
        "error should identify the failing statement: {err}"
    );

    assert_eq!(
        row_count(&client, "tenant").await,
        0,
        "the first statement's insert should have been rolled back too"
    );
}

#[tokio::test]
async fn empty_batch_is_a_no_op() {
    let (client, _data_dir) = spawn_test_server().await;

    let batch = client
        .execute_batch(context::current(), "tenant".to_string(), vec![])
        .await
        .expect("rpc call")
        .expect("empty batch should succeed");

    assert!(batch.results.is_empty());
}

#[tokio::test]
async fn rejects_invalid_tenant_id() {
    let (client, _data_dir) = spawn_test_server().await;

    let err = client
        .execute_batch(
            context::current(),
            "../evil".to_string(),
            vec![("SELECT 1;".to_string(), vec![])],
        )
        .await
        .expect("rpc call")
        .expect_err("should reject invalid tenant_id");

    assert!(
        err.starts_with(proxydb::ERR_INVALID_TENANT),
        "unexpected error: {err}"
    );
}

// A statement that fails while running (a constraint), not while being
// prepared: libsql reports it on the first step, which used to end the
// result loop as if there were no rows, so the batch committed around it.
#[tokio::test]
async fn rolls_back_whole_batch_on_a_constraint_failure() {
    let (client, _data_dir) = spawn_test_server().await;
    create_table(&client, "tenant").await;
    client
        .execute_query(
            context::current(),
            "tenant".to_string(),
            "CREATE UNIQUE INDEX t_name ON t (name);".to_string(),
            vec![],
        )
        .await
        .expect("rpc call")
        .expect("create index");

    let err = client
        .execute_batch(
            context::current(),
            "tenant".to_string(),
            vec![
                ("INSERT INTO t (name) VALUES ('a');".to_string(), vec![]),
                ("INSERT INTO t (name) VALUES ('a');".to_string(), vec![]),
            ],
        )
        .await
        .expect("rpc call")
        .expect_err("the duplicate must fail the batch");

    assert!(err.starts_with(ERR_SQL), "unexpected error: {err}");
    assert!(err.contains("UNIQUE"), "error should carry SQLite's reason: {err}");
    assert!(err.contains("statement 2 of 2"), "error should identify the failing statement: {err}");
    assert_eq!(row_count(&client, "tenant").await, 0, "the first insert should have been rolled back");
}
