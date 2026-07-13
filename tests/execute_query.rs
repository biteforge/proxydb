mod common;

use common::spawn_test_server;
use proxydb::ERR_INVALID_TENANT;
use tarpc::context;

#[tokio::test]
async fn round_trips_basic_query() {
    let (client, _data_dir) = spawn_test_server().await;

    client
        .execute_query(
            context::current(),
            "test_tenant".to_string(),
            "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT);".to_string(),
        )
        .await
        .expect("rpc call")
        .expect("create table");

    client
        .execute_query(
            context::current(),
            "test_tenant".to_string(),
            "INSERT INTO t (name) VALUES ('alice');".to_string(),
        )
        .await
        .expect("rpc call")
        .expect("insert");

    let result = client
        .execute_query(
            context::current(),
            "test_tenant".to_string(),
            "SELECT name FROM t;".to_string(),
        )
        .await
        .expect("rpc call")
        .expect("select");

    assert_eq!(result.columns, vec!["name".to_string()]);
    assert_eq!(result.rows, vec![vec!["alice".to_string()]]);
}

#[tokio::test]
async fn rejects_path_traversal_tenant_id() {
    let (client, _data_dir) = spawn_test_server().await;

    let err = client
        .execute_query(
            context::current(),
            "../evil".to_string(),
            "SELECT 1;".to_string(),
        )
        .await
        .expect("rpc call")
        .expect_err("should reject invalid tenant_id");

    assert!(
        err.starts_with(ERR_INVALID_TENANT),
        "unexpected error: {err}"
    );
}

#[tokio::test]
async fn rejects_empty_tenant_id() {
    let (client, _data_dir) = spawn_test_server().await;

    let err = client
        .execute_query(context::current(), String::new(), "SELECT 1;".to_string())
        .await
        .expect("rpc call")
        .expect_err("should reject empty tenant_id");

    assert!(
        err.starts_with(ERR_INVALID_TENANT),
        "unexpected error: {err}"
    );
}

#[tokio::test]
async fn surfaces_sql_errors_with_stable_prefix() {
    let (client, _data_dir) = spawn_test_server().await;

    let err = client
        .execute_query(
            context::current(),
            "test_tenant".to_string(),
            "SELECT * FROM does_not_exist;".to_string(),
        )
        .await
        .expect("rpc call")
        .expect_err("should fail");

    assert!(err.starts_with(proxydb::ERR_SQL), "unexpected error: {err}");
}
