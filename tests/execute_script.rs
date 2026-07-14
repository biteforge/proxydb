mod common;

use common::spawn_test_server;
use proxydb::ERR_SQL;
use tarpc::context;

#[tokio::test]
async fn runs_a_multi_statement_blob_in_one_call() {
    let (client, _data_dir) = spawn_test_server().await;

    client
        .execute_script(
            context::current(),
            "tenant".to_string(),
            "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT); \
             CREATE INDEX idx_t_name ON t (name); \
             INSERT INTO t (name) VALUES ('seed');"
                .to_string(),
        )
        .await
        .expect("rpc call")
        .expect("script should succeed");

    let result = client
        .execute_query(
            context::current(),
            "tenant".to_string(),
            "SELECT name FROM t;".to_string(),
            vec![],
        )
        .await
        .expect("rpc call")
        .expect("select");

    assert_eq!(
        result.rows,
        vec![vec![proxydb::ProxyValue::Text("seed".to_string())]]
    );
}

#[tokio::test]
async fn surfaces_sql_errors_with_stable_prefix() {
    let (client, _data_dir) = spawn_test_server().await;

    let err = client
        .execute_script(
            context::current(),
            "tenant".to_string(),
            "INSERT INTO does_not_exist VALUES (1);".to_string(),
        )
        .await
        .expect("rpc call")
        .expect_err("should fail");

    assert!(err.starts_with(ERR_SQL), "unexpected error: {err}");
}

#[tokio::test]
async fn rejects_invalid_tenant_id() {
    let (client, _data_dir) = spawn_test_server().await;

    let err = client
        .execute_script(
            context::current(),
            "../evil".to_string(),
            "SELECT 1;".to_string(),
        )
        .await
        .expect("rpc call")
        .expect_err("should reject invalid tenant_id");

    assert!(
        err.starts_with(proxydb::ERR_INVALID_TENANT),
        "unexpected error: {err}"
    );
}
