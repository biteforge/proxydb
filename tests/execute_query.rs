mod common;

use common::spawn_test_server;
use proxydb::{ERR_INVALID_TENANT, ERR_SQL, ProxyValue};
use tarpc::context;

#[tokio::test]
async fn round_trips_basic_query() {
    let (client, _data_dir) = spawn_test_server().await;

    client
        .execute_query(
            context::current(),
            "test_tenant".to_string(),
            "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT);".to_string(),
            vec![],
        )
        .await
        .expect("rpc call")
        .expect("create table");

    client
        .execute_query(
            context::current(),
            "test_tenant".to_string(),
            "INSERT INTO t (name) VALUES ('alice');".to_string(),
            vec![],
        )
        .await
        .expect("rpc call")
        .expect("insert");

    let result = client
        .execute_query(
            context::current(),
            "test_tenant".to_string(),
            "SELECT name FROM t;".to_string(),
            vec![],
        )
        .await
        .expect("rpc call")
        .expect("select");

    assert_eq!(result.columns, vec!["name".to_string()]);
    assert_eq!(
        result.rows,
        vec![vec![ProxyValue::Text("alice".to_string())]]
    );
}

#[tokio::test]
async fn round_trips_bound_parameters() {
    let (client, _data_dir) = spawn_test_server().await;

    client
        .execute_query(
            context::current(),
            "test_tenant".to_string(),
            "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT, score REAL);".to_string(),
            vec![],
        )
        .await
        .expect("rpc call")
        .expect("create table");

    client
        .execute_query(
            context::current(),
            "test_tenant".to_string(),
            "INSERT INTO t (name, score) VALUES (?, ?);".to_string(),
            vec![ProxyValue::Text("alice".to_string()), ProxyValue::Real(9.5)],
        )
        .await
        .expect("rpc call")
        .expect("parameterized insert");

    let result = client
        .execute_query(
            context::current(),
            "test_tenant".to_string(),
            "SELECT name, score FROM t WHERE name = ?;".to_string(),
            vec![ProxyValue::Text("alice".to_string())],
        )
        .await
        .expect("rpc call")
        .expect("parameterized select");

    assert_eq!(
        result.rows,
        vec![vec![
            ProxyValue::Text("alice".to_string()),
            ProxyValue::Real(9.5)
        ]]
    );
}

#[tokio::test]
async fn null_and_empty_string_round_trip_distinctly() {
    let (client, _data_dir) = spawn_test_server().await;

    client
        .execute_query(
            context::current(),
            "test_tenant".to_string(),
            "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, b TEXT);".to_string(),
            vec![],
        )
        .await
        .expect("rpc call")
        .expect("create table");

    client
        .execute_query(
            context::current(),
            "test_tenant".to_string(),
            "INSERT INTO t (a, b) VALUES (?, ?);".to_string(),
            vec![ProxyValue::Null, ProxyValue::Text(String::new())],
        )
        .await
        .expect("rpc call")
        .expect("insert null and empty string");

    let result = client
        .execute_query(
            context::current(),
            "test_tenant".to_string(),
            "SELECT a, b FROM t;".to_string(),
            vec![],
        )
        .await
        .expect("rpc call")
        .expect("select");

    assert_eq!(
        result.rows,
        vec![vec![ProxyValue::Null, ProxyValue::Text(String::new())]],
        "NULL and an empty string must round-trip as distinct values"
    );
}

#[tokio::test]
async fn rejects_path_traversal_tenant_id() {
    let (client, _data_dir) = spawn_test_server().await;

    let err = client
        .execute_query(
            context::current(),
            "../evil".to_string(),
            "SELECT 1;".to_string(),
            vec![],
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
        .execute_query(
            context::current(),
            String::new(),
            "SELECT 1;".to_string(),
            vec![],
        )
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
            vec![],
        )
        .await
        .expect("rpc call")
        .expect_err("should fail");

    assert!(err.starts_with(proxydb::ERR_SQL), "unexpected error: {err}");
}

// `INSERT … RETURNING` rides execute_query; a constraint it hits is reported
// on the first step and must come back as an error, not an empty result.
#[tokio::test]
async fn a_failed_insert_returning_is_an_error() {
    let (client, _data_dir) = spawn_test_server().await;
    let run = |sql: &str| client.execute_query(context::current(), "tenant".to_string(), sql.to_string(), vec![]);
    run("CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT UNIQUE);").await.expect("rpc call").expect("create");
    run("INSERT INTO t (name) VALUES ('a') RETURNING id;").await.expect("rpc call").expect("first insert");

    let err = run("INSERT INTO t (name) VALUES ('a') RETURNING id;")
        .await
        .expect("rpc call")
        .expect_err("the duplicate must fail");
    assert!(err.starts_with(ERR_SQL) && err.contains("UNIQUE"), "unexpected error: {err}");
}
