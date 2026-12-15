// Lean-runtime L1: the limits that keep proxydb inside its budget refuse
// work rather than let the process grow. The result cap, and the in-flight
// cap with its exemption for transaction calls.


use std::time::{Duration, Instant};

use proxydb::{DatabaseProxyClient, ProxyServer, ProxyValue, Tuning, ERR_SQL};
use tarpc::{client, context, server};

fn tuning(f: impl FnOnce(&mut Tuning)) -> Tuning {
    let mut t = Tuning::for_profile(proxydb::Profile::Standard);
    f(&mut t);
    t
}

fn serve(proxy: ProxyServer) -> DatabaseProxyClient {
    let (ct, st) = tarpc::transport::channel::unbounded();
    tokio::spawn(proxydb::serve_connection(server::BaseChannel::with_defaults(st), proxy));
    DatabaseProxyClient::new(client::Config::default(), ct).spawn()
}

fn ctx(secs: u64) -> context::Context {
    let mut c = context::current();
    c.deadline = Instant::now() + Duration::from_secs(secs);
    c
}

// About `kib` KiB of rows: 1 KiB of text per row.
fn rows_sql(kib: usize) -> String {
    format!(
        "WITH RECURSIVE r(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM r WHERE i < {kib}) \
         SELECT i, hex(randomblob(512)) FROM r"
    )
}

#[tokio::test]
async fn a_result_over_the_cap_is_refused_and_one_under_it_is_answered() {
    let dir = tempfile::tempdir().unwrap();
    let proxy = ProxyServer::new(dir.path()).with_tuning(&tuning(|t| t.sqlite.max_result_bytes = 1 << 20));
    let client = serve(proxy);

    let ok = client.execute_query(ctx(30), "t".into(), rows_sql(256), vec![]).await.unwrap().expect("256 KiB fits");
    assert_eq!(ok.rows.len(), 256);

    let err = client.execute_query(ctx(30), "t".into(), rows_sql(4096), vec![]).await.unwrap().expect_err("4 MiB does not");
    assert!(err.starts_with(ERR_SQL) && err.contains("exceeds the 1 MiB limit"), "{err}");
}

#[tokio::test]
async fn a_batch_with_a_result_over_the_cap_rolls_back() {
    let dir = tempfile::tempdir().unwrap();
    let proxy = ProxyServer::new(dir.path()).with_tuning(&tuning(|t| t.sqlite.max_result_bytes = 1 << 20));
    let client = serve(proxy);
    client.execute_script(ctx(30), "t".into(), "CREATE TABLE x (v INTEGER)".into()).await.unwrap().unwrap();

    let err = client
        .execute_batch(ctx(30), "t".into(), vec![("INSERT INTO x VALUES (1)".into(), vec![]), (rows_sql(4096), vec![])])
        .await
        .unwrap()
        .expect_err("the second statement is too big");
    assert!(err.contains("exceeds") && err.contains("statement 2 of 2"), "{err}");
    let n = client.execute_query(ctx(30), "t".into(), "SELECT count(*) FROM x".into(), vec![]).await.unwrap().unwrap();
    assert_eq!(n.rows[0][0], ProxyValue::Integer(0), "the insert was rolled back");
}

#[tokio::test]
async fn a_transaction_read_over_the_cap_fails_and_the_transaction_continues() {
    let dir = tempfile::tempdir().unwrap();
    let proxy = ProxyServer::new(dir.path()).with_tuning(&tuning(|t| t.sqlite.max_result_bytes = 1 << 20));
    let client = serve(proxy);
    client.execute_script(ctx(30), "t".into(), "CREATE TABLE x (v INTEGER)".into()).await.unwrap().unwrap();

    let tx = client.begin_transaction(ctx(30), "t".into()).await.unwrap().unwrap();
    client.tx_execute(ctx(30), tx.clone(), "INSERT INTO x VALUES (1)".into(), vec![]).await.unwrap().unwrap();
    let err = client.tx_query(ctx(30), tx.clone(), rows_sql(4096), vec![]).await.unwrap().expect_err("too big");
    assert!(err.contains("exceeds"), "{err}");
    client.commit_transaction(ctx(30), tx).await.unwrap().expect("the transaction is still usable");
    let n = client.execute_query(ctx(30), "t".into(), "SELECT count(*) FROM x".into(), vec![]).await.unwrap().unwrap();
    assert_eq!(n.rows[0][0], ProxyValue::Integer(1));
}

// Every slot is held by a request waiting on a tenant lock that an open
// transaction holds. The transaction's own calls don't need a slot, so it
// commits, the lock frees, and everything finishes. If they needed one this
// would hang until the deadline: the deadlock serve_connection describes.
#[tokio::test]
async fn transaction_calls_never_wait_for_an_inflight_slot() {
    let dir = tempfile::tempdir().unwrap();
    let proxy = ProxyServer::new(dir.path()).with_tuning(&tuning(|t| t.max_inflight = 2));
    let client = serve(proxy);
    client.execute_script(ctx(30), "t".into(), "CREATE TABLE x (v INTEGER)".into()).await.unwrap().unwrap();

    let tx = client.begin_transaction(ctx(30), "t".into()).await.unwrap().unwrap();
    // Two writers take both slots and wait on the tenant's lock; a third
    // request queues for a slot behind them.
    let waiting: Vec<_> = (0..3)
        .map(|i| {
            let c = client.clone();
            tokio::spawn(async move { c.execute(ctx(20), "t".into(), format!("INSERT INTO x VALUES ({})", 10 + i), vec![]).await })
        })
        .collect();
    tokio::time::sleep(Duration::from_millis(200)).await;

    let started = Instant::now();
    client.tx_execute(ctx(20), tx.clone(), "INSERT INTO x VALUES (1)".into(), vec![]).await.unwrap().unwrap();
    client.commit_transaction(ctx(20), tx).await.unwrap().unwrap();
    for w in waiting {
        w.await.unwrap().unwrap().expect("each waiting write runs once the lock frees");
    }
    assert!(started.elapsed() < Duration::from_secs(5), "no deadlock: {:?}", started.elapsed());
    let n = client.execute_query(ctx(30), "t".into(), "SELECT count(*) FROM x".into(), vec![]).await.unwrap().unwrap();
    assert_eq!(n.rows[0][0], ProxyValue::Integer(4));
}

#[tokio::test]
async fn with_no_cap_nothing_queues() {
    let dir = tempfile::tempdir().unwrap();
    let proxy = ProxyServer::new(dir.path()).with_tuning(&tuning(|t| t.max_inflight = 0));
    let client = serve(proxy);
    let calls: Vec<_> = (0..50)
        .map(|_| {
            let c = client.clone();
            tokio::spawn(async move { c.execute_query(ctx(20), "t".into(), "SELECT 1".into(), vec![]).await })
        })
        .collect();
    for c in calls {
        c.await.unwrap().unwrap().unwrap();
    }
}

// The cap counts a batch's results together: the reply must fit the frame
// limit derived from it.
#[tokio::test]
async fn a_batch_whose_results_add_up_past_the_cap_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let proxy = ProxyServer::new(dir.path()).with_tuning(&tuning(|t| t.sqlite.max_result_bytes = 1 << 20));
    let client = serve(proxy);
    // Three statements of ~600 KiB each: each fits alone, not together.
    let err = client
        .execute_batch(ctx(30), "t".into(), (0..3).map(|_| (rows_sql(600), vec![])).collect())
        .await
        .unwrap()
        .expect_err("1.8 MiB in total");
    assert!(err.contains("exceeds") && err.contains("statement 2 of 3"), "{err}");
}

// The `small` profile sends sorts to temporary files: a sort far bigger
// than the page cache still answers, in order.
#[tokio::test]
async fn a_sort_bigger_than_the_cache_spills_to_a_file_and_answers() {
    let dir = tempfile::tempdir().unwrap();
    let proxy = ProxyServer::new(dir.path()).with_tuning(&tuning(|t| {
        t.sqlite.temp_store_file = true;
        t.sqlite.cache_kb = 64;
    }));
    let client = serve(proxy);
    let sql = "WITH RECURSIVE r(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM r WHERE i < 50000) \
               SELECT i FROM r ORDER BY hex(randomblob(200)) || i LIMIT 3";
    let rs = client.execute_query(ctx(60), "t".into(), sql.into(), vec![]).await.unwrap().expect("sorted");
    assert_eq!(rs.rows.len(), 3);
}
