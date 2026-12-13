// Lean-runtime L5: client::Connection over several channels. Calls go to
// the least busy live channel, each channel is redialled on its own, and one
// going down never fails calls on the others.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use proxydb::client::{Connection, ProxyClient};
use proxydb::{DatabaseProxyClient, ProxyServer, ProxyValue};
use tarpc::{client, context, server};

struct Pool {
    conn: Connection,
    // The server task of every channel dialled, in order.
    serving: Arc<Mutex<Vec<tokio::task::JoinHandle<()>>>>,
    // While set, dialling fails: a channel that goes down stays down.
    refuse: Arc<AtomicBool>,
    dials: Arc<AtomicUsize>,
    server: ProxyServer,
    _dir: tempfile::TempDir,
}

async fn pool(k: usize) -> Pool {
    let dir = tempfile::tempdir().unwrap();
    let server = ProxyServer::new(dir.path());
    let serving = Arc::new(Mutex::new(Vec::new()));
    let refuse = Arc::new(AtomicBool::new(false));
    let dials = Arc::new(AtomicUsize::new(0));
    let (s, sv, rf, d) = (server.clone(), serving.clone(), refuse.clone(), dials.clone());
    let conn = Connection::with_dialer_pool(
        Arc::new(move || {
            let (server, serving, refuse, dials) = (s.clone(), sv.clone(), rf.clone(), d.clone());
            Box::pin(async move {
                if refuse.load(Ordering::SeqCst) {
                    anyhow::bail!("refused");
                }
                dials.fetch_add(1, Ordering::SeqCst);
                let (ct, st) = tarpc::transport::channel::unbounded();
                serving.lock().unwrap().push(tokio::spawn(proxydb::serve_connection(server::BaseChannel::with_defaults(st), server)));
                let new = DatabaseProxyClient::new(client::Config::default(), ct);
                let dispatch = new.dispatch;
                Ok((new.client, Box::pin(async move {
                    let _ = dispatch.await;
                }) as std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>))
            })
        }),
        k,
    )
    .await
    .unwrap();
    Pool { conn, serving, refuse, dials, server, _dir: dir }
}

const SLOW: &str = "WITH RECURSIVE r(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM r WHERE i < 1500000) SELECT sum(i) FROM r";

#[tokio::test]
async fn calls_spread_over_the_least_busy_channels() {
    let p = pool(3).await;
    assert_eq!(p.dials.load(Ordering::SeqCst), 3);
    // Three slow reads at once, each on its own tenant so none waits for
    // another's lock: one per channel, not three on the first.
    let calls: Vec<_> = (0..3)
        .map(|i| {
            let c = ProxyClient::on(&p.conn, format!("t{i}"));
            tokio::spawn(async move { c.query(SLOW, &[]).await })
        })
        .collect();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(p.conn.busy(), vec![1, 1, 1]);
    for c in calls {
        c.await.unwrap().unwrap();
    }
    assert_eq!(p.conn.busy(), vec![0, 0, 0], "every lease was returned");
}

#[tokio::test]
async fn a_channel_that_stays_down_fails_no_call_on_the_others() {
    let p = pool(2).await;
    let c = ProxyClient::on(&p.conn, "t");
    c.execute_script("CREATE TABLE n (v INTEGER)").await.unwrap();
    // The first channel goes down and can't be redialled.
    p.refuse.store(true, Ordering::SeqCst);
    p.serving.lock().unwrap()[0].abort();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let start = Instant::now();
    for i in 0..20 {
        c.execute("INSERT INTO n VALUES (?)", &[ProxyValue::Integer(i)]).await.expect("the live channel takes it");
    }
    assert!(start.elapsed() < Duration::from_secs(2), "no call waited for the dead channel");
    let rs = c.query("SELECT count(*) FROM n", &[]).await.unwrap();
    assert_eq!(rs.rows[0][0], ProxyValue::Integer(20));
    // And once it may, the dead one comes back by itself.
    p.refuse.store(false, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!(p.dials.load(Ordering::SeqCst), 3, "redialled");
}

#[tokio::test]
async fn with_every_channel_down_a_call_waits_for_the_first_back() {
    let p = pool(2).await;
    let c = ProxyClient::on(&p.conn, "t");
    for task in p.serving.lock().unwrap().iter() {
        task.abort();
    }
    let rs = c.query("SELECT 1", &[]).await.expect("waited for a redial");
    assert_eq!(rs.rows[0][0], ProxyValue::Integer(1));
}

// The server keeps transactions in one map, not per channel: one that
// began on one channel can go on and commit on another.
#[tokio::test]
async fn a_transaction_can_move_between_channels() {
    let p = pool(1).await;
    let direct = |srv: &ProxyServer| {
        let (ct, st) = tarpc::transport::channel::unbounded();
        tokio::spawn(proxydb::serve_connection(server::BaseChannel::with_defaults(st), srv.clone()));
        DatabaseProxyClient::new(client::Config::default(), ct).spawn()
    };
    let (a, b) = (direct(&p.server), direct(&p.server));
    a.execute_script(context::current(), "t".into(), "CREATE TABLE n (v INTEGER)".into()).await.unwrap().unwrap();
    let tx = a.begin_transaction(context::current(), "t".into()).await.unwrap().unwrap();
    b.tx_execute(context::current(), tx.clone(), "INSERT INTO n VALUES (1)".into(), vec![]).await.unwrap().unwrap();
    b.commit_transaction(context::current(), tx).await.unwrap().unwrap();
    let rs = a.execute_query(context::current(), "t".into(), "SELECT count(*) FROM n".into(), vec![]).await.unwrap().unwrap();
    assert_eq!(rs.rows[0][0], ProxyValue::Integer(1));
}
