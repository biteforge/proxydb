// client::Connection survives the server closing its channel (docs/plan/
// postgres.md Phase 4: services used to fail every call after a proxydb
// restart until they were restarted too). No network: the dialer opens an
// in-memory tarpc channel to a ProxyServer, and the test can kill the
// server's side of the current one.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use proxydb::client::{Connection, ProxyClient};
use proxydb::{DatabaseProxyClient, ProxyServer, ProxyValue};
use tarpc::{client, server};

struct Harness {
    conn: Connection,
    // The server task of the channel open now, and how many have been opened.
    serving: Arc<Mutex<(Option<tokio::task::JoinHandle<()>>, usize)>>,
    _dir: tempfile::TempDir,
}

async fn harness() -> Harness {
    let dir = tempfile::tempdir().unwrap();
    let server = ProxyServer::new(dir.path());
    let serving = Arc::new(Mutex::new((None, 0)));
    let s = serving.clone();
    let conn = Connection::with_dialer(Arc::new(move || {
        let (server, serving) = (server.clone(), s.clone());
        Box::pin(async move {
            let (ct, st) = tarpc::transport::channel::unbounded();
            let task = tokio::spawn(proxydb::serve_connection(server::BaseChannel::with_defaults(st), server));
            let mut g = serving.lock().unwrap();
            g.0 = Some(task);
            g.1 += 1;
            let new = DatabaseProxyClient::new(client::Config::default(), ct);
            let dispatch = new.dispatch;
            Ok((new.client, Box::pin(async move {
                let _ = dispatch.await;
            }) as std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>))
        })
    }))
    .await
    .unwrap();
    Harness { conn, serving, _dir: dir }
}

impl Harness {
    /// What a proxydb restart does to a client: its channel ends.
    fn kill_channel(&self) {
        if let Some(task) = self.serving.lock().unwrap().0.take() {
            task.abort();
        }
    }

    fn dials(&self) -> usize {
        self.serving.lock().unwrap().1
    }

    /// A restart as a service lives it: the channel ends, and a moment later
    /// the handle has noticed and dialled again.
    async fn restart(&self) {
        let before = self.dials();
        self.kill_channel();
        self.wait_for_dials(before + 1).await;
    }

    async fn wait_for_dials(&self, n: usize) {
        for _ in 0..200 {
            if self.dials() >= n {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!("the handle never redialled");
    }
}

async fn count(db: &ProxyClient) -> i64 {
    match db.query("SELECT count(*) FROM n", &[]).await.unwrap().rows[0][0] {
        ProxyValue::Integer(n) => n,
        ref other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn after_a_restart_writes_work_again() {
    let h = harness().await;
    let db = ProxyClient::on(&h.conn, "t1");
    db.execute_script("CREATE TABLE n (v INTEGER)").await.unwrap();
    db.execute("INSERT INTO n VALUES (?)", &[ProxyValue::Integer(1)]).await.unwrap();

    h.restart().await;
    db.execute("INSERT INTO n VALUES (?)", &[ProxyValue::Integer(2)]).await.expect("the write goes on the new channel");
    assert_eq!(count(&db).await, 2, "both rows, one on each channel");
    assert_eq!(h.dials(), 2);
}

#[tokio::test]
async fn it_redials_every_time_and_transactions_work_afterwards() {
    let h = harness().await;
    let db = ProxyClient::on(&h.conn, "t2");
    db.execute_script("CREATE TABLE n (v INTEGER)").await.unwrap();
    for i in 0..3 {
        h.restart().await;
        let tx = db.begin().await.expect("begin on the new channel");
        tx.execute("INSERT INTO n VALUES (?)", &[ProxyValue::Integer(i)]).await.unwrap();
        tx.commit().await.unwrap();
    }
    assert_eq!(count(&db).await, 3);
    assert_eq!(h.dials(), 4);
}

#[tokio::test]
async fn a_read_caught_by_the_closing_channel_is_sent_again() {
    let h = harness().await;
    let db = ProxyClient::on(&h.conn, "t4");
    db.execute_script("CREATE TABLE n (v INTEGER)").await.unwrap();
    db.execute("INSERT INTO n VALUES (?)", &[ProxyValue::Integer(7)]).await.unwrap();
    // No wait: the read goes out on the dying channel, fails with Shutdown,
    // and is sent again once the new one is up.
    h.kill_channel();
    assert_eq!(count(&db).await, 1);
}

#[tokio::test]
async fn a_write_caught_by_the_closing_channel_is_not_sent_twice() {
    let h = harness().await;
    let db = ProxyClient::on(&h.conn, "t5");
    db.execute_script("CREATE TABLE n (v INTEGER)").await.unwrap();
    h.kill_channel();
    // It may or may not fail, depending on whether the handle saw the close
    // first; what it must never do is land twice.
    let _ = db.execute("INSERT INTO n VALUES (?)", &[ProxyValue::Integer(1)]).await;
    h.wait_for_dials(2).await;
    assert!(count(&db).await <= 1);
}

#[tokio::test]
async fn a_fixed_client_still_dies_with_its_channel() {
    // What every service had before: proof the test's kill is real.
    let h = harness().await;
    let raw = h.conn.client().await.unwrap();
    let db = ProxyClient::new(raw, "t3");
    db.execute_script("CREATE TABLE n (v INTEGER)").await.unwrap();
    h.kill_channel();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let err = db.query("SELECT 1", &[]).await.expect_err("the old channel is gone");
    assert!(err.to_string().contains("shutdown"), "{err}");
}
