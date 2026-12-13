// Lean-runtime C: a commit key for batches. The key exists exactly when its
// batch committed; a reused key refuses the batch; old keys are pruned; and
// a client whose answer was lost learns the outcome from commit_status.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use proxydb::client::{Connection, KeyedBatch, ProxyClient};
use proxydb::{CommitStatus, DatabaseProxyClient, ProxyServer, ProxyValue, Tuning};
use tarpc::{client, context, server};

fn ctx() -> context::Context {
    let mut c = context::current();
    c.deadline = Instant::now() + Duration::from_secs(30);
    c
}

fn direct(server: ProxyServer) -> DatabaseProxyClient {
    let (ct, st) = tarpc::transport::channel::unbounded();
    tokio::spawn(proxydb::serve_connection(server::BaseChannel::with_defaults(st), server));
    DatabaseProxyClient::new(client::Config::default(), ct).spawn()
}

fn stmt(sql: &str) -> (String, Vec<ProxyValue>) {
    (sql.to_string(), vec![])
}

async fn count(c: &DatabaseProxyClient, t: &str) -> i64 {
    let rs = c.execute_query(ctx(), t.into(), "SELECT count(*) FROM n".into(), vec![]).await.unwrap().unwrap();
    match rs.rows[0][0] {
        ProxyValue::Integer(n) => n,
        ref v => panic!("{v:?}"),
    }
}

async fn setup() -> (DatabaseProxyClient, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let c = direct(ProxyServer::new(dir.path()));
    c.execute_script(ctx(), "t".into(), "CREATE TABLE n (v INTEGER UNIQUE)".into()).await.unwrap().unwrap();
    (c, dir)
}

#[tokio::test]
async fn the_key_exists_exactly_when_its_batch_committed() {
    let (c, _dir) = setup().await;
    assert_eq!(c.commit_status(ctx(), "t".into(), "k1".into()).await.unwrap().unwrap(), CommitStatus::Unknown);

    let b = c
        .execute_batch_keyed(ctx(), "t".into(), vec![stmt("INSERT INTO n VALUES (1)"), stmt("SELECT v FROM n")], "k1".into())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(b.results.len(), 2, "only the caller's statements are answered");
    assert_eq!(b.results[1].rows, vec![vec![ProxyValue::Integer(1)]]);
    assert!(matches!(
        c.commit_status(ctx(), "t".into(), "k1".into()).await.unwrap().unwrap(),
        CommitStatus::Committed { at_ms } if at_ms > 0
    ));

    // A failed batch leaves no key, and says which of the caller's
    // statements failed, counting only theirs.
    let err = c
        .execute_batch_keyed(ctx(), "t".into(), vec![stmt("INSERT INTO n VALUES (2)"), stmt("INSERT INTO n VALUES (1)")], "k2".into())
        .await
        .unwrap()
        .unwrap_err();
    assert!(err.starts_with(proxydb::ERR_SQL) && err.contains("(statement 2 of 2)"), "{err}");
    assert_eq!(c.commit_status(ctx(), "t".into(), "k2".into()).await.unwrap().unwrap(), CommitStatus::Unknown);
    assert_eq!(count(&c, "t").await, 1);

    // The commit table is proxydb's: engine moves skip it.
    let tables = c
        .execute_query(ctx(), "t".into(), "SELECT name FROM sqlite_master WHERE name = '_proxydb_commits'".into(), vec![])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(tables.rows.len(), 1);
}

#[tokio::test]
async fn a_reused_key_refuses_the_resend_and_writes_nothing() {
    let (c, _dir) = setup().await;
    c.execute_batch_keyed(ctx(), "t".into(), vec![stmt("INSERT INTO n VALUES (1)")], "once".into()).await.unwrap().unwrap();
    let err = c
        .execute_batch_keyed(ctx(), "t".into(), vec![stmt("INSERT INTO n VALUES (2)")], "once".into())
        .await
        .unwrap()
        .unwrap_err();
    assert!(err.starts_with(proxydb::ERR_SQL) && err.contains("already used"), "{err}");
    assert_eq!(count(&c, "t").await, 1, "the resend wrote nothing");
}

#[tokio::test]
async fn a_bad_key_is_refused() {
    let (c, _dir) = setup().await;
    for key in ["", "has space", &"x".repeat(129)] {
        let err = c.execute_batch_keyed(ctx(), "t".into(), vec![], key.into()).await.unwrap().unwrap_err();
        assert!(err.starts_with(proxydb::ERR_VALIDATION), "{key:?}: {err}");
    }
}

#[tokio::test]
async fn keys_older_than_the_ttl_are_pruned() {
    let dir = tempfile::tempdir().unwrap();
    let mut tuning = Tuning::for_profile(proxydb::Profile::Standard);
    tuning.commit_key_ttl = Duration::ZERO;
    let c = direct(ProxyServer::new(dir.path()).with_tuning(&tuning));
    c.execute_script(ctx(), "t".into(), "CREATE TABLE n (v INTEGER)".into()).await.unwrap().unwrap();
    // The first keyed batch on a tenant prunes (nothing yet) and records "old".
    c.execute_batch_keyed(ctx(), "t".into(), vec![], "old".into()).await.unwrap().unwrap();
    // Backdate it, as if a day had passed, and let the next batch prune.
    c.execute(ctx(), "t".into(), "UPDATE _proxydb_commits SET at_ms = 0".into(), vec![]).await.unwrap().unwrap();
    assert!(matches!(c.commit_status(ctx(), "t".into(), "old".into()).await.unwrap().unwrap(), CommitStatus::Committed { .. }));
    // Prunes run at most hourly per tenant, so a fresh server takes the next.
    let c2 = direct(ProxyServer::new(dir.path()).with_tuning(&tuning));
    c2.execute_batch_keyed(ctx(), "t".into(), vec![], "new".into()).await.unwrap().unwrap();
    assert_eq!(c2.commit_status(ctx(), "t".into(), "old".into()).await.unwrap().unwrap(), CommitStatus::Unknown, "pruned");
    assert!(matches!(c2.commit_status(ctx(), "t".into(), "new".into()).await.unwrap().unwrap(), CommitStatus::Committed { .. }));
}

// A Connection over in-memory channels whose current one the test can end,
// as a proxydb restart would (see tests/reconnect.rs).
struct Redialing {
    conn: Connection,
    serving: Arc<Mutex<Option<tokio::task::JoinHandle<()>>>>,
}

async fn redialing(server: ProxyServer) -> Redialing {
    let serving = Arc::new(Mutex::new(None));
    let s = serving.clone();
    let conn = Connection::with_dialer(Arc::new(move || {
        let (server, serving) = (server.clone(), s.clone());
        Box::pin(async move {
            let (ct, st) = tarpc::transport::channel::unbounded();
            *serving.lock().unwrap() = Some(tokio::spawn(proxydb::serve_connection(server::BaseChannel::with_defaults(st), server)));
            let new = DatabaseProxyClient::new(client::Config::default(), ct);
            let dispatch = new.dispatch;
            Ok((new.client, Box::pin(async move {
                let _ = dispatch.await;
            }) as std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>))
        })
    }))
    .await
    .unwrap();
    Redialing { conn, serving }
}

impl Redialing {
    fn kill_channel(&self) {
        if let Some(task) = self.serving.lock().unwrap().take() {
            task.abort();
        }
    }
}

// The answer is lost after the server took the batch: it still commits (a
// SQLite call runs to its end), and the client, asking once the channel is
// back, is told so. commit_status waits for the batch rather than racing it.
#[tokio::test]
async fn a_lost_answer_to_a_batch_that_committed_is_resolved() {
    let dir = tempfile::tempdir().unwrap();
    let server = ProxyServer::new(dir.path());
    let check = direct(server.clone());
    check.execute_script(ctx(), "t".into(), "CREATE TABLE n (v INTEGER)".into()).await.unwrap().unwrap();
    let r = redialing(server).await;
    let client = ProxyClient::on(&r.conn, "t");

    let slow = "WITH RECURSIVE r(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM r WHERE i < 2000000) SELECT sum(i) FROM r";
    let call = tokio::spawn(async move {
        client.batch_keyed(vec![stmt("INSERT INTO n VALUES (1)"), stmt(slow)]).await
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    r.kill_channel();
    let outcome = call.await.unwrap().expect("resolved, not an error");
    assert!(matches!(outcome, KeyedBatch::CommittedResultsLost { .. }), "{outcome:?}");
    assert_eq!(count(&check, "t").await, 1);
}

// The answer is lost before the batch ran (it was waiting for the tenant):
// it never runs, and the client is told it did not commit.
#[tokio::test]
async fn a_lost_answer_to_a_batch_that_never_ran_says_it_did_not_commit() {
    let dir = tempfile::tempdir().unwrap();
    let server = ProxyServer::new(dir.path());
    let check = direct(server.clone());
    check.execute_script(ctx(), "t".into(), "CREATE TABLE n (v INTEGER)".into()).await.unwrap().unwrap();
    let r = redialing(server).await;
    let client = ProxyClient::on(&r.conn, "t");

    // Another caller's transaction holds the tenant.
    let tx = check.begin_transaction(ctx(), "t".into()).await.unwrap().unwrap();
    let call = tokio::spawn(async move { client.batch_keyed(vec![stmt("INSERT INTO n VALUES (1)")]).await });
    tokio::time::sleep(Duration::from_millis(100)).await;
    r.kill_channel();
    tokio::time::sleep(Duration::from_millis(200)).await;
    check.rollback_transaction(ctx(), tx).await.unwrap().unwrap();

    let err = call.await.unwrap().expect_err("it did not commit");
    assert!(err.to_string().contains("did not commit"), "{err}");
    assert_eq!(count(&check, "t").await, 0);
}
