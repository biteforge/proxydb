// ---------------------------------------------------------
// sqlx-flavored ergonomic client
// ---------------------------------------------------------
// Wraps the raw tarpc-generated `DatabaseProxyClient` with query/get/select/
// execute plus begin/commit/rollback, mirroring sqlx's Pool/Transaction
// split. Every operation takes a `params: &[ProxyValue]` bind-parameter
// slice (empty for a param-free statement) — no generic FromRow/typed
// deserialization beyond `ProxyValue` itself (that's sqlx's derive-macro
// territory, intentionally out of scope).

use crate::{BatchResult, CommitStatus, DatabaseProxyClient, ExecuteResult, ProxyValue, ResultSet};
use anyhow::Context as _;
use std::sync::Arc;
use tarpc::context;
use tarpc::tokio_util::codec::length_delimited::LengthDelimitedCodec;
use tarpc::{client, serde_transport};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use tokio_rustls::rustls;
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use tokio_serde::formats::Bincode;

/// A single row from a `query`/`select`/`get` result. Column names are
/// shared (via `Arc`) across every row from the same call rather than
/// duplicated per row.
#[derive(Debug, Clone)]
pub struct Row {
    columns: Arc<[String]>,
    values: Vec<ProxyValue>,
}

impl Row {
    pub fn get(&self, column: &str) -> Option<&ProxyValue> {
        self.columns
            .iter()
            .position(|c| c == column)
            .and_then(|i| self.values.get(i))
    }

    pub fn column(&self, index: usize) -> Option<&ProxyValue> {
        self.values.get(index)
    }

    pub fn columns(&self) -> &[String] {
        &self.columns
    }
}

// Shared by ProxyClient and Transaction so the ResultSet -> Vec<Row>
// conversion isn't duplicated between them.
fn rows_from_result_set(result: ResultSet) -> Vec<Row> {
    let columns: Arc<[String]> = result.columns.into();
    result
        .rows
        .into_iter()
        .map(|values| Row {
            columns: columns.clone(),
            values,
        })
        .collect()
}

// ---------------------------------------------------------
// mTLS connection helper
// ---------------------------------------------------------
// Shared by proxydb-server's own load-test binaries
// (sample/client/transaction_example.rs) and external consumers (e.g.
// books-core's ProxyDbProvider) so the cert-loading/TLS-handshake/framing
// boilerplate isn't duplicated in every caller — the server requires
// client-cert auth (see src/main.rs), so this is the one way to open a
// working connection short of hand-rolling it, which sample/client/client.rs
// deliberately still does (see its own doc comment: it's meant to be a
// self-contained reference that doesn't depend on this crate at all).

/// Cert/key material for an mTLS connection to a proxydb-server.
#[derive(Clone)]
pub struct TlsConfig {
    pub client_cert_path: String,
    pub client_key_path: String,
    pub server_ca_path: String,
    pub server_name: String,
}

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

/// Opens an mTLS tarpc connection to a proxydb-server and returns a raw
/// `DatabaseProxyClient`, ready to wrap in `ProxyClient::new(...)`.
///
/// The client does not survive a proxydb restart: once the server closes the
/// channel, every call fails with `RpcError::Shutdown` for good. A
/// long-running service wants [`Connection`], which redials.
pub async fn connect_mtls(
    server_addr: (std::net::IpAddr, u16),
    config: &TlsConfig,
) -> anyhow::Result<DatabaseProxyClient> {
    let (client, dispatch) = dial_mtls(server_addr, config).await?;
    tokio::spawn(dispatch);
    Ok(client)
}

type Dispatch = std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>;

/// One mTLS channel: the client, and the future that runs it. The future ends
/// when the channel does, which is how [`Connection`] knows to redial.
async fn dial_mtls(
    server_addr: (std::net::IpAddr, u16),
    config: &TlsConfig,
) -> anyhow::Result<(DatabaseProxyClient, Dispatch)> {
    let mut root_store = rustls::RootCertStore::empty();
    for root in load_certs(&config.server_ca_path)? {
        root_store
            .add(root)
            .context("adding server CA certificate to trust store")?;
    }

    let client_certs = load_certs(&config.client_cert_path)?;
    let client_key = load_private_key(&config.client_key_path)?;

    let tls_config = rustls::ClientConfig::builder()
        .with_root_certificates(root_store)
        .with_client_auth_cert(client_certs, client_key)
        .context("invalid client TLS certificate/key pair")?;

    let domain =
        ServerName::try_from(config.server_name.clone()).context("invalid TLS server_name")?;
    let connector = TlsConnector::from(Arc::new(tls_config));

    let stream = TcpStream::connect(server_addr).await?;
    let tls_stream = connector.connect(domain, stream).await?;

    let mut codec_builder = LengthDelimitedCodec::builder();
    codec_builder.max_frame_length(usize::MAX);
    let transport = serde_transport::new(codec_builder.new_framed(tls_stream), Bincode::default());

    let new = DatabaseProxyClient::new(client::Config::default(), transport);
    let dispatch = new.dispatch;
    Ok((new.client, Box::pin(async move {
        if let Err(e) = dispatch.await {
            tracing::warn!(error = %e, "proxydb channel ended with an error");
        }
    })))
}

// ---------------------------------------------------------
// A connection that survives a proxydb restart
// ---------------------------------------------------------

/// How long a call waits for a redial before giving up. Longer than proxydb's
/// usual restart, shorter than a request's patience.
const REDIAL_WAIT: std::time::Duration = std::time::Duration::from_secs(15);

type Dialer = Arc<dyn Fn() -> std::pin::Pin<Box<dyn std::future::Future<Output = anyhow::Result<(DatabaseProxyClient, Dispatch)>> + Send>> + Send + Sync>;

/// One proxydb channel shared by a whole service, redialled whenever it ends.
///
/// A tarpc client is bound to one channel, and a proxydb restart closes every
/// channel: a service that kept the client from boot failed every call from
/// then on ("the connection to the server was already shutdown") until it was
/// restarted itself (biteforge/proxydb docs/plan/postgres.md, Phase 4).
///
/// This handle runs the channel itself, so it learns the moment the channel
/// ends, not at the next failed call. It then redials in the background, with
/// backoff, and calls made meanwhile wait for the new channel (up to 15 s)
/// instead of failing. What it cannot make safe is a call already in flight
/// when the channel died: tarpc reports that as `Shutdown` too, and the server
/// may have run it. [`ProxyClient`] retries those only for reads.
///
/// With [`Connection::connect_pool`] it holds several channels (lean-runtime
/// L5): each call takes the least busy live one, each channel is redialled
/// on its own, and one going down never fails calls on the others. One
/// large result then delays only the calls on its own channel.
#[derive(Clone)]
pub struct Connection {
    channels: Arc<Vec<PooledChannel>>,
}

struct PooledChannel {
    current: tokio::sync::watch::Receiver<Option<DatabaseProxyClient>>,
    // Calls in flight on this channel, for picking the least busy.
    busy: Arc<std::sync::atomic::AtomicUsize>,
}

/// A client on one of the pool's channels, counted as busy until dropped.
/// Derefs to the [`DatabaseProxyClient`].
pub struct Leased {
    client: DatabaseProxyClient,
    busy: Option<Arc<std::sync::atomic::AtomicUsize>>,
}

impl std::ops::Deref for Leased {
    type Target = DatabaseProxyClient;
    fn deref(&self) -> &DatabaseProxyClient {
        &self.client
    }
}

impl Drop for Leased {
    fn drop(&mut self) {
        if let Some(b) = &self.busy {
            b.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
        }
    }
}

impl Connection {
    /// Dials proxydb once, failing as `connect_mtls` does if it is not there:
    /// a service should not boot without its database. Later losses redial.
    pub async fn connect(server_addr: (std::net::IpAddr, u16), config: &TlsConfig) -> anyhow::Result<Self> {
        Self::connect_pool(server_addr, config, 1).await
    }

    /// [`Self::connect`] with `channels` channels (at least 1). Worth it on a
    /// multi-core host; on half a core one more TLS session buys nothing.
    pub async fn connect_pool(server_addr: (std::net::IpAddr, u16), config: &TlsConfig, channels: usize) -> anyhow::Result<Self> {
        let config = config.clone();
        Self::with_dialer_pool(
            Arc::new(move || {
                let config = config.clone();
                Box::pin(async move { dial_mtls(server_addr, &config).await })
            }),
            channels,
        )
        .await
    }

    /// The same over any way of opening a channel; tests use an in-memory one.
    #[doc(hidden)]
    pub async fn with_dialer(dial: Dialer) -> anyhow::Result<Self> {
        Self::with_dialer_pool(dial, 1).await
    }

    /// [`Self::with_dialer`] with `channels` channels. Every one must dial at
    /// boot; afterwards each is redialled on its own.
    #[doc(hidden)]
    pub async fn with_dialer_pool(dial: Dialer, channels: usize) -> anyhow::Result<Self> {
        let mut pool = Vec::with_capacity(channels.max(1));
        for _ in 0..channels.max(1) {
            let (client, dispatch) = dial().await?;
            let (tx, rx) = tokio::sync::watch::channel(Some(client));
            tokio::spawn(supervise(dial.clone(), dispatch, tx));
            pool.push(PooledChannel { current: rx, busy: Arc::new(std::sync::atomic::AtomicUsize::new(0)) });
        }
        Ok(Connection { channels: Arc::new(pool) })
    }

    /// The live client of the least busy channel, waiting for a redial in
    /// progress when none is live.
    pub async fn client(&self) -> anyhow::Result<DatabaseProxyClient> {
        Ok(self.lease().await?.client.clone())
    }

    /// Like [`Self::client`], counting the call as busy on its channel until
    /// the lease is dropped. [`ProxyClient`] calls go through this.
    pub async fn lease(&self) -> anyhow::Result<Leased> {
        if let Some(l) = self.try_lease() {
            return Ok(l);
        }
        // Every channel is down: wait for the first to come back.
        let waits = self.channels.iter().map(|ch| {
            let mut rx = ch.current.clone();
            Box::pin(async move { rx.wait_for(|c| c.is_some()).await.is_ok() })
        });
        let any = async {
            let mut waits: Vec<_> = waits.collect();
            loop {
                if waits.is_empty() {
                    return false;
                }
                let (ok, i) = poll_first(&mut waits).await;
                if ok {
                    return true;
                }
                // That channel's supervisor ended: the Connection is closing.
                drop(waits.swap_remove(i));
            }
        };
        match tokio::time::timeout(REDIAL_WAIT, any).await {
            Ok(true) => self.try_lease().ok_or_else(|| anyhow::anyhow!("proxydb channel closed again")),
            Ok(false) => anyhow::bail!("proxydb connection closed"),
            Err(_) => anyhow::bail!("proxydb is unreachable: no connection after {}s", REDIAL_WAIT.as_secs()),
        }
    }

    fn try_lease(&self) -> Option<Leased> {
        use std::sync::atomic::Ordering;
        let ch = self
            .channels
            .iter()
            .filter(|ch| ch.current.borrow().is_some())
            .min_by_key(|ch| ch.busy.load(Ordering::Relaxed))?;
        let client = ch.current.borrow().clone()?;
        ch.busy.fetch_add(1, Ordering::Relaxed);
        Some(Leased { client, busy: Some(ch.busy.clone()) })
    }

    /// Calls in flight on each channel. For tests.
    #[doc(hidden)]
    pub fn busy(&self) -> Vec<usize> {
        self.channels.iter().map(|ch| ch.busy.load(std::sync::atomic::Ordering::Relaxed)).collect()
    }
}

// The first of `futs` to finish: its output and its index. A small
// select_all, so the client-only build needs no futures crate.
async fn poll_first<F: std::future::Future + Unpin>(futs: &mut [F]) -> (F::Output, usize) {
    std::future::poll_fn(|cx| {
        for (i, f) in futs.iter_mut().enumerate() {
            if let std::task::Poll::Ready(out) = std::pin::Pin::new(f).poll(cx) {
                return std::task::Poll::Ready((out, i));
            }
        }
        std::task::Poll::Pending
    })
    .await
}

// Runs the channel; when it ends, takes the client away and dials until a new
// one answers. Stops once every `Connection` handle has been dropped.
async fn supervise(dial: Dialer, mut dispatch: Dispatch, tx: tokio::sync::watch::Sender<Option<DatabaseProxyClient>>) {
    loop {
        dispatch.await;
        if tx.is_closed() {
            return;
        }
        tx.send_replace(None);
        tracing::warn!("proxydb channel closed; redialling");
        let mut backoff = std::time::Duration::from_millis(250);
        dispatch = loop {
            match dial().await {
                Ok((client, d)) => {
                    tracing::info!("proxydb channel reopened");
                    tx.send_replace(Some(client));
                    break d;
                }
                Err(e) => {
                    if tx.is_closed() {
                        return;
                    }
                    tracing::warn!(error = %e, retry_in_ms = backoff.as_millis() as u64, "proxydb redial failed");
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(std::time::Duration::from_secs(5));
                }
            }
        };
    }
}

/// Whether a failed call might be retried safely as far as the transport is
/// concerned: the channel ended. Only reads are actually retried.
fn channel_lost(e: &tarpc::client::RpcError) -> bool {
    matches!(e, tarpc::client::RpcError::Shutdown | tarpc::client::RpcError::Channel(_) | tarpc::client::RpcError::Send(_))
}

/// The outcome of [`ProxyClient::batch_with_key`].
#[derive(Debug)]
pub enum KeyedBatch {
    /// Committed, with every statement's result.
    Done(BatchResult),
    /// Committed (proxydb says so), but the results were lost with the
    /// channel. Read back whatever is needed.
    CommittedResultsLost { at_ms: i64 },
}

/// A fresh commit key: 128 random bits as hex. Random from the standard
/// library's per-process hasher keys plus a clock and a counter, so the
/// client-only build needs no RNG crate.
pub fn new_commit_key() -> String {
    use std::hash::{BuildHasher, Hasher};
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_nanos() as u64);
    let half = |salt: u64| {
        let mut h = std::collections::hash_map::RandomState::new().build_hasher();
        h.write_u64(salt);
        h.write_u64(n);
        h.write_u64(nanos);
        h.write_u32(std::process::id());
        h.finish()
    };
    format!("{:016x}{:016x}", half(1), half(2))
}

/// Ergonomic wrapper around a raw `DatabaseProxyClient` bound to one tenant.
/// Autocommit only — for a multi-statement interactive transaction, use
/// `begin()`.
#[derive(Clone)]
pub struct ProxyClient {
    source: Source,
    tenant_id: String,
}

#[derive(Clone)]
enum Source {
    Fixed(DatabaseProxyClient),
    Redialing(Connection),
}

impl ProxyClient {
    pub fn new(inner: DatabaseProxyClient, tenant_id: impl Into<String>) -> Self {
        ProxyClient {
            source: Source::Fixed(inner),
            tenant_id: tenant_id.into(),
        }
    }

    /// Bound to a [`Connection`]: every call uses the live channel, and a read
    /// caught by a closing channel is tried once more on the next.
    pub fn on(connection: &Connection, tenant_id: impl Into<String>) -> Self {
        ProxyClient {
            source: Source::Redialing(connection.clone()),
            tenant_id: tenant_id.into(),
        }
    }

    async fn inner(&self) -> anyhow::Result<Leased> {
        match &self.source {
            Source::Fixed(c) => Ok(Leased { client: c.clone(), busy: None }),
            Source::Redialing(conn) => conn.lease().await,
        }
    }

    /// Raw query, returning every column and row as-is.
    ///
    /// On a [`Connection`], a query caught by the channel closing is sent once
    /// more on the new one: a read has no effect to duplicate. (A query that
    /// writes is refused as a read by proxydb's Postgres engine and run as a
    /// write there; on SQLite, works-core sends writes through `execute`.)
    pub async fn query(&self, sql: &str, params: &[ProxyValue]) -> anyhow::Result<ResultSet> {
        let send = |c: Leased| {
            let (t, sql, params) = (self.tenant_id.clone(), sql.to_string(), params.to_vec());
            async move { c.execute_query(context::current(), t, sql, params).await }
        };
        let result = match send(self.inner().await?).await {
            Err(e) if channel_lost(&e) && matches!(self.source, Source::Redialing(_)) => send(self.inner().await?).await,
            other => other,
        };
        result?.map_err(anyhow::Error::msg)
    }

    /// All rows, wrapped for column-name access.
    pub async fn select(&self, sql: &str, params: &[ProxyValue]) -> anyhow::Result<Vec<Row>> {
        Ok(rows_from_result_set(self.query(sql, params).await?))
    }

    /// The first row, or `None` if the query returned no rows.
    pub async fn get(&self, sql: &str, params: &[ProxyValue]) -> anyhow::Result<Option<Row>> {
        Ok(self.select(sql, params).await?.into_iter().next())
    }

    /// A mutating statement (INSERT/UPDATE/DELETE), autocommit. Returns
    /// affected-row metadata instead of rows.
    pub async fn execute(&self, sql: &str, params: &[ProxyValue]) -> anyhow::Result<ExecuteResult> {
        // Never retried: a write caught by the channel closing may have run.
        self.inner()
            .await?
            .execute(
                context::current(),
                self.tenant_id.clone(),
                sql.to_string(),
                params.to_vec(),
            )
            .await?
            .map_err(anyhow::Error::msg)
    }

    /// Runs a raw multi-statement SQL blob (e.g. a whole migration file) as
    /// one call, letting the server's underlying engine split it — unlike
    /// `execute`, which runs exactly one statement. Not itself wrapped in a
    /// transaction: whether the blob's statements are atomic depends on any
    /// BEGIN/COMMIT it contains itself.
    pub async fn execute_script(&self, sql: &str) -> anyhow::Result<()> {
        self.inner()
            .await?
            .execute_script(context::current(), self.tenant_id.clone(), sql.to_string())
            .await?
            .map_err(anyhow::Error::msg)
    }

    /// Runs `statements` as one atomic batch under a fresh commit key
    /// ([`new_commit_key`]). See [`Self::batch_with_key`].
    pub async fn batch_keyed(&self, statements: Vec<(String, Vec<ProxyValue>)>) -> anyhow::Result<KeyedBatch> {
        self.batch_with_key(&new_commit_key(), statements).await
    }

    /// Runs `statements` as one atomic batch that also records `key`
    /// (lean-runtime C). When the answer is lost (the channel died with the
    /// call in flight) it asks proxydb, once the channel is back, whether the
    /// batch committed: [`KeyedBatch::CommittedResultsLost`] if it did, an
    /// error saying it did not otherwise, after which sending it again, even
    /// with the same key, is safe. Never resent by itself.
    pub async fn batch_with_key(&self, key: &str, statements: Vec<(String, Vec<ProxyValue>)>) -> anyhow::Result<KeyedBatch> {
        let sent = self
            .inner()
            .await?
            .execute_batch_keyed(context::current(), self.tenant_id.clone(), statements, key.to_string())
            .await;
        let lost = match sent {
            Ok(answer) => return answer.map(KeyedBatch::Done).map_err(anyhow::Error::msg),
            Err(e) => e,
        };
        let status = self
            .inner()
            .await?
            .commit_status(context::current(), self.tenant_id.clone(), key.to_string())
            .await
            .map_err(|e| anyhow::anyhow!("the batch's answer was lost ({lost}), and so was the question whether it committed ({e})"))?
            .map_err(anyhow::Error::msg)?;
        match status {
            CommitStatus::Committed { at_ms } => Ok(KeyedBatch::CommittedResultsLost { at_ms }),
            CommitStatus::Unknown => anyhow::bail!("the batch did not commit (its answer was lost: {lost}); it is safe to send again"),
        }
    }

    /// Opens an interactive transaction on this tenant. See `Transaction`'s
    /// docs for the locking tradeoff this implies.
    pub async fn begin(&self) -> anyhow::Result<Transaction> {
        // Not retried either: a begin that reached the server holds the
        // tenant's lock until proxydb rolls it back. The transaction stays on
        // the channel it began on; if that channel ends, so does it.
        let inner = self.inner().await?;
        let tx_id = inner
            .begin_transaction(context::current(), self.tenant_id.clone())
            .await?
            .map_err(anyhow::Error::msg)?;
        Ok(Transaction {
            inner: inner.client.clone(),
            tx_id,
            finished: false,
        })
    }
}

/// An open interactive transaction. Holds the tenant's connection lock
/// server-side for its entire lifetime, so every other request for this
/// tenant — including other `begin()` calls — queues behind it until
/// `commit()`/`rollback()` runs (or the server's idle-transaction timeout,
/// `PROXYDB_TX_TIMEOUT_SECS`, force-rolls it back). Keep transactions short.
///
/// `commit`/`rollback` consume `self` by value, matching sqlx: once a
/// transaction ends there's no lingering handle left to misuse.
pub struct Transaction {
    inner: DatabaseProxyClient,
    tx_id: String,
    finished: bool,
}

impl Transaction {
    pub async fn query(&self, sql: &str, params: &[ProxyValue]) -> anyhow::Result<ResultSet> {
        self.inner
            .tx_query(
                context::current(),
                self.tx_id.clone(),
                sql.to_string(),
                params.to_vec(),
            )
            .await?
            .map_err(anyhow::Error::msg)
    }

    pub async fn select(&self, sql: &str, params: &[ProxyValue]) -> anyhow::Result<Vec<Row>> {
        Ok(rows_from_result_set(self.query(sql, params).await?))
    }

    pub async fn get(&self, sql: &str, params: &[ProxyValue]) -> anyhow::Result<Option<Row>> {
        Ok(self.select(sql, params).await?.into_iter().next())
    }

    pub async fn execute(&self, sql: &str, params: &[ProxyValue]) -> anyhow::Result<ExecuteResult> {
        self.inner
            .tx_execute(
                context::current(),
                self.tx_id.clone(),
                sql.to_string(),
                params.to_vec(),
            )
            .await?
            .map_err(anyhow::Error::msg)
    }

    /// Commits. An error here does **not** prove nothing was written: if
    /// the connection died after the server committed, the caller gets an
    /// error for a commit that landed. Never resend a commit; read something
    /// back to find out.
    pub async fn commit(mut self) -> anyhow::Result<()> {
        self.finished = true;
        self.inner
            .commit_transaction(context::current(), self.tx_id.clone())
            .await?
            .map_err(anyhow::Error::msg)
    }

    pub async fn rollback(mut self) -> anyhow::Result<()> {
        self.finished = true;
        self.inner
            .rollback_transaction(context::current(), self.tx_id.clone())
            .await?
            .map_err(anyhow::Error::msg)
    }
}

impl Drop for Transaction {
    fn drop(&mut self) {
        // Best-effort only: Drop can't do async work, so this can't actually
        // commit/rollback over the network. It just warns for the "forgot to
        // call commit/rollback but the process kept running" case. The real
        // safety net against a dropped connection or a crashed client is the
        // server's idle-transaction timeout sweep (PROXYDB_TX_TIMEOUT_SECS),
        // since Drop never runs at all if the process just dies.
        if !self.finished {
            tracing::warn!(
                tx_id = %self.tx_id,
                "Transaction dropped without commit()/rollback() — the tenant's \
                 connection stays locked server-side until PROXYDB_TX_TIMEOUT_SECS \
                 expires and force-rolls it back"
            );
        }
    }
}

// RPC-driven paths (query/get/select/execute/begin/commit/rollback) need a
// real server and are covered as integration tests in
// tests/transactions.rs. What's unit-testable here without one is the pure
// ResultSet -> Row conversion.
#[cfg(test)]
mod tests {
    use super::*;

    fn sample_result_set() -> ResultSet {
        ResultSet {
            columns: vec!["id".to_string(), "name".to_string()],
            rows: vec![
                vec![
                    ProxyValue::Integer(1),
                    ProxyValue::Text("alice".to_string()),
                ],
                vec![ProxyValue::Integer(2), ProxyValue::Text("bob".to_string())],
            ],
        }
    }

    #[test]
    fn rows_from_result_set_maps_columns_and_values() {
        let rows = rows_from_result_set(sample_result_set());
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].get("id"), Some(&ProxyValue::Integer(1)));
        assert_eq!(
            rows[0].get("name"),
            Some(&ProxyValue::Text("alice".to_string()))
        );
        assert_eq!(rows[1].get("id"), Some(&ProxyValue::Integer(2)));
        assert_eq!(
            rows[1].get("name"),
            Some(&ProxyValue::Text("bob".to_string()))
        );
    }

    #[test]
    fn rows_from_empty_result_set_is_empty() {
        let empty = ResultSet {
            columns: vec!["id".to_string()],
            rows: vec![],
        };
        assert!(rows_from_result_set(empty).is_empty());
    }

    #[test]
    fn row_get_returns_none_for_unknown_column() {
        let rows = rows_from_result_set(sample_result_set());
        assert_eq!(rows[0].get("does_not_exist"), None);
    }

    #[test]
    fn row_column_returns_value_by_index_and_none_out_of_range() {
        let rows = rows_from_result_set(sample_result_set());
        assert_eq!(rows[0].column(0), Some(&ProxyValue::Integer(1)));
        assert_eq!(
            rows[0].column(1),
            Some(&ProxyValue::Text("alice".to_string()))
        );
        assert_eq!(rows[0].column(2), None);
    }

    #[test]
    fn row_columns_returns_column_names() {
        let rows = rows_from_result_set(sample_result_set());
        assert_eq!(
            rows[0].columns().to_vec(),
            vec!["id".to_string(), "name".to_string()]
        );
    }

    #[test]
    fn rows_share_the_same_columns_allocation() {
        // Every row from the same call should point at the same underlying
        // Arc<[String]> rather than each carrying its own copy of the
        // column names.
        let rows = rows_from_result_set(sample_result_set());
        assert!(Arc::ptr_eq(&rows[0].columns, &rows[1].columns));
    }

    #[test]
    fn null_and_empty_string_are_distinguishable() {
        // The bug this whole ProxyValue type exists to fix: proxydb used to
        // stringify every cell, collapsing NULL and "" into the same "".
        let result = ResultSet {
            columns: vec!["a".to_string(), "b".to_string()],
            rows: vec![vec![ProxyValue::Null, ProxyValue::Text(String::new())]],
        };
        let rows = rows_from_result_set(result);
        assert!(rows[0].get("a").unwrap().is_null());
        assert_eq!(rows[0].get("b"), Some(&ProxyValue::Text(String::new())));
        assert!(!rows[0].get("b").unwrap().is_null());
    }
}
