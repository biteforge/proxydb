use anyhow::Context as _;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::get;
use futures::{future, prelude::*};
use proxydb::ProxyServer;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tarpc::serde_transport;
use tarpc::server;
use tarpc::tokio_util::codec::length_delimited::LengthDelimitedCodec;
use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;
use tokio_rustls::rustls::{
    self,
    pki_types::{CertificateDer, PrivateKeyDer},
    server::WebPkiClientVerifier,
};
use tokio_serde::formats::Bincode;

// ---------------------------------------------------------
// 1. Idle connection eviction
// ---------------------------------------------------------
// Runs forever in the background, dropping tenant entries that haven't been
// touched within the idle window. In-flight requests are unaffected: each
// holds its own connection-cache entry independent of this sweep.
fn spawn_idle_eviction_sweep(server: ProxyServer, idle_timeout: Duration) {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_secs(60));
        loop {
            ticker.tick().await;
            let evicted = server.evict_idle(idle_timeout);
            if evicted > 0 {
                metrics::counter!("proxydb_connections_evicted_total").increment(evicted as u64);
                tracing::info!(
                    evicted,
                    remaining = server.cached_tenant_count(),
                    "evicted idle tenant connections"
                );
            }
        }
    });
}

// ---------------------------------------------------------
// 1a. Snapshots for backup (PROXYDB_SNAPSHOT_DIR)
// ---------------------------------------------------------
// Every PROXYDB_SNAPSHOT_EVERY_SECS (900), a consistent copy of each SQLite
// tenant changed since its last one goes into the directory, for a backup
// job to send off the host (works-storefront docs/plan/web-builder-to-nine.md
// N0.2; works-server deployment/backup). `.last-run` there holds the time of
// the last pass that copied everything it tried to, so a job uploading a
// stale directory can tell.
fn spawn_snapshots(server: ProxyServer, dir: std::path::PathBuf, every: Duration) {
    tokio::spawn(async move {
        if let Err(e) = std::fs::create_dir_all(&dir) {
            tracing::error!(error = %e, dir = %dir.display(), "snapshot directory cannot be created; no snapshots");
            return;
        }
        let mut ticker = tokio::time::interval(every);
        loop {
            ticker.tick().await;
            let started = std::time::Instant::now();
            let (copied, unchanged, failed) = server.snapshot_sqlite(&dir).await;
            metrics::counter!("proxydb_snapshot_failures_total").increment(failed.len() as u64);
            for (tenant, e) in &failed {
                tracing::error!(%tenant, error = %e, "tenant snapshot failed");
            }
            if failed.is_empty() {
                let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0);
                metrics::gauge!("proxydb_snapshot_last_success_timestamp_seconds").set(now as f64);
                let _ = std::fs::write(dir.join(".last-run"), format!("{now}\n"));
            }
            tracing::info!(copied, unchanged, failed = failed.len(), ms = started.elapsed().as_millis() as u64, "tenant snapshots");
        }
    });
}

// ---------------------------------------------------------
// 1b. Idle transaction eviction
// ---------------------------------------------------------
// An open interactive transaction (begin_transaction) holds its tenant's
// connection lock server-side until commit/rollback, blocking every other
// request for that tenant. This sweep force-rolls-back any transaction that
// has gone quiet for `timeout`, bounding how long a forgotten commit/
// rollback (or a client that just disconnected mid-transaction) can wedge a
// tenant. Deliberately a much shorter default than the idle-connection
// sweep above.
fn spawn_tx_timeout_sweep(server: ProxyServer, timeout: Duration) {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_secs(5));
        loop {
            ticker.tick().await;
            let expired = server.evict_expired_transactions(timeout).await;
            if expired > 0 {
                tracing::info!(
                    expired,
                    remaining = server.open_transaction_count(),
                    "force-rolled-back expired transactions"
                );
            }
        }
    });
}

// ---------------------------------------------------------
// 2. Graceful shutdown signal
// ---------------------------------------------------------
async fn shutdown_signal() {
    let ctrl_c = async {
        tokio::signal::ctrl_c()
            .await
            .expect("failed to install CTRL+C handler");
    };

    #[cfg(unix)]
    let terminate = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("failed to install SIGTERM handler")
            .recv()
            .await;
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => tracing::info!("received CTRL+C, shutting down"),
        _ = terminate => tracing::info!("received SIGTERM, shutting down"),
    }
}

// ---------------------------------------------------------
// 3. Metrics + health HTTP server
// ---------------------------------------------------------
// A second, plain-HTTP listener alongside the mTLS tarpc port, for
// operational tooling (load balancer health checks, Prometheus scraping)
// that doesn't speak tarpc/mTLS. Deliberately does not label metrics by
// tenant_id: that's an unbounded, high-cardinality set — use structured log
// fields (already carrying tenant_id via tracing spans) for per-tenant
// visibility instead.
#[derive(Clone)]
struct MetricsState {
    ready: Arc<AtomicBool>,
    prometheus_handle: metrics_exporter_prometheus::PrometheusHandle,
    server: ProxyServer,
}

async fn healthz() -> &'static str {
    "ok"
}

async fn readyz(State(state): State<MetricsState>) -> impl IntoResponse {
    if state.ready.load(Ordering::Relaxed) {
        (StatusCode::OK, "ready")
    } else {
        (StatusCode::SERVICE_UNAVAILABLE, "not ready")
    }
}

async fn metrics_handler(State(state): State<MetricsState>) -> String {
    metrics::gauge!("proxydb_cached_connections").set(state.server.cached_tenant_count() as f64);
    metrics::gauge!("proxydb_open_transactions").set(state.server.open_transaction_count() as f64);
    state.prometheus_handle.render()
}

fn spawn_metrics_server(addr: SocketAddr, state: MetricsState) {
    let app = axum::Router::new()
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .route("/metrics", get(metrics_handler))
        .with_state(state);

    tokio::spawn(async move {
        match TcpListener::bind(addr).await {
            Ok(listener) => {
                tracing::info!(%addr, "metrics/health server listening");
                if let Err(e) = axum::serve(listener, app).await {
                    tracing::error!(error = %e, "metrics/health server exited");
                }
            }
            Err(e) => tracing::error!(%addr, error = %e, "failed to bind metrics/health server"),
        }
    });
}

// ---------------------------------------------------------
// 4. In-process mTLS
// ---------------------------------------------------------
// The server is directly network-reachable with no reverse proxy or mesh in
// front of it, so encryption and authentication are both handled here: only
// callers holding a certificate signed by the configured client CA can
// complete a handshake at all.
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

// ---------------------------------------------------------
// Engines (docs/plan/postgres.md §3)
// ---------------------------------------------------------
// PROXYDB_ENGINES=sqlite (the default) keeps today's behaviour exactly.
// Naming postgres requires PROXYDB_PG_PRIMARY_URL and fails fast at startup
// if the primary cannot be reached, as works-server does for proxydb itself.
fn env_or<T: std::str::FromStr>(name: &str, default: T) -> T {
    std::env::var(name).ok().and_then(|s| s.parse().ok()).unwrap_or(default)
}

fn access_policy() -> proxydb::AccessPolicy {
    let mut p = proxydb::AccessPolicy::default();
    p.admin_clients = std::env::var("PROXYDB_ADMIN_CLIENTS")
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
        .collect();
    // Callers that may write only some tables (N7.1). A malformed list
    // stops the server: a typo must not quietly let a client write anything.
    p.write_limits = match proxydb::WriteLimits::parse(
        &std::env::var("PROXYDB_LIMITED_CLIENTS").unwrap_or_default(),
        &std::env::var("PROXYDB_LIMITS_MODE").unwrap_or_default(),
    ) {
        Ok(l) => l,
        Err(e) => {
            eprintln!("{e}");
            std::process::exit(2);
        }
    };
    for (who, tables) in &p.write_limits.clients {
        tracing::info!(caller = %who, tables = tables.len(), report_only = p.write_limits.report_only, "limited client");
    }
    if let Ok(t) = std::env::var("PROXYDB_CONTROL_PLANE_TENANT") {
        p.control_plane_tenant = t;
    }
    p
}

async fn build_server() -> anyhow::Result<ProxyServer> {
    Ok(build_engines().await?.with_access_policy(access_policy()))
}

async fn build_engines() -> anyhow::Result<ProxyServer> {
    let engines = std::env::var("PROXYDB_ENGINES").unwrap_or_else(|_| "sqlite".into());
    let names: Vec<&str> = engines.split(',').map(str::trim).filter(|s| !s.is_empty()).collect();
    if let Some(bad) = names.iter().find(|n| !matches!(**n, "sqlite" | "postgres")) {
        anyhow::bail!("PROXYDB_ENGINES names an unknown engine: {bad}");
    }
    if !names.contains(&"postgres") {
        return Ok(ProxyServer::new("./data"));
    }
    let tx_timeout_secs: u64 = env_or("PROXYDB_TX_TIMEOUT_SECS", 30);
    let settings = proxydb::PgSettings {
        primary_url: std::env::var("PROXYDB_PG_PRIMARY_URL")
            .context("PROXYDB_PG_PRIMARY_URL must be set when PROXYDB_ENGINES names postgres")?,
        write_pool_max: env_or("PROXYDB_PG_WRITE_POOL_MAX", 32),
        tenant_concurrency: env_or("PROXYDB_PG_TENANT_CONCURRENCY", 8),
        statement_timeout_ms: env_or("PROXYDB_PG_STATEMENT_TIMEOUT_MS", 30_000),
        // The server-side backstop for the idle-transaction sweep: a proxydb
        // crash cannot leave a session holding a tenant lock (§7).
        idle_in_transaction_timeout_ms: (tx_timeout_secs + 5) * 1000,
        translate: env_or("PROXYDB_PG_TRANSLATE", false),
        replica_urls: std::env::var("PROXYDB_PG_REPLICA_URLS")
            .unwrap_or_default()
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from)
            .collect(),
        read_pool_max: env_or("PROXYDB_PG_READ_POOL_MAX", 32),
        max_replica_lag_ms: env_or("PROXYDB_PG_MAX_REPLICA_LAG_MS", 2000),
        replica_read_timeout_ms: env_or("PROXYDB_PG_REPLICA_READ_TIMEOUT_MS", 2000),
        read_routing: proxydb::ReadRouting::parse(
            &std::env::var("PROXYDB_PG_READ_ROUTING").unwrap_or_else(|_| "fenced".into()),
        )
        .map_err(anyhow::Error::msg)?,
    };
    let unknown = if env_or("PROXYDB_PG_AUTO_PROVISION", false) {
        proxydb::UnknownTenant::Postgres
    } else {
        proxydb::UnknownTenant::parse(&std::env::var("PROXYDB_UNKNOWN_TENANT").unwrap_or_else(|_| "sqlite".into()))
            .map_err(anyhow::Error::msg)?
    };
    let server = ProxyServer::with_postgres("./data", settings, unknown).await.map_err(anyhow::Error::msg)?;
    tracing::info!(engines = %engines, ?unknown, "postgres engine enabled");
    Ok(server)
}

// Reads PROXYDB_TLS_CERT / PROXYDB_TLS_KEY / PROXYDB_TLS_CLIENT_CA and builds
// a client-cert-verifying TLS acceptor. Fails fast on startup rather than
// falling back to plaintext if config is missing or invalid.
fn build_tls_acceptor() -> anyhow::Result<TlsAcceptor> {
    let cert_path = std::env::var("PROXYDB_TLS_CERT").context("PROXYDB_TLS_CERT must be set")?;
    let key_path = std::env::var("PROXYDB_TLS_KEY").context("PROXYDB_TLS_KEY must be set")?;
    let client_ca_path =
        std::env::var("PROXYDB_TLS_CLIENT_CA").context("PROXYDB_TLS_CLIENT_CA must be set")?;

    let cert_chain = load_certs(&cert_path)?;
    let key = load_private_key(&key_path)?;

    let mut client_auth_roots = rustls::RootCertStore::empty();
    for root in load_certs(&client_ca_path)? {
        client_auth_roots
            .add(root)
            .context("adding client CA certificate to trust store")?;
    }

    let client_verifier = WebPkiClientVerifier::builder(client_auth_roots.into())
        .build()
        .map_err(|e| anyhow::anyhow!("failed to build client cert verifier: {e}"))?;

    let config = rustls::ServerConfig::builder()
        .with_client_cert_verifier(client_verifier)
        .with_single_cert(cert_chain, key)
        .context("invalid TLS certificate/key pair")?;

    Ok(TlsAcceptor::from(Arc::new(config)))
}

// ---------------------------------------------------------
// 5. Application Entry
// ---------------------------------------------------------
/// Whether this server answers `GET /readyz` with 200 on its metrics
/// listener (`PROXYDB_METRICS_ADDR`, an unspecified address meaning this
/// host) within `wait`. Ready means the RPC listener is up and the server is
/// built; it turns false again while shutting down. Plain HTTP over a TCP
/// stream: probing the mTLS port instead would log a failed handshake on
/// every check.
fn healthcheck(wait: Duration) -> bool {
    use std::io::{Read, Write};
    let mut addr: std::net::SocketAddr = std::env::var("PROXYDB_METRICS_ADDR")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or_else(|| std::net::SocketAddr::from(([0, 0, 0, 0], 9090)));
    if addr.ip().is_unspecified() {
        addr.set_ip(std::net::Ipv4Addr::LOCALHOST.into());
    }
    let Ok(mut stream) = std::net::TcpStream::connect_timeout(&addr, wait) else {
        return false;
    };
    let _ = stream.set_read_timeout(Some(wait));
    let _ = stream.set_write_timeout(Some(wait));
    if stream
        .write_all(b"GET /readyz HTTP/1.0\r\nHost: localhost\r\n\r\n")
        .is_err()
    {
        return false;
    }
    let mut head = [0u8; 12];
    stream.read_exact(&mut head).is_ok() && head.starts_with(b"HTTP/1.") && &head[9..12] == b"200"
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // `proxydb-server --healthcheck`: exit 0 when the server says it is
    // ready, 1 otherwise. The container image has no shell, so this is what
    // compose's healthcheck runs.
    if std::env::args().skip(1).any(|a| a == "--healthcheck") {
        std::process::exit(if healthcheck(Duration::from_secs(2)) { 0 } else { 1 });
    }
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    std::fs::create_dir_all("./data")?;

    let server_addr = (std::net::IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED), 8443);
    let tcp_listener = TcpListener::bind(server_addr).await?;
    let tls_acceptor = build_tls_acceptor()?;

    tracing::info!(?server_addr, "proxydb-server listening (mTLS required)");

    let server_state = build_server().await?;

    let idle_timeout_secs: u64 = std::env::var("PROXYDB_IDLE_TIMEOUT_SECS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(1800);
    spawn_idle_eviction_sweep(server_state.clone(), Duration::from_secs(idle_timeout_secs));
    if let Some(dir) = std::env::var("PROXYDB_SNAPSHOT_DIR").ok().filter(|d| !d.trim().is_empty()) {
        let every = std::env::var("PROXYDB_SNAPSHOT_EVERY_SECS").ok().and_then(|s| s.parse().ok()).unwrap_or(900u64).max(60);
        tracing::info!(dir = %dir, every_secs = every, "tenant snapshots on");
        spawn_snapshots(server_state.clone(), dir.into(), Duration::from_secs(every));
    }

    let tx_timeout_secs: u64 = std::env::var("PROXYDB_TX_TIMEOUT_SECS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(30);
    spawn_tx_timeout_sweep(server_state.clone(), Duration::from_secs(tx_timeout_secs));

    let prometheus_handle = metrics_exporter_prometheus::PrometheusBuilder::new()
        .install_recorder()
        .context("failed to install Prometheus recorder")?;
    let ready = Arc::new(AtomicBool::new(false));
    let metrics_addr: SocketAddr = std::env::var("PROXYDB_METRICS_ADDR")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or_else(|| SocketAddr::from(([0, 0, 0, 0], 9090)));
    spawn_metrics_server(
        metrics_addr,
        MetricsState {
            ready: ready.clone(),
            prometheus_handle,
            server: server_state.clone(),
        },
    );

    let shutdown_grace = Duration::from_secs(env_or("PROXYDB_SHUTDOWN_GRACE_SECS", 10));
    let (stopping_tx, mut stopping_rx) = tokio::sync::watch::channel(false);

    let mut codec_builder = LengthDelimitedCodec::builder();
    codec_builder.max_frame_length(usize::MAX);
    ready.store(true, Ordering::Relaxed);

    // tarpc's own `serde_transport::tcp::listen` only speaks plaintext TCP,
    // so the accept loop is built by hand here: accept a raw TCP connection,
    // upgrade it to TLS (rejecting anything that fails the handshake or
    // lacks a trusted client cert), then hand the resulting stream to the
    // same length-delimited/Bincode framing tarpc would normally set up.
    let serving = futures::stream::unfold(tcp_listener, |listener| async move {
        Some((listener.accept().await, listener))
    })
    .filter_map(|r| {
        future::ready(match r {
            Ok((stream, _peer_addr)) => Some(stream),
            Err(e) => {
                tracing::warn!(error = %e, "dropped errored inbound TCP connection");
                None
            }
        })
    })
    .then(|stream| {
        let acceptor = tls_acceptor.clone();
        async move {
            match acceptor.accept(stream).await {
                Ok(tls_stream) => {
                    let caller = tls_stream.get_ref().1.peer_certificates().and_then(|c| c.first()).and_then(|c| proxydb::caller_identity(c.as_ref()));
                    Some((tls_stream, caller))
                }
                Err(e) => {
                    tracing::warn!(error = %e, "dropped connection that failed TLS handshake");
                    None
                }
            }
        }
    })
    .filter_map(future::ready)
    .map(|(tls_stream, caller)| {
        let framed = codec_builder.new_framed(tls_stream);
        let transport = serde_transport::new(framed, Bincode::default());
        (server::BaseChannel::with_defaults(transport), caller)
    })
    // Stop accepting new channels once a shutdown signal fires; channels
    // already accepted keep draining below, for at most the grace period.
    .take_until({
        let ready = ready.clone();
        shutdown_signal().map(move |()| {
            ready.store(false, Ordering::Relaxed);
            let _ = stopping_tx.send(true);
        })
    })
    // Bound active channel handlers to avoid overload during bursts.
    .for_each_concurrent(500, |(channel, caller)| {
        // Concurrently within the connection, not one request at a time —
        // see serve_connection for the deadlock the sequential form caused.
        proxydb::serve_connection(channel, server_state.for_caller(caller))
    });

    // A client's channel is long-lived: works-server and the others keep one
    // open for as long as they run, so "until they finish naturally" was
    // never. A stopped proxydb went on serving, and writing, through every
    // channel it already had (found moving a tenant with proxydb-migrate,
    // docs/plan/postgres.md Phase 4). Past the grace period the remaining
    // channels are dropped; their clients reconnect to whatever starts next,
    // and abandoned transactions are rolled back below as before.
    tokio::select! {
        () = serving => {}
        () = async {
            let _ = stopping_rx.wait_for(|stopping| *stopping).await;
            tokio::time::sleep(shutdown_grace).await;
        } => {
            tracing::warn!(grace_secs = shutdown_grace.as_secs(), "clients still connected after the grace period; closing their channels");
        }
    }

    tracing::info!("in-flight requests drained; rolling back abandoned transactions");
    server_state.rollback_all_transactions().await;

    tracing::info!("running final WAL checkpoint");
    server_state.checkpoint_all().await;

    tracing::info!("shutdown complete");
    Ok(())
}
