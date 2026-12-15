use anyhow::Context as _;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::get;
use futures::prelude::*;
use proxydb::ProxyServer;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;

// ---------------------------------------------------------
// 1. Idle connection eviction
// ---------------------------------------------------------
// Runs forever in the background, dropping tenant entries that haven't been
// touched within the idle window. In-flight requests are unaffected: each
// holds its own connection-cache entry independent of this sweep.
// Every 60 s: closes pooled Postgres connections idle longer than
// PROXYDB_PG_IDLE_SECS, so a pool that grew in a burst shrinks again, and
// forgets per-tenant bookkeeping for tenants not seen since (lean-runtime L1).
fn spawn_pg_idle_reaper(server: ProxyServer, idle: Duration) {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_secs(60));
        loop {
            ticker.tick().await;
            let closed = server.reap_idle_pg(idle);
            if closed > 0 {
                metrics::counter!("proxydb_pg_connections_reaped_total").increment(closed as u64);
            }
        }
    });
}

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
    let (sqlite_now, sqlite_peak) = state.server.sqlite_memory_bytes();
    metrics::gauge!("proxydb_sqlite_memory_bytes").set(sqlite_now as f64);
    metrics::gauge!("proxydb_sqlite_memory_highwater_bytes").set(sqlite_peak as f64);
    if let Some(rss) = proxydb::process_rss_bytes() {
        metrics::gauge!("process_resident_memory_bytes").set(rss as f64);
    }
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

async fn build_server(tuning: &proxydb::Tuning) -> anyhow::Result<ProxyServer> {
    Ok(build_engines(tuning)
        .await?
        .with_tuning(tuning)
        .with_access_policy(access_policy())
        .with_pg_checkout_timeout(Duration::from_millis(env_or("PROXYDB_PG_CHECKOUT_TIMEOUT_MS", 5000u64))))
}

async fn build_engines(tuning: &proxydb::Tuning) -> anyhow::Result<ProxyServer> {
    let engines = std::env::var("PROXYDB_ENGINES").unwrap_or_else(|_| "sqlite".into());
    let names: Vec<&str> = engines.split(',').map(str::trim).filter(|s| !s.is_empty()).collect();
    if let Some(bad) = names.iter().find(|n| !matches!(**n, "sqlite" | "postgres")) {
        anyhow::bail!("PROXYDB_ENGINES names an unknown engine: {bad}");
    }
    if !names.contains(&"postgres") {
        return Ok(ProxyServer::new("./data"));
    }
    #[cfg(not(feature = "postgres"))]
    let _ = tuning;
    #[cfg(not(feature = "postgres"))]
    anyhow::bail!("PROXYDB_ENGINES names postgres, but this is the lite build, without the Postgres engine");
    #[cfg(feature = "postgres")]
    build_postgres(tuning, &engines).await
}

#[cfg(feature = "postgres")]
async fn build_postgres(tuning: &proxydb::Tuning, engines: &str) -> anyhow::Result<ProxyServer> {
    let tx_timeout_secs: u64 = env_or("PROXYDB_TX_TIMEOUT_SECS", 30);
    let settings = proxydb::PgSettings {
        primary_url: std::env::var("PROXYDB_PG_PRIMARY_URL")
            .context("PROXYDB_PG_PRIMARY_URL must be set when PROXYDB_ENGINES names postgres")?,
        write_pool_max: tuning.pg_write_pool_max,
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
        read_pool_max: tuning.pg_read_pool_max,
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
    let clusters = proxydb::ClusterSpec::parse_list(&std::env::var("PROXYDB_PG_CLUSTERS").unwrap_or_default())
        .map_err(anyhow::Error::msg)?;
    let place = proxydb::Placement::parse(&std::env::var("PROXYDB_PG_PLACE").unwrap_or_default());
    let names: Vec<String> = clusters.iter().map(|c| c.name.clone()).collect();
    let server = ProxyServer::with_postgres("./data", settings.clone(), unknown)
        .await
        .map_err(anyhow::Error::msg)?
        .with_pg_clusters(&settings, clusters, place.clone())
        .await
        .map_err(anyhow::Error::msg)?;
    tracing::info!(engines = %engines, ?unknown, clusters = ?names, ?place, "postgres engine enabled");
    Ok(server)
}

// Reads PROXYDB_TLS_CERT / PROXYDB_TLS_KEY / PROXYDB_TLS_CLIENT_CA and builds
// a client-cert-verifying TLS acceptor. Fails fast on startup rather than
// falling back to plaintext if config is missing or invalid.
fn build_tls_acceptor() -> anyhow::Result<TlsAcceptor> {
    let cert_path = std::env::var("PROXYDB_TLS_CERT").context("PROXYDB_TLS_CERT must be set")?;
    let key_path = std::env::var("PROXYDB_TLS_KEY").context("PROXYDB_TLS_KEY must be set")?;
    let client_ca_path = std::env::var("PROXYDB_TLS_CLIENT_CA").context("PROXYDB_TLS_CLIENT_CA must be set")?;
    proxydb::tls_acceptor(&cert_path, &key_path, &client_ca_path)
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

// Feature `mimalloc` (off by default): see Cargo.toml and docs/bench.md.
#[cfg(feature = "mimalloc")]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn main() -> anyhow::Result<()> {
    // Read before the runtime exists: it sizes the runtime.
    let threads = proxydb::Tuning::from_env().map_err(anyhow::Error::msg)?;
    let mut rt = tokio::runtime::Builder::new_multi_thread();
    rt.enable_all();
    if threads.worker_threads > 0 {
        rt.worker_threads(threads.worker_threads);
    }
    // Blocking threads are for SQLite calls (L3). PROXYDB_SQLITE_THREADS
    // bounds how many run at once; this only caps the pool (tokio's default
    // is 512) for whatever else uses it.
    rt.max_blocking_threads(threads.sqlite.max_open.clamp(16, 512) + 8);
    rt.build()?.block_on(serve())
}

async fn serve() -> anyhow::Result<()> {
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

    let tuning = proxydb::Tuning::from_env().map_err(anyhow::Error::msg)?;
    if tuning.sqlite_heap_mb > 0 {
        proxydb::set_sqlite_heap_limit(tuning.sqlite_heap_mb << 20).await.map_err(anyhow::Error::msg)?;
    }
    tracing::info!(?tuning, "limits");
    let server_state = build_server(&tuning).await?;
    spawn_pg_idle_reaper(server_state.clone(), tuning.pg_idle);

    spawn_idle_eviction_sweep(server_state.clone(), tuning.idle_timeout);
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

    ready.store(true, Ordering::Relaxed);

    let listen = proxydb::ListenOptions {
        handshake_timeout: Duration::from_secs(env_or("PROXYDB_TLS_HANDSHAKE_TIMEOUT_SECS", 10u64).max(1)),
        max_handshakes: tuning.max_handshakes,
        max_frame_bytes: proxydb::frame_limit(tuning.max_frame_bytes, tuning.sqlite.max_result_bytes),
        ..proxydb::ListenOptions::default()
    };
    let serving = proxydb::serve_tls(tcp_listener, tls_acceptor, server_state.clone(), listen, {
        let ready = ready.clone();
        shutdown_signal().map(move |()| {
            ready.store(false, Ordering::Relaxed);
            let _ = stopping_tx.send(true);
        })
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
