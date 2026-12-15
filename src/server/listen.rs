// ---------------------------------------------------------
// The mTLS listener
// ---------------------------------------------------------
// The server is directly network-reachable with no reverse proxy or mesh in
// front of it, so encryption and authentication are both handled here: only
// callers holding a certificate signed by the configured client CA can
// complete a handshake at all.
//
// tarpc's own `serde_transport::tcp::listen` only speaks plaintext TCP, so
// the accept loop is built by hand: accept a TCP connection, upgrade it to
// TLS, then hand the stream to the same length-delimited/Bincode framing
// tarpc would set up. Moved here from main.rs so it can be tested
// (docs/plan/lean-runtime.md, phase R).

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context as _;
use futures::{future, StreamExt};
use tarpc::serde_transport;
use tarpc::server::BaseChannel;
use tarpc::tokio_util::codec::length_delimited::LengthDelimitedCodec;
use tokio::net::TcpListener;
use tokio_rustls::rustls::{
    self,
    pki_types::{CertificateDer, PrivateKeyDer},
    server::WebPkiClientVerifier,
};
use tokio_rustls::TlsAcceptor;
use tokio_serde::formats::Bincode;

use super::{caller_identity, serve_connection, ProxyServer};

/// Limits on accepting connections.
#[derive(Debug, Clone)]
pub struct ListenOptions {
    /// A connection that hasn't finished its TLS handshake by then is closed
    /// (`PROXYDB_TLS_HANDSHAKE_TIMEOUT_SECS`).
    pub handshake_timeout: Duration,
    /// Handshakes in progress at once (`PROXYDB_MAX_HANDSHAKES`).
    pub max_handshakes: usize,
    /// Channels served at once. Past it, new connections wait in the
    /// kernel's accept queue.
    pub max_channels: usize,
    /// The largest frame, or `None` for no limit. tarpc's framing applies
    /// one limit to both directions, so this must hold the largest request
    /// (`PROXYDB_MAX_FRAME_MB`; the largest works-core migration script is
    /// 24 KB) *and* the largest reply. [`frame_limit`] derives it from the
    /// result cap. A bigger frame is a protocol error that ends its
    /// connection.
    pub max_frame_bytes: Option<usize>,
}

impl Default for ListenOptions {
    fn default() -> Self {
        ListenOptions { handshake_timeout: Duration::from_secs(10), max_handshakes: 64, max_channels: 500, max_frame_bytes: None }
    }
}

/// Serves every connection `listener` accepts until `shutdown` resolves,
/// then drains the channels already accepted. Handshakes run concurrently,
/// at most `max_handshakes` at once, each bounded by `handshake_timeout`:
/// they used to run one after another with no limit, so a single client
/// that opened a socket and never spoke TLS stopped everyone else
/// connecting.
pub async fn serve_tls(
    listener: TcpListener,
    acceptor: TlsAcceptor,
    server: ProxyServer,
    options: ListenOptions,
    shutdown: impl Future<Output = ()>,
) {
    let mut codec_builder = LengthDelimitedCodec::builder();
    codec_builder.max_frame_length(options.max_frame_bytes.map_or(usize::MAX, |m| m.max(1 << 20)));
    let handshake_timeout = options.handshake_timeout;

    futures::stream::unfold(listener, |listener| async move { Some((listener.accept().await, listener)) })
        .filter_map(|r| {
            future::ready(match r {
                Ok((stream, _peer_addr)) => Some(stream),
                Err(e) => {
                    tracing::warn!(error = %e, "dropped errored inbound TCP connection");
                    None
                }
            })
        })
        .map(|stream| {
            let acceptor = acceptor.clone();
            async move {
                match tokio::time::timeout(handshake_timeout, acceptor.accept(stream)).await {
                    Ok(Ok(tls_stream)) => {
                        let caller = tls_stream
                            .get_ref()
                            .1
                            .peer_certificates()
                            .and_then(|c| c.first())
                            .and_then(|c| caller_identity(c.as_ref()));
                        Some((tls_stream, caller))
                    }
                    Ok(Err(e)) => {
                        metrics::counter!("proxydb_tls_handshake_failures_total", "reason" => "tls").increment(1);
                        tracing::warn!(error = %e, "dropped connection that failed TLS handshake");
                        None
                    }
                    Err(_) => {
                        metrics::counter!("proxydb_tls_handshake_failures_total", "reason" => "timeout").increment(1);
                        tracing::warn!(timeout_secs = handshake_timeout.as_secs(), "dropped connection that did not finish its TLS handshake in time");
                        None
                    }
                }
            }
        })
        .buffer_unordered(options.max_handshakes.max(1))
        .filter_map(future::ready)
        .map(|(tls_stream, caller)| {
            let framed = codec_builder.new_framed(tls_stream);
            let transport = serde_transport::new(framed, Bincode::default());
            (BaseChannel::with_defaults(transport), caller)
        })
        // Stop accepting new channels once shutdown fires; channels already
        // accepted keep draining below.
        .take_until(shutdown)
        .for_each_concurrent(options.max_channels.max(1), |(channel, caller)| {
            // Concurrently within the connection, not one request at a time:
            // see serve_connection for the deadlock the sequential form caused.
            serve_connection(channel, server.for_caller(caller))
        })
        .await;
}

/// The frame limit for a request cap and a result cap (0 = none). With no
/// result cap, a reply has no bound, so neither can the frame. With one, a
/// reply is at most the cap (it counts every statement of a batch, and
/// `approx_bytes` over-counts what bincode writes), and twice the cap plus
/// 1 MiB leaves room for the envelope.
pub fn frame_limit(max_request_bytes: usize, max_result_bytes: usize) -> Option<usize> {
    (max_result_bytes > 0).then(|| max_request_bytes.max(2 * max_result_bytes + (1 << 20)))
}

/// A TLS acceptor that requires a client certificate signed by `client_ca_path`.
pub fn tls_acceptor(cert_path: &str, key_path: &str, client_ca_path: &str) -> anyhow::Result<TlsAcceptor> {
    let cert_chain = load_certs(cert_path)?;
    let key = load_private_key(key_path)?;

    let mut client_auth_roots = rustls::RootCertStore::empty();
    for root in load_certs(client_ca_path)? {
        client_auth_roots.add(root).context("adding client CA certificate to trust store")?;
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
        match rustls_pemfile::read_one(&mut reader).with_context(|| format!("parsing TLS key file {path}"))? {
            Some(rustls_pemfile::Item::Pkcs1Key(key)) => return Ok(key.into()),
            Some(rustls_pemfile::Item::Pkcs8Key(key)) => return Ok(key.into()),
            Some(rustls_pemfile::Item::Sec1Key(key)) => return Ok(key.into()),
            None => break,
            _ => continue,
        }
    }
    anyhow::bail!("no private key found in {path}")
}
