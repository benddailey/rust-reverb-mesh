//! Dialing a listed peer: connect, handshake, link, and redial once the link ends, backing off until a link settles.
//!
//! Each listed `host:port` is resolved once; Task 8 re-resolves names.

use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{CryptoProvider, verify_tls12_signature, verify_tls13_signature};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{ClientConfig, DigitallySignedStruct, SignatureScheme};
use tokio::net::TcpStream;
use tokio::time::{sleep, timeout};
use tokio_rustls::TlsConnector;
use tokio_tungstenite::client_async_with_config;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;

use super::config::PeerEntry;
use super::handshake::{self, Refusal};
use super::socket::PeerSocket;
use super::{Activity, Mesh};

/// Dials `entry` until the server stops, keeping a link to whichever node answers there. Stops for good once the
/// address turns out to be this server's own.
pub(super) async fn dial(mesh: Arc<Mesh>, entry: PeerEntry) {
    let timing = mesh.settings.timing.clone();
    let mut backoff = timing.backoff_min;
    let failed = |backoff: &mut Duration| {
        let wait = *backoff;
        *backoff = (*backoff * 2).min(timing.backoff_max);
        wait
    };

    let address = loop {
        let resolved = tokio::net::lookup_host((entry.host.as_str(), entry.port)).await;
        match resolved.ok().and_then(|mut addresses| addresses.next()) {
            Some(address) => break address,
            None => sleep(failed(&mut backoff)).await,
        }
    };

    loop {
        let mut socket = match connect(&mesh, address).await {
            Ok(socket) => socket,
            Err(_) => {
                sleep(failed(&mut backoff)).await;
                continue;
            }
        };
        match handshake::dial(&mut socket, &mesh.identity, timing.handshake_timeout).await {
            // This address is this server's own...
            Err(Refusal::Myself) => {
                mesh.reached_itself();
                return;
            }
            Err(refusal) => {
                mesh.log.record(|| Activity::HandshakeRefused {
                    address,
                    reason: refusal.to_string(),
                });
                sleep(failed(&mut backoff)).await;
            }
            Ok(peer) => {
                // In its own task, so that stopping the dialer closes the link as stopping the server does...
                let link = Arc::clone(&mesh).link(socket, peer.node.clone(), address);
                let settled = tokio::spawn(link).await.unwrap_or(false);
                // Another link to the same node may have settled instead; redial once it's gone...
                mesh.peers.unlinked(&peer.node).await;
                // A dialer refused again and again as a duplicate backs off as any other...
                if settled {
                    backoff = timing.backoff_min;
                } else {
                    sleep(failed(&mut backoff)).await;
                }
            }
        }
    }
}

/// Opens a WebSocket to `/_mesh` at `address`, over TLS when the server serves TLS, within the dial timeout.
async fn connect(mesh: &Mesh, address: SocketAddr) -> io::Result<PeerSocket> {
    let url = format!("{}://{address}{}/_mesh", mesh.scheme, mesh.prefix);
    let config = WebSocketConfig::default()
        .max_message_size(Some(mesh.max_message_size))
        .max_frame_size(Some(mesh.max_message_size));
    let connecting = async {
        let stream = TcpStream::connect(address).await?;
        stream.set_nodelay(true)?;
        match &mesh.tls {
            None => {
                let (socket, _) = client_async_with_config(url, stream, Some(config))
                    .await
                    .map_err(io::Error::other)?;
                Ok(PeerSocket::from_tungstenite(socket))
            }
            Some(tls) => {
                let stream = TlsConnector::from(Arc::clone(tls))
                    .connect(ServerName::IpAddress(address.ip().into()), stream)
                    .await?;
                let (socket, _) = client_async_with_config(url, stream, Some(config))
                    .await
                    .map_err(io::Error::other)?;
                Ok(PeerSocket::from_tungstenite(socket))
            }
        }
    };

    timeout(mesh.settings.timing.dial_timeout, connecting)
        .await
        .unwrap_or_else(|_| Err(io::ErrorKind::TimedOut.into()))
}

/// The TLS settings peers dial with: any certificate is accepted, since peers are dialed by IP and the internal
/// network is trusted, but the server must still prove it holds the certificate's key.
pub(super) fn tls_config() -> Arc<ClientConfig> {
    crate::tls::install_crypto_provider();
    let provider = CryptoProvider::get_default()
        .cloned()
        .expect("the crypto provider was just installed");
    let mut config = ClientConfig::builder_with_provider(Arc::clone(&provider))
        .with_safe_default_protocol_versions()
        .expect("the default crypto provider supports the default protocol versions")
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(AnyCertificate(provider)))
        .with_no_client_auth();
    config.alpn_protocols = vec![b"http/1.1".to_vec()];

    Arc::new(config)
}

/// Accepts any certificate, checking only the handshake's signatures.
#[derive(Debug)]
struct AnyCertificate(Arc<CryptoProvider>);

impl ServerCertVerifier for AnyCertificate {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        certificate: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls12_signature(
            message,
            certificate,
            signature,
            &self.0.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        certificate: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls13_signature(
            message,
            certificate,
            signature,
            &self.0.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}
