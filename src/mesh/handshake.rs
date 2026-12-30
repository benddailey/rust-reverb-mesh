//! The mutual challenge-response that decides whether two nodes may link.
//!
//! Dialer D, listener L: D sends `Hello`; L checks protocol, apps and node, answers `Challenge`; D checks the same,
//! picks a shared key and sends `Prove`; L verifies and answers `Proven`; D verifies. Either side that rejects the
//! other sends `Refuse` (except where noted) and returns the reason. `Settled` is not part of this exchange.

use super::NodeId;
use super::keys::{MeshKey, Role, Transcript, choose_key, nonce};
use super::socket::PeerSocket;
use super::wire::{Envelope, negotiate};
use std::fmt;
use std::io;
use std::time::Duration;
use tokio::time::timeout as within;

/// Who we are to a peer.
pub(crate) struct Identity {
    pub node: NodeId,
    /// Fingerprint of the app IDs we serve.
    pub apps: String,
    pub keys: Vec<MeshKey>,
    pub protocol: (u32, u32),
}

/// The peer we linked with and the protocol version agreed.
#[derive(Debug)]
pub(crate) struct Handshaken {
    pub node: NodeId,
    /// The version both sides speak on the link: a message or question kind newer than it isn't sent there.
    pub version: u32,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Refusal {
    BadProof,
    NoSharedKey,
    AppsMismatch,
    Protocol { ours: (u32, u32), theirs: (u32, u32) },
    Myself,
    Refused(String),
    Malformed,
    Timeout,
    Closed,
}

impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Refusal::BadProof => f.write_str("bad proof"),
            Refusal::NoSharedKey => f.write_str("no shared APP_KEY"),
            Refusal::AppsMismatch => f.write_str("app ID mismatch"),
            Refusal::Protocol { ours, theirs } => write!(f, "protocol version {ours:?} vs {theirs:?}"),
            Refusal::Myself => f.write_str("reached itself"),
            Refusal::Refused(reason) => write!(f, "refused by peer: {reason}"),
            Refusal::Malformed => f.write_str("malformed handshake"),
            Refusal::Timeout => f.write_str("handshake timed out"),
            Refusal::Closed => f.write_str("connection closed"),
        }
    }
}

fn fingerprints(keys: &[MeshKey]) -> Vec<String> {
    keys.iter().map(|key| key.fingerprint().to_owned()).collect()
}

/// Node IDs are lowercase hex; anything else is not a peer of ours.
fn valid_node(node: &NodeId) -> bool {
    let text = node.to_string();
    !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn io_refusal(error: io::Error) -> Refusal {
    if error.kind() == io::ErrorKind::InvalidData {
        Refusal::Malformed
    } else {
        Refusal::Closed
    }
}

async fn recv(socket: &mut PeerSocket) -> Result<Envelope, Refusal> {
    match socket.recv_envelope().await {
        Ok(Some(Envelope::Refuse { reason })) => Err(if reason == Refusal::Myself.to_string() {
            Refusal::Myself
        } else {
            Refusal::Refused(reason)
        }),
        Ok(Some(envelope)) => Ok(envelope),
        Ok(None) => Err(Refusal::Closed),
        Err(error) => Err(io_refusal(error)),
    }
}

async fn send(socket: &mut PeerSocket, envelope: &Envelope) -> Result<(), Refusal> {
    socket.send(envelope).await.map_err(|_| Refusal::Closed)
}

/// Tells the peer why, best effort, and hands the reason back.
async fn refuse(socket: &mut PeerSocket, refusal: Refusal) -> Refusal {
    let _ = socket
        .send(&Envelope::Refuse {
            reason: refusal.to_string(),
        })
        .await;
    refusal
}

pub(crate) async fn dial(socket: &mut PeerSocket, me: &Identity, timeout: Duration) -> Result<Handshaken, Refusal> {
    within(timeout, dial_inner(socket, me))
        .await
        .unwrap_or(Err(Refusal::Timeout))
}

pub(crate) async fn accept(socket: &mut PeerSocket, me: &Identity, timeout: Duration) -> Result<Handshaken, Refusal> {
    within(timeout, accept_inner(socket, me))
        .await
        .unwrap_or(Err(Refusal::Timeout))
}

async fn dial_inner(socket: &mut PeerSocket, me: &Identity) -> Result<Handshaken, Refusal> {
    let dialer_nonce = nonce();
    send(
        socket,
        &Envelope::Hello {
            min: me.protocol.0,
            max: me.protocol.1,
            node: me.node.clone(),
            nonce: dialer_nonce.clone(),
            apps: me.apps.clone(),
            keys: fingerprints(&me.keys),
        },
    )
    .await?;

    let Envelope::Challenge {
        version,
        node,
        nonce: listener_nonce,
        apps,
        keys,
    } = recv(socket).await?
    else {
        return Err(refuse(socket, Refusal::Malformed).await);
    };
    if !valid_node(&node) {
        return Err(refuse(socket, Refusal::Malformed).await);
    }
    if node == me.node {
        // Without a Refuse: the listener is us, and told itself already.
        return Err(Refusal::Myself);
    }
    if apps != me.apps {
        return Err(refuse(socket, Refusal::AppsMismatch).await);
    }
    if negotiate(me.protocol, (version, version)) != Some(version) {
        let refusal = Refusal::Protocol {
            ours: me.protocol,
            theirs: (version, version),
        };
        return Err(refuse(socket, refusal).await);
    }
    let Some(key) = choose_key(&me.keys, &keys) else {
        return Err(refuse(socket, Refusal::NoSharedKey).await);
    };

    let dialer = me.node.to_string();
    let listener = node.to_string();
    let transcript = Transcript {
        dialer: &dialer,
        listener: &listener,
        dialer_nonce: &dialer_nonce,
        listener_nonce: &listener_nonce,
    };
    send(
        socket,
        &Envelope::Prove {
            key: key.fingerprint().to_owned(),
            proof: key.prove(Role::Dialer, &transcript),
        },
    )
    .await?;

    let Envelope::Proven { proof } = recv(socket).await? else {
        return Err(refuse(socket, Refusal::Malformed).await);
    };
    if !key.verify(Role::Listener, &transcript, &proof) {
        return Err(refuse(socket, Refusal::BadProof).await);
    }
    Ok(Handshaken { node, version })
}

async fn accept_inner(socket: &mut PeerSocket, me: &Identity) -> Result<Handshaken, Refusal> {
    let Envelope::Hello {
        min,
        max,
        node,
        nonce: dialer_nonce,
        apps,
        // The dialer's key list is for it to choose from; we find its choice in `Prove`.
        keys: _,
    } = recv(socket).await?
    else {
        return Err(refuse(socket, Refusal::Malformed).await);
    };
    if !valid_node(&node) {
        return Err(refuse(socket, Refusal::Malformed).await);
    }
    let Some(version) = negotiate(me.protocol, (min, max)) else {
        let refusal = Refusal::Protocol {
            ours: me.protocol,
            theirs: (min, max),
        };
        return Err(refuse(socket, refusal).await);
    };
    if apps != me.apps {
        return Err(refuse(socket, Refusal::AppsMismatch).await);
    }
    if node == me.node {
        return Err(refuse(socket, Refusal::Myself).await);
    }

    let listener_nonce = nonce();
    send(
        socket,
        &Envelope::Challenge {
            version,
            node: me.node.clone(),
            nonce: listener_nonce.clone(),
            apps: me.apps.clone(),
            keys: fingerprints(&me.keys),
        },
    )
    .await?;

    let Envelope::Prove { key, proof } = recv(socket).await? else {
        return Err(refuse(socket, Refusal::Malformed).await);
    };
    let Some(key) = me.keys.iter().find(|ours| ours.fingerprint() == key) else {
        return Err(refuse(socket, Refusal::NoSharedKey).await);
    };
    let dialer = node.to_string();
    let listener = me.node.to_string();
    let transcript = Transcript {
        dialer: &dialer,
        listener: &listener,
        dialer_nonce: &dialer_nonce,
        listener_nonce: &listener_nonce,
    };
    if !key.verify(Role::Dialer, &transcript, &proof) {
        return Err(refuse(socket, Refusal::BadProof).await);
    }
    send(
        socket,
        &Envelope::Proven {
            proof: key.prove(Role::Listener, &transcript),
        },
    )
    .await?;
    Ok(Handshaken { node, version })
}

#[cfg(test)]
mod tests {
    use super::super::keys::{apps_fingerprint, keys_from};
    use super::*;
    use tokio_tungstenite::WebSocketStream;
    use tokio_tungstenite::tungstenite::protocol::Role as WsRole;

    const WAIT: Duration = Duration::from_millis(500);

    fn identity(app_key: &str, previous: &[&str]) -> Identity {
        let previous: Vec<String> = previous.iter().map(|key| (*key).to_owned()).collect();
        Identity {
            node: NodeId::random(),
            apps: apps_fingerprint(["app"]),
            keys: keys_from(app_key, &previous),
            protocol: (1, 1),
        }
    }

    async fn pair() -> (PeerSocket, PeerSocket) {
        let (a, b) = tokio::io::duplex(64 * 1024);
        let client = WebSocketStream::from_raw_socket(a, WsRole::Client, None).await;
        let server = WebSocketStream::from_raw_socket(b, WsRole::Server, None).await;
        (
            PeerSocket::from_tungstenite(client),
            PeerSocket::from_tungstenite(server),
        )
    }

    async fn run(d: Identity, l: Identity) -> (Result<Handshaken, Refusal>, Result<Handshaken, Refusal>) {
        let (mut dialer, mut listener) = pair().await;
        tokio::join!(dial(&mut dialer, &d, WAIT), accept(&mut listener, &l, WAIT))
    }

    #[tokio::test]
    async fn peers_with_the_same_key_learn_each_others_node() {
        let (d, l) = (identity("key", &[]), identity("key", &[]));
        let (dn, ln) = (d.node.clone(), l.node.clone());
        let (dialed, accepted) = run(d, l).await;
        let (dialed, accepted) = (dialed.unwrap(), accepted.unwrap());
        assert_eq!(dialed.node, ln);
        assert_eq!(accepted.node, dn);
        assert_eq!((dialed.version, accepted.version), (1, 1));
    }

    #[tokio::test]
    async fn rotation_works_in_both_directions() {
        let (dialed, accepted) = run(identity("new", &["old"]), identity("old", &[])).await;
        assert!(dialed.is_ok() && accepted.is_ok(), "{dialed:?} {accepted:?}");
        let (dialed, accepted) = run(identity("old", &[]), identity("new", &["old"])).await;
        assert!(dialed.is_ok() && accepted.is_ok(), "{dialed:?} {accepted:?}");
    }

    #[tokio::test]
    async fn a_different_app_key_is_refused_with_no_shared_key() {
        let (dialed, accepted) = run(identity("one", &[]), identity("two", &[])).await;
        assert!(accepted.is_err());
        match dialed {
            Err(Refusal::NoSharedKey) => {}
            Err(Refusal::Refused(reason)) => assert!(reason.contains("no shared APP_KEY"), "{reason}"),
            other => panic!("{other:?}"),
        }
    }

    #[tokio::test]
    async fn different_apps_are_refused() {
        let mut l = identity("key", &[]);
        l.apps = apps_fingerprint(["other"]);
        let (dialed, accepted) = run(identity("key", &[]), l).await;
        assert_eq!(accepted.unwrap_err(), Refusal::AppsMismatch);
        assert_eq!(dialed.unwrap_err(), Refusal::Refused("app ID mismatch".into()));
    }

    #[tokio::test]
    async fn incompatible_protocols_are_refused() {
        let mut l = identity("key", &[]);
        l.protocol = (2, 2);
        let (dialed, accepted) = run(identity("key", &[]), l).await;
        assert!(matches!(accepted, Err(Refusal::Protocol { .. })), "{accepted:?}");
        assert!(matches!(dialed, Err(Refusal::Refused(_))), "{dialed:?}");
    }

    #[tokio::test]
    async fn a_forged_proof_is_refused() {
        let l = identity("key", &[]);
        let (mut forger, mut listener) = pair().await;
        let forge = async {
            forger
                .send(&Envelope::Hello {
                    min: 1,
                    max: 1,
                    node: NodeId::random(),
                    nonce: nonce(),
                    apps: l.apps.clone(),
                    keys: fingerprints(&l.keys),
                })
                .await
                .unwrap();
            let Some(Envelope::Challenge { keys, .. }) = forger.recv_envelope().await.unwrap() else {
                panic!("no challenge")
            };
            forger
                .send(&Envelope::Prove {
                    key: keys[0].clone(),
                    proof: "00".into(),
                })
                .await
                .unwrap();
            forger.recv_envelope().await.unwrap()
        };
        let (reply, accepted) = tokio::join!(forge, accept(&mut listener, &l, WAIT));
        assert_eq!(accepted.unwrap_err(), Refusal::BadProof);
        assert_eq!(
            reply,
            Some(Envelope::Refuse {
                reason: "bad proof".into()
            })
        );
    }

    #[tokio::test]
    async fn reaching_itself_is_detected() {
        let d = identity("key", &[]);
        let l = Identity {
            node: d.node.clone(),
            apps: d.apps.clone(),
            keys: d.keys.clone(),
            protocol: (1, 1),
        };
        let (dialed, _) = run(d, l).await;
        assert_eq!(dialed.unwrap_err(), Refusal::Myself);
    }

    #[tokio::test]
    async fn a_non_hex_node_is_malformed() {
        let mut d = identity("key", &[]);
        d.node = NodeId::from("Not Hex".to_owned());
        let (_, accepted) = run(d, identity("key", &[])).await;
        assert_eq!(accepted.unwrap_err(), Refusal::Malformed);
    }

    #[tokio::test]
    async fn a_silent_peer_times_out() {
        let (_silent, mut listener) = pair().await;
        let started = std::time::Instant::now();
        let result = accept(&mut listener, &identity("key", &[]), Duration::from_millis(100)).await;
        assert_eq!(result.unwrap_err(), Refusal::Timeout);
        assert!(started.elapsed() < Duration::from_millis(200));
    }
}
