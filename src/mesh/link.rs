//! A settled link's I/O: settling, then a writer task and a reader that dispatches to [`Mesh::receive`].

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt as _, StreamExt as _};
use tokio::sync::mpsc;
use tokio::time::timeout;

use super::peers::{Closer, Unsettled};
use super::socket::{Incoming, Outgoing, PeerSink, PeerSocket, PeerStream};
use super::wire::{self, Envelope};
use super::{Activity, Mesh, NodeId};

/// How long a closing link may take to send its close frame.
const CLOSE_WITHIN: Duration = Duration::from_millis(250);

impl Mesh {
    /// Settles the link to `peer` and runs it until it closes. Returns whether it settled.
    pub(super) async fn link(self: Arc<Self>, socket: PeerSocket, peer: NodeId, address: SocketAddr) -> bool {
        let (mut sink, mut stream) = socket.split();
        let capacity = self.settings.queue_capacity;
        let arbiter = *self.node() < peer;
        let settled = if arbiter {
            self.peers.settle(&peer, true, capacity)
        } else {
            match timeout(self.settings.timing.handshake_timeout, reads_settled(&mut stream)).await {
                Ok(true) => self.peers.settle(&peer, false, capacity),
                // A close before `Settled` is the arbiter's choice of another link.
                _ => return false,
            }
        };
        let link = match settled {
            Ok(settled) => settled,
            Err(unsettled) => {
                if arbiter {
                    let reason = match unsettled {
                        Unsettled::Duplicate => "duplicate",
                        Unsettled::Stopped => "shutting down",
                    };
                    let refuse = wire::encode(&Envelope::Refuse { reason: reason.into() });
                    let _ = timeout(CLOSE_WITHIN, async {
                        sink.send(Outgoing::Text(refuse)).await?;
                        sink.send(Outgoing::Close).await
                    })
                    .await;
                }
                return false;
            }
        };

        self.log.record(|| Activity::PeerConnected {
            node: peer.clone(),
            address,
        });
        let writer = tokio::spawn(write(
            sink,
            link.queue,
            link.closer.clone(),
            self.settings.timing.ping_every,
        ));
        let reason = self.read(&peer, stream, &link.closer).await;
        self.peers.remove(&peer, link.id);
        self.log.record(|| Activity::PeerLost {
            node: peer.clone(),
            reason,
        });
        let _ = writer.await;

        true
    }

    /// Reads the link until it closes, for whatever reason, and returns the reason.
    async fn read(&self, peer: &NodeId, mut stream: PeerStream, closer: &Closer) -> String {
        let liveness = self.settings.timing.liveness_timeout;
        let closed = closer.closed();
        tokio::pin!(closed);
        loop {
            tokio::select! {
                biased;
                reason = &mut closed => return reason,
                // Any frame, pings included, shows the peer is alive...
                next = timeout(liveness, stream.next()) => match next {
                    Err(_) => closer.close("missed pings"),
                    Ok(None | Some(Ok(Incoming::Close))) => closer.close("closed by peer"),
                    Ok(Some(Err(error))) => closer.close(error.to_string()),
                    Ok(Some(Ok(Incoming::Ping | Incoming::Pong))) => {}
                    Ok(Some(Ok(Incoming::Text(text)))) => match wire::decode(&text) {
                        Ok(envelope) => self.receive(peer, envelope),
                        // A newer kind of a known message: ignored, as unknown types are...
                        Err(_) => self.ignore(peer, "an undecodable message"),
                    },
                },
            }
        }
    }
}

/// Whether the link's first message is `Settled`, skipping pings.
async fn reads_settled(stream: &mut PeerStream) -> bool {
    loop {
        match stream.next().await {
            Some(Ok(Incoming::Ping | Incoming::Pong)) => {}
            Some(Ok(Incoming::Text(text))) => return matches!(wire::decode(&text), Ok(Envelope::Settled)),
            _ => return false,
        }
    }
}

/// Writes the link's queue in order, and a ping every `ping_every`, until the link closes.
async fn write(mut sink: PeerSink, mut queue: mpsc::Receiver<Arc<str>>, closer: Closer, ping_every: Duration) {
    let closed = closer.closed();
    tokio::pin!(closed);
    let mut ping = tokio::time::interval(ping_every);
    ping.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        let outgoing = tokio::select! {
            biased;
            _ = &mut closed => break,
            text = queue.recv() => match text {
                Some(text) => Outgoing::Text(text),
                None => break,
            },
            _ = ping.tick() => Outgoing::Ping,
        };
        // A peer that stops reading mustn't keep the link from closing...
        let sent = tokio::select! {
            biased;
            _ = &mut closed => break,
            sent = sink.send(outgoing) => sent,
        };
        if let Err(error) = sent {
            closer.close(format!("write failed: {error}"));
            break;
        }
    }
    let _ = timeout(CLOSE_WITHIN, sink.send(Outgoing::Close)).await;
}
