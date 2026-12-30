//! A settled link's I/O: settling, then a writer task and a reader that dispatches to [`Mesh::receive`].

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt as _, StreamExt as _};
use tokio::sync::mpsc;
use tokio::time::timeout;

use super::peers::{Closer, Settled, Side, Unsettled};
use super::socket::{Incoming, Outgoing, PeerSink, PeerSocket, PeerStream};
use super::wire::{self, Envelope};
use super::{Activity, Mesh, NodeId};

/// How long a closing link may take to send its close frame.
const CLOSE_WITHIN: Duration = Duration::from_millis(250);

impl Mesh {
    /// Settles the link to `peer`, which speaks protocol `version` on it, and runs it until it closes. Returns whether
    /// it settled.
    pub(super) async fn link(
        self: Arc<Self>,
        socket: PeerSocket,
        peer: NodeId,
        version: u32,
        address: SocketAddr,
    ) -> bool {
        let _running = self.running.subscribe();
        let (mut sink, mut stream) = socket.split();
        let capacity = self.settings.queue_capacity;
        let arbiter = *self.node() < peer;
        let side = if arbiter {
            Side::Arbiter
        } else {
            match timeout(self.settings.timing.handshake_timeout, reads_settled(&mut stream)).await {
                Ok(Some(order)) => Side::Other { order },
                // A close before `Settled` is the arbiter's choice of another link.
                _ => return false,
            }
        };
        let settled = self.settle(&peer, side, capacity);
        let link = match settled {
            Ok(settled) => settled,
            Err(unsettled) => {
                if arbiter {
                    let reason = match unsettled {
                        Unsettled::Duplicate | Unsettled::Stale => "duplicate",
                        Unsettled::Stopped => "shutting down",
                        Unsettled::SaidBye => "said bye",
                        #[cfg(test)]
                        Unsettled::Held => "held by a test",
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

        self.log.record_mesh(|| Activity::PeerConnected {
            node: peer.clone(),
            address,
            version,
        });
        let writer = tokio::spawn(write(
            sink,
            link.queue,
            link.closer.clone(),
            self.settings.timing.ping_every,
        ));
        let reason = self.read(&peer, link.id, stream, &link.closer).await;
        // Only the end of the node's own link starts its grace, not that of a link a newer one replaced...
        if self.peers.remove(&peer, link.id) {
            self.start_grace(peer.clone(), link.id, self.settings.timing.crash_grace);
        }
        self.log.record_mesh(|| Activity::PeerLost {
            node: peer.clone(),
            reason,
        });
        let _ = writer.await;

        true
    }

    /// Settles the link to `peer` as `side`, with this server's presence snapshot queued first. Each app's presence
    /// gate is held for write from before the snapshot is taken until the link is in the table, so each presence
    /// delta is either in the snapshot or sent on the link after it.
    fn settle(&self, peer: &NodeId, side: Side, capacity: usize) -> Result<Settled, Unsettled> {
        let gates: Vec<_> = self.apps.iter().map(|app| app.hold_presence()).collect();
        let snapshot = self
            .apps
            .iter()
            .flat_map(|app| wire::snapshot_chunks(app.id(), app.presence_snapshot(), self.settings.chunk_bytes))
            .map(|chunk| wire::encode(&chunk))
            .collect();
        let settled = self.peers.settle(peer, side, capacity, snapshot);
        drop(gates);

        settled
    }

    /// Reads the link `link` until it closes, for whatever reason, and returns the reason.
    async fn read(&self, peer: &NodeId, link: u64, mut stream: PeerStream, closer: &Closer) -> String {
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
                        Ok(envelope) => self.receive(peer, link, envelope),
                        // A newer kind of a known message: ignored, as unknown types are...
                        Err(_) => self.ignore(peer, "an undecodable message"),
                    },
                },
            }
        }
    }
}

/// The order `Settled` gives, if it is the link's first message, skipping pings.
async fn reads_settled(stream: &mut PeerStream) -> Option<u64> {
    loop {
        match stream.next().await {
            Some(Ok(Incoming::Ping | Incoming::Pong)) => {}
            Some(Ok(Incoming::Text(text))) => match wire::decode(&text) {
                Ok(Envelope::Settled { link }) => return Some(link),
                _ => return None,
            },
            _ => return None,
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
    // Closing the sink sends a close frame, or, when the peer closed first, flushes the reply to its close, which a
    // write racing the peer's close fails to send. On a connection that's gone, it fails at once...
    let _ = timeout(CLOSE_WITHIN, sink.close()).await;
}
