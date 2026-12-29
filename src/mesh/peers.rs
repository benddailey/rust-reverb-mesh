//! The link table: which nodes this node has settled links with, and the queues that reach them.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use tokio::sync::{mpsc, watch};

use super::wire::{self, Envelope};
use super::{NodeId, lock};
use crate::server::{Activity, Log};

/// Ends a link once, with the first reason given, and wakes whoever waits for it to end.
#[derive(Clone)]
pub(super) struct Closer(Arc<watch::Sender<Option<String>>>);

impl Closer {
    pub(super) fn new() -> Closer {
        Closer(Arc::new(watch::Sender::new(None)))
    }

    pub(super) fn close(&self, reason: impl Into<String>) {
        self.0.send_if_modified(|closed| {
            let first = closed.is_none();
            if first {
                *closed = Some(reason.into());
            }
            first
        });
    }

    pub(super) fn is_closed(&self) -> bool {
        self.0.borrow().is_some()
    }

    /// Resolves with the reason once the link is closed.
    pub(super) async fn closed(&self) -> String {
        let mut closed = self.0.subscribe();
        let reason = closed
            .wait_for(Option::is_some)
            .await
            .expect("the closer holds its own sender");

        reason.clone().unwrap_or_default()
    }
}

/// A settled link, as the link table holds it.
struct Link {
    /// Tells this link from a later one to the same node.
    id: u64,
    queue: mpsc::Sender<Arc<str>>,
    closer: Closer,
}

impl Link {
    fn is_open(&self) -> bool {
        !self.closer.is_closed()
    }
}

/// What this node knows of another node. Task 11 adds the grace period after a link is lost.
enum NodeState {
    Linked(Link),
}

impl NodeState {
    /// The node's settled link, unless it is closing.
    fn open_link(&self) -> Option<&Link> {
        match self {
            NodeState::Linked(link) => link.is_open().then_some(link),
        }
    }
}

/// The links to other nodes, which applications send through. Cheap to clone.
#[derive(Clone)]
pub(crate) struct Peers(Arc<PeersInner>);

struct PeersInner {
    /// The link table: the last lock in the lock order (see `server::app`). Nothing calls into an
    /// application or its channels while holding it.
    nodes: Mutex<HashMap<NodeId, NodeState>>,
    /// Set, with the table locked, once the server stops; no link settles after it.
    stopped: AtomicBool,
    next_link: AtomicU64,
    log: Log,
}

/// A link just settled: what its tasks need.
pub(super) struct Settled {
    pub(super) id: u64,
    pub(super) closer: Closer,
    pub(super) queue: mpsc::Receiver<Arc<str>>,
}

/// Why a link didn't settle.
pub(super) enum Unsettled {
    Duplicate,
    Stopped,
}

impl Peers {
    pub(crate) fn new(log: Log) -> Peers {
        Peers(Arc::new(PeersInner {
            nodes: Mutex::new(HashMap::new()),
            stopped: AtomicBool::new(false),
            next_link: AtomicU64::new(0),
            log,
        }))
    }

    fn nodes(&self) -> MutexGuard<'_, HashMap<NodeId, NodeState>> {
        lock(&self.0.nodes)
    }

    /// Queues `envelope` on every settled link. A link whose queue is full closes, so no peer can stall the sender.
    // Task 10 publishes through it.
    #[allow(dead_code)]
    pub(crate) fn send_all(&self, envelope: &Envelope) {
        let text = wire::encode(envelope);
        for (node, state) in self.nodes().iter() {
            let Some(link) = state.open_link() else {
                continue;
            };
            if let Err(mpsc::error::TrySendError::Full(_)) = link.queue.try_send(Arc::clone(&text)) {
                link.closer.close("queue overflow");
                self.0.log.record(|| Activity::PeerOverflow { node: node.clone() });
            }
        }
    }

    /// How many nodes this node has a settled link with.
    pub(crate) fn connected(&self) -> usize {
        self.nodes()
            .values()
            .filter(|state| state.open_link().is_some())
            .count()
    }

    /// Whether this node has a settled link to `node`.
    pub(crate) fn is_linked(&self, node: &NodeId) -> bool {
        self.nodes().get(node).and_then(NodeState::open_link).is_some()
    }

    /// Settles a new link to `node`. As the arbiter, only when there's no settled link to it, and with `Settled`
    /// queued first; otherwise the arbiter has settled this link, so it replaces any older one.
    pub(super) fn settle(&self, node: &NodeId, arbiter: bool, capacity: usize) -> Result<Settled, Unsettled> {
        let mut nodes = self.nodes();
        if self.0.stopped.load(Ordering::Relaxed) {
            return Err(Unsettled::Stopped);
        }
        let existing = nodes.get(node).and_then(NodeState::open_link);
        if arbiter && existing.is_some() {
            return Err(Unsettled::Duplicate);
        }
        if let Some(existing) = existing {
            existing.closer.close("replaced by a newer link");
        }

        let (queue, receiver) = mpsc::channel(capacity);
        if arbiter {
            let _ = queue.try_send(wire::encode(&Envelope::Settled));
        }
        let link = Link {
            id: self.0.next_link.fetch_add(1, Ordering::Relaxed),
            queue,
            closer: Closer::new(),
        };
        let settled = Settled {
            id: link.id,
            closer: link.closer.clone(),
            queue: receiver,
        };
        nodes.insert(node.clone(), NodeState::Linked(link));

        Ok(settled)
    }

    /// Forgets the link `id` to `node`, unless a newer link has replaced it.
    pub(super) fn remove(&self, node: &NodeId, id: u64) {
        let mut nodes = self.nodes();
        if let Some(NodeState::Linked(link)) = nodes.get(node)
            && link.id == id
        {
            nodes.remove(node);
        }
    }

    /// Resolves once this node has no open link to `node`.
    pub(super) async fn unlinked(&self, node: &NodeId) {
        loop {
            let closer = self
                .nodes()
                .get(node)
                .and_then(NodeState::open_link)
                .map(|link| link.closer.clone());
            match closer {
                Some(closer) => {
                    closer.closed().await;
                }
                None => return,
            }
        }
    }

    /// Closes every link, and settles no more.
    pub(super) fn stop(&self) {
        let nodes = self.nodes();
        self.0.stopped.store(true, Ordering::Relaxed);
        for state in nodes.values() {
            if let Some(link) = state.open_link() {
                link.closer.close("shutting down");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_full_queue_closes_its_link_and_is_logged() {
        let (log, mut activities) = Log::new();
        let peers = Peers::new(log);
        let node = NodeId::random();
        // `Settled` fills a queue of one...
        let Ok(settled) = peers.settle(&node, true, 1) else {
            panic!("the first link settles");
        };
        assert_eq!(peers.connected(), 1);

        peers.send_all(&Envelope::Bye);

        assert!(settled.closer.is_closed());
        assert_eq!(settled.closer.closed().await, "queue overflow");
        assert_eq!(peers.connected(), 0);
        assert!(matches!(activities.try_recv(), Ok(Activity::PeerOverflow { node: overflowed }) if overflowed == node));
    }

    #[tokio::test]
    async fn the_arbiter_settles_one_link_per_node() {
        let peers = Peers::new(Log::default());
        let node = NodeId::random();
        let Ok(first) = peers.settle(&node, true, 8) else {
            panic!("the first link settles");
        };
        assert!(matches!(peers.settle(&node, true, 8), Err(Unsettled::Duplicate)));

        // The other node settles whatever the arbiter settled, closing the link it replaces...
        let Ok(second) = peers.settle(&node, false, 8) else {
            panic!("a link the arbiter settled settles");
        };
        assert_eq!(first.closer.closed().await, "replaced by a newer link");
        peers.remove(&node, first.id);
        assert_eq!(peers.connected(), 1);
        peers.remove(&node, second.id);
        assert_eq!(peers.connected(), 0);

        peers.stop();
        assert!(matches!(peers.settle(&node, true, 8), Err(Unsettled::Stopped)));
    }
}
