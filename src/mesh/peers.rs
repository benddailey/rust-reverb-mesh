//! The link table: which nodes this node has settled links with, and the queues that reach them.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use tokio::sync::{mpsc, watch};

use super::gather::{Asking, Questions};
use super::wire::{self, Envelope, Question, Reply};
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
    /// The order in which the arbiter settled its links to this node: its own ID for the link, which it sends in
    /// `Settled`. A later link has a higher one.
    order: u64,
    queue: mpsc::Sender<Arc<str>>,
    closer: Closer,
    /// The node said `Bye` on this link: its members go after the bye grace, and its `Left` deltas are ignored.
    bye: bool,
}

impl Link {
    fn is_open(&self) -> bool {
        !self.closer.is_closed()
    }
}

/// What this node knows of another node.
enum NodeState {
    Linked(Link),
    /// The settled link `link` ended without a new one: the node's presence members go once its grace ends, unless a
    /// link settles first, which a node that said `Bye` on it never does.
    Lost {
        link: u64,
        /// The order the arbiter gave the lost link, so a `Settled` for an earlier link, read late, can't settle it.
        order: u64,
        bye: bool,
    },
}

impl NodeState {
    /// The node's settled link, unless it is closing.
    fn open_link(&self) -> Option<&Link> {
        self.link().filter(|link| link.is_open())
    }

    /// Whether the node said `Bye` on its last link, open, closing or ended.
    fn said_bye(&self) -> bool {
        match self {
            NodeState::Linked(link) => link.bye,
            NodeState::Lost { bye, .. } => *bye,
        }
    }

    /// The order the arbiter gave the node's last settled link, open, closing or ended.
    fn order(&self) -> u64 {
        match self {
            NodeState::Linked(link) => link.order,
            NodeState::Lost { order, .. } => *order,
        }
    }

    /// The node's settled link, open or closing.
    fn link(&self) -> Option<&Link> {
        match self {
            NodeState::Linked(link) => Some(link),
            NodeState::Lost { .. } => None,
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
    /// The questions this node waits on its peers to answer.
    questions: Questions,
    log: Log,
    /// The nodes a test keeps this node from settling links with.
    #[cfg(test)]
    held: Mutex<std::collections::HashSet<NodeId>>,
}

/// A link just settled: what its tasks need.
pub(super) struct Settled {
    pub(super) id: u64,
    pub(super) closer: Closer,
    pub(super) queue: mpsc::Receiver<Arc<str>>,
}

/// Which side of a link settles it.
#[derive(Clone, Copy)]
pub(super) enum Side {
    /// The lower node ID, which settles a link when it has no other to the node.
    Arbiter,
    /// The higher node, which settles the links the arbiter settled, with the order the arbiter gave in `Settled`.
    Other { order: u64 },
}

/// Why a link didn't settle.
pub(super) enum Unsettled {
    Duplicate,
    /// The arbiter settled a later link to this node already; this one is gone on its side.
    Stale,
    Stopped,
    /// The node said `Bye` and is shutting down; a restart brings a new node ID. A link from it now is one it began
    /// before it stopped, and settling it would end the node's bye grace.
    SaidBye,
    /// A test keeps this node from linking with the other.
    #[cfg(test)]
    Held,
}

impl Peers {
    pub(crate) fn new(log: Log) -> Peers {
        Peers(Arc::new(PeersInner {
            nodes: Mutex::new(HashMap::new()),
            stopped: AtomicBool::new(false),
            next_link: AtomicU64::new(0),
            questions: Questions::default(),
            log,
            #[cfg(test)]
            held: Mutex::default(),
        }))
    }

    fn nodes(&self) -> MutexGuard<'_, HashMap<NodeId, NodeState>> {
        lock(&self.0.nodes)
    }

    /// Queues `envelope` on every settled link. A link whose queue is full closes, so no peer can stall the sender.
    pub(crate) fn send_all(&self, envelope: &Envelope) {
        let text = wire::encode(envelope);
        for (node, state) in self.nodes().iter() {
            if let Some(link) = state.open_link() {
                self.offer(node, link, &text);
            }
        }
    }

    /// Queues `envelope` on the link `link` to `node`, while it is the node's open settled link, as
    /// [`Peers::send_all`] does.
    pub(super) fn send_on(&self, node: &NodeId, link: u64, envelope: &Envelope) {
        let text = wire::encode(envelope);
        if let Some(open) = self.nodes().get(node).and_then(NodeState::open_link)
            && open.id == link
        {
            self.offer(node, open, &text);
        }
    }

    /// Queues `text` on `link`, closing the link if its queue is full. Returns whether it was queued.
    fn offer(&self, node: &NodeId, link: &Link, text: &Arc<str>) -> bool {
        match link.queue.try_send(Arc::clone(text)) {
            Ok(()) => true,
            Err(mpsc::error::TrySendError::Full(_)) => {
                link.closer.close("queue overflow");
                self.0.log.record_mesh(|| Activity::PeerOverflow { node: node.clone() });
                false
            }
            Err(mpsc::error::TrySendError::Closed(_)) => false,
        }
    }

    /// Asks every settled peer `question`. Resolves with the replies that came within `timeout`, or as soon as every
    /// peer asked has answered or lost its link; at once with none when there are no peers.
    pub(crate) async fn ask(&self, question: Question, timeout: Duration) -> Vec<Reply> {
        let waiting: HashMap<NodeId, u64> = self
            .nodes()
            .iter()
            .filter_map(|(node, state)| state.open_link().map(|link| (node.clone(), link.id)))
            .collect();
        if waiting.is_empty() {
            return Vec::new();
        }

        // Open the question before it goes out, so no answer comes before it...
        let questions = &self.0.questions;
        let (id, answered) = questions.open(waiting.clone());
        let asking = Asking { questions, id };
        let text = wire::encode(&Envelope::Ask { id, question });
        let mut unasked = Vec::new();
        {
            let nodes = self.nodes();
            for (node, link_id) in &waiting {
                // A link still open here ends only after the question opened, which stops waiting on it then...
                match nodes.get(node).and_then(NodeState::open_link) {
                    Some(link) if link.id == *link_id && self.offer(node, link, &text) => {}
                    _ => unasked.push(node),
                }
            }
        }
        for node in unasked {
            questions.unasked(id, node);
        }

        let _ = tokio::time::timeout(timeout, answered).await;
        asking.close()
    }

    /// Takes a part of `node`'s answer to the question `id`, which came on the link `link`, the final one when `last`;
    /// one nobody waits for on that link is dropped.
    pub(super) fn answered(&self, node: &NodeId, link: u64, id: u64, reply: Reply, last: bool) {
        self.0.questions.answer(node, link, id, reply, last);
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

    /// Settles a new link to `node`, then queues `snapshot` on it. As the arbiter, only when there's no settled link
    /// to it, and with `Settled` queued first; otherwise the arbiter has settled this link, so it replaces any link the
    /// arbiter settled before it, and is refused when the arbiter has settled a later one. A grace the node was in
    /// ends: the link's snapshot replaces its members. A node that said `Bye` settles no link until its bye grace ends.
    pub(super) fn settle(
        &self,
        node: &NodeId,
        side: Side,
        capacity: usize,
        snapshot: Vec<Arc<str>>,
    ) -> Result<Settled, Unsettled> {
        let mut nodes = self.nodes();
        if self.0.stopped.load(Ordering::Relaxed) {
            return Err(Unsettled::Stopped);
        }
        #[cfg(test)]
        if lock(&self.0.held).contains(node) {
            return Err(Unsettled::Held);
        }
        if nodes.get(node).is_some_and(NodeState::said_bye) {
            return Err(Unsettled::SaidBye);
        }
        let existing = nodes.get(node).and_then(NodeState::link);
        let existing_order = nodes.get(node).map(NodeState::order);
        let id = self.0.next_link.fetch_add(1, Ordering::Relaxed);
        let order = match side {
            Side::Arbiter if existing.is_some_and(Link::is_open) => return Err(Unsettled::Duplicate),
            Side::Arbiter => id,
            // Links can settle here in another order than the arbiter settled them...
            Side::Other { order } if existing_order.is_some_and(|existing| existing > order) => {
                return Err(Unsettled::Stale);
            }
            Side::Other { order } => order,
        };
        if let Some(existing) = existing {
            existing.closer.close("replaced by a newer link");
        }

        let (queue, receiver) = mpsc::channel(capacity);
        let link = Link {
            id,
            order,
            queue,
            closer: Closer::new(),
            bye: false,
        };
        if matches!(side, Side::Arbiter) {
            self.offer(node, &link, &wire::encode(&Envelope::Settled { link: id }));
        }
        for chunk in &snapshot {
            if !self.offer(node, &link, chunk) {
                break;
            }
        }
        let settled = Settled {
            id,
            closer: link.closer.clone(),
            queue: receiver,
        };
        nodes.insert(node.clone(), NodeState::Linked(link));

        Ok(settled)
    }

    /// Forgets the link `id` to `node`, unless a newer link has replaced it, and stops waiting on the questions it
    /// carried. The link must be closed. Returns whether the node's crash grace starts: the link was the node's, and
    /// the node hadn't said `Bye` on it.
    pub(super) fn remove(&self, node: &NodeId, id: u64) -> bool {
        let mut nodes = self.nodes();
        let crashed = match nodes.get(node) {
            Some(NodeState::Linked(link)) if link.id == id => {
                let (bye, order) = (link.bye, link.order);
                nodes.insert(node.clone(), NodeState::Lost { link: id, order, bye });
                !bye
            }
            _ => false,
        };
        drop(nodes);
        self.0.questions.link_ended(node, id);

        crashed
    }

    /// Notes that `node` said `Bye` on the link `id`. Returns whether its bye grace starts: the link is the node's,
    /// and the node hadn't said it before.
    pub(super) fn bye(&self, node: &NodeId, id: u64) -> bool {
        match self.nodes().get_mut(node) {
            Some(NodeState::Linked(link)) if link.id == id && !link.bye => {
                link.bye = true;
                true
            }
            _ => false,
        }
    }

    /// Ends the grace that started when the link `id` to `node` ended or said `Bye`. Returns whether the node's members
    /// are to go: no other link has settled since. A link that said `Bye` and is still open closes.
    pub(super) fn expire(&self, node: &NodeId, id: u64) -> bool {
        let mut nodes = self.nodes();
        let expired = match nodes.get(node) {
            Some(NodeState::Lost { link, .. }) => *link == id,
            Some(NodeState::Linked(link)) if link.id == id && link.bye => {
                link.closer.close("said bye");
                true
            }
            _ => false,
        };
        if expired {
            nodes.remove(node);
        }

        expired
    }

    /// Whether the link `id` is `node`'s settled link, so what it says of the node's members holds.
    pub(super) fn is_current(&self, node: &NodeId, id: u64) -> bool {
        self.nodes()
            .get(node)
            .and_then(NodeState::link)
            .is_some_and(|link| link.id == id)
    }

    /// Whether `node` said `Bye` on the link `id`.
    pub(super) fn said_bye(&self, node: &NodeId, id: u64) -> bool {
        self.nodes()
            .get(node)
            .and_then(NodeState::link)
            .is_some_and(|link| link.id == id && link.bye)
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

    /// Queues `Bye` on every open link, and settles no more links: a link settling after `Bye` would end this node's
    /// bye grace on the other side, and start its crash grace when the link closes.
    pub(super) fn say_bye(&self) {
        let nodes = self.nodes();
        self.0.stopped.store(true, Ordering::Relaxed);
        let bye = wire::encode(&Envelope::Bye);
        for (node, state) in nodes.iter() {
            if let Some(link) = state.open_link() {
                self.offer(node, link, &bye);
            }
        }
    }

    /// Whether this node has said `Bye`, and settles no more links.
    pub(super) fn is_stopped(&self) -> bool {
        self.0.stopped.load(Ordering::Relaxed)
    }

    /// Forgets every link and settles no more. Each link's writer sends what is queued on it, then closes the link;
    /// the returned closers end the links that don't close in time.
    pub(super) fn finish(&self) -> Vec<Closer> {
        let mut nodes = self.nodes();
        self.0.stopped.store(true, Ordering::Relaxed);
        // Dropping a link's queue lets its writer finish...
        nodes
            .drain()
            .filter_map(|(_, state)| state.link().map(|link| link.closer.clone()))
            .collect()
    }
}

/// Keeps a node from settling links with another, until dropped.
#[cfg(test)]
pub(crate) struct HeldLink {
    peers: Peers,
    node: NodeId,
}

#[cfg(test)]
impl Peers {
    /// Closes the link to `node`, and settles no other with it until the returned guard drops.
    pub(super) fn hold(&self, node: &NodeId) -> HeldLink {
        lock(&self.0.held).insert(node.clone());
        if let Some(link) = self.nodes().get(node).and_then(NodeState::open_link) {
            link.closer.close("dropped by a test");
        }

        HeldLink {
            peers: self.clone(),
            node: node.clone(),
        }
    }

    /// Ends every link at once, sending nothing more on any but its close, and settles no more: what a crash does to
    /// them.
    pub(super) fn cut(&self) {
        let nodes = self.nodes();
        self.0.stopped.store(true, Ordering::Relaxed);
        for state in nodes.values() {
            if let Some(link) = state.link() {
                link.closer.close("cut by a test");
            }
        }
    }
}

#[cfg(test)]
impl Drop for HeldLink {
    fn drop(&mut self) {
        lock(&self.peers.0.held).remove(&self.node);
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
        let Ok(settled) = peers.settle(&node, Side::Arbiter, 1, Vec::new()) else {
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
        let Ok(first) = peers.settle(&node, Side::Arbiter, 8, Vec::new()) else {
            panic!("the first link settles");
        };
        assert!(matches!(
            peers.settle(&node, Side::Arbiter, 8, Vec::new()),
            Err(Unsettled::Duplicate)
        ));

        // The other node settles whatever the arbiter settled, closing the link it replaces...
        let Ok(second) = peers.settle(&node, Side::Other { order: first.id }, 8, Vec::new()) else {
            panic!("a link the arbiter settled settles");
        };
        assert_eq!(first.closer.closed().await, "replaced by a newer link");
        assert!(!peers.remove(&node, first.id), "a replaced link starts no grace");
        assert_eq!(peers.connected(), 1);
        assert!(
            peers.remove(&node, second.id),
            "the node's own link starts its crash grace"
        );
        assert_eq!(peers.connected(), 0);

        peers.say_bye();
        assert!(matches!(
            peers.settle(&node, Side::Arbiter, 8, Vec::new()),
            Err(Unsettled::Stopped)
        ));
    }

    /// The question `ask` queued on a link, read from the link's queue.
    async fn asked(queue: &mut mpsc::Receiver<Arc<str>>) -> u64 {
        loop {
            match wire::decode(&queue.recv().await.expect("an open queue")).unwrap() {
                Envelope::Ask { id, .. } => return id,
                _ => continue,
            }
        }
    }

    fn connections() -> Question {
        Question::Connections { app: "app".into() }
    }

    #[tokio::test]
    async fn asking_nobody_answers_at_once() {
        let peers = Peers::new(Log::default());

        let replies = tokio::time::timeout(
            Duration::from_millis(50),
            peers.ask(connections(), Duration::from_secs(60)),
        );

        assert_eq!(replies.await.expect("an answer at once"), []);
    }

    #[tokio::test(start_paused = true)]
    async fn a_peer_that_never_answers_is_left_out_after_the_timeout() {
        let peers = Peers::new(Log::default());
        let (quiet, answering) = (NodeId::random(), NodeId::random());
        let Ok(mut quiet_link) = peers.settle(&quiet, Side::Arbiter, 8, Vec::new()) else {
            panic!("the link settles");
        };
        let Ok(mut answering_link) = peers.settle(&answering, Side::Arbiter, 8, Vec::new()) else {
            panic!("the link settles");
        };

        let started = tokio::time::Instant::now();
        let asking = tokio::spawn({
            let peers = peers.clone();
            async move { peers.ask(connections(), Duration::from_secs(1)).await }
        });
        let id = asked(&mut answering_link.queue).await;
        assert_eq!(asked(&mut quiet_link.queue).await, id);
        peers.answered(&answering, answering_link.id, id, Reply::Connections { count: 2 }, true);

        assert_eq!(asking.await.unwrap(), [Reply::Connections { count: 2 }]);
        assert_eq!(started.elapsed(), Duration::from_secs(1));
        assert_eq!(peers.0.questions.open_count(), 0);
        // A late answer is dropped...
        peers.answered(&quiet, quiet_link.id, id, Reply::Connections { count: 5 }, true);
        assert_eq!(peers.0.questions.open_count(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn a_question_ends_once_each_peer_answered_or_lost_its_link() {
        let peers = Peers::new(Log::default());
        let (lost, answering) = (NodeId::random(), NodeId::random());
        let Ok(lost_link) = peers.settle(&lost, Side::Arbiter, 8, Vec::new()) else {
            panic!("the link settles");
        };
        let Ok(mut answering_link) = peers.settle(&answering, Side::Arbiter, 8, Vec::new()) else {
            panic!("the link settles");
        };

        let started = tokio::time::Instant::now();
        let asking = tokio::spawn({
            let peers = peers.clone();
            async move { peers.ask(connections(), Duration::from_secs(60)).await }
        });
        let id = asked(&mut answering_link.queue).await;
        lost_link.closer.close("closed by peer");
        peers.remove(&lost, lost_link.id);
        peers.answered(&answering, answering_link.id, id, Reply::Connections { count: 2 }, true);

        assert_eq!(asking.await.unwrap(), [Reply::Connections { count: 2 }]);
        assert_eq!(started.elapsed(), Duration::ZERO);
        assert_eq!(peers.0.questions.open_count(), 0);
    }

    #[tokio::test]
    async fn a_question_that_finds_a_full_queue_closes_that_link_and_does_not_wait_on_it() {
        let peers = Peers::new(Log::default());
        let node = NodeId::random();
        // `Settled` fills a queue of one...
        let Ok(settled) = peers.settle(&node, Side::Arbiter, 1, Vec::new()) else {
            panic!("the link settles");
        };

        let replies = tokio::time::timeout(
            Duration::from_millis(50),
            peers.ask(connections(), Duration::from_secs(60)),
        );

        assert_eq!(replies.await.expect("an answer at once"), []);
        assert!(settled.closer.is_closed());
    }

    #[tokio::test]
    async fn a_link_the_arbiter_settled_earlier_never_replaces_a_later_one() {
        let peers = Peers::new(Log::default());
        let node = NodeId::random();
        let Ok(later) = peers.settle(&node, Side::Other { order: 5 }, 8, Vec::new()) else {
            panic!("the link settles");
        };

        // The arbiter's `Settled` for an earlier link is read only now...
        assert!(matches!(
            peers.settle(&node, Side::Other { order: 4 }, 8, Vec::new()),
            Err(Unsettled::Stale)
        ));
        assert!(!later.closer.is_closed());
        assert!(peers.is_current(&node, later.id));
    }

    #[tokio::test]
    async fn a_lost_link_keeps_the_order_the_arbiter_gave_it() {
        let peers = Peers::new(Log::default());
        let node = NodeId::random();
        let Ok(later) = peers.settle(&node, Side::Other { order: 5 }, 8, Vec::new()) else {
            panic!("the link settles");
        };
        later.closer.close("closed by peer");
        assert!(peers.remove(&node, later.id));

        // The arbiter's `Settled` for a link it settled before the lost one is read only now...
        assert!(matches!(
            peers.settle(&node, Side::Other { order: 4 }, 8, Vec::new()),
            Err(Unsettled::Stale)
        ));
        assert!(!peers.is_current(&node, later.id));
        assert!(peers.settle(&node, Side::Other { order: 6 }, 8, Vec::new()).is_ok());
    }

    #[tokio::test]
    async fn the_snapshot_is_queued_after_settled_and_before_anything_sent_later() {
        let peers = Peers::new(Log::default());
        let node = NodeId::random();
        let snapshot = wire::encode(&Envelope::Bye);
        let Ok(mut settled) = peers.settle(&node, Side::Arbiter, 8, vec![snapshot]) else {
            panic!("the link settles");
        };
        peers.send_all(&Envelope::Terminate {
            app: "app".into(),
            user: "1".into(),
        });

        let mut queued = Vec::new();
        while let Ok(text) = settled.queue.try_recv() {
            queued.push(wire::decode(&text).unwrap());
        }
        assert!(matches!(queued[0], Envelope::Settled { link } if link == settled.id));
        assert_eq!(queued[1], Envelope::Bye);
        assert!(matches!(queued[2], Envelope::Terminate { .. }));
    }

    #[tokio::test]
    async fn a_grace_ends_only_for_the_link_that_started_it() {
        let peers = Peers::new(Log::default());
        let node = NodeId::random();
        let Ok(first) = peers.settle(&node, Side::Arbiter, 8, Vec::new()) else {
            panic!("the link settles");
        };
        first.closer.close("closed by peer");
        assert!(peers.remove(&node, first.id));

        // A link settles again before the grace ends...
        let Ok(second) = peers.settle(&node, Side::Arbiter, 8, Vec::new()) else {
            panic!("the link settles again");
        };
        assert!(!peers.expire(&node, first.id));
        assert!(peers.is_current(&node, second.id));

        // `Bye` once: its grace ends while the link is open, which closes it, and its end starts no other grace...
        assert!(peers.bye(&node, second.id));
        assert!(!peers.bye(&node, second.id));
        assert!(peers.said_bye(&node, second.id));
        assert!(peers.expire(&node, second.id));
        assert_eq!(second.closer.closed().await, "said bye");
        assert!(!peers.remove(&node, second.id));
        assert!(!peers.expire(&node, second.id));
    }

    #[tokio::test]
    async fn a_node_that_said_bye_settles_no_new_link_until_its_bye_grace_ends() {
        let peers = Peers::new(Log::default());
        let node = NodeId::random();
        let Ok(link) = peers.settle(&node, Side::Arbiter, 8, Vec::new()) else {
            panic!("the link settles");
        };
        assert!(peers.bye(&node, link.id));

        // A dial the node began before it stopped, whose handshake ends as its link closes or after...
        link.closer.close("closed by peer");
        assert!(matches!(
            peers.settle(&node, Side::Arbiter, 8, Vec::new()),
            Err(Unsettled::SaidBye)
        ));
        assert!(
            !peers.remove(&node, link.id),
            "a link that said bye starts no crash grace"
        );
        assert!(matches!(
            peers.settle(&node, Side::Arbiter, 8, Vec::new()),
            Err(Unsettled::SaidBye)
        ));

        // Once the bye grace has ended, its members are gone, and a link may settle...
        assert!(peers.expire(&node, link.id));
        assert!(peers.settle(&node, Side::Arbiter, 8, Vec::new()).is_ok());
    }
}
