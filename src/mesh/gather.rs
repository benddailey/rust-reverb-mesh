//! Questions to peers and their answers: the open questions a node waits on, and how answers merge.

use std::collections::{BTreeMap, HashMap};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

use tokio::sync::oneshot;

use super::wire::{Facts, Reply};
use super::{NodeId, lock};

/// One channel's facts from this node and its peers: subscribers add up, and the cached event is the one taken in
/// last (this node's on a tie).
pub(crate) fn merge(local: Facts, replies: impl IntoIterator<Item = Facts>) -> Facts {
    replies.into_iter().fold(local, |mut merged, reply| {
        merged.subscribers += reply.subscribers;
        if let Some(cache) = reply.cache
            && merged.cache.as_ref().is_none_or(|kept| cache.at > kept.at)
        {
            merged.cache = Some(cache);
        }
        merged
    })
}

/// Each channel's facts from this node's `Facts` reply and its peers', merged. A peer's reply of another kind is left
/// out.
pub(crate) fn merge_channels(local: Reply, replies: Vec<Reply>) -> BTreeMap<String, Facts> {
    let mut merged = match local {
        Reply::Facts { channels } => channels,
        Reply::Connections { .. } | Reply::Unknown => BTreeMap::new(),
    };
    for reply in replies {
        let Reply::Facts { channels } = reply else {
            continue;
        };
        for (name, facts) in channels {
            let kept = merged.remove(&name).unwrap_or_default();
            merged.insert(name, merge(kept, [facts]));
        }
    }

    merged
}

/// The connection count from this node's `Connections` reply and its peers', added up. A peer's reply of another kind
/// is left out.
pub(crate) fn add_connections(local: Reply, replies: Vec<Reply>) -> usize {
    std::iter::once(local)
        .chain(replies)
        .map(|reply| match reply {
            Reply::Connections { count } => count,
            Reply::Facts { .. } | Reply::Unknown => 0,
        })
        .sum()
}

/// A question waiting on its answers.
struct Open {
    /// The nodes still to answer, each with the link the question went out on.
    waiting: HashMap<NodeId, u64>,
    /// The parts of answers that haven't ended yet, by node.
    partial: HashMap<NodeId, Vec<Reply>>,
    /// The parts of every answer that ended.
    replies: Vec<Reply>,
    /// Fires once every node asked has answered, or can't.
    done: Option<oneshot::Sender<()>>,
}

impl Open {
    /// Fires `done` once nobody is left to answer.
    fn settle_if_answered(&mut self) {
        if self.waiting.is_empty()
            && let Some(done) = self.done.take()
        {
            let _ = done.send(());
        }
    }
}

/// The questions this node has open, by ID. Their lock is the very last in the lock order (see `server::app`):
/// nothing is taken while holding it.
#[derive(Default)]
pub(super) struct Questions {
    open: Mutex<HashMap<u64, Open>>,
    next: AtomicU64,
}

impl Questions {
    /// Opens a question to `waiting`, nodes by the link it goes out on. Returns its ID and what fires once all have
    /// answered.
    pub(super) fn open(&self, waiting: HashMap<NodeId, u64>) -> (u64, oneshot::Receiver<()>) {
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        let (done, answered) = oneshot::channel();
        let mut open = Open {
            waiting,
            partial: HashMap::new(),
            replies: Vec::new(),
            done: Some(done),
        };
        open.settle_if_answered();
        lock(&self.open).insert(id, open);

        (id, answered)
    }

    /// Stops waiting for `node` to answer the question `id`, which never reached it.
    pub(super) fn unasked(&self, id: u64, node: &NodeId) {
        if let Some(open) = lock(&self.open).get_mut(&id) {
            open.waiting.remove(node);
            open.settle_if_answered();
        }
    }

    /// Takes a part of `node`'s answer to the question `id`, which came on the link `link`; the answer counts once its
    /// `last` part comes, and an answer whose last part never comes is left out entirely. A part for a question that's
    /// closed, that `node` wasn't asked or already answered, or that came on another link than the question went out
    /// on, is dropped.
    pub(super) fn answer(&self, node: &NodeId, link: u64, id: u64, reply: Reply, last: bool) {
        let mut questions = lock(&self.open);
        let Some(open) = questions.get_mut(&id) else {
            return;
        };
        if open.waiting.get(node) != Some(&link) {
            return;
        }
        let parts = open.partial.entry(node.clone()).or_default();
        parts.push(reply);
        if last {
            let parts = open.partial.remove(node).unwrap_or_default();
            open.replies.extend(parts);
            open.waiting.remove(node);
            open.settle_if_answered();
        }
    }

    /// Stops waiting on the questions that went out on the link `link` to `node`, which has ended.
    pub(super) fn link_ended(&self, node: &NodeId, link: u64) {
        for open in lock(&self.open).values_mut() {
            if open.waiting.get(node) == Some(&link) {
                open.waiting.remove(node);
                open.partial.remove(node);
                open.settle_if_answered();
            }
        }
    }

    /// Closes the question `id`, returning the answers it had.
    pub(super) fn close(&self, id: u64) -> Vec<Reply> {
        lock(&self.open)
            .remove(&id)
            .map(|open| open.replies)
            .unwrap_or_default()
    }

    #[cfg(test)]
    pub(super) fn open_count(&self) -> usize {
        lock(&self.open).len()
    }
}

/// Closes a question when its asker is done with it, or gives up on it, as a dropped request does.
pub(super) struct Asking<'a> {
    pub(super) questions: &'a Questions,
    pub(super) id: u64,
}

impl Asking<'_> {
    /// The answers that came in; dropping `self` then finds the question closed.
    pub(super) fn close(self) -> Vec<Reply> {
        self.questions.close(self.id)
    }
}

impl Drop for Asking<'_> {
    fn drop(&mut self) {
        self.questions.close(self.id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mesh::wire::Cached;

    fn cached(at: u64) -> Option<Cached> {
        Some(Cached {
            frame: format!("{{\"at\":{at}}}"),
            at,
        })
    }

    #[test]
    fn merge_adds_counts_and_keeps_the_newest_cache() {
        let local = Facts {
            subscribers: 2,
            cache: cached(5),
        };
        let replies = [
            Facts {
                subscribers: 3,
                cache: None,
            },
            Facts {
                subscribers: 0,
                cache: cached(9),
            },
        ];
        assert_eq!(
            merge(local, replies),
            Facts {
                subscribers: 5,
                cache: cached(9)
            }
        );

        assert_eq!(merge(Facts::default(), []), Facts::default());

        // This node's cached event wins a tie...
        let ours = Cached {
            frame: "ours".into(),
            at: 9,
        };
        let theirs = Facts {
            subscribers: 1,
            cache: Some(Cached {
                frame: "theirs".into(),
                at: 9,
            }),
        };
        let merged = merge(
            Facts {
                subscribers: 0,
                cache: Some(ours.clone()),
            },
            [theirs],
        );
        assert_eq!(merged.cache, Some(ours));
    }

    #[test]
    fn replies_merge_by_channel_and_connections_add_up() {
        let facts = |pairs: &[(&str, usize)]| Reply::Facts {
            channels: pairs
                .iter()
                .map(|&(name, subscribers)| {
                    (
                        name.to_owned(),
                        Facts {
                            subscribers,
                            cache: None,
                        },
                    )
                })
                .collect(),
        };

        let merged = merge_channels(
            facts(&[("a", 1)]),
            vec![facts(&[("a", 2), ("b", 3)]), Reply::Connections { count: 7 }],
        );
        assert_eq!(
            merged
                .iter()
                .map(|(name, facts)| (name.as_str(), facts.subscribers))
                .collect::<Vec<_>>(),
            [("a", 3), ("b", 3)]
        );

        let count = add_connections(
            Reply::Connections { count: 1 },
            vec![Reply::Connections { count: 2 }, facts(&[("a", 5)])],
        );
        assert_eq!(count, 3);
    }

    #[test]
    fn answers_count_once_from_nodes_asked_on_links_still_up() {
        let questions = Questions::default();
        let (a, b) = (NodeId::from("a".to_owned()), NodeId::from("b".to_owned()));
        let (id, mut answered) = questions.open(HashMap::from([(a.clone(), 1), (b.clone(), 2)]));

        // A stranger's answer, an answer to another question, and a second answer are dropped...
        questions.answer(
            &NodeId::from("c".to_owned()),
            1,
            id,
            Reply::Connections { count: 9 },
            true,
        );
        questions.answer(&a, 1, id + 1, Reply::Connections { count: 9 }, true);
        // A part on another link than the question went out on is dropped...
        questions.answer(&a, 7, id, Reply::Connections { count: 9 }, true);
        questions.answer(&a, 1, id, Reply::Connections { count: 1 }, true);
        questions.answer(&a, 1, id, Reply::Connections { count: 9 }, true);
        assert!(answered.try_recv().is_err());

        // A newer link's end doesn't touch a question asked on the older one...
        questions.link_ended(&b, 3);
        assert!(answered.try_recv().is_err());
        questions.link_ended(&b, 2);
        assert!(answered.try_recv().is_ok());

        assert_eq!(questions.close(id), [Reply::Connections { count: 1 }]);
        assert_eq!(questions.open_count(), 0);
        // An answer after the question closed is dropped...
        questions.answer(&b, 2, id, Reply::Connections { count: 2 }, true);
        assert_eq!(questions.open_count(), 0);
    }

    #[test]
    fn a_question_to_nobody_is_answered_at_once_and_a_dropped_asker_closes_it() {
        let questions = Questions::default();
        let (id, mut answered) = questions.open(HashMap::new());
        assert!(answered.try_recv().is_ok());

        drop(Asking {
            questions: &questions,
            id,
        });
        assert_eq!(questions.open_count(), 0);
    }

    #[test]
    fn an_answer_counts_only_once_its_last_part_comes() {
        let questions = Questions::default();
        let (a, b) = (NodeId::from("a".to_owned()), NodeId::from("b".to_owned()));
        let (id, mut answered) = questions.open(HashMap::from([(a.clone(), 1), (b.clone(), 1)]));
        let part = |name: &str| Reply::Facts {
            channels: BTreeMap::from([(name.to_owned(), Facts::default())]),
        };

        questions.answer(&a, 1, id, part("a1"), false);
        questions.answer(&a, 1, id, part("a2"), true);
        // `b` sends a part and never ends its answer...
        questions.answer(&b, 1, id, part("b1"), false);
        assert!(answered.try_recv().is_err());

        assert_eq!(questions.close(id), [part("a1"), part("a2")]);
    }
}
