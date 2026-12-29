//! Mesh addition: the presence members that other nodes of the mesh hold on a channel.
//!
//! A user may be subscribed on several nodes at once. Each node tells the others about its own
//! members; a channel keeps what it learned here, by user, alongside its local subscribers, and
//! lists each user once.

use std::collections::BTreeMap;
use std::time::{SystemTime, UNIX_EPOCH};

use indexmap::IndexMap;
use serde_json::{Map, Value};

use super::channel::user_key;
use crate::mesh::NodeId;
use crate::mesh::wire::Member;

/// Milliseconds since the UNIX epoch, as members' join times are given.
pub(crate) fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| u64::try_from(since.as_millis()).unwrap_or(u64::MAX))
}

/// The `user_id` in a subscription's `channel_data`, if it's one that names a user.
pub(super) fn user_id(data: &Map<String, Value>) -> Option<&Value> {
    data.get("user_id")
        .filter(|id| !matches!(id, Value::Null | Value::Array(_) | Value::Object(_)))
}

/// `member`'s user, as [`user_key`] compares it.
// The mesh sends and receives other nodes' members in a later task.
#[allow(dead_code)]
pub(super) fn member_key(member: &Member) -> Option<String> {
    user_id(&member.data).map(user_key)
}

/// Other nodes' members of one channel: by user, in the order they were first learned, then by
/// the node holding them.
#[derive(Debug, Default)]
pub(super) struct RemoteMembers(IndexMap<String, BTreeMap<NodeId, Member>>);

impl RemoteMembers {
    pub(super) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Whether any other node has `user`.
    pub(super) fn has(&self, user: &str) -> bool {
        self.0.contains_key(user)
    }

    /// The node that has had `user` the longest, and their membership there; ties go to the
    /// lowest node ID.
    pub(super) fn earliest(&self, user: &str) -> Option<(&NodeId, &Member)> {
        Self::earliest_of(self.0.get(user)?)
    }

    fn earliest_of(nodes: &BTreeMap<NodeId, Member>) -> Option<(&NodeId, &Member)> {
        // `min_by_key` keeps the first of equal keys, and the map is in node ID order...
        nodes.iter().min_by_key(|(_, member)| member.at)
    }

    /// Each user, by their [`earliest`](Self::earliest) membership.
    pub(super) fn users(&self) -> impl Iterator<Item = (&str, &NodeId, &Member)> {
        self.0.iter().filter_map(|(user, nodes)| {
            let (node, member) = Self::earliest_of(nodes)?;
            Some((user.as_str(), node, member))
        })
    }

    /// Records that `node` has `member`, replacing what it had for the same user. Returns whether
    /// no other node had the user. A member without a user ID is ignored.
    // The mesh sends and receives other nodes' members in a later task.
    #[allow(dead_code)]
    pub(super) fn join(&mut self, node: &NodeId, member: Member) -> bool {
        let Some(user) = member_key(&member) else {
            return false;
        };
        let nodes = self.0.entry(user).or_default();
        let new = nodes.is_empty();
        nodes.insert(node.clone(), member);

        new
    }

    /// Records that `node` no longer has `user`. Returns their membership there when no node has
    /// them anymore.
    // The mesh sends and receives other nodes' members in a later task.
    #[allow(dead_code)]
    pub(super) fn leave(&mut self, node: &NodeId, user: &str) -> Option<Member> {
        let nodes = self.0.get_mut(user)?;
        let member = nodes.remove(node)?;
        if !nodes.is_empty() {
            return None;
        }
        self.0.shift_remove(user);

        Some(member)
    }

    /// Replaces everything `node` has with `members`. Returns the members of users no node had
    /// before, then the memberships of users no node has anymore.
    // The mesh sends and receives other nodes' members in a later task.
    #[allow(dead_code)]
    pub(super) fn replace(&mut self, node: &NodeId, members: Vec<Member>) -> (Vec<Member>, Vec<Member>) {
        let mut gone = IndexMap::new();
        self.0.retain(|user, nodes| {
            if let Some(member) = nodes.remove(node)
                && nodes.is_empty()
            {
                gone.insert(user.clone(), member);
            }
            !nodes.is_empty()
        });

        let mut joined = Vec::new();
        for member in members {
            let Some(user) = member_key(&member) else {
                continue;
            };
            // A user the node had before, and still has, neither joins nor leaves...
            let returning = gone.shift_remove(&user).is_some();
            if self.join(node, member.clone()) && !returning {
                joined.push(member);
            }
        }

        (joined, gone.into_values().collect())
    }
}
