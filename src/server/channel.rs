//! A channel and its subscribers.

use std::borrow::Borrow;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use indexmap::IndexMap;
use serde::{Serialize, Serializer};
use serde_json::{Map, Value};

use super::connection::Outbox;
use super::frame::{self, Frame};
// Mesh addition: other nodes' presence members.
use super::presence::{self, RemoteMembers, member_key};
use crate::mesh::NodeId;
use crate::mesh::wire::{Cached, Facts, Member};

/// The next socket ID's sequence number, which keeps every ID the process hands out unique.
static SEQUENCE: AtomicU64 = AtomicU64::new(1);

/// A connection's socket ID, such as `123456.654321`.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) struct SocketId(Arc<str>);

impl SocketId {
    /// A new ID, in the `digits.digits` form that Pusher clients send back in `X-Socket-ID`: a
    /// random number, then a sequence number no other connection of this process has.
    pub(super) fn unique() -> Self {
        let random = getrandom::u64().expect("the operating system provides random numbers") % 1_000_000_000 + 1;
        let sequence = SEQUENCE.fetch_add(1, Ordering::Relaxed);

        Self(format!("{random}.{sequence}").into())
    }

    pub(super) fn as_str(&self) -> &str {
        &self.0
    }
}

impl Borrow<str> for SocketId {
    fn borrow(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for SocketId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Who may subscribe to a channel, decided by its name's prefix.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Kind {
    /// Anyone.
    Public,
    /// Connections the application authorized, for a channel whose name starts with `private`.
    Private,
    /// Connections the application authorized as a member, for a channel whose name starts with
    /// `presence`. Subscribers learn who else is subscribed.
    Presence,
}

/// Whether a channel replays its latest event to new subscribers.
#[derive(Debug)]
enum Cache {
    /// The channel doesn't replay events.
    Off,
    /// The channel replays events, but hasn't had one yet.
    Empty,
    /// The latest event, which new subscribers receive. Mesh addition: with when the server that accepted it took it
    /// in, in milliseconds since the UNIX epoch.
    Event(Frame, u64),
    /// Mesh addition: no event here, and the other servers are being asked for theirs on behalf of these subscribers,
    /// who receive the answer.
    Asking(Vec<SocketId>),
}

/// A connection's subscription to a channel.
#[derive(Debug)]
pub(super) struct Subscriber {
    outbox: Outbox,
    /// The subscription's `channel_data`: for a presence channel, the member's `user_id` and
    /// `user_info`.
    pub(super) data: Map<String, Value>,
    /// The `user_id` in `data`, as [`user_key`] compares it.
    user: Option<String>,
    /// Mesh addition: when the connection subscribed, in milliseconds since the UNIX epoch.
    pub(super) joined: u64,
}

impl Subscriber {
    pub(super) fn new(outbox: Outbox, data: Map<String, Value>) -> Self {
        let mut subscriber = Self {
            outbox,
            data,
            user: None,
            joined: presence::now_ms(),
        };
        subscriber.user = subscriber.user_id().map(user_key);

        subscriber
    }

    pub(super) fn user_id(&self) -> Option<&Value> {
        // Mesh addition: other nodes' members' user IDs are read the same way...
        presence::user_id(&self.data)
    }
}

/// Compares user IDs by their text, so the number `1` and the string `"1"` name the same user.
pub(super) fn user_key(id: &Value) -> String {
    match id {
        Value::String(id) => id.clone(),
        id => id.to_string(),
    }
}

#[derive(Debug)]
pub(super) struct Channel {
    pub(super) kind: Kind,
    cache: Cache,
    subscribers: IndexMap<SocketId, Subscriber>,
    /// A presence channel's members by user ID, in the order they joined, each with its
    /// connections in the order they subscribed. A member's first connection stands for them.
    members: IndexMap<String, Vec<SocketId>>,
    /// How many of a presence channel's subscribers have no user ID.
    anonymous: usize,
    /// Mesh addition: a presence channel's members on other nodes.
    remote: RemoteMembers,
}

/// Mesh addition: how a subscriber joined a channel. Only a presence channel's members join it.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Joined {
    /// The subscriber is their user's first connection on this node, or has no user ID.
    pub here: bool,
    /// No other node has the subscriber's user, so the user is new to the channel: the other
    /// members are told.
    pub cluster: bool,
    /// The member the connection's earlier subscription left as, when it subscribes again as
    /// another user.
    pub replaced: Option<Left>,
}

/// Mesh addition: a presence member whose last connection on this node left.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Left {
    pub user_id: Value,
    /// No other node has the user, so the user has left the channel: the other members are told.
    pub cluster: bool,
}

/// Mesh addition: how replacing a node's members changed a channel's members.
#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct Changes {
    /// The `channel_data` of each user new to the channel.
    pub added: Vec<Map<String, Value>>,
    /// The user ID of each user who left the channel.
    pub removed: Vec<Value>,
}

impl Channel {
    pub(super) fn new(name: &str) -> Self {
        let cached =
            name.starts_with("cache") || name.starts_with("private-cache-") || name.starts_with("presence-cache-");

        Self {
            kind: Self::kind_of(name),
            cache: if cached { Cache::Empty } else { Cache::Off },
            subscribers: IndexMap::new(),
            members: IndexMap::new(),
            anonymous: 0,
            remote: RemoteMembers::default(),
        }
    }

    pub(super) fn kind_of(name: &str) -> Kind {
        if name.starts_with("private") {
            Kind::Private
        } else if name.starts_with("presence") {
            Kind::Presence
        } else {
            Kind::Public
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.subscribers.is_empty()
    }

    /// Mesh addition: whether the channel has neither subscribers nor other nodes' members, so
    /// it can be forgotten.
    pub(super) fn is_vacant(&self) -> bool {
        self.is_empty() && self.remote.is_empty()
    }

    /// Adds `socket`'s subscription, replacing one it already has. Returns whether the
    /// subscriber joins a presence channel as a new member, which the other members are told.
    ///
    /// Mesh addition: as a [`Joined`], whose `here` says the subscriber joins as a new member on
    /// this node (which the other nodes are told), and `cluster` that they're new to every node.
    pub(super) fn subscribe(&mut self, socket: SocketId, subscriber: Subscriber) -> Joined {
        // Mesh addition: subscribing again as another user leaves as the first...
        let replaced = self
            .unsubscribe(&socket)
            .filter(|left| subscriber.user.as_ref() != Some(&user_key(&left.user_id)));
        let joins = self.kind == Kind::Presence
            && match &subscriber.user {
                Some(user) => {
                    let sockets = self.members.entry(user.clone()).or_default();
                    sockets.push(socket.clone());
                    sockets.len() == 1
                }
                None => {
                    self.anonymous += 1;
                    true
                }
            };
        // Mesh addition: a user another node has is already a member...
        let elsewhere = subscriber.user.as_ref().is_some_and(|user| self.remote.has(user));
        self.subscribers.insert(socket, subscriber);

        Joined {
            here: joins,
            cluster: joins && !elsewhere,
            replaced,
        }
    }

    /// Removes `socket`'s subscription. Returns the subscriber's user ID when it was a presence
    /// member's last connection, so the member has left.
    ///
    /// Mesh addition: as a [`Left`], when the member's last connection on this node left (which the
    /// other nodes are told); its `cluster` says no other node has them, so they left the channel.
    pub(super) fn unsubscribe(&mut self, socket: &SocketId) -> Option<Left> {
        let subscriber = self.subscribers.swap_remove(socket)?;
        if self.kind != Kind::Presence {
            return None;
        }
        let Some(user) = &subscriber.user else {
            self.anonymous -= 1;
            return None;
        };

        let sockets = self.members.get_mut(user).expect("a member's connections are listed");
        sockets.retain(|other| other != socket);
        if !sockets.is_empty() {
            return None;
        }
        self.members.shift_remove(user);

        // Mesh addition: a user another node has is still a member...
        Some(Left {
            user_id: subscriber.user_id()?.clone(),
            cluster: !self.remote.has(user),
        })
    }

    /// Mesh addition: whether `node` has any of the channel's members.
    pub(super) fn has_remote(&self, node: &NodeId) -> bool {
        self.remote.has_node(node)
    }

    /// Mesh addition: records that `node` has the presence member `member`. Returns whether the
    /// user is new to the channel: not subscribed here, and on no other node.
    pub(super) fn remote_join(&mut self, node: &NodeId, member: Member) -> bool {
        if self.kind != Kind::Presence {
            return false;
        }
        let local = member_key(&member).is_some_and(|user| self.members.contains_key(&user));

        self.remote.join(node, member) && !local
    }

    /// Mesh addition: records that `node` no longer has the user `user_id`. Returns the user's ID
    /// when the user has left the channel: not subscribed here, and on no other node.
    pub(super) fn remote_leave(&mut self, node: &NodeId, user_id: &Value) -> Option<Value> {
        let user = user_key(user_id);
        let member = self.remote.leave(node, &user)?;
        if self.members.contains_key(&user) {
            return None;
        }

        presence::user_id(&member.data).cloned()
    }

    /// Mesh addition: replaces everything `node` has with `members`, which forgets the node when
    /// `members` is empty. Returns the users new to the channel and the users who left it.
    pub(super) fn remote_replace(&mut self, node: &NodeId, members: Vec<Member>) -> Changes {
        if self.kind != Kind::Presence {
            return Changes::default();
        }
        let (joined, left) = self.remote.replace(node, members);
        let local = |member: &Member| member_key(member).is_some_and(|user| self.members.contains_key(&user));

        Changes {
            added: joined
                .into_iter()
                .filter(|member| !local(member))
                .map(|member| member.data)
                .collect(),
            removed: left
                .iter()
                .filter(|member| !local(member))
                .filter_map(|member| presence::user_id(&member.data).cloned())
                .collect(),
        }
    }

    /// Mesh addition: each member subscribed here, by their first connection's subscription,
    /// which is what the other nodes are told.
    pub(super) fn local_members(&self) -> Vec<Member> {
        self.members()
            .map(|(_, member)| Member {
                data: member.data.clone(),
                at: member.joined,
            })
            .collect()
    }

    /// Queues `frame` for each subscriber other than `except`, and returns how many it reached.
    pub(super) fn broadcast(&self, frame: &Frame, except: Option<&str>) -> usize {
        let skipped = except.and_then(|socket| self.subscribers.get_index_of(socket));
        for (index, subscriber) in self.subscribers.values().enumerate() {
            if Some(index) != skipped {
                subscriber.outbox.send(frame.clone());
            }
        }

        self.subscribers.len() - usize::from(skipped.is_some())
    }

    /// Asks each connection subscribed as `user` to close.
    pub(super) fn close_user(&self, user: &str) {
        for subscriber in self.subscribers.values() {
            if subscriber.user.as_deref() == Some(user) {
                subscriber.outbox.close();
            }
        }
    }

    /// Each member, by their first connection's subscription.
    fn members(&self) -> impl Iterator<Item = (&str, &Subscriber)> {
        self.members
            .iter()
            .map(|(user, sockets)| (user.as_str(), &self.subscribers[&sockets[0]]))
    }

    /// Mesh addition: each member here or on another node, once, by the subscription that joined
    /// the earliest (ties go to this node's, then to the lowest node ID). Members subscribed here
    /// keep their order, and other nodes' are placed among them by when they joined.
    fn listed(&self) -> Vec<(&str, &Map<String, Value>)> {
        let mut elsewhere: Vec<_> = self
            .remote
            .users()
            .filter(|(user, _, _)| !self.members.contains_key(*user))
            .collect();
        elsewhere.sort_by(|(_, a_node, a), (_, b_node, b)| (a.at, a_node).cmp(&(b.at, b_node)));
        let mut elsewhere = elsewhere.into_iter().peekable();

        let mut listed = Vec::with_capacity(self.members.len() + elsewhere.len());
        for (user, subscriber) in self.members() {
            let (at, data) = match self.remote.earliest(user) {
                Some((_, member)) if member.at < subscriber.joined => (member.at, &member.data),
                _ => (subscriber.joined, &subscriber.data),
            };
            while let Some((other, _, member)) = elsewhere.next_if(|(_, _, member)| member.at < at) {
                listed.push((other, &member.data));
            }
            listed.push((user, data));
        }
        listed.extend(elsewhere.map(|(user, _, member)| (user, &member.data)));

        listed
    }

    pub(super) fn user_ids(&self) -> Vec<Value> {
        // Mesh addition: other nodes' members too...
        self.listed()
            .into_iter()
            .filter_map(|(_, data)| presence::user_id(data).cloned())
            .collect()
    }

    /// The `data` of `pusher_internal:subscription_succeeded`, as JSON: the members of a
    /// presence channel, or an empty object for other channels.
    pub(super) fn subscription_data(&self) -> String {
        if self.kind != Kind::Presence {
            return "{}".to_owned();
        }

        frame::json(&Roster::of(self))
    }

    /// Remembers `frame` for later subscribers, if this is a cache channel. Mesh addition: with `at`, when the server
    /// that accepted it took it in. Subscribers waiting on the other servers' answer receive it as it is sent to every
    /// subscriber but `except`, so they wait no more; `except` itself, if waiting, receives it here.
    pub(super) fn remember(&mut self, frame: &Frame, at: u64, except: Option<&str>) {
        if matches!(self.cache, Cache::Off) {
            return;
        }
        let previous = std::mem::replace(&mut self.cache, Cache::Event(frame.clone(), at));
        if let Cache::Asking(waiting) = previous
            && let Some(except) = except
            && waiting.iter().any(|socket| socket.as_str() == except)
            && let Some(subscriber) = self.subscribers.get(except)
        {
            subscriber.outbox.send(frame.clone());
        }
    }

    /// What a cache channel sends a new subscriber: its latest event, or a `pusher:cache_miss`.
    /// `None` for other channels.
    pub(super) fn replay(&self, name: &str) -> Option<Frame> {
        match &self.cache {
            // Mesh addition: a subscriber waiting on the other servers receives their answer...
            Cache::Off | Cache::Asking(_) => None,
            Cache::Empty => Some(frame::cache_miss(name)),
            Cache::Event(frame, _) => Some(frame.clone()),
        }
    }

    /// Mesh addition: makes `socket`, which just subscribed, wait for the other servers' last event when this cache
    /// channel has none here and is being asked for one already, or `ask()` says to ask. Returns `None` when the
    /// subscriber doesn't wait, so it gets [`Channel::replay`]; otherwise whether the question is to be asked.
    pub(super) fn wait_for_cache(&mut self, socket: &SocketId, ask: impl FnOnce() -> bool) -> Option<bool> {
        match &mut self.cache {
            Cache::Asking(waiting) => {
                if !waiting.contains(socket) {
                    waiting.push(socket.clone());
                }
                Some(false)
            }
            Cache::Empty if ask() => {
                self.cache = Cache::Asking(vec![socket.clone()]);
                Some(true)
            }
            Cache::Off | Cache::Empty | Cache::Event(..) => None,
        }
    }

    /// Mesh addition: takes the other servers' answer, `cached`, the newest event they hold, and sends it, or a
    /// `pusher:cache_miss` without one, to the subscribers still waiting. An event that arrived here while asking has
    /// reached them already and stays the channel's latest.
    pub(super) fn answer_cache(&mut self, name: &str, cached: Option<Cached>) {
        let Cache::Asking(waiting) = &mut self.cache else {
            return;
        };
        let waiting = std::mem::take(waiting);
        let replay = match cached {
            Some(Cached { frame, at }) => {
                let frame = Frame::from(frame);
                self.cache = Cache::Event(frame.clone(), at);
                frame
            }
            None => {
                self.cache = Cache::Empty;
                frame::cache_miss(name)
            }
        };
        for socket in waiting {
            if let Some(subscriber) = self.subscribers.get(&socket) {
                subscriber.outbox.send(replay.clone());
            }
        }
    }

    /// The channel's details that `info` asks for, from `occupied`, `user_count`,
    /// `subscription_count`, and `cache`.
    pub(super) fn info(&self, info: &Info) -> Map<String, Value> {
        let mut details = Map::new();
        if info.wants("occupied") {
            details.insert("occupied".into(), (!self.is_empty()).into());
        }
        if info.wants("user_count") && self.kind == Kind::Presence {
            // Mesh addition: other nodes' members too...
            details.insert("user_count".into(), self.user_count().into());
        }
        if info.wants("subscription_count") && self.kind != Kind::Presence {
            details.insert("subscription_count".into(), self.subscribers.len().into());
        }
        if info.wants("cache")
            && let Cache::Event(frame, _) = &self.cache
            && let Ok(event) = serde_json::from_str::<Value>(frame.as_str())
        {
            details.insert("cache".into(), event);
        }

        details
    }

    /// Mesh addition: how many users a presence channel has, here or on other nodes.
    pub(super) fn user_count(&self) -> usize {
        self.listed().len()
    }

    /// Mesh addition: what this server tells its peers of the channel: its subscribers here and, when `cache` asks
    /// for it, its cached event.
    pub(super) fn facts(&self, cache: bool) -> Facts {
        Facts {
            subscribers: self.subscribers.len(),
            cache: match &self.cache {
                Cache::Event(frame, at) if cache => Some(Cached {
                    frame: frame.as_str().to_owned(),
                    at: *at,
                }),
                Cache::Off | Cache::Empty | Cache::Event(..) | Cache::Asking(_) => None,
            },
        }
    }
}

/// A presence channel's member list, as `{"presence":{"count":…,"ids":[…],"hash":{…}}}`.
#[derive(Serialize)]
struct Roster<'a> {
    presence: Members<'a>,
}

#[derive(Serialize)]
struct Members<'a> {
    count: usize,
    ids: Vec<&'a Value>,
    hash: IndexMap<&'a str, UserInfo<'a>>,
}

/// A member's `user_info`, or an empty object when they have none.
struct UserInfo<'a>(Option<&'a Value>);

impl Serialize for UserInfo<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap as _;

        match self.0 {
            Some(info) => info.serialize(serializer),
            None => serializer.serialize_map(Some(0))?.end(),
        }
    }
}

impl<'a> Roster<'a> {
    fn of(channel: &'a Channel) -> Self {
        // Mesh addition: other nodes' members too...
        let mut members = channel.listed();
        // A subscriber without a user ID makes the member list unknowable, so it's empty...
        if channel.anonymous > 0 {
            members.clear();
        }

        Self {
            presence: Members {
                count: members.len(),
                ids: members.iter().filter_map(|(_, data)| presence::user_id(data)).collect(),
                hash: members
                    .iter()
                    .map(|&(user, data)| (user, UserInfo(data.get("user_info").filter(|info| !info.is_null()))))
                    .collect(),
            },
        }
    }
}

/// The comma-separated attributes an HTTP API request asks about channels, such as
/// `user_count,subscription_count`.
#[derive(Debug, Default)]
pub(super) struct Info(Vec<String>);

impl Info {
    pub(super) fn parse(info: &str) -> Self {
        Self(info.split(',').map(|attribute| attribute.trim().to_owned()).collect())
    }

    pub(super) fn with(mut self, attribute: &str) -> Self {
        self.0.push(attribute.to_owned());

        self
    }

    pub(super) fn wants(&self, attribute: &str) -> bool {
        self.0.iter().any(|wanted| wanted == attribute)
    }
}

/// The details of a channel that has no subscribers, and so doesn't exist.
pub(super) fn vacant_info(info: &Info) -> Map<String, Value> {
    let mut details = Map::new();
    if info.wants("occupied") {
        details.insert("occupied".into(), false.into());
    }

    details
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::mesh::NodeId;
    use crate::mesh::wire::Member;

    fn subscribe(channel: &mut Channel, socket: &str, data: Value) -> bool {
        let Value::Object(data) = data else {
            panic!("expected an object");
        };

        // Mesh addition: whether the other members are told...
        channel
            .subscribe(SocketId(socket.into()), Subscriber::new(Outbox::new().0, data))
            .cluster
    }

    // Mesh addition: the member who left, when the other members are told.
    fn unsubscribe(channel: &mut Channel, socket: &str) -> Option<Value> {
        channel
            .unsubscribe(&SocketId(socket.into()))
            .filter(|left| left.cluster)
            .map(|left| left.user_id)
    }

    fn subscription_data(channel: &Channel) -> Value {
        serde_json::from_str(&channel.subscription_data()).expect("the member list is JSON")
    }

    #[test]
    fn names_choose_the_kind_and_cache() {
        let cases = [
            ("orders", Kind::Public, false),
            ("private-orders.1", Kind::Private, false),
            ("presence-team.1", Kind::Presence, false),
            ("cache-prices", Kind::Public, true),
            ("private-cache-prices", Kind::Private, true),
            ("presence-cache-room", Kind::Presence, true),
        ];

        for (name, kind, cached) in cases {
            let channel = Channel::new(name);
            assert_eq!(channel.kind, kind, "{name}");
            assert_eq!(channel.replay(name).is_some(), cached, "{name}");
        }
    }

    #[test]
    fn presence_lists_each_user_once_by_their_first_subscription() {
        let mut channel = Channel::new("presence-team.1");
        assert!(subscribe(
            &mut channel,
            "1.1",
            json!({ "user_id": 7, "user_info": { "name": "Taylor" } }),
        ));
        assert!(subscribe(&mut channel, "2.2", json!({ "user_id": "9" })));
        assert!(!subscribe(
            &mut channel,
            "3.3",
            json!({ "user_id": "7", "user_info": { "name": "Other tab" } }),
        ));

        assert_eq!(
            subscription_data(&channel),
            json!({ "presence": {
                "count": 2,
                "ids": [7, "9"],
                "hash": { "7": { "name": "Taylor" }, "9": {} },
            } })
        );
        let info = channel.info(&Info::parse("user_count,subscription_count"));
        assert_eq!(Value::Object(info), json!({ "user_count": 2 }));
    }

    #[test]
    fn a_member_leaves_with_their_last_connection_and_their_next_one_stands_for_them() {
        let mut channel = Channel::new("presence-team.1");
        subscribe(&mut channel, "1.1", json!({ "user_id": 7, "user_info": { "tab": 1 } }));
        subscribe(&mut channel, "2.2", json!({ "user_id": 9 }));
        subscribe(
            &mut channel,
            "3.3",
            json!({ "user_id": "7", "user_info": { "tab": 2 } }),
        );

        assert_eq!(unsubscribe(&mut channel, "1.1"), None);
        assert_eq!(
            subscription_data(&channel),
            json!({ "presence": { "count": 2, "ids": ["7", 9], "hash": { "7": { "tab": 2 }, "9": {} } } })
        );
        assert_eq!(unsubscribe(&mut channel, "3.3"), Some(json!("7")));
        assert_eq!(unsubscribe(&mut channel, "3.3"), None);
        assert_eq!(channel.user_ids(), [json!(9)]);
    }

    #[test]
    fn a_subscriber_without_a_user_id_empties_the_member_list() {
        let mut channel = Channel::new("presence-team.1");
        subscribe(&mut channel, "1.1", json!({ "user_id": 7 }));
        subscribe(&mut channel, "2.2", json!({}));

        assert_eq!(
            subscription_data(&channel),
            json!({ "presence": { "count": 0, "ids": [], "hash": {} } })
        );

        channel.unsubscribe(&SocketId("2.2".into()));
        assert_eq!(
            subscription_data(&channel),
            json!({ "presence": { "count": 1, "ids": [7], "hash": { "7": {} } } })
        );
    }

    // Mesh additions: other nodes' members.

    fn n(i: u8) -> NodeId {
        NodeId::from(format!("node-{i}"))
    }

    fn member(data: Value, at: u64) -> Member {
        let Value::Object(data) = data else {
            panic!("expected an object");
        };

        Member { data, at }
    }

    fn subscribe_at(channel: &mut Channel, socket: &str, data: Value, joined: u64) -> Joined {
        let Value::Object(data) = data else {
            panic!("expected an object");
        };
        let mut subscriber = Subscriber::new(Outbox::new().0, data);
        subscriber.joined = joined;

        channel.subscribe(SocketId(socket.into()), subscriber)
    }

    #[test]
    fn a_user_on_two_nodes_is_listed_and_counted_once() {
        let mut channel = Channel::new("presence-team.1");
        subscribe_at(
            &mut channel,
            "1.1",
            json!({ "user_id": 7, "user_info": { "tab": "local" } }),
            20,
        );

        assert!(!channel.remote_join(
            &n(1),
            member(json!({ "user_id": 7, "user_info": { "tab": "remote" } }), 10)
        ));

        assert_eq!(
            subscription_data(&channel),
            json!({ "presence": { "count": 1, "ids": [7], "hash": { "7": { "tab": "remote" } } } })
        );
        let info = channel.info(&Info::parse("user_count"));
        assert_eq!(Value::Object(info), json!({ "user_count": 1 }));
    }

    #[test]
    fn member_added_only_when_new_to_the_cluster() {
        let mut channel = Channel::new("presence-team.1");

        assert!(channel.remote_join(&n(1), member(json!({ "user_id": 9 }), 10)));
        assert!(!channel.remote_join(&n(2), member(json!({ "user_id": 9 }), 11)));
        assert_eq!(
            subscribe_at(&mut channel, "1.1", json!({ "user_id": 9 }), 12),
            Joined {
                here: true,
                cluster: false,
                replaced: None
            }
        );
        assert_eq!(channel.user_ids(), [json!(9)]);
    }

    #[test]
    fn member_removed_only_when_gone_everywhere() {
        let mut channel = Channel::new("presence-team.1");
        channel.remote_join(&n(1), member(json!({ "user_id": 9 }), 10));
        channel.remote_join(&n(2), member(json!({ "user_id": 9 }), 11));
        subscribe_at(&mut channel, "1.1", json!({ "user_id": 9 }), 12);

        assert!(matches!(
            channel.unsubscribe(&SocketId("1.1".into())),
            Some(Left { cluster: false, .. })
        ));
        assert_eq!(channel.remote_leave(&n(1), &json!(9)), None);
        assert_eq!(channel.remote_leave(&n(2), &json!(9)), Some(json!(9)));
        assert!(channel.user_ids().is_empty());
    }

    #[test]
    fn subscribing_again_as_another_user_leaves_as_the_first() {
        let mut channel = Channel::new("presence-team.1");
        channel.remote_join(&n(1), member(json!({ "user_id": 2 }), 10));
        assert_eq!(
            subscribe_at(&mut channel, "1.1", json!({ "user_id": 1 }), 11).replaced,
            None
        );

        let joined = subscribe_at(&mut channel, "1.1", json!({ "user_id": 2 }), 12);
        assert_eq!(
            joined.replaced,
            Some(Left {
                user_id: json!(1),
                cluster: true
            })
        );
        assert!(joined.here && !joined.cluster);

        // The same user again replaces nothing; another node's user leaves this node only...
        assert_eq!(
            subscribe_at(&mut channel, "1.1", json!({ "user_id": 2 }), 13).replaced,
            None
        );
        assert_eq!(
            subscribe_at(&mut channel, "1.1", json!({ "user_id": 3 }), 14).replaced,
            Some(Left {
                user_id: json!(2),
                cluster: false
            })
        );
        assert_eq!(channel.user_ids().len(), 2);
    }

    #[test]
    fn a_snapshot_replaces_everything_held_for_its_node() {
        let mut channel = Channel::new("presence-team.1");
        channel.remote_join(&n(1), member(json!({ "user_id": 1 }), 10));
        channel.remote_join(&n(1), member(json!({ "user_id": 2 }), 11));

        let changes = channel.remote_replace(
            &n(1),
            vec![
                member(json!({ "user_id": 2 }), 11),
                member(json!({ "user_id": 3, "user_info": { "name": "Jess" } }), 12),
            ],
        );
        let Value::Object(three) = json!({ "user_id": 3, "user_info": { "name": "Jess" } }) else {
            unreachable!();
        };
        assert_eq!(changes.added, [three]);
        assert_eq!(changes.removed, [json!(1)]);
        assert_eq!(channel.user_ids(), [json!(2), json!(3)]);

        let changes = channel.remote_replace(&n(1), vec![]);
        assert!(changes.added.is_empty());
        assert_eq!(changes.removed, [json!(2), json!(3)]);
        assert!(channel.is_vacant());
    }

    #[test]
    fn a_channel_with_only_remote_members_is_vacant_only_when_they_leave() {
        let mut channel = Channel::new("presence-team.1");
        subscribe_at(&mut channel, "1.1", json!({ "user_id": 7 }), 10);
        channel.remote_join(&n(1), member(json!({ "user_id": 9 }), 11));

        assert_eq!(
            channel.unsubscribe(&SocketId("1.1".into())),
            Some(Left {
                user_id: json!(7),
                cluster: true
            })
        );
        assert!(channel.is_empty());
        assert!(!channel.is_vacant());

        channel.remote_leave(&n(1), &json!(9));
        assert!(channel.is_vacant());
    }

    #[test]
    fn local_members_are_each_user_by_their_first_connection() {
        let mut channel = Channel::new("presence-team.1");
        subscribe_at(
            &mut channel,
            "1.1",
            json!({ "user_id": 7, "user_info": { "tab": 1 } }),
            10,
        );
        subscribe_at(
            &mut channel,
            "2.2",
            json!({ "user_id": "7", "user_info": { "tab": 2 } }),
            11,
        );
        subscribe_at(&mut channel, "3.3", json!({ "user_id": 9 }), 12);
        channel.remote_join(&n(1), member(json!({ "user_id": 5 }), 1));

        assert_eq!(
            channel.local_members(),
            [
                member(json!({ "user_id": 7, "user_info": { "tab": 1 } }), 10),
                member(json!({ "user_id": 9 }), 12),
            ]
        );
    }

    #[test]
    fn the_roster_orders_users_by_when_they_joined() {
        let mut channel = Channel::new("presence-team.1");
        subscribe_at(&mut channel, "1.1", json!({ "user_id": 1 }), 10);
        subscribe_at(&mut channel, "2.2", json!({ "user_id": 2 }), 30);
        channel.remote_join(&n(2), member(json!({ "user_id": 5 }), 20));
        channel.remote_join(&n(1), member(json!({ "user_id": 4 }), 20));
        channel.remote_join(&n(1), member(json!({ "user_id": 3 }), 5));
        channel.remote_join(&n(1), member(json!({ "user_id": 6 }), 30));

        assert_eq!(
            channel.user_ids(),
            [json!(3), json!(1), json!(4), json!(5), json!(2), json!(6)]
        );
    }

    // Mesh additions: cache channels ask the other servers.

    /// Subscribes `socket` to `channel` and has it wait for the other servers' answer; returns its messages' receiver.
    fn waiting(channel: &mut Channel, socket: &str) -> (Option<bool>, tokio::sync::mpsc::Receiver<Frame>) {
        let (outbox, inbox) = Outbox::new();
        let socket = SocketId(socket.into());
        channel.subscribe(socket.clone(), Subscriber::new(outbox, Map::new()));

        (channel.wait_for_cache(&socket, || true), inbox)
    }

    fn received(inbox: &mut tokio::sync::mpsc::Receiver<Frame>) -> Vec<String> {
        std::iter::from_fn(|| inbox.try_recv().ok())
            .map(|frame| frame.as_str().to_owned())
            .collect()
    }

    #[test]
    fn subscribers_waiting_on_the_other_servers_receive_the_newest_answer() {
        let mut channel = Channel::new("cache-prices");
        let (first, mut first_inbox) = waiting(&mut channel, "1.1");
        let (second, mut second_inbox) = waiting(&mut channel, "2.2");
        assert_eq!((first, second), (Some(true), Some(false)));

        let frame = r#"{"event":"E","channel":"cache-prices"}"#;
        channel.answer_cache(
            "cache-prices",
            Some(Cached {
                frame: frame.into(),
                at: 7,
            }),
        );

        assert_eq!(received(&mut first_inbox), [frame]);
        assert_eq!(received(&mut second_inbox), [frame]);
        assert_eq!(channel.facts(true).cache.map(|cached| cached.at), Some(7));
    }

    #[test]
    fn an_event_that_arrives_while_asking_beats_the_answer() {
        let mut channel = Channel::new("cache-prices");
        let (_, mut inbox) = waiting(&mut channel, "1.1");
        let live: Frame = r#"{"event":"Live","channel":"cache-prices"}"#.into();
        channel.remember(&live, 5, None);

        channel.answer_cache(
            "cache-prices",
            Some(Cached {
                frame: r#"{"event":"Answer","channel":"cache-prices"}"#.into(),
                at: 9,
            }),
        );

        assert!(received(&mut inbox).is_empty());
        assert_eq!(channel.replay("cache-prices"), Some(live));
    }

    #[test]
    fn a_waiting_subscriber_the_event_that_ends_the_wait_excludes_still_receives_it() {
        let mut channel = Channel::new("cache-prices");
        let (_, mut sender_inbox) = waiting(&mut channel, "1.1");
        let (_, mut other_inbox) = waiting(&mut channel, "2.2");
        let live: Frame = r#"{"event":"Live","channel":"cache-prices"}"#.into();

        // As publishing does: remember, then send to everyone but the sender...
        channel.remember(&live, 5, Some("1.1"));
        channel.broadcast(&live, Some("1.1"));

        assert_eq!(received(&mut sender_inbox), [live.as_str()]);
        assert_eq!(received(&mut other_inbox), [live.as_str()]);
    }

    #[test]
    fn no_answer_is_a_cache_miss() {
        let mut channel = Channel::new("cache-prices");
        let (_, mut inbox) = waiting(&mut channel, "1.1");

        channel.answer_cache("cache-prices", None);

        assert_eq!(
            received(&mut inbox),
            [r#"{"event":"pusher:cache_miss","channel":"cache-prices"}"#]
        );
        assert_eq!(channel.wait_for_cache(&SocketId("2.2".into()), || false), None);
    }

    #[test]
    fn a_local_subscriber_without_a_user_id_still_empties_the_member_list() {
        let mut channel = Channel::new("presence-team.1");
        channel.remote_join(&n(1), member(json!({ "user_id": 9 }), 10));
        assert_eq!(
            subscribe_at(&mut channel, "1.1", json!({}), 11),
            Joined {
                here: true,
                cluster: true,
                replaced: None
            }
        );

        assert_eq!(
            subscription_data(&channel),
            json!({ "presence": { "count": 0, "ids": [], "hash": {} } })
        );
    }
}
