//! One application's open connections and channels.
//!
//! Each channel has its own lock, held only to change its subscribers and queue its messages,
//! so connections on different channels never wait for each other. Holding a channel's lock
//! while queueing its messages keeps each change atomic: a new presence member either appears in
//! a subscriber's member list or reaches it as `member_added`, never both, and the subscribers of
//! a channel receive its messages in the order the server handled them.
//!
//! Mesh addition: the lock order, across this crate. A thread holding one of these locks takes
//! only locks later in the list, never an earlier one:
//!
//! 1. an application's presence gate (`App::presence`), which presence subscriptions take to read
//!    while they change a presence channel and send the delta, and a link settling takes to write
//!    while it takes the snapshot it queues on the link, so each delta is in the snapshot or after it,
//!    or the mesh's presence lock (`mesh::Mesh::applying`), held while applying another node's
//!    members; nothing holds both,
//! 2. a channel shard,
//! 3. a channel's lock,
//! 4. the mesh's address directory (`mesh::dialer::Directory`), which the dialers hold while asking
//!    whether a node is linked, and nothing holds while calling into an application or its channels,
//! 5. the mesh's link table (`mesh::Peers`), which nothing holds while calling into an
//!    application or its channels; a channel sends its messages to peers with its lock held, so
//!    each peer receives them in the order the channel's own subscribers do,
//! 6. the mesh's open questions (`mesh::gather::Questions`), which nothing holds while taking any
//!    other lock.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard, Weak};
use std::time::Duration;

use serde_json::{Map, Value};

use super::channel::{Channel, Info, Kind, SocketId, Subscriber, vacant_info};
use super::connection::Outbox;
use super::frame::{self, Frame, PusherError};
use super::message::{ClientEvent, Subscription};
use super::presence::now_ms;
use super::shards::Shards;
use super::{Activity, Log};
use crate::config::reverb::{App as Settings, ClientEvents};
use crate::crypt::hmac;
use crate::mesh::gather;
use crate::mesh::wire::{ChannelMembers, Envelope, Facts, Member, Question, Reply};
use crate::mesh::{NodeId, Peers};

/// The longest channel name a connection may subscribe to.
const MAX_CHANNEL_NAME: usize = 164;

/// A channel that connections share, behind its own lock.
type SharedChannel = Arc<Mutex<Channel>>;

fn lock(channel: &Mutex<Channel>) -> MutexGuard<'_, Channel> {
    channel.lock().unwrap_or_else(PoisonError::into_inner)
}

/// An application's connections and channels.
pub(crate) struct App {
    pub(super) settings: Settings,
    /// The channels with subscribers, by name. A channel's lock is only ever taken after its
    /// shard's, or with no shard locked.
    channels: Shards<String, SharedChannel>,
    /// How many connections are open.
    connections: AtomicUsize,
    /// How many connections are subscribed to at least one channel.
    subscribed: AtomicUsize,
    pub(super) log: Log,
    /// Mesh addition: the links to other servers, when scaling is on.
    peers: Option<Peers>,
    /// Mesh addition: how long the HTTP API waits for other servers' answers.
    ask_timeout: Duration,
    /// Mesh addition: the presence gate. Presence subscriptions hold it to read while they change a presence channel
    /// and tell the other servers; a link settling holds it to write while it takes the presence snapshot.
    presence: RwLock<()>,
}

impl App {
    pub(super) fn new(settings: Settings, log: Log) -> Self {
        Self {
            settings,
            channels: Shards::new(),
            connections: AtomicUsize::new(0),
            subscribed: AtomicUsize::new(0),
            log,
            peers: None,
            ask_timeout: Duration::ZERO,
            presence: RwLock::new(()),
        }
    }

    /// Mesh addition: the application, sending to other servers through `peers` and waiting up to `ask_timeout` for
    /// their answers.
    pub(super) fn with_peers(self, peers: Peers, ask_timeout: Duration) -> Self {
        Self {
            peers: Some(peers),
            ask_timeout,
            ..self
        }
    }

    /// Admits a new connection, whose messages go to `outbox`, and queues its
    /// `pusher:connection_established` message.
    pub(super) fn open(self: &Arc<Self>, outbox: Outbox) -> Result<Session, PusherError> {
        let admitted = match self.settings.max_connections {
            Some(max) => self
                .connections
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |open| {
                    (open < max).then_some(open + 1)
                })
                .is_ok(),
            None => {
                self.connections.fetch_add(1, Ordering::Relaxed);
                true
            }
        };
        if !admitted {
            return Err(PusherError::OverConnectionQuota);
        }

        let id = SocketId::unique();
        outbox.send(frame::connection_established(
            id.as_str(),
            self.settings.activity_timeout.as_secs(),
        ));
        self.log.record(|| Activity::Opened { socket: id.clone() });

        Ok(Session {
            app: Arc::clone(self),
            id,
            outbox,
            channels: HashMap::new(),
        })
    }

    /// Runs `f` on the channel named `name`, which it creates if it doesn't exist, and returns
    /// the channel.
    fn enter(&self, name: &str, f: impl FnOnce(&mut Channel)) -> SharedChannel {
        let mut shard = self.channels.lock(name);
        let channel = match shard.get(name) {
            Some(channel) => Arc::clone(channel),
            None => {
                let channel = Arc::new(Mutex::new(Channel::new(name)));
                shard.insert(name.to_owned(), Arc::clone(&channel));
                channel
            }
        };
        // Lock the channel before the shard lets go of it, so it can't be forgotten first...
        let mut locked = lock(&channel);
        drop(shard);
        f(&mut locked);
        drop(locked);

        channel
    }

    /// Mesh addition: runs `f` on the channel named `name`, if it exists, even with only other
    /// nodes' members.
    fn peek<R>(&self, name: &str, f: impl FnOnce(&mut Channel) -> R) -> Option<R> {
        let channel = Arc::clone(self.channels.lock(name).get(name)?);
        let mut channel = lock(&channel);

        Some(f(&mut channel))
    }

    /// Runs `f` on the channel named `name`, if it has subscribers.
    fn with<R>(&self, name: &str, f: impl FnOnce(&mut Channel) -> R) -> Option<R> {
        let channel = Arc::clone(self.channels.lock(name).get(name)?);
        let mut channel = lock(&channel);

        (!channel.is_empty()).then(|| f(&mut channel))
    }

    /// Removes `socket` from `channel`, telling the channel's other members when a presence
    /// member's last connection leaves, and forgets the channel once it's empty.
    fn leave(&self, socket: &SocketId, name: &str, channel: &SharedChannel) {
        // Mesh addition: other servers are told of the member leaving in step with a snapshot...
        let _gate = self.presence_gate(name);
        let mut locked = lock(channel);
        if let Some(left) = locked.unsubscribe(socket) {
            // Mesh addition: the member left this server...
            self.announce(|app| Envelope::Left {
                app,
                channel: name.to_owned(),
                user_id: left.user_id.clone(),
            });
            // Mesh addition: unless another node has the member, and keep the channel while one has any...
            if left.cluster {
                locked.broadcast(&frame::member_removed(name, &left.user_id), None);
            }
        }
        if !locked.is_vacant() {
            return;
        }
        drop(locked);

        self.forget_if_vacant(name, channel);
    }

    /// Forgets `channel`, named `name`, once it's empty. Mesh addition: split out of `leave`, which
    /// other nodes' members leaving share.
    fn forget_if_vacant(&self, name: &str, channel: &SharedChannel) {
        // Lock the shard first, as everything else does, then check the channel is still empty...
        // and wasn't already forgotten and replaced...
        let mut shard = self.channels.lock(name);
        if shard.get(name).is_some_and(|current| Arc::ptr_eq(current, channel)) && lock(channel).is_vacant() {
            shard.remove(name);
        }
    }

    /// Checks a private or presence subscription's signature, which the application's channel
    /// authorization endpoint made with the secret.
    fn authorize(
        &self,
        socket: &SocketId,
        channel: &str,
        auth: Option<&str>,
        channel_data: Option<&str>,
    ) -> Result<(), PusherError> {
        let signature = auth.map_or("", |auth| auth.split_once(':').map_or(auth, |(_, signature)| signature));
        let mut message = vec![socket.as_str(), ":", channel];
        if let Some(data) = channel_data {
            message.extend([":", data]);
        }

        hmac::verify(self.settings.secret.as_bytes(), message, signature)
            .then_some(())
            .ok_or(PusherError::Unauthorized)
    }

    /// Sends an event the application published to the subscribers of each channel, except the
    /// connection with the socket ID `except`.
    pub(super) fn publish(&self, event: &str, data: &str, channels: &[String], except: Option<&str>) {
        // Cache channels replay the application's events, not the server's own...
        let remembered = !event.starts_with("pusher_internal:");
        // Mesh addition: when this server took the event in, which its peers cache it with...
        let at = now_ms();
        for name in channels {
            let frame = frame::event(event, data, name);
            let mut relayed = false;
            let recipients = self.with(name, |channel| {
                if remembered {
                    channel.remember(&frame, at, except);
                }
                // Mesh addition: under the channel's lock, so peers receive its events in this server's order...
                self.relay(name, &frame, except, remembered, at);
                relayed = true;
                channel.broadcast(&frame, except)
            });
            // Mesh addition: other servers' subscribers receive it all the same...
            if !relayed {
                self.relay(name, &frame, except, remembered, at);
            }
            let Some(recipients) = recipients else {
                continue;
            };

            self.log.record(|| Activity::Published {
                event: event.to_owned(),
                channel: name.clone(),
                recipients,
            });
        }
    }

    /// The details of each named channel.
    pub(super) fn info(&self, channels: &[String], info: &Info) -> Map<String, Value> {
        channels
            .iter()
            .map(|name| (name.clone(), self.channel_info(name, info)))
            .collect()
    }

    pub(super) fn channel_info(&self, name: &str, info: &Info) -> Value {
        // Mesh addition: a presence channel with only other nodes' members still has users...
        let details = self
            .peek(name, |channel| is_listed(channel).then(|| channel.info(info)))
            .flatten()
            .unwrap_or_else(|| vacant_info(info));
        Value::Object(details)
    }

    /// The details of each channel with subscribers whose name starts with `prefix`.
    pub(super) fn channels(&self, prefix: &str, info: &Info) -> Map<String, Value> {
        let mut channels = Map::new();
        self.channels.for_each(|name, channel| {
            let channel = lock(channel);
            if name.starts_with(prefix) && !channel.is_empty() {
                channels.insert(name.clone(), Value::Object(channel.info(info)));
            }
        });
        channels.sort_keys();

        channels
    }

    /// The user IDs subscribed to a presence channel.
    pub(super) fn users(&self, channel: &str) -> Result<Vec<Value>, UsersError> {
        // Mesh addition: a presence channel with only other nodes' members still has users...
        self.peek(channel, |channel| {
            is_listed(channel).then(|| match channel.kind {
                Kind::Presence => Ok(channel.user_ids()),
                Kind::Public | Kind::Private => Err(UsersError::NotPresence),
            })
        })
        .flatten()
        .unwrap_or(Err(UsersError::NotFound))
    }

    /// How many connections are subscribed to at least one channel.
    pub(super) fn subscribed_connections(&self) -> usize {
        self.subscribed.load(Ordering::Relaxed)
    }

    /// Closes every connection subscribed as the user `user_id`.
    pub(super) fn terminate_user(&self, user_id: &str) {
        self.channels.for_each(|_, channel| lock(channel).close_user(user_id));
        // Mesh addition: and every other server's...
        if let Some(peers) = &self.peers {
            peers.send_all(&Envelope::Terminate {
                app: self.settings.id.clone(),
                user: user_id.to_owned(),
            });
        }
    }
}

/// Mesh addition: what this server sends its peers, and does for them. A message from a peer reaches this server's own
/// connections only, and is never sent on.
impl App {
    /// Sends `frame` to the subscribers of `channel` on every other server, except the connection `except`, and has
    /// them cache it, with `at`, when `cache`.
    fn relay(&self, channel: &str, frame: &Frame, except: Option<&str>, cache: bool, at: u64) {
        if let Some(peers) = &self.peers {
            peers.send_all(&Envelope::Deliver {
                app: self.settings.id.clone(),
                channel: channel.to_owned(),
                frame: frame.as_str().to_owned(),
                except: except.map(str::to_owned),
                cache,
                at,
            });
        }
    }

    /// Sends what `envelope(app ID)` makes to every other server.
    fn announce(&self, envelope: impl FnOnce(String) -> Envelope) {
        if let Some(peers) = &self.peers {
            peers.send_all(&envelope(self.settings.id.clone()));
        }
    }

    /// The presence gate, held to read, while a connection changes the channel `name`: only a presence channel's, and
    /// only when there are other servers to tell.
    fn presence_gate(&self, name: &str) -> Option<RwLockReadGuard<'_, ()>> {
        (self.peers.is_some() && Channel::kind_of(name) == Kind::Presence)
            .then(|| self.presence.read().unwrap_or_else(PoisonError::into_inner))
    }

    /// The presence gate, held to write: no presence member joins or leaves here until it's released.
    pub(crate) fn hold_presence(&self) -> RwLockWriteGuard<'_, ()> {
        self.presence.write().unwrap_or_else(PoisonError::into_inner)
    }

    /// The presence members subscribed here, by channel, as a snapshot tells the other servers. The caller holds the
    /// presence gate to write, so no delta goes out while it's taken.
    pub(crate) fn presence_snapshot(&self) -> Vec<ChannelMembers> {
        let mut snapshot = Vec::new();
        self.channels.for_each(|name, channel| {
            let channel = lock(channel);
            if channel.kind == Kind::Presence {
                let members = channel.local_members();
                if !members.is_empty() {
                    snapshot.push(ChannelMembers {
                        channel: name.clone(),
                        members,
                    });
                }
            }
        });

        snapshot
    }

    /// Runs `f` on the presence channel `name`, which it creates if it doesn't exist, then forgets the channel if `f`
    /// leaves it vacant. Other channels are left alone.
    fn change_remote(&self, name: &str, f: impl FnOnce(&mut Channel)) {
        if Channel::kind_of(name) != Kind::Presence {
            return;
        }
        let mut vacant = false;
        let channel = self.enter(name, |channel| {
            f(channel);
            vacant = channel.is_vacant();
        });
        if vacant {
            self.forget_if_vacant(name, &channel);
        }
    }

    /// Records that `node` has `member` on the presence channel `channel`, telling this server's subscribers when the
    /// user is new to the channel.
    pub(crate) fn remote_joined(&self, node: &NodeId, channel: &str, member: Member) {
        self.change_remote(channel, |locked| {
            let data = member.data.clone();
            if locked.remote_join(node, member) {
                locked.broadcast(&frame::member_added(channel, &data), None);
            }
        });
    }

    /// Records that `node` no longer has the user `user_id` on `channel`, telling this server's subscribers when no
    /// server has the user any more.
    pub(crate) fn remote_left(&self, node: &NodeId, channel: &str, user_id: &Value) {
        self.change_remote(channel, |locked| {
            if let Some(user_id) = locked.remote_leave(node, user_id) {
                locked.broadcast(&frame::member_removed(channel, &user_id), None);
            }
        });
    }

    /// Replaces everything `node` has on every channel with `channels`' members: a channel left out loses the node's
    /// members. Tells this server's subscribers of the users who joined or left the channel.
    pub(crate) fn remote_snapshot(&self, node: &NodeId, mut channels: HashMap<String, Vec<Member>>) {
        let mut held = Vec::new();
        self.channels.for_each(|name, channel| {
            if !channels.contains_key(name) && lock(channel).has_remote(node) {
                held.push(name.clone());
            }
        });
        for name in held {
            channels.insert(name, Vec::new());
        }

        for (name, members) in channels {
            self.change_remote(&name, |locked| {
                let changes = locked.remote_replace(node, members);
                for data in &changes.added {
                    locked.broadcast(&frame::member_added(&name, data), None);
                }
                for user_id in &changes.removed {
                    locked.broadcast(&frame::member_removed(&name, user_id), None);
                }
            });
        }
    }

    /// Forgets every member `node` has, as a snapshot of none would.
    pub(crate) fn forget_node(&self, node: &NodeId) {
        self.remote_snapshot(node, HashMap::new());
    }

    /// Delivers a peer's `frame` to this server's subscribers of `channel`, except the connection `except`, and caches
    /// it, with `at`, when `cache`.
    pub(crate) fn deliver_relayed(&self, channel: &str, frame: Frame, except: Option<&str>, cache: bool, at: u64) {
        self.with(channel, |channel| {
            if cache {
                channel.remember(&frame, at, except);
            }
            channel.broadcast(&frame, except);
        });
    }

    /// Closes this server's connections subscribed as the user `user_id`, as a peer asked.
    pub(crate) fn terminate_relayed(&self, user_id: &str) {
        self.channels.for_each(|_, channel| lock(channel).close_user(user_id));
    }

    /// Whether this server has a settled link to another server.
    fn has_peers(&self) -> bool {
        self.peers.as_ref().is_some_and(|peers| peers.connected() > 0)
    }

    /// Asks the other servers for their last event on the cache channel `name`, and gives the newest to `channel`'s
    /// waiting subscribers. No lock is held while waiting; a channel forgotten meanwhile has nobody waiting.
    fn ask_cache(&self, name: String, channel: Weak<Mutex<Channel>>) {
        let Some(peers) = self.peers.clone() else {
            return;
        };
        let question = Question::Facts {
            app: self.settings.id.clone(),
            prefix: None,
            channels: Some(vec![name.clone()]),
            cache: true,
        };
        let ask_timeout = self.ask_timeout;
        tokio::spawn(async move {
            let replies = peers.ask(question, ask_timeout).await;
            let newest = gather::merge_channels(
                Reply::Facts {
                    channels: BTreeMap::new(),
                },
                replies,
            )
            .remove(&name)
            .and_then(|facts| facts.cache);
            if let Some(channel) = channel.upgrade() {
                lock(&channel).answer_cache(&name, newest);
            }
        });
    }
}

/// Mesh addition: the HTTP API's answers for the whole cluster. Each asks every other server for its own facts, merges
/// them with this server's, and leaves out a server that doesn't answer in time. Without a mesh, they're this server's
/// answers, as the methods above give them.
impl App {
    /// The application's ID.
    pub(crate) fn id(&self) -> &str {
        &self.settings.id
    }

    /// Whether the application has other servers to ask.
    pub(super) fn is_clustered(&self) -> bool {
        self.peers.is_some()
    }

    /// This server's own answer to `selection`: its subscribed connections, or the subscribers (and cached event, if
    /// asked) of the channels it holds among those `selection` names or whose names start with its prefix.
    pub(crate) fn local_facts(&self, selection: &Question) -> Reply {
        let (prefix, names, cache) = match selection {
            Question::Connections { .. } => {
                return Reply::Connections {
                    count: self.subscribed_connections(),
                };
            }
            Question::Unknown => return Reply::Unknown,
            Question::Facts {
                prefix,
                channels,
                cache,
                ..
            } => (prefix.as_deref().unwrap_or_default(), channels, *cache),
        };
        let mut channels = BTreeMap::new();
        match names {
            Some(names) => {
                for name in names.iter().filter(|name| name.starts_with(prefix)) {
                    if let Some(facts) = self.peek(name, |channel| channel.facts(cache)) {
                        channels.insert(name.clone(), facts);
                    }
                }
            }
            None => self.channels.for_each(|name, channel| {
                let channel = lock(channel);
                if name.starts_with(prefix) && !channel.is_empty() {
                    channels.insert(name.clone(), channel.facts(cache));
                }
            }),
        }

        Reply::Facts { channels }
    }

    /// This server's answer to `question`, and the other servers' answers that came in time.
    async fn ask(&self, question: Question) -> (Reply, Vec<Reply>) {
        let local = self.local_facts(&question);
        let replies = match &self.peers {
            Some(peers) => peers.ask(question, self.ask_timeout).await,
            None => Vec::new(),
        };

        (local, replies)
    }

    /// The cluster's facts of each named channel, with their cached events if `cache`; a channel no server holds is
    /// left out.
    async fn cluster_facts(&self, channels: &[String], cache: bool) -> BTreeMap<String, Facts> {
        let (local, replies) = self
            .ask(Question::Facts {
                app: self.settings.id.clone(),
                prefix: None,
                channels: Some(channels.to_vec()),
                cache,
            })
            .await;

        gather::merge_channels(local, replies)
    }

    /// The details of each named channel, for the whole cluster.
    pub(super) async fn cluster_info(&self, channels: &[String], info: &Info) -> Map<String, Value> {
        if !self.is_clustered() {
            return self.info(channels, info);
        }
        let facts = self.cluster_facts(channels, info.wants("cache")).await;

        channels
            .iter()
            .map(|name| {
                let details = self.cluster_details(name, facts.get(name).cloned().unwrap_or_default(), info);
                (name.clone(), details)
            })
            .collect()
    }

    /// The details each `(channel, info)` pair asks for, for the whole cluster, from one question to the other servers.
    pub(super) async fn cluster_each(&self, asked: &[(String, Info)]) -> Vec<Value> {
        if !self.is_clustered() {
            return asked.iter().map(|(name, info)| self.channel_info(name, info)).collect();
        }
        let names: Vec<String> = asked.iter().map(|(name, _)| name.clone()).collect();
        let cache = asked.iter().any(|(_, info)| info.wants("cache"));
        let facts = self.cluster_facts(&names, cache).await;

        asked
            .iter()
            .map(|(name, info)| self.cluster_details(name, facts.get(name).cloned().unwrap_or_default(), info))
            .collect()
    }

    /// The details of each channel with subscribers on some server whose name starts with `prefix`.
    pub(super) async fn cluster_channels(&self, prefix: &str, info: &Info) -> Map<String, Value> {
        if !self.is_clustered() {
            return self.channels(prefix, info);
        }
        let (local, replies) = self
            .ask(Question::Facts {
                app: self.settings.id.clone(),
                prefix: Some(prefix.to_owned()),
                channels: None,
                cache: info.wants("cache"),
            })
            .await;

        // The merged facts come sorted by name...
        gather::merge_channels(local, replies)
            .into_iter()
            .filter(|(_, facts)| facts.subscribers > 0)
            .map(|(name, facts)| {
                let details = self.cluster_details(&name, facts, info);
                (name, details)
            })
            .collect()
    }

    /// How many connections are subscribed to at least one channel, on every server.
    pub(super) async fn cluster_connections(&self) -> usize {
        if !self.is_clustered() {
            return self.subscribed_connections();
        }
        let (local, replies) = self
            .ask(Question::Connections {
                app: self.settings.id.clone(),
            })
            .await;

        gather::add_connections(local, replies)
    }

    /// The details `info` asks for of the channel `name`, from the cluster's merged `facts`. Presence members are
    /// replicated, so a presence channel's users are counted here.
    fn cluster_details(&self, name: &str, facts: Facts, info: &Info) -> Value {
        let kind = Channel::kind_of(name);
        let mut details = Map::new();
        if info.wants("occupied") {
            details.insert("occupied".into(), (facts.subscribers > 0).into());
        }
        if info.wants("user_count")
            && kind == Kind::Presence
            && let Some(users) = self
                .peek(name, |channel| is_listed(channel).then(|| channel.user_count()))
                .flatten()
        {
            details.insert("user_count".into(), users.into());
        }
        if info.wants("subscription_count") && kind != Kind::Presence && facts.subscribers > 0 {
            details.insert("subscription_count".into(), facts.subscribers.into());
        }
        // A channel with no subscribers anywhere doesn't exist, so has no cached event to show...
        if info.wants("cache")
            && facts.subscribers > 0
            && let Some(cached) = facts.cache
            && let Ok(event) = serde_json::from_str::<Value>(&cached.frame)
        {
            details.insert("cache".into(), event);
        }

        Value::Object(details)
    }
}

/// Mesh addition: whether the HTTP API describes `channel`: one with subscribers, or a presence
/// channel with other nodes' members.
fn is_listed(channel: &Channel) -> bool {
    match channel.kind {
        Kind::Presence => !channel.is_vacant(),
        Kind::Public | Kind::Private => !channel.is_empty(),
    }
}

/// Why the users of a channel can't be listed.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum UsersError {
    NotFound,
    NotPresence,
}

/// An open connection's place in its application: its socket ID and its subscriptions. Dropping
/// the session unsubscribes the connection from its channels.
pub(super) struct Session {
    app: Arc<App>,
    id: SocketId,
    outbox: Outbox,
    channels: HashMap<String, Membership>,
}

/// A connection's subscription to a channel, which keeps the channel open.
struct Membership {
    channel: SharedChannel,
    /// The user ID the subscription's `channel_data` names.
    user_id: Option<Value>,
}

impl Session {
    pub(super) fn id(&self) -> &SocketId {
        &self.id
    }

    pub(super) fn app(&self) -> &App {
        &self.app
    }

    /// Queues `frame` for this connection, behind the messages already waiting for it.
    pub(super) fn send(&self, frame: Frame) {
        self.outbox.send(frame);
    }

    pub(super) fn subscribe(&mut self, subscription: Subscription) -> Result<(), PusherError> {
        let Subscription {
            channel: name,
            auth,
            channel_data,
        } = subscription;
        if name.chars().count() > MAX_CHANNEL_NAME {
            self.send(frame::subscription_error(
                &name,
                "InvalidChannelName",
                "Channel name is too long",
            ));
            return Ok(());
        }
        let kind = Channel::kind_of(&name);
        if kind != Kind::Public {
            self.app
                .authorize(&self.id, &name, auth.as_deref(), channel_data.as_deref())?;
        }
        if !self.channels.contains_key(&name) && self.channels.len() >= self.app.settings.max_channels_per_connection {
            self.send(frame::subscription_error(
                &name,
                "LimitReached",
                "Connection is over channel quota",
            ));
            return Ok(());
        }

        // Public channels have no signature, so never parse or retain their untrusted `channel_data`...
        let data = match (kind, channel_data.as_deref()) {
            (Kind::Public, _) | (_, None) => Map::new(),
            (_, Some(data)) => match serde_json::from_str(data) {
                Ok(Value::Object(member)) => member,
                _ => return Err(PusherError::InvalidMessage),
            },
        };

        // Encode what the other members receive before taking the channel's lock...
        let member = (kind == Kind::Presence).then(|| frame::member_added(&name, &data));
        let subscriber = Subscriber::new(self.outbox.clone(), data);
        let user_id = subscriber.user_id().cloned();
        // Mesh addition: what the other servers are told of a member joining here...
        let joined_here = (kind == Kind::Presence && user_id.is_some() && self.app.peers.is_some()).then(|| Member {
            data: subscriber.data.clone(),
            at: subscriber.joined,
        });
        let gate = self.app.presence_gate(&name);
        let mut asks = false;
        let channel = self.app.enter(&name, |channel| {
            let joined = channel.subscribe(self.id.clone(), subscriber);
            // Mesh addition: a connection subscribing again as another user left as the first, as `leave` tells...
            if let Some(left) = &joined.replaced {
                self.app.announce(|app| Envelope::Left {
                    app,
                    channel: name.clone(),
                    user_id: left.user_id.clone(),
                });
                // ...and with scaling off it sends no `member_removed`, as upstream's doesn't.
                if left.cluster && self.app.peers.is_some() {
                    channel.broadcast(&frame::member_removed(&name, &left.user_id), Some(self.id.as_str()));
                }
            }
            // Mesh addition: a user's first connection here joins them here...
            if joined.here
                && let Some(member) = joined_here
            {
                self.app.announce(|app| Envelope::Joined {
                    app,
                    channel: name.clone(),
                    member,
                });
            }
            // Mesh addition: unless another node has the member...
            let joins = joined.cluster;
            self.outbox
                .send(frame::subscription_succeeded(&name, &channel.subscription_data()));
            // Mesh addition: a cache channel with no event here waits for the other servers' last event...
            match channel.wait_for_cache(&self.id, || self.app.has_peers()) {
                Some(first) => asks = first,
                None => {
                    if let Some(replay) = channel.replay(&name) {
                        self.outbox.send(replay);
                    }
                }
            }
            if joins && let Some(member) = &member {
                channel.broadcast(member, Some(self.id.as_str()));
            }
        });
        drop(gate);
        // Mesh addition: asked with no lock held...
        if asks {
            self.app.ask_cache(name.clone(), Arc::downgrade(&channel));
        }

        if self.channels.is_empty() {
            self.app.subscribed.fetch_add(1, Ordering::Relaxed);
        }
        self.channels.insert(name.clone(), Membership { channel, user_id });
        self.app.log.record(|| Activity::Subscribed {
            socket: self.id.clone(),
            channel: name,
        });

        Ok(())
    }

    pub(super) fn unsubscribe(&mut self, name: &str) {
        let Some(membership) = self.channels.remove(name) else {
            return;
        };
        self.app.leave(&self.id, name, &membership.channel);
        if self.channels.is_empty() {
            self.app.subscribed.fetch_sub(1, Ordering::Relaxed);
        }

        self.app.log.record(|| Activity::Unsubscribed {
            socket: self.id.clone(),
            channel: name.to_owned(),
        });
    }

    /// Relays a client event, such as a whisper, to the channel's other subscribers.
    pub(super) fn whisper(&self, event: ClientEvent) -> Result<(), PusherError> {
        let ClientEvent {
            event,
            channel: name,
            mut message,
        } = event;
        let membership = self.channels.get(&name);
        let message = match self.app.settings.client_events {
            ClientEvents::None => return Err(PusherError::ClientEventsDisabled),
            ClientEvents::All => message,
            ClientEvents::Members => {
                let membership = membership.ok_or(PusherError::NotAMember)?;
                // Rebuild the event so a member can't claim another member's user ID...
                let mut rebuilt = Map::new();
                rebuilt.insert("event".into(), event.clone().into());
                rebuilt.insert("channel".into(), name.clone().into());
                rebuilt.insert("data".into(), message.remove("data").unwrap_or(Value::Null));
                if let Some(id) = &membership.user_id {
                    rebuilt.insert("user_id".into(), id.clone());
                }

                rebuilt
            }
        };

        let frame = frame::client_event(&message);
        // Mesh addition: when this server took the event in, which its peers cache it with...
        let at = now_ms();
        let relay = |channel: &mut Channel| {
            channel.remember(&frame, at, Some(self.id.as_str()));
            // Mesh addition: under the channel's lock, so peers receive its events in this server's order...
            self.app.relay(&name, &frame, Some(self.id.as_str()), true, at);
            channel.broadcast(&frame, Some(self.id.as_str()))
        };
        let recipients = match membership {
            Some(membership) => relay(&mut lock(&membership.channel)),
            None => match self.app.with(&name, relay) {
                Some(recipients) => recipients,
                None => {
                    // Mesh addition: other servers' subscribers receive it all the same...
                    self.app.relay(&name, &frame, Some(self.id.as_str()), true, at);
                    return Ok(());
                }
            },
        };

        self.app.log.record(|| Activity::Whispered {
            socket: self.id.clone(),
            event,
            channel: name,
            recipients,
        });

        Ok(())
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        if !self.channels.is_empty() {
            self.app.subscribed.fetch_sub(1, Ordering::Relaxed);
        }
        for (name, membership) in self.channels.drain() {
            self.app.leave(&self.id, &name, &membership.channel);
        }
        self.app.connections.fetch_sub(1, Ordering::Relaxed);

        self.app.log.record(|| Activity::Closed {
            socket: self.id.clone(),
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn subscription(channel: &str) -> Subscription {
        Subscription {
            channel: channel.to_owned(),
            auth: None,
            channel_data: None,
        }
    }

    #[test]
    fn public_subscriptions_discard_untrusted_channel_data() {
        let app = Arc::new(App::new(Settings::new("app", "key", "secret"), Log::default()));
        let (outbox, _inbox) = Outbox::new();
        let mut session = app.open(outbox).unwrap();

        session
            .subscribe(Subscription {
                channel: "orders".to_owned(),
                auth: None,
                channel_data: Some(r#"{"user_id":1,"extra":{"nested":"big"}}"#.to_owned()),
            })
            .unwrap();

        let membership = &session.channels["orders"];
        assert!(membership.user_id.is_none());
        app.with("orders", |channel| {
            assert!(channel.user_ids().is_empty());
        });
    }

    #[test]
    fn unauthorized_presence_subscription_rejects_before_parsing_channel_data() {
        let app = Arc::new(App::new(Settings::new("app", "key", "secret"), Log::default()));
        let (outbox, _inbox) = Outbox::new();
        let mut session = app.open(outbox).unwrap();

        let err = session
            .subscribe(Subscription {
                channel: "presence-chat".to_owned(),
                auth: Some("key:bad".to_owned()),
                channel_data: Some("not-json".to_owned()),
            })
            .unwrap_err();
        assert_eq!(err, PusherError::Unauthorized);

        let valid_auth = format!(
            "key:{}",
            hmac::sign(b"secret", [session.id().as_str(), ":presence-chat:not-json"])
        );
        let err = session
            .subscribe(Subscription {
                channel: "presence-chat".to_owned(),
                auth: Some(valid_auth),
                channel_data: Some("not-json".to_owned()),
            })
            .unwrap_err();
        assert_eq!(err, PusherError::InvalidMessage);
    }

    #[test]
    fn a_late_leave_from_an_emptied_channel_keeps_its_replacement() {
        let app = Arc::new(App::new(Settings::new("app", "key", "secret"), Log::default()));
        let (outbox, _first_inbox) = Outbox::new();
        let mut first = app.open(outbox).unwrap();
        first.subscribe(subscription("orders")).unwrap();
        let emptied = Arc::clone(&first.channels["orders"].channel);
        first.unsubscribe("orders");

        let (outbox, mut inbox) = Outbox::new();
        let mut second = app.open(outbox).unwrap();
        second.subscribe(subscription("orders")).unwrap();
        // The first connection's leave finishes only now, after the channel came back...
        app.leave(first.id(), "orders", &emptied);

        app.publish("OrderShipped", "{}", &["orders".to_owned()], None);
        let received: Vec<Frame> = std::iter::from_fn(|| inbox.try_recv().ok()).collect();
        assert_eq!(received.len(), 3, "{received:?}");
        assert!(received[2].as_str().contains("OrderShipped"));
    }

    // Mesh additions: other nodes' members.

    /// Joins `member` to the channel `name` as `node` has them, creating the channel.
    fn remote_join(app: &App, name: &str, node: &str, member: serde_json::Value) -> bool {
        let serde_json::Value::Object(data) = member else {
            panic!("expected an object");
        };
        app.enter(name, |_| {});

        app.peek(name, |channel| {
            channel.remote_join(
                &crate::mesh::NodeId::from(node.to_owned()),
                crate::mesh::wire::Member { data, at: 1 },
            )
        })
        .expect("the channel exists")
    }

    #[test]
    fn remote_members_keep_a_channel_listed_for_users() {
        let app = Arc::new(App::new(Settings::new("app", "key", "secret"), Log::default()));

        assert!(remote_join(
            &app,
            "presence-x",
            "node-1",
            serde_json::json!({ "user_id": 9 })
        ));

        assert_eq!(app.users("presence-x"), Ok(vec![serde_json::json!(9)]));
        assert_eq!(
            app.channel_info("presence-x", &Info::parse("occupied,user_count")),
            serde_json::json!({ "occupied": false, "user_count": 1 })
        );
    }

    #[test]
    fn a_channel_with_only_another_nodes_members_is_forgotten_once_they_leave() {
        let app = Arc::new(App::new(Settings::new("app", "key", "secret"), Log::default()));
        let node = crate::mesh::NodeId::from("node-1".to_owned());
        let member = |user: u64| {
            let serde_json::Value::Object(data) = serde_json::json!({ "user_id": user }) else {
                unreachable!()
            };
            Member { data, at: 1 }
        };

        app.remote_joined(&node, "presence-x", member(9));
        assert_eq!(app.users("presence-x"), Ok(vec![serde_json::json!(9)]));
        app.remote_left(&node, "presence-x", &serde_json::json!(9));
        assert!(app.peek("presence-x", |_| ()).is_none());

        app.remote_joined(&node, "presence-x", member(9));
        app.remote_snapshot(&node, HashMap::from([("presence-y".to_owned(), vec![member(8)])]));
        assert!(
            app.peek("presence-x", |_| ()).is_none(),
            "a channel the snapshot leaves out loses the node"
        );
        app.forget_node(&node);
        assert!(app.peek("presence-y", |_| ()).is_none());

        // Only presence channels hold other nodes' members...
        app.remote_joined(&node, "orders", member(9));
        assert!(app.peek("orders", |_| ()).is_none());
    }

    #[test]
    fn local_facts_carry_cached_events_only_when_asked() {
        let app = Arc::new(App::new(Settings::new("app", "key", "secret"), Log::default()));
        let (outbox, _inbox) = Outbox::new();
        let mut session = app.open(outbox).unwrap();
        session.subscribe(subscription("cache-prices")).unwrap();
        app.publish("PriceChanged", "{}", &["cache-prices".to_owned()], None);

        let facts = |cache| {
            let question = Question::Facts {
                app: "app".into(),
                prefix: None,
                channels: None,
                cache,
            };
            let Reply::Facts { channels } = app.local_facts(&question) else {
                panic!("a facts reply");
            };
            channels["cache-prices"].clone()
        };

        assert_eq!(
            facts(false),
            Facts {
                subscribers: 1,
                cache: None
            }
        );
        let with_cache = facts(true);
        assert_eq!(with_cache.subscribers, 1);
        assert!(
            with_cache
                .cache
                .is_some_and(|cached| cached.frame.contains("PriceChanged"))
        );
    }

    #[test]
    fn a_relayed_event_is_cached_with_when_its_server_took_it_in() {
        let app = Arc::new(App::new(Settings::new("app", "key", "secret"), Log::default()));
        let (outbox, mut inbox) = Outbox::new();
        let mut session = app.open(outbox).unwrap();
        session.subscribe(subscription("cache-prices")).unwrap();

        let frame: Frame = r#"{"event":"E","channel":"cache-prices"}"#.into();
        app.deliver_relayed("cache-prices", frame.clone(), None, true, 42);

        let received: Vec<Frame> = std::iter::from_fn(|| inbox.try_recv().ok()).collect();
        assert_eq!(received.last(), Some(&frame));
        let cached = app.peek("cache-prices", |channel| channel.facts(true).cache);
        assert_eq!(cached.flatten().map(|cached| cached.at), Some(42));
    }

    #[test]
    fn a_channel_without_subscribers_anywhere_shows_no_cached_event() {
        let app = App::new(Settings::new("app", "key", "secret"), Log::default());
        let cached = |subscribers| Facts {
            subscribers,
            cache: Some(crate::mesh::wire::Cached {
                frame: r#"{"event":"E","channel":"cache-x"}"#.into(),
                at: 1,
            }),
        };
        let info = Info::parse("occupied,cache");

        assert_eq!(
            app.cluster_details("cache-x", cached(0), &info),
            serde_json::json!({ "occupied": false })
        );
        assert_eq!(
            app.cluster_details("cache-x", cached(2), &info),
            serde_json::json!({ "occupied": true, "cache": { "event": "E", "channel": "cache-x" } })
        );
    }
}
