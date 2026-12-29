# reverb-mesh: peer-to-peer Reverb scaling for apps built on Laravel for Rust

Date: 2026-12-29 · Status: approved

## Intent

A K-12 school district runs internal Laravel apps in production, on its own network, behind its
firewall. Laravel Cloud's managed Reverb isn't an option, and the district runs everything on a
resilient stack, so a single `reverb:start` process (one point of failure, and no restart without
dropping every client) isn't good enough.

`reverb-mesh` lets several Reverb servers behind a load balancer act as one, by **talking directly
to each other**, with no Redis or other broker. Both Reverb implementations (PHP Reverb and the
framework's Rust Reverb) run standalone by default; PHP Reverb only adds Redis for scaling. This
project takes a first-principles look at scaling without that middleman.

It ships as its own crate, in its own GitHub repository, for apps built on Laravel for Rust
(`laravel-rust` on crates.io). Upstream is unlikely to adopt this, so it must live outside the
framework. Other on-premises users
(schools, government) are a secondary audience.

## Goals

- Any one server can die or restart and the rest keep serving; clients reconnect through the load
  balancer to a survivor.
- Rolling restarts and upgrades cause no outage.
- An event published to any server reaches subscribers on every server.
- The HTTP API answers for the whole cluster (occupancy, subscription and user counts, presence
  members, connection counts, terminating a user's connections).
- Presence counts a user once across servers, and a crashed server's members leave the presence
  lists.
- Setup is one env var listing the servers, plus a shared secret.
- Local testing works with several copies on one machine on different ports.

## Non-goals

- A global order for a channel's messages. **Decided:** each server keeps the order of the
  messages it sends; messages that entered through different servers may interleave differently on
  different servers. No strict ordering is needed.
- Replaying messages to a server that was disconnected when they were sent, or to clients that
  were offline.
- Multi-site / multi-region clusters, WAN links, or automatic discovery beyond DNS.
- Supporting non-Laravel-for-Rust apps (option B below was considered and declined).
- Changing the framework.

## Anti-goals (failures even if it "works")

- A slow, stuck, or dead server stalls the healthy ones: publishing, delivery, and API answers must
  never wait unboundedly on a peer.
- Presence lists stay wrong after a server dies (ghost members from the dead server).
- A host that isn't one of the cluster's servers, such as another app's cluster or a staging
  server pointed at the wrong list, joins the mesh by accident.

## Constraints

- Builds on `laravel-rust = "0.7"` from crates.io (currently 0.7.0, the `reverb` feature on). The
  framework is pre-1.0; each minor release may need a matching release of this crate.
- Not everything needed is public through `laravel-rust`: the HMAC helpers, `trap_stop` and
  `ConsoleInternals`, `context::Internals` (for `Context::part`), and Reverb's `Front` / `front()`
  (which carries the app's `with_reverb` middleware) are `pub` only in the framework's internal
  crates. **Decided:** depend on those internal crates directly (`laravel-rust-core`,
  `laravel-rust-console`, `laravel-rust-reverb`) with caret ranges (`"0.7"`), alongside
  `laravel-rust`. `laravel-rust` pins them with `=` (verified for 0.7.0), so Cargo always resolves
  to the copies it uses. The internal crates make no stability promise, so CI must build and test
  against the newest `laravel-rust` release (and a scheduled job should catch new releases), and
  this crate releases a fix when one breaks it.
- The fork must use `laravel_reverb::reverb::Front` itself, never a copy of the type: `front()`
  finds the app's middleware with `Context::part::<Front>()`, and a copied type would quietly find
  nothing and drop the app's `with_reverb` middleware.
- `APP_KEY` and `APP_PREVIOUS_KEYS` are public as `config().app.key` / `previous_keys`.
- The framework is MIT-licensed (Copyright Laravel Holdings Inc.); the forked server code keeps
  that notice alongside this project's own license.
- Name must not imitate upstream's `laravel-rust-*` crates. Working name: `reverb-mesh` (our call;
  `cargo search` shows it unclaimed, confirm on crates.io before publishing).
- Upstream describes `reverb:start` as a server "for local development". This project assumes the
  forked server holds up in production; Testing includes a load check to back that up.

## Approaches

Considered for packaging:

- **A. A library crate for Laravel for Rust (chosen).** Fork the framework's Reverb server
  (~3,400 lines in `crates/reverb`) into the crate, add the mesh, and have apps register its
  `reverb:start` through `with_commands`. Reuses the framework's `REVERB_*` config and `with_reverb`
  middleware. Tied to the framework's 0.x releases; only serves Laravel for Rust apps.
- **B. A framework-independent server plus a thin adapter.** Would also serve PHP Laravel apps and
  survive framework churn, at the cost of re-implementing config, signing and console. Declined.
- **C. A small hook upstream plus a plugin crate.** Least code, but depends on upstream accepting
  the hook. Declined.

For where the code lives: its own repository on GitHub (chosen), published to crates.io so
others can add it (our call, following "others could include it"), not a branch of the user's
framework fork. A branch editing the framework's Reverb crate would force users onto the whole
fork and need a rebase every release; a new crate inside the fork's workspace can't be used from
git without duplicate framework crates.

For ordering (see Non-goals): per-server order (chosen); a per-channel owner that sequences each
channel's messages (restores global order at the cost of an extra hop and fail-over complexity;
possible later opt-in); and acknowledging publishes only once every server has them (rejected: a
slow server would slow every publish).

## Design

### Adoption in an app

```toml
laravel-rust = { version = "0.7", features = ["reverb", …] }
reverb-mesh = "0.1"
```

```rust
Application::configure()
    .with_reverb(|reverb, _| { reverb.middleware(…); })   // unchanged, still honored
    .with_commands(|commands, _| reverb_mesh::register(commands))
```

`reverb_mesh::register` adds a `reverb:start` that replaces the framework's. Verified for 0.7.0:
commands are kept in a map keyed by name, and the built-in commands are registered before the
app's `with_commands` callbacks run, so the app's command replaces the built-in one. The command
keeps the framework command's flags (`--host`, `--port`, `--path`, `--debug`) and behavior. With
`REVERB_SCALING` unset it behaves exactly like the framework's single server.

### Configuration

- `REVERB_SCALING`: comma-separated server list, each entry `host` or `host:port`, where host is
  an IP or a DNS name (the user's proposed name and format). Examples:
  `10.0.0.10,10.0.0.11,10.0.0.12`; `10.0.0.111:8080,10.0.0.111:8081,10.0.0.111:8082`;
  `reverb.internal` (a name that resolves to several addresses). A missing port means
  `REVERB_SERVER_PORT`. The list may include this server itself. It lists the servers themselves,
  never the load balancer.
- No new secret. **Decided:** peers authenticate with the app's existing `APP_KEY`, which every
  server running the app already shares and which is secret. (`REVERB_APP_KEY` can't be used: it is
  sent to browsers.) The mesh derives its own key from each app key (e.g. HMAC of the key with a
  fixed label such as `"reverb-mesh v1"`) and never uses `APP_KEY` directly. The command refuses to
  start scaling without an `APP_KEY`.
- All other settings come from the framework's `REVERB_*` config as today.
- The mesh settings (server list, timeouts) and the node ID belong to one server instance and are
  passed into it, not read from global `config()` or the environment inside the server. This is
  what lets the tests run three servers in one process.

**Decided:** entries support hosts however they resolve. Each entry is resolved with the system
resolver; every address it yields is a candidate peer. Names are re-resolved periodically (default
every 30 s) so containers, Kubernetes headless services, and replaced VMs join without editing the
variable. An address that disappears from DNS is not dialed again, but an open connection to it
stays until it drops.

### Peer transport

- Peers connect over WebSocket to an internal route (e.g. `/_mesh`) on each server's normal
  Reverb listener, so the list's ports are the Reverb ports, TLS reuses `REVERB_SERVER_TLS_*`, and
  no second port needs opening. The route sits under the server's path prefix but outside the
  app's `with_reverb` middleware (the framework applies `Front` as the outermost layer of the whole
  router, so the mesh route is merged in outside the wrapped router).
- **Trust model. Decided:** the internal network is trusted; anyone who can snoop on it is a
  bigger problem than this crate. Peer traffic is not encrypted or authenticated per message
  (`wss://` still applies when `REVERB_SERVER_TLS_*` is set; certificate checks between peers are
  the builder's call, defaulting to not verifying names, since peers are dialed by IP). The
  handshake exists to keep out servers that don't belong (another app, a staging box with the
  wrong list), not to stop a network attacker.
- **Handshake:** each server instance generates a random node ID at start. The two sides exchange
  node IDs and random nonces, and each proves it holds the mesh key by returning an HMAC over both
  nonces and both node IDs (challenge-response both ways, so nothing replays). The handshake also
  carries the protocol version (below) and a fingerprint of the configured Reverb app IDs; a
  mismatch is refused, since the cluster must serve the same apps. Messages naming an app ID the
  receiver doesn't serve are dropped and logged all the same. A failure closes the connection and
  is logged with its reason.
- **Key rotation. Decided (fingerprint negotiation):** each side sends a fingerprint of every mesh
  key it holds (from the current `APP_KEY` and each `APP_PREVIOUS_KEYS` entry, newest first). A
  fingerprint is a truncated HMAC of the derived mesh key with a separate fixed label, so it
  reveals nothing usable about the key. The dialer picks the first of its own keys whose
  fingerprint the listener also sent and names it; both sides prove with that key. No shared key
  means refusal, logged as "no shared APP_KEY". A rotation rolled out server by server therefore
  keeps the mesh whole in both directions: upgraded servers still hold the old key as a previous
  key, and servers not yet upgraded share that one.
- **Self:** a node that reaches itself (same node ID) remembers that address as "self" and stops
  dialing it, which is how a server finds itself in the list without configuration, even when
  listening on `0.0.0.0`. If one address answers with different node IDs on different dials (the
  load balancer was listed by mistake), the node logs a warning.
- **Membership:** a server accepts any peer that passes the handshake, whether or not that peer is
  in its own list, and keeps the connection both ways. Adding a server only requires giving the new
  server the list; the existing ones accept it and don't need editing or restarting.
- **One connection per pair:** both sides may dial; connections are deduplicated by node ID (not
  address), and when two connections to the same node exist, the one dialed by the lower node ID
  wins and the other closes. A connection carries no mesh messages until its handshake is done and
  deduplication has settled, so nothing is sent on a connection about to close.
- Messages between peers (designed here, wire format left to the builder; JSON is fine) name
  apps by ID and never carry app secrets. What the mesh has to say:
  - **Deliver:** a frame for a channel's local subscribers, with an optional `except` socket ID
    and whether it updates a cache channel's last event. Covers API events, whispers, and anything
    else a server would otherwise only broadcast locally.
  - **Presence:** a delta (user joined / left a channel on the sending node, with user info) and a
    full snapshot of the sender's presence members, sent on every (re)connect.
  - **Terminate:** close this app's connections for a user ID.
  - **Ask / Answer:** a request ID plus a question about the sender-recipient's local state
    (connection count, per-channel facts for a prefix or a list of channels, a cache channel's last
    event), and the reply.
  - **Bye:** the sender is shutting down cleanly (see Shutdown).
- **No forwarding:** a message received from a peer is delivered to local subscribers only and is
  never sent on to other peers. The mesh is one hop, which also keeps messages from looping when a
  server is reachable through two addresses.
- Each peer connection has a bounded outbound queue. If it fills (a slow or stuck peer), the
  connection is dropped and redialed with backoff, so no peer can stall the sender. Dropped
  messages are lost to that peer (no replay, per Non-goals); presence heals itself through the
  snapshot sent on reconnect.
- The mesh connection's message size limit must fit the largest event the app allows plus the
  envelope. Presence snapshots of large channels are split into chunks rather than raising the
  limit without bound.
- Liveness: WebSocket pings; a peer that misses them for a timeout (default ~10 s) is treated as
  down.
- **Mixed versions. Decided:** during a rolling upgrade, servers on different releases of this
  crate must keep talking. The handshake carries a protocol version; each release speaks its own
  version and the one before it (the two sides use the lower). Decoding ignores unknown fields,
  and a message type the receiver doesn't know is ignored and logged rather than closing the
  connection. CI runs the cluster tests with the previous release's server against the current
  one.

### Fan-out

An event from the HTTP API, a client whisper, or a presence frame is delivered to local subscribers
and sent once to every connected peer, which delivers it to its own subscribers (honoring the
`except` socket ID). Each server sends in the order it accepted messages, so per-server order holds.

Cache channels: a server only holds a channel while it has local subscribers, so a relayed event
for a cache channel with none is not kept (no cluster-wide cache store). Instead (our call), when
someone subscribes to a cache channel this server holds no event for, it asks connected peers
(same short timeout as API questions) for their last event and replays the answer, or sends
`pusher:cache_miss` if none has one. With no peers connected it answers at once without asking.
Each cached event carries the time the accepting server took it in; when answers differ, the newest
wins, and an event relayed while the question is open beats every answer (our call; the district's
servers keep NTP time, and a small skew only matters for events published within that skew).
Servers that do hold the channel update its cached event from both local and relayed events. A
cache channel's last event therefore survives as long as some server has a subscriber to it; when
the last subscriber anywhere leaves, it's gone, which can differ from one long-lived single server
that never restarted.

### Presence

A WebSocket connection stays on the server it first reached for its whole life; the load balancer
balances connections, not messages. A user is on several servers only when they hold several
connections (tabs, devices) that landed on different servers, or briefly while reconnecting.

Each server is authoritative for its own connections and already counts each user's connections
per channel (the forked server keeps `user → socket IDs` per presence channel). The mesh adds one
level above that: each server holds, per presence channel, the set of nodes each user is on.

- A server sends a "joined" delta when a user's first connection on that server joins the channel,
  and a "left" delta when the user's last connection on that server leaves it. Connections coming
  and going in between stay local.
- Peers store presence state per node ID, never per connection, so closing a duplicate connection
  doesn't touch it.
- `member_added` goes to local subscribers when a user first appears on any node in the cluster;
  `member_removed` only when no node has them. A user on several servers counts once.
- A snapshot from a peer replaces everything held for that node ID: users it adds produce
  `member_added` where they're new to the cluster, and users missing from it (they left while the
  link was down) are removed, with `member_removed` where no node has them any more.
- If two servers hold different user info for the same user, the view uses the info from the
  earliest join it knows of, as a single server keeps the first connection's info.
- A peer that crashes or drops: after a grace period (default ~10 s, to ride out brief blips), its
  members are removed from the view, emitting `member_removed` for users no longer present
  anywhere. When it comes back, its snapshot re-adds them. Worst case from crash to removal is the
  liveness timeout plus the grace period (~20 s with the defaults).
- A peer that shuts down cleanly sends **Bye** (see Shutdown); its members are removed after a
  short reconnect grace instead (**decided:** default ~5 s), long enough for its clients to
  reconnect to a survivor so that users who come straight back never see `member_removed`.
- `subscription_succeeded` uses the cluster-wide view this server already holds; no round trip.

### Shutdown

A clean stop (a rolling restart) runs in this order:

1. Start answering 503 on `/ready` and stop accepting new client connections.
2. Send **Bye** to every peer, so they switch from the crash grace to the shorter reconnect grace.
3. Tell clients to reconnect and close them. The forked server closes clients today with a bare
   WebSocket close and no Pusher code; our call is to send `pusher:error` with a 4200-range code
   ("reconnect immediately") first, so pusher-js clients reconnect at once through the load
   balancer rather than after a backoff.
4. Send the resulting "left" deltas, flush the peer queues (bounded by the existing close
   timeout), and close the peer connections.

### Load balancing

Because connections stay put, a restarted server comes back empty and its clients remain spread
over the survivors until they next reconnect. Document `balance leastconn` (HAProxy) or the
equivalent so new connections go to the emptiest server, plus timeouts long enough for WebSockets
(`timeout tunnel`), with the health check pointed at `/ready`. No sticky sessions or cookies are
needed.

### HTTP API

Presence membership is already replicated (above), so `channels/{c}/users` and presence
`user_count` answer from the local view with no round trip.

Everything else that depends on other servers' connections (`connections`, `channels`,
`channels/{c}` subscription counts and occupancy) asks every connected peer for its local facts,
in parallel, with a short timeout (default ~1 s), and merges: subscription and connection counts
add up, a channel is occupied if any server says so, and a cache channel's last event is the newest
held. A peer that doesn't answer in time is left out, so during a failure the answer may undercount
rather than fail (our call, in line with "a slow peer never stalls the healthy ones").

`POST /events` and `POST /batch_events` can ask for channel info in the same request (`info`). The
event is delivered and sent to peers first; only then is the info gathered, with the same timeout
and merge rules. Publishing itself never waits on a peer.

`terminate_connections` acts locally and is sent to every peer.

An app's `max_connections` stays a per-server limit (our call): the cluster admits up to N times the
setting. The README says so; a cluster-wide limit would need a round trip on every connect.

### Observability

`--debug` logs peer connects, disconnects, rejected handshakes (with the reason: bad proof, no
shared `APP_KEY`, app ID mismatch, protocol version), dropped queues, and listed addresses that
answer with changing node IDs. `/up` keeps its current meaning (this server is up); mesh status
(connected peers, last error) is exposed somewhere operators can see it: a log line at minimum, a
status route if cheap.

**Readiness. Decided:** a new `/ready` route, beside `/up` and under the same path prefix, answers
503 until the server's first round of peer dials has finished (each dial succeeded, failed, or
timed out) or ~2 s have passed since start, whichever comes first, and 200 after that. A server that
has just started otherwise accepts clients before it has its peers' presence snapshots, so the
first `subscription_succeeded` messages could leave out remote members. The load balancer's health
check uses `/ready`; `/up` keeps meaning "this process is up". `/ready` also answers 503 once a clean
shutdown begins, so the load balancer stops sending new connections. With scaling off, `/ready`
answers 200 as soon as the server listens.

### Code origin

Start from the framework's `crates/reverb` at the 0.7.0 tag (keeping its tests), and build the
mesh fresh on top of it from this design. Keep the forked server's structure close to upstream's so
future upstream Reverb fixes can be carried over.

### Testing

- Unit tests for config parsing, handshake (including key fingerprint negotiation across a
  rotation in both directions), envelope encoding, presence merging (deltas, snapshot replacement,
  per-node counting), and gather merging.
- Integration tests that start three servers in one process on ephemeral ports with the server
  list pointing at all three, and check: fan-out, presence across servers (one user on two servers
  counts once and leaves only when gone from both), a killed server's members leaving, a cleanly
  stopped server's reconnecting users not flickering, API answers for the cluster (including
  `events` with `info`), a stuck peer not slowing the others, a peer with the wrong secret or
  different app IDs being refused, a server that isn't in the others' lists being accepted, and
  `/ready` answering 503 before the first dials finish and during shutdown, 200 in between.
- The framework's existing Reverb tests keep passing with scaling off.
- A load check of one forked server (connections near the open-file limit, slow clients, TLS) to
  back the production assumption in Constraints.
- Manual local test: three `reverb:start` processes on 8080/8081/8082 behind a local HAProxy with
  `leastconn`, including a rolling restart.

## Left to the builder

- Exact timeouts, queue sizes, chunk size, and re-resolve interval (defaults above are suggestions).
- Internal route name, envelope field names, fingerprint length, and module layout.
- Whether mesh status gets its own route.
- Crate name if `reverb-mesh` is taken.
