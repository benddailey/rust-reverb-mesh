# reverb-mesh

The [Laravel for Rust](https://crates.io/crates/laravel-rust) Reverb server, forked, that scales across several
servers **peer to peer**: no Redis, no broker. List the servers in one environment variable, share the app's
`APP_KEY`, and put a load balancer in front. Any server can die or restart and the rest keep serving.

- An event published to any server reaches subscribers on every server.
- The HTTP API answers for the whole cluster (channel occupancy, subscription and user counts, presence members,
  connection counts, terminating a user's connections).
- Presence counts a user once across servers, and a crashed server's members leave the presence lists.
- Rolling restarts and upgrades are meant to cause no outage: the automated cluster tests exercise a clean stop, but
  the manual procedure behind a real load balancer has not been run (see
  [docs/local-cluster.md](docs/local-cluster.md)).

Built on `laravel-rust` 0.7. This crate's version tracks the framework's minor version: `reverb-mesh` 0.7.x works
with `laravel-rust` 0.7.x. The framework is pre-1.0, so each new framework minor (0.8, 0.9, ...) gets a matching
`reverb-mesh` minor; patch releases (0.7.1, 0.7.2) carry this crate's own fixes.

## Adopting it

```toml
laravel-rust = { version = "0.7", features = ["reverb", ...] }
reverb-mesh = "0.7"
```

```rust
Application::configure()
    .with_reverb(|reverb, _| { reverb.middleware(...); })   // unchanged, still honored
    .with_commands(|commands, _| reverb_mesh::register(commands))
```

`reverb_mesh::register` adds a `reverb:start` that replaces the framework's. It keeps the framework command's flags
(`--host`, `--port`, `--path`, `--debug`) and all the `REVERB_*` configuration. With `REVERB_SCALING` unset or empty
it behaves like the framework's single server. [`examples/app.rs`](examples/app.rs) is a complete app.

## Configuration

### `REVERB_SCALING`

A comma-separated list of the servers, each `host` or `host:port`, where host is an IP address or a DNS name. A
missing port means `REVERB_SERVER_PORT`. The list may include the server itself; it finds itself and stops
dialing. It lists the servers themselves, never the load balancer.

```text
REVERB_SCALING=10.0.0.10,10.0.0.11,10.0.0.12
REVERB_SCALING=10.0.0.111:8080,10.0.0.111:8081,10.0.0.111:8082   # several on one machine
REVERB_SCALING=reverb.internal                                   # a name that resolves to several addresses
REVERB_SCALING=[fd00::1]:8081,fd00::2                            # IPv6
```

Every address a name resolves to is a candidate peer. Names are re-resolved every 30 seconds, so containers,
Kubernetes headless services and replaced VMs join without editing the variable. An address that leaves DNS is not
dialed again, but an open link to it stays until it drops. A server accepts any peer that passes the handshake,
listed or not, so adding a server only needs the list on the new server; the others need no edit or restart.

Peers connect over WebSocket to an internal route (`/_mesh`) on each server's normal Reverb listener, under its
path prefix. The ports in the list are the Reverb ports, TLS reuses `REVERB_SERVER_TLS_*`, and no second port is
needed.

### `APP_KEY`

Scaling needs `APP_KEY`, the same on every server; the command refuses to start without it. Peers prove they hold
it in a challenge-response handshake, with keys derived from it. `APP_KEY` itself never goes on the wire, and
`REVERB_APP_KEY` is not used because browsers see it. The handshake keeps out hosts that don't belong (another
app's cluster, a staging box with the wrong list). It also checks that both sides serve the same Reverb app IDs.

**Rotating `APP_KEY`:** move the old value to `APP_PREVIOUS_KEYS` (comma-separated) as you roll out the new key.
Each side tells the other which keys it holds, by fingerprint, and they use the first they share, so a rotation
rolled out server by server keeps the mesh whole in both directions. If two servers share no key, the link is
refused and logged as "no shared APP_KEY".

## Load balancer

Connections stay on the server they first reach, and the balancer balances connections, not messages. Use:

- **Least connections** (`balance leastconn` in HAProxy), so new connections go to the emptiest server. A
  restarted server comes back empty and its clients stay spread over the others until they reconnect.
- **A tunnel timeout long enough for WebSockets** (`timeout tunnel 1h` in HAProxy).
- **A health check on `/ready`** (`option httpchk GET /ready` and `http-check expect status 200`).
- **No sticky sessions or cookies.** Any server serves any client.
- **Block `{prefix}/_mesh` at the balancer** (`/_mesh`, or `/reverb/_mesh` under a path prefix). Only peers dial
  it, directly; the handshake keeps everyone else out, but clients have no reason to reach it
  (`http-request deny if { path_end /_mesh }` in HAProxy).

[`docs/haproxy.cfg`](docs/haproxy.cfg) is a working example. The routes are under `REVERB_SERVER_PATH` if you set
one (`/reverb/ready`).

### `/up` and `/ready`

- `/up` means "this process is up" (`{"health":"OK"}`).
- `/ready` answers `200` with `{"ready":true,"peers":N}` when the server can take clients, `503` with
  `{"ready":false,"peers":N}` otherwise. `peers` is the number of peers currently linked. With scaling on, it is
  503 until the first round of peer dials has finished (each dial succeeded, failed or timed out) or 2 seconds have
  passed since start, so the balancer holds clients back until the server's first links are up (their presence
  snapshots follow moments later); and 503 again once a clean shutdown begins, so the balancer stops sending new
  connections. `/ready` only advises the balancer: the server doesn't refuse clients while it starts. With scaling
  off it is 200 as soon as the server listens.
- Like `/up`, `/ready` sits behind the app's `with_reverb` middleware. Middleware that rejects the balancer's
  health check (an IP allowlist, authentication) takes every server out of the pool.

### Stopping a server

A clean stop (Ctrl+C or SIGTERM, as in a rolling restart) first tells the peers it is going, so they keep its
presence members for a short 5 second reconnect grace instead of the 10 second crash grace; answers 503 on `/ready`
and stops accepting clients; sends each client `pusher:error` 4200 ("Server is restarting; reconnect"),
so pusher-js reconnects at once through the balancer; flushes what is queued for peers; and closes. Users who
reconnect elsewhere within the grace never produce a `member_removed`.

## What to know

- **Connection limits are per server.** An app's `max_connections` (`REVERB_APP_MAX_CONNECTIONS`) is enforced by
  each server on its own, so the cluster admits up to N times the setting.
- **Cache channels.** A server only holds a channel while it has local subscribers. When someone subscribes to a
  cache channel on a server that holds no event for it, the server asks its peers (within 1 second) and replays
  the newest last event, or sends `pusher:cache_miss`. So a cache channel's last event lives as long as some
  server has a subscriber to it; when the last subscriber anywhere leaves, it is gone. That can differ from a
  single long-lived server that never restarted. Events carry the time the accepting server took them in, so
  keep clocks on NTP; skew only matters for events published within that skew.
- **Ordering is per server.** Each server delivers in the order it accepted messages. Messages that entered
  through different servers may interleave differently on different servers. There is no global order.
- **No replay.** A server that was disconnected when an event was sent does not get it later, and neither do
  offline clients. Presence heals itself: a snapshot is exchanged whenever a link (re)connects.
- **Presence** counts a user once across servers. `member_added` goes out when a user first appears anywhere in
  the cluster and `member_removed` when no server has them. When a server crashes, its members are removed after
  the liveness timeout (10 s) plus the crash grace (10 s), so about 20 seconds at worst.
- **API answers during a failure.** Counts that need other servers' connections ask every linked peer in
  parallel with a 1 second timeout. A peer that doesn't answer is left out, so during a failure a count can
  undercount instead of failing. Publishing itself never waits on a peer; each peer link has a bounded queue, and a
  peer that falls behind has its link dropped and redialed.
- **Mixed versions.** 0.7.0 is the first release, so there is nothing to mix with yet. From then on, the policy
  is that during a rolling upgrade, servers on a release and the one before it keep talking: the handshake picks the
  highest protocol version both speak, unknown messages are ignored and logged, and an unknown kind of question is
  answered empty. This is not yet tested across releases.

## Trust model

The internal network is trusted. Peer messages are not individually authenticated or encrypted. If
`REVERB_SERVER_TLS_*` is set, links use `wss://`, but peers are dialed by IP address and **peer certificates are
not verified**. The handshake exists to keep out servers that don't belong, not to stop someone who can
read or inject traffic on your network. Run the mesh on a network you trust, and don't expose peer ports to
untrusted hosts beyond what the Reverb port already is.

## Watching it

With scaling on, `reverb:start` prints mesh activity even without `--debug` (`--debug` adds each connection,
subscription and message):

| Line | Meaning |
|---|---|
| ``Peer `<node>` linked at `<address>` (protocol v<n>).`` | A link is up, speaking protocol version `<n>`. |
| ``Peer `<node>` lost: <reason>.`` | A link dropped. |
| ``Peer handshake with `<address>` refused: <reason>.`` | Warning. Bad proof, no shared `APP_KEY`, app ID mismatch or protocol version. |
| ``Peer `<node>` fell behind and its queue filled; closing the link.`` | Warning. The peer was too slow; the link is redialed. |
| ``Ignored <what> from peer `<node>`.`` | Warning. A message type or app ID this server doesn't know. |
| ``Peer `<entry>` could not be resolved: <reason>.`` | Warning. A listed name didn't resolve. |
| `<address> answered as node <b>, but node <a> answered there and is still up; is a load balancer listed in REVERB_SCALING?` | Warning. Two live nodes answer behind one listed address. A server restarted at the same address does not trigger it. |

`/ready` shows the number of linked peers.

## Trying it locally

[`docs/local-cluster.md`](docs/local-cluster.md) and `scripts/local-cluster.sh` run three servers on one machine
(optionally behind HAProxy), with a rolling restart to try. [`docs/load-check.md`](docs/load-check.md) records a
load check of one server with 10,000 and 20,000 connections, including TLS.

## License

MIT, see [LICENSE.md](LICENSE.md). The server code is forked from the Laravel for Rust framework's Reverb
server, which is MIT-licensed (Copyright (c) Laravel Holdings Inc.); its notice is kept in
[LICENSE-UPSTREAM.md](LICENSE-UPSTREAM.md).
