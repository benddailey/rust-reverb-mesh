# Local cluster

Three `reverb:start` processes on one machine, linked into one cluster, optionally behind HAProxy.

## Start it

```text
scripts/local-cluster.sh            # debug build; PROFILE=release for an optimized one
```

The script builds `examples/app`, then starts three servers on `127.0.0.1:8080`, `8081` and `8082`, each with

```text
REVERB_SCALING=127.0.0.1:8080,127.0.0.1:8081,127.0.0.1:8082
APP_KEY=base64:...  REVERB_APP_ID=local  REVERB_APP_KEY=local-key  REVERB_APP_SECRET=local-secret
```

(override any of them by exporting them first). If `haproxy` is on `PATH` it also starts HAProxy on port 8000
with [`haproxy.cfg`](haproxy.cfg); otherwise it prints how to reach the three servers directly. `BASE_PORT=18080`
moves the three servers to other ports (and skips HAProxy, whose config names 8080-8082). Ctrl+C or SIGTERM stops
everything, cleanly (each server drains first). The script prints the servers' process IDs.

Server output is prefixed with the port. With scaling on, the servers log their mesh activity without `--debug`,
for example:

```text
[8080] Reverb running at `ws://127.0.0.1:8080`. Press Ctrl+C to stop. Scaling with REVERB_SCALING as node `232a...`.
[8080] Peer `59ef...` linked at `127.0.0.1:37662` (protocol v1).
```

## Check it by hand

1. Each server is ready and sees its two peers:

   ```text
   $ curl -s localhost:8080/ready
   {"ready":true,"peers":2}
   ```

2. Subscribe on one server and publish on another (standard library Python 3 only; they read
   `REVERB_APP_KEY`, `REVERB_APP_ID` and `REVERB_APP_SECRET` from the environment, defaulting to the script's):

   ```text
   scripts/subscribe.py 127.0.0.1:8081 demo 30 &
   scripts/publish.py http://127.0.0.1:8080 demo hello '{"from":"8080"}'
   ```

   The subscriber prints `{"event":"hello","data":"{\"from\":\"8080\"}","channel":"demo"}`.

3. With HAProxy, point your app or pusher-js at port 8000 instead (`ws://127.0.0.1:8000/app/local-key`);
   HAProxy's stats and the three servers' logs show connections spread by `leastconn`.

## Rolling restart

With the cluster running and some clients connected through HAProxy (several tabs of your app, or several
`scripts/subscribe.py` processes against port 8000, ideally a presence channel):

1. Stop the server on 8081 the way an operator would, with Ctrl+C. Under the script that means
   `kill -INT <pid of the 8081 server>` (the script printed the IDs); with servers started by hand, Ctrl+C in
   that terminal. The server answers 503 on `/ready` so HAProxy stops sending it clients, tells its clients
   `pusher:error` 4200 ("Server is restarting; reconnect"), tells its peers it is going (Bye), and exits.
2. Watch the clients reconnect at once, through HAProxy, to 8080 and 8082, and presence stay steady: a user who
   comes straight back (within the 5 s reconnect grace) never produces `member_removed`.
3. Start 8081 again with the same command line the script uses. It logs the peers linking, `/ready` answers
   503 until its first dials finish (or 2 s), then 200, and HAProxy's check (`option httpchk GET /ready`,
   `fall 2 rise 2`, every second) puts it back. It comes back empty; `leastconn` sends it the next new
   connections.
4. Repeat for 8080 and 8082 in turn.

## What was run here (2026-12-29)

Run on the load-check machine (see [load-check.md](load-check.md)) from a debug build.

**Run:** `BASE_PORT=18080 scripts/local-cluster.sh` (ports 8080-8082 and 8000 were taken by another project's
cluster on this machine, which was left alone).

**Observed:**

- All three servers started and logged six `Peer ... linked` lines (each pair, both directions seen once per
  side), `/ready` answered `200 {"ready":true,"peers":2}` on each.
- `scripts/subscribe.py 127.0.0.1:18081 demo` subscribed (`subscription_succeeded`), and
  `scripts/publish.py http://127.0.0.1:18080 demo hello '{"from":"18080"}'` (signed, answered `200 {}`) was
  delivered to it: `{"event":"hello","data":"{\"from\":\"18080\"}","channel":"demo"}`. An event published on one
  server reached a subscriber on another.
- A server stop: with a subscriber connected to the server on 18081, `kill -INT` of that server. The subscriber
  received `{"event":"pusher:error","data":"{\"code\":4200,\"message\":\"Server is restarting; reconnect\"}"}`;
  the other two logged `Peer ... lost: closed by peer.` and `/ready` on them showed `"peers":1`.
  Starting the 18081 server again (new node ID) linked it to both (`"peers":2`, `/ready` 200).
- `haproxy -c -f docs/haproxy.cfg` reported the configuration valid (an HAProxy binary exists in `/usr/sbin` here,
  though not on `PATH`).
- Every process started was stopped afterwards; none was left running.

**Not run here:** the HAProxy leg (clients through port 8000, `leastconn` spreading, `/ready` health checks
taking a server out and back in) and the manual rolling restart behind HAProxy (clients moving between servers,
presence staying steady through a stop and start). Clients, presence across a restart and the HAProxy health
check are covered by the crate's automated cluster tests, but the full manual procedure above has not been
exercised end to end.
