# Load check

`reverb:start` is described upstream as a server for local development. This crate assumes it holds up in
production, so `examples/load_check.rs` puts one forked server (scaling off) under load.

## What it does

- Runs the `app` example's `reverb:start` as a child process on an ephemeral port (with `--tls`, using the test
  certificate in `src/server/testdata`), so the server has its own memory and its own raised open-file limit.
  The check is a separate process from the server, not in the same one, because the public API cannot start a
  server inside another program.
- Raises its own open-file limit, then opens `--connections` WebSocket connections (default: the open-file limit
  minus 256) and spreads them over 10 channels (`load-0` to `load-9`, connection `i` on channel `i mod 10`).
- Makes 5% of the connections slow: they subscribe and then never read again.
- Publishes 1,000 events per second for 60 seconds through the signed HTTP API (four keep-alive HTTP
  connections, events round-robin over the 10 channels). Each event carries its publish time.
- Prints the delivered events per second, the p50 and p99 delivery latency for the connections that keep
  reading (publish call to the client receiving the frame, 100 microsecond buckets), and how many slow clients the
  server closed (checked at the end by draining each slow client: a close frame, end of stream or error means the
  server closed it).
- Pass condition, printed at the end: reading clients' p99 < 250 ms, no reading client closed, and at least one
  event delivered. The process exits non-zero otherwise.
- Optional knobs: `--payload-bytes N` pads each event's data by N bytes (default 0), `--slow-rcvbuf N` gives the
  slow clients a receive buffer of N bytes (`SO_RCVBUF`; default: the system's), and `--seconds` and `--rate`
  change the run. The runs below that don't name them use the defaults.

Because each event goes to every connection on its channel, `N` connections receive about `N / 10 * 1,000`
frames per second in total (about 950,000 per second at 10,000 connections). That is a heavy fan-out, on purpose.
The load generator runs on the same machine as the server, so its own CPU use counts against the result.

## Machine

| | |
|---|---|
| CPU | Intel(R) Xeon(R) Gold 6430, 16 logical CPUs |
| RAM | 16 GB (MemTotal 16,309,004 kB) |
| OS | Debian GNU/Linux 13 (trixie), kernel 6.12.121 |
| Open-file limit | 524,288 (soft and hard) |
| Build | `--release`, rustc 1.100.1 |

The default `--connections` here would be 524,032, far too many for one machine hosting both the server and its
clients, so every run below caps it with `--connections`.

## Commands

```text
cargo build --release --examples
cargo run --release --example load_check -- --connections 10000
cargo run --release --example load_check -- --connections 10000 --tls
cargo run --release --example load_check -- --connections 20000
cargo run --release --example load_check -- --connections 20000 --tls
```

## Results (2026-12-29)

| Run | Connected | Delivered per second | p50 | p99 | Slow clients closed | Reading clients closed | Server memory at end | Result |
|---|---|---|---|---|---|---|---|---|
| 10,000, plain | 10,000 | 949,955 | 11.1 ms | 25.7 ms | 0 of 500 | 0 of 9,500 | 138 MiB | PASS |
| 10,000, `--tls` | 10,000 | 950,030 | 11.8 ms | 26.9 ms | 0 of 500 | 0 of 9,500 | 217 MiB | PASS |
| 20,000, plain | 20,000 | 1,900,056 | 31.4 ms | 60.7 ms | 0 of 1,000 | 0 of 19,000 | 253 MiB | PASS |
| 20,000, `--tls` | 20,000 | 1,900,030 | 32.0 ms | 63.8 ms | 0 of 1,000 | 0 of 19,000 | 405 MiB | PASS |

Delivered per second is the average over the 60 seconds of publishing; per-5-second readings stayed within about
4% of it (the final 5-second window is shorter on events and reads about 7% lower).

## Slow clients that get closed

```text
cargo run --release --example load_check -- --connections 2000 --payload-bytes 2000 --slow-rcvbuf 4096
```

| Connected | Delivered per second | p50 | p99 | Slow clients closed | Reading clients closed | Server memory at end | Result |
|---|---|---|---|---|---|---|---|
| 2,000 | 190,012 | 1.4 ms | 3.5 ms | 100 of 100 | 0 of 1,900 | 53 MiB | PASS |

Each event carries 2,000 bytes of padding and the 100 slow clients have a 4 KiB receive buffer, so the server's
writes to them stall, their queues fill, and the server closes them, while the 1,900 readers' latency is
unaffected. (Plain, not TLS; the run uses fewer connections because the payload multiplies the bytes sent.)

## What the numbers do and do not show

- The pass condition held in every run. Reading clients were never closed, and p99 stayed an order of magnitude
  under the 250 ms limit.
- **In the four runs above the server closed none of the slow clients.** Over 60 seconds a slow client is sent
  about 6,000 small frames, which the kernel's socket buffers on both ends (loopback) absorb; the server's own
  queue for the connection never filled. Those runs show that slow clients do not hurt readers, not that the
  server closes a client that cannot keep up. The run below does.
- The server's close of a client that stops reading is also covered by a test:
  `a_connection_that_stops_reading_is_closed_by_the_server` in `src/server/tests.rs` (the stalled browser has a
  4 KiB receive buffer; more than `OUTBOX_CAPACITY` = 1,024 messages wait for it; the test asserts the close, and
  fails if the capacity is raised).
- It did not reach the open-file limit (it used 10,000 and 20,000 of 524,288), only the connection counts above.
- The number of ephemeral ports (about 28,000 on this machine, one per client connection to one address and
  port) caps a single-address run near 28,000 connections regardless of the file limit.
