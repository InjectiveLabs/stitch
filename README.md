# stitch

> A height-aware multi-protocol gateway for Cosmos and Injective node fleets.

stitch sits in front of any number of upstream nodes — full archives, bounded
shards, pruned tips — and routes every request to the right one based on
height, hash, or method semantics. Backends fail without taking client
requests with them. Subscriptions resume across upstream restarts with
cursor-deduped continuity. Opt in to multicast and clients on the same
filter share one upstream connection.

Open-source, MIT-licensed, written in Go.

```
                  ┌──────────────────┐
        client ──►│                  │──► full archive  (genesis..head)
        client ──►│                  │──► shard         (1..50M)
        client ──►│      stitch      │──► shard         (50M..head)
        client ──►│   (one process)  │──► pruned tip    (last 10k)
        stream ──►│                  │──► dr-archive    (cold standby)
        stream ──►│                  │──► ...
                  └──────────────────┘
                       ▲
                       │
                  admin API · Prometheus · structured logs
```

## Table of contents

- [Why stitch](#why-stitch)
- [Features](#features)
- [Quick start](#quick-start)
- [Installation](#installation)
- [Configuration](#configuration)
- [Concepts](#concepts)
- [Operations](#operations)
- [Performance](#performance)
- [Comparison to subnode and gateway](#comparison-to-subnode-and-gateway)
- [Examples](#examples)
- [Development](#development)
- [License](#license)

## Why stitch

Cosmos archive nodes get unwieldy fast — major chains add several TB per year,
and historical data is read-heavy but write-cold. Operators end up running:

- a small fleet of bounded "shards" each holding a slice of history
- a hot-tier pruned node for cheap latest-block reads
- a full archive as fallback for the long tail
- maybe a DR pair in another region

Doing this with a plain reverse proxy or round-robin LB doesn't work — you
need height-aware routing so a `block(height=12345)` request finds a shard
that actually has block 12345. You also want failover, circuit breaking,
subscription resume, hash-keyed memoization, and broadcast fan-out for tx
submission. **stitch is what you build instead of all of that.**

The two existing projects in this space — `decentrio/gateway` and
`notional-labs/subnode` — each pick one or two of those concerns. stitch is
built from the ground up to do all of them at once, with a clean abstraction
where each piece is independently testable and replaceable.

## Features

- **8 protocol listeners**, all in one process:
  - CometBFT RPC (URI + JSON-RPC over HTTP)
  - Cosmos gRPC (transparent proxy + gRPC-Web)
  - Cosmos REST / gRPC-Gateway
  - EVM JSON-RPC HTTP (8 namespaces, 92 methods)
  - EVM JSON-RPC WebSocket
  - Injective ChainStream gRPC v1beta1 + v2
  - `/injstream-ws` JSON-RPC bridge
  - admin (`/healthz`, `/readyz`, `/metrics`, `/admin/*`)
- **Height-aware routing** with overlapping-range coverage shapes (archive,
  bounded, open, pruned). Stitch prefers pruned nodes over open nodes
  and balances reads across eligible peers of equal weight. Cosmos gRPC
  understands both `x-cosmos-block-height` metadata and supported request-body
  height fields.
- **Failover** — circuit breakers per `(backend, protocol)`; transport,
  5xx, dial-error retries; non-idempotent broadcasts skip retry by design.
- **Subscription resume** — kill the upstream mid-stream and the client's
  WS or gRPC subscription survives. Cursor-deduped, monotonic delivery.
  Works for `eth_subscribe newHeads` + `logs`, `injective.stream.v*.Stream`,
  and `/injstream-ws`.
- **Multicast** — N clients with the same canonical filter share one
  upstream connection. Opt-in via `policies.subscriptions.multicast`.
- **Hash → height memo** — `block_by_hash`, `eth_getBlockByHash`,
  `eth_getTransactionByHash`, etc. go from O(N backends) to O(1) lookups.
- **Broadcast fan-out** — tx submission is sent to all healthy backends
  in parallel; first ack wins. No silent drops on partitioned backends.
- **Hedging** — slow primary triggers a parallel attempt on the second
  candidate; whoever responds first wins.
- **Response cache** — finalized historical reads (height ≤ head − confirmation_depth)
  cache for the configured TTL. Idempotent hash-keyed reads cache forever.
- **Hot reload** — `SIGHUP` or `POST /admin/reload` re-reads the config
  and atomically swaps the backend registry.
- **Drain control** — `POST /admin/backends/<name>/drain` removes a
  backend from rotation without dropping in-flight work.
- **Observability** — Prometheus metrics for every dimension,
  structured slog with UUIDv7 request IDs, `${VAR}` env expansion in
  config files.
- **Open source** — MIT, no auth tiers, no quotas, no API keys. If you
  need rate limits or auth, front stitch with your own proxy.

## Quick start

```bash
git clone https://github.com/InjectiveLabs/stitch
cd stitch
make build

# Generate a starter config
./build/stitch init -o config.yaml

# Edit config.yaml to point at your upstreams, then run
./build/stitch start --config config.yaml
```

In another terminal:

```bash
curl -s http://127.0.0.1:9091/healthz
curl -s http://127.0.0.1:9091/admin/backends | jq
curl -s http://127.0.0.1:9091/metrics | grep stitch_
```

## Installation

### From source

Requires Go 1.25+.

```bash
git clone https://github.com/InjectiveLabs/stitch
cd stitch
make build         # produces ./build/stitch
make install       # or: go install into $GOPATH/bin
```

### Docker

```bash
docker build -t stitch:latest .
docker run -d \
  --name stitch \
  -p 5001-5008:5001-5008 \
  -p 9091:9091 \
  -v $PWD/config.yaml:/etc/stitch/config.yaml \
  --env-file .env \
  stitch:latest start --config /etc/stitch/config.yaml
```

## Configuration

The config is YAML. All keys use `snake_case`. Unknown keys are rejected at
load time so typos surface immediately.

### Environment variable expansion

`${VAR_NAME}` and `$VAR_NAME` tokens in the YAML are replaced with the value
of process environment variables before parsing. Useful for secrets and
per-environment URLs:

```yaml
backends:
  - name: archive
    endpoints:
      rpc: ${ARCHIVE_RPC_URL}
```

See [`.env.example`](.env.example) for a full env file template.

### Listener block

Eight optional listeners. An empty `addr` disables the listener.

```yaml
listen:
  rpc:         { addr: "0.0.0.0:5001" }   # CometBFT URI + JSON-RPC
  grpc:        { addr: "0.0.0.0:5002" }   # Cosmos gRPC (+ gRPC-Web)
  api:         { addr: "0.0.0.0:5003" }   # Cosmos REST
  eth_rpc:     { addr: "0.0.0.0:5005" }   # EVM JSON-RPC HTTP
  eth_ws:      { addr: "0.0.0.0:5006" }   # EVM JSON-RPC WS
  chainstream: { addr: "0.0.0.0:5007" }   # injective.stream.v*
  inj_ws:      { addr: "0.0.0.0:5008" }   # /injstream-ws
  admin:       { addr: "127.0.0.1:9091" } # bind to loopback by default
```

### Backends

Each backend declares its **coverage** — what range of blocks it serves —
and a map of **endpoints** per protocol.

```yaml
backends:
  - name: archive
    coverage: { kind: archive }
    weight: 100
    tags: [archive, primary]
    endpoints:
      rpc:     http://node:26657
      grpc:    node:9900
      api:     http://node:1317
      eth_rpc: http://node:8545
      eth_ws:  ws://node:8546
```

The four **coverage** shapes:

| Kind       | Shape                                       | Example                         |
|------------|---------------------------------------------|---------------------------------|
| `archive`  | genesis..head                               | `{ kind: archive }`             |
| `bounded`  | closed interval `[lower, upper]`            | `{ kind: bounded, lower: 1, upper: 50000000 }` |
| `open`     | inclusive `[lower, head]`                   | `{ kind: open, lower: 50000001 }` |
| `pruned`   | sliding window of last `keep` blocks        | `{ kind: pruned, keep: 100000 }` |

Stitch checks protocol, coverage, health, lag, drain and circuit state before
ranking candidates. A range request must fit entirely within a backend's
coverage. Eligible `pruned` nodes precede `open` nodes. Coverage specificity,
lag and `weight` still rank different weights within a tier and determine
the positions of `bounded` and `archive` nodes.

Within each tier, consecutive equal-weight peers take turns. If a node
with a different weight ranks between them, they keep their ranked order.
For example, two healthy open nodes starting at blocks 100 and 300 share
first attempts equally from block 300 onward. Only the first can serve block
299. Each Stitch replica tracks turns per protocol and eligible peer set,
with separate turns for fallback choices. Retries, cache hits and long-lived
connections can change the traffic totals. Broadcasts still fan out.

### Policies

```yaml
policies:
  failover:
    max_attempts: 3                    # how many candidates to try
    per_attempt_timeout: 5s            # per-upstream deadline
  hedging:
    enabled: true                      # parallel attempt on slow primary
                                       # NOTE: hedging currently applies to the EVM
                                       # JSON-RPC (eth_rpc) listener only; the other
                                       # listeners (cmt_rpc included) never hedge.
    methods: [eth_call, eth_estimateGas]   # which methods qualify
                                       # NOTE: hedging is opt-in twice — a method
                                       # hedges only if the built-in manifest flags
                                       # it hedge-safe AND it passes this config.
                                       # An empty list allows every flagged method.
                                       # Non-EVM methods (e.g. abci_query) are inert
                                       # here until their listeners learn to hedge.
    hedge_after: 200ms                 # delay before the second request (default 200ms)
  circuit:
    error_threshold: 0.5               # 50% failure rate trips
    min_requests: 20                   # over a minimum window of 20 calls
    open_duration: 30s                 # before half-open canary
  cache:
    enabled: true
    confirmation_depth: 100            # head − N is the cacheable boundary
    ttl: 5m                            # response-cache entry lifetime (default 5m)
    hash_index_entries: 100000         # hash → height index capacity (default 100000)
    response_entries: 50000            # response-cache entry capacity (default 50000)
    l1_size_mb: 1024                   # retained response-body budget in MiB (default 1024)
  health:
    probe_interval: 5s                 # how often to probe each backend
    max_lag_blocks: 50                 # trip out backends lagging head by N
                                       # NOTE: stitch tracks head over eth_subscribe newHeads
                                       # where available; backends without an eth_ws endpoint
                                       # are sourced from a slower /status poll and will
                                       # appear ~probe_interval × block_rate blocks behind.
                                       # Set this comfortably above that gap, or omit it.
  subscriptions:
    multicast: true                    # opt-in: /injstream-ws clients with the same
                                       # canonical filter share 1 upstream (default false)
    slow_consumer: drop                # multicast fan-out policy when a client's send
                                       # buffer fills: drop | disconnect | backpressure
                                       # (backpressure stalls EVERY client subscribed to
                                       # that filter — the upstream conn is shared)
    send_buffer: 64                    # per-client fan-out buffer, events (≥ 1; default 64)
    replay_timeout: 30s                # max time to wait for a dialable upstream during
                                       # resume before dropping the subscriber/session
                                       # (omit → 30s; an explicit 0 = a single dial pass
                                       # per resume)
  dangerous_methods:
    allow:                             # opt-in for debug_*/personal_*/miner_*
      # - "*"                          # trusted local: expose every hidden EVM method
      - debug_traceCall
      - debug_traceTransaction
```

### Logging

```yaml
log:
  level: info     # debug | info | warn | error
  format: json    # json | text
```

## Concepts

### Coverage and routing

A request like `block?height=12345` hits stitch's CometBFT RPC listener.
The decoder extracts height = 12345. The selector iterates backends:

- `archive` — eligible (1 ≤ 12345 ≤ head), specificity score low
- `shard-1` (bounded 1..50M) — eligible, specificity score high
- `shard-2` (open 50M+) — not eligible (12345 < 50M)
- `hot-tip` (pruned 100k) — not eligible (12345 < head − 100k)

Selector ranks: shard-1 first (highest specificity), then archive. The
forwarder tries shard-1; on success, return. On 5xx or transport error,
tries archive; circuit-records the shard-1 failure. After enough failures
the shard-1 circuit opens and selector skips it entirely until cooldown.

#### Cosmos gRPC request heights

For Cosmos gRPC methods that carry a local chain height in their protobuf
request, stitch inspects the first request message before selecting a backend.
This makes a normal `grpcurl -d` call height-aware without a separate header:

```bash
grpcurl \
  -d '{"height":180102279}' \
  stitch.example.com:443 \
  cosmos.base.tendermint.v1beta1.Service.GetBlockByHeight
```

The embedded gRPC manifest covers `GetBlockByHeight`,
`GetValidatorSetByHeight`, `ABCIQuery`, staking `HistoricalInfo`, and
`GetBlockWithTxs`. It also covers the IBC fee queries whose `query_height`
field explicitly selects the local block height: `IncentivizedPackets`,
`IncentivizedPacket`, `IncentivizedPacketsForChannel`, and
`FeeEnabledChannels`.

A positive `x-cosmos-block-height` metadata value takes precedence over the
body for compatibility. When only the body supplies the height, stitch adds
the matching metadata on the upstream call so Cosmos BaseApp queries open the
same historical store version. Unknown methods remain transparent and route
as latest unless metadata is supplied; stitch deliberately does not guess from
unrelated fields such as proof heights or range-filter heights.

#### Cosmos gRPC circuit outcomes

The gRPC circuit is shared by methods on each backend. Successful calls count
as successes; `Unavailable`, `DeadlineExceeded`, and expired caller deadlines
count as failures. Other gRPC statuses, including `Internal` and `Unknown`,
release the admission without changing the failure window. These statuses can
represent application errors: a failed transaction trace must not make valid
balance queries unavailable. The original status is still returned to the caller.

Caller cancellation before its deadline is also neutral. A neutral result in
half-open state frees the probe slot so another call can test recovery. Debug
outcome logs include the request ID, backend, method, status, route class, and
height; request payloads and upstream error messages are omitted.

#### Cosmos LCD query circuit outcomes

LCD GET queries across all modules apply the gRPC policy to complete JSON
error responses up to 64 KiB. Stitch checks that the numeric gRPC code matches
the gateway's HTTP status and that the response includes an error message.
For example, an SDK query can report `Unknown` or `Internal` as HTTP 500,
and an unsupported method can report `Unimplemented` as HTTP 501. Stitch
returns these responses intact and releases the circuit admission.
Availability errors such as `Unavailable` (503) and `DeadlineExceeded`
(504) count against the backend and can trigger failover. Historical reads
still try an overlapping backend when the node reports a known missing state
version. Unrecognized 5xx responses and upstream transport failures count
against the circuit.

CometBFT and EVM HTTP endpoints can also return HTTP 500 for a JSON-RPC
parse error, invalid request, unknown method, or invalid parameters. Stitch
recognizes those codes in a complete JSON-RPC error and preserves the
response. EVM execution reverts (code 3) use the same handling. Hedged or
broadcast calls can still return a successful response from another backend.

ChainStream returns an upstream gRPC application status and its details to
the subscriber. Connection loss, upstream deadlines, and `Unavailable`
continue to trigger stream recovery.

### Subscription resume

Send `eth_subscribe` and `eth_unsubscribe` as individual WebSocket requests.
Stitch rejects any batch containing either method before forwarding any member,
including ordinary calls in a mixed batch. Valid requests receive a `-32000`
error with their original IDs in a batch response; notifications receive no
reply. Ordinary RPC batches remain supported.

When a client opens an `eth_subscribe newHeads`, stitch:

1. Mints a synthetic subscription ID and returns it to the client.
2. Opens an upstream subscription via the same protocol.
3. Forwards each notification with the synthetic ID rewritten in.
4. Tracks a per-client cursor (block number, log index, etc.).

If the upstream dies, stitch:

1. Detects the read error.
2. Re-dials the next eligible backend.
3. Re-issues the subscribe with the original filter.
4. Drops every event whose cursor ≤ last delivered (no duplicates).
5. Resumes forwarding to the client with the same synthetic ID.

The client sees a continuous stream — same ID, monotonic cursor, no gap.

### Multicast (`/injstream-ws`)

Opt-in via `policies.subscriptions.multicast: true` (default off — each
client gets its own upstream connection).

When 100 clients subscribe to the same filter, stitch canonicalizes the
filter (sorted keys, sorted string arrays), hashes it, and uses the hash
as a multicast key. The first client opens an upstream subscription; the
remaining 99 attach to the same upstream. One TCP connection, fan-out
to N clients. A slow client is handled per
`policies.subscriptions.slow_consumer` over its `send_buffer`-sized
queue, and on upstream death the shared subscription resumes within
`replay_timeout` with cursor dedup — no client sees a duplicate.

Subscribe acks are synthesized at attach time: the hub replies
`"success"` immediately and absorbs the upstream's own ack. A filter the
upstream later **rejects** therefore still acks "success" — the client
is then signaled by a WS close (1013, try again later) once the hub
tears the shared upstream down (a rejected filter is never replayed; it
would be rejected again forever). Operators: a "success" ack does not
prove upstream acceptance — watch
`stitch_subscription_dropped_notifications_total{reason="upstream_reject"}`.

In multicast mode `/injstream-ws` serves **only** `subscribe` /
`unsubscribe`; any other JSON-RPC frame is answered with a `-32601`
error instead of per-session passthrough, because there is no per-client
upstream to forward it to (a dedicated passthrough connection per client
would defeat the mode).

### Hash → height memo

`eth_getBlockByHash(0xabc)` doesn't tell stitch which backend has the
block. Without help, stitch would have to try multiple. Instead, stitch
maintains an LRU `hash → height` index, populated by:

- successful responses to height-keyed reads (`eth_getBlockByNumber`, etc.)
- successful responses to hash-keyed reads (`eth_getTransactionByHash`, etc.)

On a cache hit, the hash route becomes a height route — O(1) routing
decision against the right shard.

### Response cache

For finalized reads (height ≤ head − confirmation_depth), stitch caches
the entire response body keyed by `(protocol, method, height, params hash)`.
JSON-RPC IDs are excluded from the key, and a cache hit returns the caller's
ID without changing the result. Params are canonicalized so whitespace and
object-key order do not create duplicate entries; positional argument order
and numeric precision are preserved. Objects with repeated member names,
including case variants, retain their original bytes in the key because
upstream decoders can interpret those members differently. CometBFT URI
requests include their query parameters in a separate cache namespace.
Notifications bypass the response cache, and only successful JSON-RPC responses
are stored.

Equivalent calls serve from local memory without upstream traffic. Entries
live for `policies.cache.ttl` (default 5m). The response cache enforces both
`policies.cache.response_entries` and `policies.cache.l1_size_mb` on insertions
and replacements, evicting least recently used entries as needed. Responses
larger than half the byte budget are not admitted. `l1_size_mb` defaults to
1024 MiB; negative values and values that overflow the byte conversion are
rejected. The hash-to-height index has its own `policies.cache.hash_index_entries`
capacity.

The byte budget counts retained response bodies. Cache metadata, active
requests, response copies, and other Go heap allocations consume additional
memory; the budget is not a process or container memory limit.

The cache regression tests include concurrent replacements and repeated
128 KiB responses with changing IDs, checking hit rate and post-GC heap growth:

```sh
go test -mod=readonly -race -run 'ResponseCache|ResponseWithID|HashParams' ./internal/cache ./test/integration
go test -mod=readonly -run '^$' -bench '^BenchmarkResponseWithID$' -benchmem ./internal/cache
```

## Operations

### Admin API

The admin listener serves these endpoints (default `127.0.0.1:9091`):

| Method | Endpoint                                   | Effect                                |
|--------|--------------------------------------------|---------------------------------------|
| GET    | `/healthz`                                 | always 200 if listening               |
| GET    | `/readyz`                                  | 200 once cross-cutting init complete  |
| GET    | `/metrics`                                 | Prometheus exposition                 |
| GET    | `/admin/backends`                          | list all backends + health + circuit  |
| GET    | `/admin/backends/{name}`                   | per-backend detail                    |
| POST   | `/admin/backends/{name}/drain`             | remove from selector (in-flight ok)   |
| POST   | `/admin/backends/{name}/enable`            | undrain                               |
| GET    | `/admin/cache/stats`                       | hash-index + response-cache sizes     |
| POST   | `/admin/cache/purge`                       | drop hash-index + response caches     |
| POST   | `/admin/reload`                            | re-read config; same as SIGHUP        |

Example session:

```bash
# Drain a backend before maintenance
curl -X POST http://localhost:9091/admin/backends/archive-1/drain

# Maintenance happens; in-flight requests finish on archive-1, new
# ones route to other backends.

# Bring it back
curl -X POST http://localhost:9091/admin/backends/archive-1/enable
```

### Hot reload

Edit `config.yaml`, then either:

```bash
kill -HUP $(pgrep stitch)
# or
curl -X POST http://localhost:9091/admin/reload
```

The new backend list takes effect for the next request. In-flight requests
keep their captured snapshot. Drain state persists across reloads — operators
don't expect "drained" to silently flip back when the file changes.

Only `backends` and `log` apply live. Changes to any other section
(`listen`, `policies.*`) are ignored until restart, and the reload logs a
warning naming the ignored sections.

### Metrics

stitch exposes ~15 Prometheus metric families. Hot ones:

```
stitch_requests_total{protocol,method_class,backend,status}
stitch_request_duration_seconds{protocol,method_class,backend}
stitch_backend_health{backend,protocol}                    # 0|1
stitch_backend_lag_blocks{backend}
stitch_circuit_state{backend,protocol}                     # 0=closed,1=half,2=open
stitch_failover_attempts_total{from,to,reason}
stitch_cache_total{layer,result}                           # hashidx|response, hit|miss|evict|expired|purge
stitch_subscriptions_active{protocol,kind}
stitch_subscription_resumes_total{reason}
stitch_subscription_dropped_notifications_total{protocol,reason}  # unknown_sub|slow_consumer|upstream_reject
stitch_relay_truncated_total{backend,protocol}             # upstream died mid-body; client got a partial response
stitch_broadcast_fanout_total{result}                      # success|partial|total_failure|all_circuited
stitch_hedge_wins_total{method,winner_index}               # 0|1
```

### Logging

JSON or text via `log.format`. Every line carries `request_id` (UUIDv7 — sortable),
`protocol`, `method`, `backend` where relevant. Use `request_id` to correlate
client request → routing decision → upstream call → response.

## Performance

Measured on M-series Mac (`go test -bench=.`):

| Operation                              | Latency  | Design target           |
|----------------------------------------|---------:|-------------------------|
| Hash → height index hit                | 204 ns   | < 1 µs                  |
| Response cache hit                     | 356 ns   | P50 < 1 ms              |
| Cache key build                        | 71 ns    | —                       |
| Selector decision (32 backends)        | 780 ns   | —                       |
| Full forward end-to-end (mock)         | 45.8 µs  | P50 < 5 ms              |

A "full forward" measures stitch's added overhead in isolation:
selector → circuit → connection pool → HTTP RTT → header copy → body
relay. Against real upstreams, total latency is dominated by the upstream
node's response time; stitch's contribution stays in the tens of µs.

Validated under chaos:
- 5 mock backends with rolling kills every 50 ms (≥2 always alive)
- 500 concurrent client requests
- **100 % success rate**

## Comparison to subnode and gateway

|                                  | notional-labs/subnode | decentrio/gateway | **stitch** |
|----------------------------------|:-------------------:|:----------------:|:----------:|
| Height-aware routing             | ✓                   | ✓                | ✓          |
| Overlapping-range coverage       | partial             | partial          | first-class |
| Failover                         | ✗                   | ✗                | ✓          |
| Circuit breakers                 | ✗                   | ✗                | ✓          |
| Subscription resume              | ✗                   | ✗                | **✓**      |
| Multicast (1 upstream / N clients)| ✗                  | ✗                | ✓ (opt-in) |
| Broadcast fan-out                | ✗                   | ✗                | ✓          |
| Hedging                          | ✗                   | ✗                | ✓          |
| Hash → height memo               | ✗                   | ✗                | ✓          |
| Response cache                   | ✗                   | partial          | ✓          |
| Hot config reload                | ✗                   | ✗                | ✓          |
| Drain control                    | ✗                   | ✗                | ✓          |
| Prometheus metrics               | ✗                   | ✗                | ✓          |
| Structured logs                  | ✗                   | ✗                | ✓          |

## Examples

Ready-made configs in [`examples/`](examples/):

- [`local-dev.yaml`](examples/local-dev.yaml) — single localhost upstream, RPC + admin only
- [`injective-archive.yaml`](examples/injective-archive.yaml) — single archive, all listeners on
- [`sharded.yaml`](examples/sharded.yaml) — bounded shards + open + pruned + archive fallback
- [`multi-region.yaml`](examples/multi-region.yaml) — primary + DR with weighted preference

## Development

### Build & test

```bash
make build              # ./build/stitch
make test               # full suite (~25s)
make test-race          # full suite with -race (~40s)
make lint               # golangci-lint
```

### Layout

```
cmd/stitch                  entrypoint
internal/
├── cmd                     cobra subcommands (root/start/init/version/migrate)
├── config                  typed config + YAML loader + validator + atomic holder
├── log                     slog wrapper (forbidden in favor of fmt.Print* via golangci)
├── metrics                 Prometheus collectors
├── tracing                 no-op Span API (OTLP swap-in stays compatible)
├── runtime                 UUIDv7 request IDs
├── admin                   /healthz /readyz /metrics /admin/{backends,cache,reload}
├── server
│   ├── lifecycle           errgroup + signal handling for protocol listeners
│   ├── cmt_rpc             CometBFT RPC (URI + JSON-RPC over HTTP)
│   ├── cosmos_grpc         Cosmos gRPC transparent proxy + outcome recording
│   ├── cosmos_rest         Cosmos REST / gRPC-Gateway proxy
│   ├── eth_rpc             EVM JSON-RPC HTTP — 92 methods across 8 namespaces
│   ├── eth_ws              EVM JSON-RPC WS — subscription session + resume
│   ├── chainstream         injective.stream.v1beta1 + v2 with cursor-resume
│   └── inj_ws              /injstream-ws JSON-RPC bridge with resume
├── types                   Protocol, MethodClass, RouteKey
├── backend                 Backend, Coverage, Registry (drain-aware)
├── health                  Per-backend health snapshots + RPC/REST/gRPC probes
├── circuit                 Per-(backend,protocol) circuit breakers
├── pool                    HTTP transport pool + gRPC ClientConn pool with eviction
├── selector                Range-based candidate scoring (specificity + health + lag)
├── forwarder               HTTP forwarder with retry, broadcast fan-out, hedging
├── subscription            Session engine + protocol adapters + cursor resume + multicast hub
├── wsurl                   ws/wss endpoint URL normalization (shared by sessions, hub, prober)
└── cache                   Hash → height memo + response cache + key + policy

manifests                   per-protocol method manifests (ship embedded)
examples                    ready-made config files
test/integration            cross-package smoke + chaos + leak tests
```

### Contributing

1. `make test-race` must stay green.
2. Add a manifest entry when you add a method (CometBFT RPC, EVM JSON-RPC, or Cosmos gRPC). Tests cross-check the manifest against the [Injective query reference](https://github.com/InjectiveFoundation/injective-core).
3. New listeners follow the `Server` interface contract from `internal/server/lifecycle.go`: `Name()`, `Start(ctx)`, `Shutdown(ctx)`. Eager listener bind in `New()` for race-free `Addr()`.
4. Avoid `fmt.Print*` and the stdlib `log` package — `golangci-lint`'s `forbidigo` enforces this. Use `internal/log`.

## License

MIT.
