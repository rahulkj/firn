# Configuration reference

Two binaries, every flag, the defaults that ship, and what they do. Values below were taken from the source at this commit — if a flag here disagrees with `-h` output, the source wins and the doc is a bug; file it.

## `firnd` — broker daemon

Defaults (in-memory except `./data`):

```sh
firnd \
  -http-addr :9460 \
  -grpc-addr :9461 \
  -data-dir ./data \
  -session-timeout 10s \
  -retention-interval 1m
  # plus optional: -segment-bytes, -block-seal-interval, -retention-ttl, -retention-max-bytes
```

| Flag | Default | Type | Effect |
|---|---|---|---|
| `-http-addr` | `:9460` | host:port | HTTP admin/health listener (`/healthz`, `/metrics`, admin API, `/ui/`). Auth enforced on the admin mux once any key exists. |
| `-grpc-addr` | `:9461` | host:port | gRPC listener: `FirnService` + (cluster) `ReplicaService`/`QuorumService`. This is the port clients dial. |
| `-data-dir` | `./data` | path or `""` | Partition logs + internal topics + `topics.json` + (cluster) quorum state. `""` selects in-memory `MemLog` — dev/tests only; **restart loses everything**, no durability. |
| `-retention-ttl` | `0` (disabled) | duration | Delete **whole segments** whose newest record is older than this. Active (newest) segment is never deleted. `0` disables. |
| `-retention-max-bytes` | `0` (disabled) | bytes | Max on-disk bytes per partition log; oldest whole segments deleted first. Active segment never deleted. |
| `-retention-interval` | `1m` | duration | How often the retention sweeper runs. Only active when TTL or max-bytes is set. |
| `-segment-bytes` | `0` (= broker default 64 MiB) | bytes | Max on-disk bytes per **segment** per partition log. Segments roll at the cap; smaller caps are what make whole-segment retention actually deletable. |
| `-block-seal-interval` | `0` | duration | Roll (seal) a partition's active segment once it has outlived this age, even with no size pressure (applied on the next append / replication tick). `0` = seal on size only. |
| `-session-timeout` | `10s` | duration | Consumer-group member liveness lease. Members that miss this window are evicted and re-balance. |
| `-node-id` | `""` | string | Cluster mode: this node's ID. Empty = single-node (no quorum, no replication). |
| `-peers` | `""` | `id=addr,...` | Cluster mode, **including self**: `n1=127.0.0.1:9538,n2=127.0.0.1:9540,n3=127.0.0.1:9542`. Must list every node; must include this node's `-node-id`. |
| `-lease-ttl` | `3s` | duration | Cluster mode: write-lease TTL per partition. Leases expire (crashed holder loses the slot); the quorum re-grants. |
| `-tls-cert` | `""` | PEM path | TLS certificate for **both** listeners. Empty (with `-tls-key`) = plaintext. Both must be set together. |
| `-tls-key` | `""` | PEM path | TLS private key for both listeners. Minimum version TLS 1.2; single cert for both, so give SANs covering both hostnames/IPs. |
| `-metrics-auth` | `true` | bool | Require a viewer key on `/metrics` (set false for Prometheus scrape without credentials; not recommended). |
| `-anon-rate` | `20` | int | Max anonymous operations per `-anon-window` per source IP (covers `/healthz` probes and all unauthenticated refusals). `0` = unlimited. |
| `-anon-window` | `1m` | duration | Window for `-anon-rate`. |
| `-rate` | `100` | float ops/s | Per-key token-bucket rate limit, enforced at the HTTP and gRPC interceptors. Applies once auth is enforced (any key exists); limits are per key, not per IP. |
| `-admin-ui` | `true` | bool | Serve the read-only admin UI at `/ui/`. Cheap; safe to leave on behind TLS+auth. |
| `-mesh-addr` | derived | host:port | Mesh (internal) gRPC listener address — defaults to `-grpc-addr` port+10 (crash if colliding). Serves `ReplicaService`/`QuorumService`/`FederationService` behind mesh mTLS. Never reachable from client ports. |
| `-mesh-ca-bundle` | `""` | PEM path | Pre-provisioned mesh cluster CA certificate PEM (paired with `-mesh-ca-key`). REQUIRED for non-dev, non-single-node clusters. |
| `-mesh-ca-key` | `""` | PEM path | Pre-provisioned mesh cluster CA private key PEM. |
| `-federation-interval` | `500ms` | duration | Passive federation pull cadence (ADR-010). Data only moves when a passive peer is registered; the loop otherwise no-ops. |
| `-federation-batch` | `1024` | int | Max frames per federation pull window. |
| `-federation-max-range` | `1048576` | bytes | Max bytes per federation pull window. |
| `-federation-self` | `""` | name | This cluster's identity as federation peers register it; sent as `requesting_peer` so the serving side can filter the echo out of frame windows (active-active). Required for active-active federation; empty disables the echo filter. |
| `-flush-window` | `2ms` | duration | Group commit (ADR-014) — **default ON**: batch partition-log appends into windows; produce acks only after the window's fsync. `0` = opt out to fsync-per-append. Example `2ms`. Trade: up to the window of **unacknowledged** produce data may be lost on hard crash (never acked). |
| `-max-batch-bytes` | `1048576` | bytes | Byte cap on a staged flush-window batch per partition; applies whenever `-flush-window > 0` (now the default; only ignored when `-flush-window=0`). |
| `-internal-flush-window` | `0` | duration | **Opt-in, never default.** Also apply the flush window to `__consumer_offsets` and `__queue_attempts`. On hard crash, up to the window of committed offsets may rewind (redelivered; at-least-once holds) and delivery-attempt counts may be lost (DLQ-after-3 may trigger late). `__audit`/`__api_keys`/`__federation*` are never windowed. Measured to be slower for sequential consumers (see `bench/baseline.md`); consider for pipelined ack-heavy traffic only. |
| `-internal-max-batch-bytes` | `1048576` | bytes | Byte cap on staged internal-log windows; only used with `-internal-flush-window > 0`. |
| `-audit-max-bytes` | `67108864` | bytes | Max on-disk bytes for the `__audit` topic (per process). Past budget: audit writes fail closed with HTTP 503 / gRPC Unavailable (reads unaffected). 0 = unlimited. |
| `-dir-mode-check` | `true` | bool | Refuse to start if any file under `-data-dir` is not 0600 / dirs not 0700. Set false for exotic filesystems (loud startup warning). |
| `-encryption-key-file` | `""` | path | Opt-in encryption at rest (ADR-021). Path to a file containing a 32-byte AES-256 key (64 hex chars recommended, or 32 raw bytes). Encrypts partition + internal log segment frames (AES-256-GCM per frame, random nonce; auth-fail closed). Plaintext mode is byte-identical to default. Existing plaintext logs cannot be opened with a key (and encrypted logs cannot be opened without the correct key). Key loss = data loss. |

Federation is a **preview** (ADR-010): one-way `passive` mode replicates byte-identical blocks from a source cluster to a sink; the sink stays read-fenced until cutover. Peers authenticate with **federation-scoped keys** over mTLS; both clusters must share a mesh CA (or the sink can pin the peer's CA with a peer-specific `ca_crt_pem`). Internal topics `__federation_peers`/`__federation_cursors` are cluster-local. `__queue_attempts` is mirrored byte-identically when a queue is in scope. See `docs/plans/004-federation.md`; active-active (full) mode lands in slice 4.

Startup sequence (single node): open registry → open every partition log + internal topics (`__consumer_offsets`, `__queue_attempts`, `__audit`, `__api_keys`) → fold committed offsets → serve. Crash recovery order per log: scan segments, CRC-validate frames, truncate any torn tail (`internal/log/filelog.go`), then mark blocks sealed. Cluster adds: start Raft node → wait to observe a leader (or elect itself) → replay `topics.json` state via apply hook → replication agent starts pushing/pulling blocks + granting leases.

Cluster rules: membership is **fixed at startup** (no join/leave); topics created in cluster mode go through the quorum leader and return HTTP `202 propagating`; produce/fetch are routed by the client from `GetMetadata`.

Cluster rules for internal topics: each internal topic (`__consumer_offsets`, `__queue_attempts`, `__audit`, `__api_keys`) has exactly one **write lease** at a time — the same lease table that fences user-topic appends. Only the lease holder may write; every other node fails closed (HTTP 503 / gRPC `FailedPrecondition` on its write paths). Reads are served on every node. In single-node mode all writes are allowed. There is no `-internal-lease-ttl` knob — the fencing rides `-lease-ttl`.

### Startup modes: fail-closed, bootstrap, and enforced (security model)

The broker is **fail-closed by default**. Three modes exist:

1. **Enforced** (default once keys exist): every request except `/healthz` requires `Authorization: Bearer <key>` with a valid role.
2. **Bootstrap** (zero keys, no escape flag): everything except `/healthz` returns `401`; the broker printed a one-time `BOOTSTRAP TOKEN` to stderr on first start. `POST /apikeys` with that bearer mints exactly one **admin** key; the token is then void; enforced mode is active from the next request. Restart with existing keys enforces immediately — no token is reprinted.
3. **Open** (`-dev` or `-allow-open-bootstrap`): no keys required anywhere, including `/metrics` and produce/fetch. Loud warning on startup. Development only.

In bootstrap mode gRPC returns `Unauthenticated` for every call; minting happens over HTTP. Client authenticated with the minted admin key may then use all endpoints and future restarts enforce with zero operator action.

## `firn-cli` — operational CLI

Defaults `localhost:9461` / `localhost:9460`, overridable per flag or env.

| Flag | Env var | Default | Effect |
|---|---|---|---|
| `-addr` | `FIRN_ADDR` | `localhost:9461` | Seed gRPC address. In cluster mode the CLI still asks this seed for metadata first, then routes to the lease holder for the partition (2s metadata cache, refresh-on-retry). |
| `-http-addr` | `FIRN_HTTP_ADDR` | `localhost:9460` | Seed HTTP admin address for topic creation, API keys, groups. |
| `-peers` | `FIRN_PEERS` | `""` | Cluster mode: comma-separated node gRPC addresses (`host:port,host:port,…`). CLI picks seeds round-robin when metadata is unavailable. |
| `-http-peers` | `FIRN_HTTP_PEERS` | derived | Cluster mode: comma-separated HTTP admin addresses. Defaults to `-peers` with each port decremented by 1. |
| `-json` | — | `false` | Machine-readable output for list/produce/groups/dlq/apikeys commands. |
| `-api-key` | `FIRN_API_KEY` | `""` | Bearer key. Required whenever the broker enforces auth. |
| `-ca-cert` | `FIRN_CA_CERT` | `""` | PEM CA bundle. When set: gRPC dials with TLS (CA pool) and the HTTP admin client switches to HTTPS. Self-signed server certs are fine if the SAN covers dial host/IP. |

Command surface (see `firn-cli -h`):

```
create-topic --name N [--partitions 2] [--mode stream|queue]
create-queue --name N [--partitions 2]
list
produce --topic T --key K --value V [--offset-debug]
fetch --topic T --partition P [--offset N] [--max N]
groups
dlq list --queue Q | dlq redrive --queue Q
create-apikey --name N [--role viewer|operator|admin]
revoke-apikey --name N
list-apikeys
```

`dlq redrive` works entirely over the gRPC path: it fetches `<queue>.dlq` and re-produces into `<queue>` — no HTTP admin route is involved.

## Integration binaries — `firn-ingest`, `firn-egress`, `firn-pipeline`

Three companion processes move data in and out of firnd via the **client gRPC API** — never the storage path. Full reference: [`docs/integrations.md`](integrations.md); migration recipes: [`docs/migration-playbooks.md`](migration-playbooks.md).

All three accept `-metrics-addr <127.0.0.1:PORT>` serving Prometheus metrics on `/metrics`, and all honor `SIGINT`/`SIGTERM` with graceful drain. All read JSON configs (unknown fields are rejected at load — missing required values fail closed; secrets come from env vars named by the config).

### `firn-ingest` — inbound

| Mode | Purpose | Key flags |
|---|---|---|
| `-http cfg.json` | HTTP(S) ingest endpoints → Firn | `-firn` (default `localhost:9461`), `-firn-key-env` (`FIRN_API_KEY`), `-firn-ca-env`, `-firn-insecure`, `-metrics-addr`, `-validate` (config check only) |
| `-mqtt cfg.json` | MQTT 3.1.1/5.0 publish listener | same firn dial flags + `-metrics-addr` |
| `-source-file f.ndjson` | Tail-file reference connector | `-topic`, `-checkpoint`, `-dlq`, `-connector-name`, `-firn`, `-firn-key-env` |
| `-source-kafka f.json` | Kafka → Firn (franz-go) | `-topic`, `-checkpoint`, `-dlq` |
| `-source-postgres f.json` | Postgres logical replication CDC (pgoutput) | `-topic`, `-checkpoint`, `-dlq` |
| `-source-mongo f.json` | MongoDB change streams | `-topic`, `-checkpoint`, `-dlq` |
| `-source-dynamodb f.json` | DynamoDB Streams | `-topic`, `-checkpoint`, `-dlq` |
| `-source-sql f.json` | any RDBMS via watermark polling | `-topic`, `-checkpoint`, `-dlq` |
| `-source-amqp f.json` | RabbitMQ (AMQP 0.9.1) | `-topic`, `-checkpoint`, `-dlq` |
| `-source-nats f.json` | NATS JetStream durable pull consumer | `-topic`, `-checkpoint`, `-dlq` |
| `-source-redis-streams f.json` | Redis Streams XREADGROUP | `-topic`, `-checkpoint`, `-dlq` |
| `-source-ibmmq f.json` | IBM MQ mqweb REST (peek→produce→delete) | `-topic`, `-checkpoint`, `-dlq` |

`-validate <cfg.json>` checks `-http`/`-mqtt` configs without dialing; `-source-*` modes currently require the binary to start (a `-validate` for source configs is planned; for now use `-validate` on the JSON by eye or `-dry-run` equivalents where they exist).

Source `connector_name` doubles as the checkpoint identity; changing it restarts from the beginning (at-least-once). Checkpoint files (`0600`, atomic rename) are the only durable resume state — treat them like replicas.

### `firn-egress` — outbound

```sh
firn-egress -config egress.json [-route NAME] [-validate] [-routes] [-lag] [-metrics-addr 127.0.0.1:PORT] [-debug 127.0.0.1:6060]
```

Config shape: `{ "firn": { "addr","api_key_env" }, "routes": [ { "name", "sources": [...], "ack_policy": "after_sink_confirm", "batch": {...}, "retry": {...}, "dlq": "topic", "sink": {...} } ] }`.

Sink types: `file`, `s3`, `databricks`, `http`, `kafka`, `sql`, `rabbitmq`, `nats`, `redis-streams`, `elasticsearch`, `clickhouse`, `ibmmq` — full configs + delivery semantics in [`docs/integrations.md`](integrations.md) §"Sink types". Rules of engagement:

- `after_sink_confirm` only — offsets commit after the sink durably accepts.
- One source per route in v1; dedicated group `firn-egress-<route>` (override with `group`); **one forwarder instance per route**.
- Queue sources use Firn queue semantics (`Pull`/`AckBatch`) — the broker's DLQ handles poison messages before the forwarder ever sees them.
- Backpressure: sink stalled ⇒ consumption pauses ⇒ backlog accumulates in Firn (bounded by retention).

### `firn-pipeline` — consume → transform → fan-out

```sh
firn-pipeline -config pipeline.json [-validate] [-dry-run -sample in.jsonl] [-suggest-map -sample in.jsonl -goal "…"] [-metrics-addr 127.0.0.1:PORT] [-stats-interval 10s]
```

Config shape: `{ "name", "input": {"topic":…} }` *or* `"inputs": […]` (fan-in, per-input consumer groups, `_source` injected into each record's doc), `"dlq": "topic"`, `"stages": [ filter|project|map|enrich|route|ai ]`, `"outputs": {…} `, `"on_error": "dlq"|"fail"`.

See [`docs/integrations.md`](integrations.md) §"Stage reference" for per-stage semantics, `-dry-run` for offline validation on samples, and `firn-playground` nothing — dry-run is the safety net.

## Retention horizon rules (all modes)

1. Deletion never touches the **active** (newest, writable) segment of a partition log.
2. Whole segments only — retention never rewrites records or renumbers offsets.
3. Offsets below the retention horizon return `FailedPrecondition` on fetch (this is deliberate: silent holes would corrupt consumer-group bookkeeping).
4. `-retention-ttl` / `-retention-max-bytes` are independent; either triggers the sweep; both are per-partition.
5. Retention is exercisable end-to-end (both TTL and max-bytes paths verified live). The `-segment-bytes` flag makes segments roll at the cap (default 64 MiB); `-block-seal-interval` additionally rolls the active segment once it outlives the configured age. Recipe: run a fresh node with `-segment-bytes 2000 -retention-max-bytes 1200 -retention-interval 500ms` (or `-retention-ttl 2s`), produce a few hundred records, and watch `deleted_segments` in the log; `fetch --offset 0` then returns `FailedPrecondition: offset below retention horizon`. See [ADR-009](adr/009-storage-solutions.md).

## Data-directory format

Not versioned. Any layout change (frame header, `topics.json` schema) is a breaking change until a format version byte ships. Backups: `cp -a` the whole `-data-dir` **with the broker stopped**; never patch individual segments by hand.

## Logging

JSON via `log/slog` on stderr (`firnd`); the CLI prints human tables by default and JSON with `-json`. Log level is not a flag — it follows `slog.SetDefault` (`info` default, debug via code); wire your own if you embed `cmd/firnd` as a library.
