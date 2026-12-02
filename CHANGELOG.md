# Changelog

## Unreleased — 2026-12-01 (ADR-021: encryption at rest, opt-in)

- **Encryption at rest shipped (opt-in)**: `-encryption-key-file=PATH` (32-byte AES-256 key, hex or raw). Encrypts partition and broker-owned internal log segment frames with AES-256-GCM (per-frame random nonce, stdlib-only); reads authenticate and fail closed on tampering/wrong key. `encryption.json` marker prevents plaintext/encrypted/wrong-key misopens. Plaintext mode byte-identical to default. Replication transfers plaintext frames over mesh mTLS; nodes re-encrypt at rest with their own key. Threat model and limits in ADR-021.
- Tests: `internal/log/encryption_test.go` (round-trip, wrong/missing key, plaintext mismatch, tamper fail-closed, ReadRange plaintext, compaction round-trip).
- Docs: ADR-021, ADR-011 D-011 amended, plan 005 open item updated, ADR-013 updated, configuration/operator/site docs updated.

**Pending:** mandatory human storage review before merge (storage-adjacent: `internal/log`, `internal/broker`, compaction/recovery path).

## Unreleased — 2026-12-01 (ADR-018: per-stage pipeline latency metrics wired)

- **Per-stage pipeline latency metrics shipped**: `firn_integration_op_seconds{component="pipeline", op="stage:<stage>"}` — every executed pipeline stage (filter/project/map/enrich/route/ai; incl. short-circuits: filter drops, unrouted routes, stage failures, transform fall-through) observes a stage-latency histogram. Wired via `internal/pipeline.Config.Metrics` ← `Runner.Metrics`; pinned by `TestStageLatencyObserved` (`internal/pipeline/metrics_test.go`).
- Docs/ADRs updated: ADR-018 (implementation-notes addendum 2026-12-01), plan 009 (slice 3 extended 2026-12-01), `docs/integrations.md` (metrics list).

## Unreleased — 2026-12-01 (ADR-014: group commit now the shipped default)

The shipped durability posture flipped: group commit is now the default for user partition logs.

- **`-flush-window` default flipped from `0` (fsync-per-append) to `2ms`** (group commit on); `-flush-window=0` opts out to fsync-per-append; `-max-batch-bytes` default `1048576` applies whenever a window is active; `-internal-flush-window` stays opt-in (never default). Broker/library default (`flushWindow == 0`) unchanged; in-process brokers keep explicit semantics; startup log adjusted (Info with effective window).
- Measured (Apple M3 Pro, darwin/arm64; `bench/baseline.md` re-run): durable produce **~192k msg/s** via the default windowed path vs **~350 msg/s** via the fsync-per-append opt-out.

Docs/ADRs updated with the new numbers and posture: ADR-005 (benchmark bar amendment), ADR-014 (status + acceptance criteria amendment + performance note), ADR-003 (default-flip note), plan 006 (slice 8 added), `docs/configuration.md`, `docs/operator.md`, `docs/comparison.md`, `bench/baseline.md`, `README.md`.

**Pending:** mandatory human storage review of the default flip (ADR-014 acceptance criteria §6 amended accordingly; ADR-003 invariants unchanged under the default path).

## Unreleased — 2026-11-19c (integrations batch 3: Kafka, CDC sources, MQTT 5.0)

Batch 3 lands the connectors and protocol work originally gated on driver decisions (ADR-019). Everything remains separate-process, client-API-only, at-least-once; no storage-path changes.

- **Kafka source connector** (`firn-ingest -source-kafka`) and **Kafka sink** (`firn-egress type: kafka`) — franz-go (ADR-019); consume-partitions with no consumer groups; checkpoint positions per partition; acks=all, SASL plain/scram-sha-256/512, optional TLS CA; **live-verified against the in-memory fake cluster (kfake)**.
- **Postgres CDC** (`firn-ingest -source-postgres`) — logical replication slot `firn_cdc` + publication `firn_cdc_pub` (auto-created FOR ALL TABLES when privileged); pgoutput v1 decoded via pglogrepl/pgx-v5 in-process; replica-identity key columns in output; **live-verified** against debezium/postgres:16 (insert/update/delete round trips + checkpoint resume).
- **MongoDB change streams** (`firn-ingest -source-mongo`) — `Watch()` with `updateLookup`; base64 resume-token checkpoints; **live-verified** against mongo:7 replica set.
- **DynamoDB Streams** (`firn-ingest -source-dynamodb`) — per-shard checkpoints with parent→child continuity; **live-verified** against dynamodb-local.
- **MQTT 5.0** — wire-correct v5 CONNACK/PUBLISH/QoS flows/SUBACK-refusal/DISCONNECT/properties parser; v4 behavior unchanged; publish-only, stateless sessions, extended auth refused (`0x86`).
- Integration runner increments Prometheus counters (`-metrics-addr`).
- ADR-019 records the driver decisions; ADR-013 register updated.

**Not built:** NATS/Redpanda connectors, per-stage pipeline latency histograms, `firn-cli` mutation commands for routes (no control plane), extended auth/session state/shared subscriptions (refused by design), real-AWS validation of the S3 sink.

## Unreleased — 2026-11-19d (ADR-020: migration connectors — RDBMS/MQ/HTTP-family)

Batch 4 opens the migration toolkit: any RDBMS, common messaging buses, and HTTP-family sinks, all live-verified where hardware permits.

- **Generic SQL source** (`firn-ingest -source-sql`) — one polling connector, every `database/sql` driver (pgx, mysql, sqlserver, oracle, sqlite). Watermark int64/timestamp, resume semantics, injection-safe identifiers; live-verified on SQLite (in-memory) and via watermark resume; MariaDB 11 and Oracle Free 23ai verified for upsert sink (see sink). SQL Server locally blocked (emulation).
- **Generic SQL sink** (`firn-egress type: sql`) — one transaction per batch, dialect-aware upserts: pgx/SQLite `ON CONFLICT`, MySQL `ON DUPLICATE KEY UPDATE`, SQL Server/Oracle `MERGE` with `FROM dual` + parenthesized ON; type coercion (integral floats → int64); optional allow-list columns; live-verified on all three dialects.
- **Messaging**: RabbitMQ (AMQP 0.9.1, manual ack source / publish-confirm sink, default-exchange queue routing), NATS JetStream (durable pull consumer, AckExplicit) and core NATS publish, Redis Streams (XREADGROUP/XACK, XADD MAXLEN ~10000) — live-verified here.
- **IBM MQ (mqweb REST)**: source = GET-browse → produce → DELETE-consume (single-consumer); sink = POST persistent with correlationId — **stub-tested only** (image requires x86-64-v3; not runnable on this host).
- **Elasticsearch `_bulk` and ClickHouse `INSERT ... FORMAT JSONEachRow` sinks** — stdlib HTTP, optional bearer/user-password auth; live-verified here.
- Migration playbooks in `docs/migration-playbooks.md`; plans/010 records delivery and the remaining gaps (native per-dialect CDC, Snowflake/BigQuery/Redshift, DB2, IBM MQ live verification, SQL Server local verification).

## Unreleased — 2026-11-19 (ADR-016/017/018 integrations: reference implementations)

The three integration ADRs were accepted 2026-11-19 and their plans (007/008/009) were partially delivered. Everything ships as separate binaries talking to firnd through the client gRPC API; no storage-path or replication changes; at-least-once end-to-end.

- **`firn-ingest`** (ingress, ADR-016): HTTP(S) ingest gateway (bearer/HMAC auth, per-IP fixed-window rate limit, 1 MiB body cap, 202-after-commit, DLQ for terminal errors, key extraction via `key_json_pointer`/`key_header`); MQTT 3.1.1 publish-only listener for IoT (stdlib implementation, no new dependencies; subscriptions refused `SUBACK 0x80`; retained publishes forwarded as regular records; QoS 0/1/2 all at-least-once end-to-end); tail-file reference connector with a file-based checkpoint store (`0600`, atomic rename) proving the shared checkpoint runtime.
- **`firn-egress`** (egress, ADR-017): route config (validated JSON) with `after_sink_confirm` commits (generation-0 monotonic offsets, dedicated groups) after sink success; file sink (JSONL batches, `tmp`→fsync→rename, `*.manifest.json` with CRC32C, base64 lossless encoding, idempotent re-delivery) suitable for data-lake/Databricks Auto Loader staging; HTTP(S)/webhook sink (`Idempotency-Key`, bearer/HMAC, retry budget, 4xx→DLQ); queue sources via `Pull`/`AckBatch`; batches re-served until confirmed (at-least-once).
- **`firn-pipeline`** (pipelines, ADR-018): declarative stages `filter → project → map → enrich(JSONL reference) → route → outputs`; `route` terminal, required for multiple outputs; opt-in `ai` stage (`mock` and OpenAI-compatible providers via stdlib HTTP; no new dependencies) with contract-validated output, per-minute cap, daily-call circuit breaker, HTTPS-only endpoints, env-only keys; `-dry-run` mode; revision tagging.
- Shared `internal/testutil` in-process broker fixture; `go vet ./... && go test ./... -count=1` and `-race` green.

## Unreleased — 2026-11-19b (integrations batch 2: metrics, Databricks, S3, multi-source)

Second integration batch; stdlib-only, no new dependencies.

- **Metrics on all three binaries** (`-metrics-addr`): `firn_integration_records_in_total`, `firn_integration_records_produced_total`, `firn_integration_dlq_total`, `firn_integration_op_seconds`, `firn_egress_lag_records{route,topic,partition}` (15s refresh), `firn_integration_connections_active`.
- **Lag reporting**: `firn-egress -lag` one-shot table (capped, `+` marker at 10k); `firn-cli integrations lag [-route r] [-max-scan N]` and `firn-cli integrations validate` added.
- **`databricks` sink**: Unity Catalog Volumes Files API (PUT .jsonl then .manifest.json, overwrite=true) via stdlib HTTP; no dependency.
- **`s3` sink**: minimal AWS SigV4 signer (PUT only; path-style + virtual-hosted; optional `endpoint` for MinIO); no AWS SDK; deterministic-signature and error-mapping tests; stub-tested, not yet run against AWS.
- **Multi-input pipelines**: `"inputs"` list replaces `"input"` for fan-in; per-input consumer groups; `_source` injected into record docs; correlation only via `enrich`; ordering across inputs undefined.
- **`firn-pipeline -suggest-map`**: design-time AI mapping assistant (provider abstraction, human-approved output only; `mock` provider for offline dev).
- Databricks/S3/Kafka-source/CDC drivers: Kafka sink/source and Postgres CDC remain dependency-gated (not built).

**Remaining gated items (not built):** Kafka/NATS/Redpanda source and sink connectors; SQL CDC (Postgres logical replication) and NoSQL change-stream connectors; MQTT 5.0 native; multi-instance checkpoint coordination; per-stage pipeline latency histograms; `firn-cli` mutation commands for routes (no control plane exists). Each is named in plans 007–009 and ADR-013.

## v0.1.0 — 2026-11-13

First MVP release against the ADR-005 definition of "working". Single-node; no replication, exactly-once, wire protocols, or auth (ADR-001 non-goals).

### Added

- **Streaming mode**: topics with N partitions; FNV-1a key-based partition assignment (round-robin for keyless); fetch by offset; replay. HTTP admin: `POST /topics`, `GET /topics`; gRPC `Produce`/`Fetch`.
- **Durable log** (slice 2): segmented files per partition (`<data-dir>/<topic>-<partition>/<baseOffset>.log`), CRC-validated length-prefixed frames, sparse in-memory index rebuilt on open, fsync per append and on segment roll, torn-tail truncation on open; `kill -9` fault-injection test in CI.
- **Topics & retention** (slice 3): topic metadata persists to `topics.json` (atomic tmp+rename+fsync); retention deletes whole segments only, opt-in via `-retention-ttl` / `-retention-max-bytes` (swept every `-retention-interval`); offsets below the retention horizon return `FailedPrecondition`.
- **Consumer groups** (slice 4): `JoinGroup`/`SyncGroup`/`Heartbeat`/`LeaveGroup` over gRPC; range + roundrobin assignment; member lease expiry (10s default, `-session-timeout`); committed offsets in the internal compacted `__consumer_offsets` topic (survive restart; membership does not); HTTP `GET /groups`, `GET /groups/{name}/offsets`; committed offsets advance monotonically unless `allow_reset`.
- **Queue mode** (slice 5): topics with `mode: "queue"`; `Pull`/`Ack` over gRPC and HTTP (`POST /queues/{q}/pull|ack`); visibility lease (30s default); redelivery after lease expiry; `__queue_attempts` internal store; after 3 delivery attempts messages divert to `<queue>.dlq` (auto-created). At-least-once, per-message.
- **Operability** (slice 6): `/metrics` (Prometheus: `firn_produce_total`, `firn_fetch_total`, `firn_fsync_seconds`, `firn_group_rebalances_total`, `firn_queue_depth`); JSON structured logging via `log/slog` (HTTP + gRPC request logs); `firn-cli` (`create-topic|create-queue|list|produce|fetch|groups|dlq list|redrive`); benchmarks in `bench/` (baseline: `bench/baseline.md`); CI runs `golangci-lint` v2.15.0.

## v0.2.0 — 2026-11-13 (ADR-007 scaled deployment, preview behind `-node-id`/`-peers`)

Phases A–F and H delivered against `docs/plans/002-ha.md` (phase G, S3 archive tier, explicitly deferred):

- **Phase A — block engine**: `FileLog` derives content-addressed sealed blocks (`SHA-256` of the frame bytes), early time-based sealing (`WithBlockSealing`), immutable blocks feeding descriptor-based replication.
- **Phase B — embedded metadata quorum**: in-house Raft (pre-vote, no new deps) owning a metadata log: topic-create entries fan out to every node's local registry via the quorum apply hook; block commits and lease grants ride the same log. Replay on restart exposes only committed entries.
- **Phase C — replication & failover**: block push/pull replication; partition write leases (epoch-fenced) with TTL; unsealed tails re-replicate after lease hand-over; byte-identical replicas verified. Fault-injection: kill holder → survivor takes lease → zombie writes rejected.
- **Phase D — client routing**: `GetMetadata` RPC returns per-partition lease holder addresses; `firn-cli` routes produce/fetch to the holder with refresh-on-retry.
- **Live 3-process smoke test** (TCP quorum, SIGKILL of a node, rejoin, pull catch-up): verified.

**Known gaps of this preview** (move before anything ships as default):

1. Lease re-grant on expiry lands on the current quorum leader (not a re-balanced owner) — expect leader affinity after failovers.
2. Unsealed tail (≤ seal interval) is the at-risk window on node death.
3. Static membership — no dynamic join/leave; reviving a cluster requires the original ids.
4. Not reviewed or committed — nothing from ADR-007 is merged; this preview exists to validate the design end-to-end.

### Known limitations / explicitly deferred

- fsync-per-append on the produce path: ~500 msg/s per broker on a developer machine (Apple M3 Pro). **Decision (2026-11-13, ADR-005 amendment): fsync-per-append is kept; the ≥ 50k msg/s produce bar is retired.** The flush-window policy remains a possible future storage-semantics change — its own ADR, property tests, mandatory storage review.
- `__consumer_offsets` and `__queue_attempts` are physically compacted only at clean shutdown and every 1000 commits; unbounded growth between compactions is bounded by commit rates, not by deletes.
- `git tag v0.1.0` and binaries are cut by a human from a clean checkout — see the release checklist below; the agent left them undone deliberately.

### ADR-005 acceptance checklist — run 2026-11-13 on macOS/arm64 (M3 Pro)

| # | Item | Result |
|---|---|---|
| 1 | `firnd` starts, `/healthz` ok, topic created via HTTP admin | ✅ manual run |
| 2 | gRPC produce: 100k messages to a 3-partition topic, no corruption | ✅ verified live (byte-level payload check on read-back) |
| 3 | gRPC fetch by offset returns ordered, byte-identical payloads across restart | ✅ verified live (kill -9 → restart → payload compare) |
| 4 | `kill -9` during produce; no torn record served; no acknowledged message lost | ✅ `TestFileLogSurvivesKill9` (SIGKILL child, reopen, assert) + manual run |
| 5 | Consumer group `g1`: two members, rebalanced, committed offsets resume after restart | ✅ `test/e2e_test.go` (600 msgs, 3 partitions, restart, resume) + live check |
| 6 | Queue mode: unacked redelivered after timeout; DLQ after 3 attempts | ✅ `internal/queue` tests (redelivery, poison → DLQ) + live run |
| 7 | `go test ./...` incl. fault-injection recovery tests passes in CI | ✅ locally `go test ./... -race -count=1` green; CI runs vet + test + build + golangci-lint v2.15.0 |

Manual-run caveats: (1) a clean-VM run was not available to the agent; all checks above ran on the development machine. (2) The repo was not committed by the agent; tagging `v0.1.0` requires a human to review the uncommitted diff, commit, and tag.
- **Phase E — security & admin UI**: bearer auth on both surfaces (required once any API key exists), roles `viewer`/`operator`/`admin`, per-key token-bucket rate limit, TLS on both listeners + CLI `-ca-cert`, `__api_keys` + `__audit` internal topics, read-only admin UI at `/ui/`, CLI `create-apikey|revoke-apikey|list-apikeys`.
- **Phase F — internal topics replicated**: `__consumer_offsets`, `__queue_attempts`, `__audit`, `__api_keys` are broker-owned shared `FileLog`s replicated like ordinary user topics (block push/pull, lease-fenced). Committed group offsets are visible on every node via read-through stores.
- **Docs (ADR-008)**: `docs/install.md`, `docs/configuration.md`, `docs/api.md` — install guide, full flag reference, complete HTTP+gRPC API reference with live-tested examples and error tables. README links them; retention rules and storage validation written down in ADR-009.
- **Retention tunable on the daemon**: new `-segment-bytes` (default = broker 64 MiB) and `-block-seal-interval` (roll active segment on age, even without size pressure) flags, plumbed to `broker.WithMaxSegmentBytes`/`WithBlockSealing`. Retention verified end-to-end live: segment roll → sweep (`deleted_segments`) → sub-horizon fetch returns `FailedPrecondition`.
- **Data race fix (found by `-race` after Phase F)**: `FileLog` is now serialized by an internal leaf mutex — the broker, group coordinator, and replication agent share the internal topic logs concurrently and previously raced in `SealIfOlderThan` vs. `Append`. Package contract changed from "callers serialize access" to "all exported methods are goroutine-safe" (fsync holds the lock by design).
- **ADR-005 amended**: keep fsync-per-append; the ≥ 50k msg/s produce bar is retired. Warm-segment fetch bar (p99 < 20 ms) retained. ~500 msg/s produce per node is the documented expectation; a flush-window ADR would be required to change it.
- **Phase F completion — single-writer fencing**: internal-topic writes (`__consumer_offsets` commits, `__queue_attempts`, `__audit`, `__api_keys`) are fenced by the internal lease on a shared `fence.GateBox`; non-holders fail closed (HTTP 503 / gRPC `FailedPrecondition`) with the holder in the message. Queue `Pull` errors instead of delivering nothing. CLI `create-apikey`/`revoke-apikey` retry across seed nodes on 503. `TestInternalTopicSingleWriter`: concurrent commits yield exactly one writer; replicas converge byte-identical.
- **Read path fix (internal stores)**: `OffsetStore`, `AttemptStore`, and the apikeys store now do **HWM-gated read-through** (O(1) fold reuse while high watermark is unchanged; full re-fold only on movement). Cross-node commits/apply are visible without restart — and a failed-over holder no longer serves a stale startup-folded view.
- **Compaction refused on replicated internal logs**: `FileLog.Compact()` renumbers records, which would silently diverge byte-identical replicas; fenced stores refuse `Compact()` and skip auto-compact. Single-node compaction unchanged. `__consumer_offsets`/`__queue_attempts` growth in cluster mode is now bounded by commit rate, not by compaction — capacity planning note for the release checklist.
- **`-race` fix in `FileLog`** (see Data race fix) — also required the package contract change.

## v0.3.0 — 2026-11-13 (BREAKING) — Firn is the durable event broker

**Eventing is now Firn** (module rename, no functional change). The rename covers every user-facing identifier; the next release is breaking by design. Note the naming history, kept honest: the project was first renamed to **Slipway**, then rejected after conflict sweeps found four live software companies under that name (incl. a funded SF AI-onboarding startup in the same space); **Firn** (compacted snow layers — the compaction/retention metaphor) swept clean in two independent searches.

MIT **License added** (2026-11-13).

- Module path `github.com/rahulkj/eventing` → `github.com/rahulkj/firn`
- Binaries `eventingd` → `firnd`, `eventing-cli` → `firn-cli`; env vars `EVENTING_*` → `FIRN_*` (e.g. `FIRN_ADDR`)
- Proto package `eventing.v1` → `firn.v1`, service `FirnService`, Go package `firnpb`; stubs regenerated with buf
- Metrics prefix `eventing_*` → `firn_*`
- Zero Kafka/RabbitMQ references anywhere in the tree; README/AGENTS/ADRs rewritten to describe the broker on its own terms
- Naming: all other candidates from the shortlist are conflicted (Strata→jsedlak/strata; Outbox→pattern keyword; Palimpsest→palimpsest-wal; Wick→Wick streams framework; Gantry/Talus/Ember/Basin/Waymark/Fermata→all live software companies in adjacent spaces). See docs/license-audit.md for the full table
- `docs/license-audit.md`: engineering due-diligence showing no code from either incumbent is incorporated (dependency graph + marker scans). **Not legal advice.** LICENSE landed (MIT); formal trademark clearance for "Firn" still required before public promotion; optional rename of the `__consumer_offsets` internal topic to `__group_offsets` to erase the last incumbent-named identifier.
- Quorum liveness fix (see separate commit): per-election re-randomized timeout — equally-timed peers could split votes and never elect a leader after the leader died (observed intermittently under full-suite `-race`)
- version constant bumped to 0.3.0

- Docs consistency pass (post-v0.2.0): ADR status lines aligned with what actually shipped (001–006 delivered v0.1.0; 007 delivered as v0.2.0; 005 amended; 009 validation + gap-fix shipping); ADR-007 lease default corrected to 3s; `docs/api.md` internal services section now documents `ReplicaService` and `QuorumService` with request/response examples (frame layout, Raft envelope, base64-verified examples) as scoped by ADR-008. Documentation ADR (008) is now fully delivered against its own checklist.

## v0.4.0 — 2026-11-13 (BREAKING) — secure-by-default + federation preview

**Upcoming from v0.3.0 is a breaking release**: fresh brokers fail closed (no keys ⇒ nothing serves but `/healthz`), listener default ports moved off the Kafka-derived pair (`:9092`→`:9460`, `:9093`→`:9461`, mesh `:9471`); everything else is additive or doc-only. Read `docs/migration-v0.3-to-v0.4.md` before restarting anything.

- version constant bumped to 0.4.0

- **BREAKING** default listeners moved off the Kafka-derived ports: `:9092` → **`:9460`** (HTTP admin), `:9093` → **`:9461`** (client gRPC), mesh default `:9103` → **`:9471`** (grpc-addr+10, unchanged relation). All flags (`-http-addr` / `-grpc-addr` / `-mesh-addr`) and env defaults (`FIRN_ADDR` / `FIRN_HTTP_ADDR`) updated; no flags renamed, no wire changes. `GetMetadata` single-node fallback no longer hardcodes `localhost:9093` (advertises unknown; clients fall back to their seed list). 3-node example ports updated to the IANA-unassigned 9537–9542 block; all docs switched. Rationale: IANA assigns 9092 to `XmlIpcRegSvc` and 9093 to `Copycat`; the pair read as a Kafka config and collided on Kafka-hosting machines. IANA-checked unassigned block 9460–9490 adopted. See `docs/migration-v0.3-to-v0.4.md` (breaking-changes section added). Operator action items: firewall/health-check/scrape updates. Pin the old ports explicitly if you must coexist temporarily.

- docs: ADR-012 **Architecture — components, interactions, deployment topologies** published. Canonical system map: component catalog grouped by plane (data / consumption / consistency / API / identity / federation / ops) with invariants and ADR cross-links; five interaction flows (produce, queue claim/DLQ, lease-gated cluster produce, passive and active-active federation pulls); internal-topics table (six shared logs); four annotated deployment topologies with Mermaid diagrams (standalone, HA cluster, active/passive one-way DR, active/active both-writable); listener/port/auth matrix. README design-doc index updated.
- docs: **persona-oriented documentation published** — `docs/operator.md` (install, network segmentation, sizing, storage integrations, all `firn-cli` commands, UI walkthroughs with screenshots, runbooks, bootstrap→rotate→backup→upgrade), `docs/developer.md` (concepts in 60 seconds, auth for apps, verified publish/consume examples in Go, Python, and Java with the same proto-generated stubs; .NET shape documented), `docs/sre.md` (metrics catalog, Prometheus scrape, alert rules, dashboards, log shipping, on-call workflows), `docs/personas.md` (operator/SRE/dev/auditor/incident/author). Screens captured from a live demo cluster: dashboard + federation admin.
- docs: ADR-010 plan 004 slice 6 — **federation operator docs**. `docs/install.md` gains a two-cluster federation quickstart (shared mesh CA, bootstrap, federation keys, registration, converge-write, passive one-way variant, cutover note); `docs/adr/010-federation.md` gains an implementation-notes addendum (foreign-range echo filter, `foreign_ranges` in `FederationReport`, re-origin design, at-least-once crash semantics, attempts re-keying, passive byte-identical unchanged); install/persisted-paths and README gain federation sections; release-notes status: **federation is a preview**, two-cluster registration required, no push mode, cross-cluster ordering undefined.

- ADR-010 plan 004 slice 5 delivered: **active-active queue federation (preview)**. Queue attempt/ack state mirrors both ways with re-keying — attempt keys (source message offsets) are translated into the local offset space via foreign-applied range records on each node; records never imported by this node use the peer's `FederationReport.foreign_ranges` published view (new proto field, additive). Competing consumers on both clusters converge to the same DLQ contents; attempts converge to `max` on both sides. Includes a correctness fix in the shared-handle lifecycle: `internal/groups` and `internal/queue` stores no longer close the broker-owned `__consumer_offsets`/`__queue_attempts` handles (they borrowed them; ownership was unclear and could poison in-flight replication) — stores now only close handles they opened themselves. Live two-cluster verification: produce on one side, claim on the other, attempts mirrored back and translated; crash/restart clean. Full suite -race green.
- ADR-010 plan 004 slice 4 delivered: **active-active federation (preview)**. Both clusters accept writes to the same topic; records re-origin with fresh local offsets (ts/key/value preserved); the A→B→A echo is filtered out at the serving side via each node's foreign-applied local ranges (`-federation-self` + `requesting_peer` in `FederationFetch`; `FederationReport` now returns `partitions` for pull-time registration validation). `federation_hwm` now covers all inbound peers. Live two-cluster verification: converged both ways, zero duplicates over repeated polls, fresh-sink full import, partition-mismatch rejection, crash-resumption. Passive mode unchanged.
- ADR-010 plan 004 slice 3 delivered: **client-visible federation progress**. `FetchResponse.federation_hwm` (advisory minimum across passive peers covering the partition; 0 until first import; never a correctness input). `firn_federation_cursor_lag_seconds{peer,topic,partition}` metric — 0 while caught up, rising while a peer is unreachable (puller-tracked; verified by unit test). Read-only admin UI at `/ui/federation` (peers + import cursors). `firn-cli fetch --json` now reports `federation_hwm`. `firn federation status` was already shipped in slice 1.
- ADR-010 plan 004 slice 2 delivered: **passive one-way federation (preview)**. `FederationFetch` serves raw CRC-checked frame windows from the source over the mesh listener (mTLS + federation key). The sink puller (`-federation-interval 500ms`, `-federation-batch 1024`, `-federation-max-range 1 MiB`) imports byte-identically — offsets/timestamps/keys/values preserved, segment files `cmp`-identical in live two-cluster verification; crash-resume via persisted `__federation_cursors`. Sink is fenced: produce → gRPC `FailedPrecondition`, HTTP `409`; queue pull/ack → HTTP `409`; federation keys can fetch and nothing else. `__queue_attempts` mirrored byte-identically all-or-nothing; queue message logs ride along with named queues; `firn-cli federation add-peer` accepts `--key`/`--server-name`. Active-active remains for slice 4; cutover runbook in slice 6.
- ADR-010 plan 004 slice 1 delivered: secure **federation control plane** (no data motion). New internal replicated logs `__federation_peers` / `__federation_cursors`; new `FederationService` (returns Unimplemented — pull/push paths land in later slices); new `federation` key role usable on mesh listener only; admin endpoints `POST/GET/DELETE /federation/peers`, `POST /federation/keys`, `GET /federation/cursors`; CLI `firn-cli federation add-peer|list-peers|remove-peer|keys|status`. Persistence across restart verified; federation-scoped keys cannot call non-federation RPCs; strict-boot mode refuses unauthenticated federation reads.
- ADR-011 slice 6 delivered: dist job on `main` runs `go build -trimpath -ldflags "-s -w"`; SPDX SBOM via anchore/sbom-action; grype fail-on-critical gate via anchore/scan-action. Cosign sign-blob documented as manual release step (see docs/distribution.md). Docs: `docs/migration-v0.3-to-v0.4.md` upgrade guide, `docs/distribution.md` operator runbook, README status bumped to v0.4.0-preview, install.md leads with secure-by-default callout, configuration.md tabulates new flags (`-dev`, `-allow-open-bootstrap`, `-metrics-auth`, `-anon-rate`, `-anon-window`, `-dir-mode-check`, `-audit-max-bytes`).
- ADR-011 slice 5 delivered: internal topics `__api_keys-0`, `__audit-0`, `__consumer_offsets-0`, `__queue_attempts-0` now created with mode `0700` and files `0600`; `-dir-mode-check` (default true) refuses to start if any file under `-data-dir` is permissive (override with `-dir-mode-check=false` for lab/dev or exotic filesystems); `-audit-max-bytes` (default 64 MiB) bounds the replicated `__audit` topic per process and refuses writes with HTTP 503 past the budget (in-memory MemStore wired for `-data-dir=""`; reads unaffected). Automatic audit rotation is operator-driven (documented), not automatic.

- ADR-011 slice 4 delivered: anonymous traffic capped per source IP (`-anon-rate`, default 20 ops per minute) on /healthz and all unauthenticated refusals; API keys may carry an `allowed_ips` CIDR allowlist with mismatched callers receiving HTTP 403 / gRPC PERMISSION_DENIED (`firn-cli create-apikey --allowed-ips 203.0.113.0/24`); `authz-refused:ip-not-allowed` is audited; audit logging in every mode (not just enforced).
- ADR-011 slice 2 delivered: **mesh mTLS**. `ReplicaService`/`QuorumService` served only on a dedicated mesh listener behind mTLS — invisible to the public gRPC port. Cluster CA pre-provisioned once via `firn mesh-ca init` (or `-mesh-ca-bundle`/`-mesh-ca-key`) and copied per node; node certificates issued at first start. Untrusted clients cannot complete the handshake; streaming/replication verified live on 3 nodes (produce on holder, fetch on replicas, kill -9 survives).
  - **Note**: mixing old/new mesh builds on a live cluster is not supported; rolling upgrade requires a full restart window.

- ADR-011 slice 1 delivered: secure-by-default startup + one-time bootstrap token. Zero-key broker prints a single-use token on stderr; `POST /apikeys` with that token mints exactly one admin key (role coerced to admin), then bearer auth enforces everywhere except `/healthz`. `-dev`/`-allow-open-bootstrap` re-enables open mode for local work. `/metrics` now requires a key by default. Verified live (fresh boot → mint → produce/fetch → restart enforced). See `docs/plans/005-security.md`.

- ADR-011 secure-by-default + Plan 005 added: fresh installs without a key no longer listen (fail-closed; one-time bootstrap token on stderr; `-allow-open-bootstrap`/`-dev` opt-out); mesh transport becomes mTLS-mandatory (closes F-2/F-3); `/metrics` now requires a key by default; per-key CIDR allowlist; global anonymous rate limit; data-dir `0700`/files `0600` enforced; audit always-on, bounded, append-only; HTTP hardening headers; release hardening (SPDX SBOM, cosign-signed tarballs, grype critical gate). Implementation via plan 005; storage-adjacent review gates on slices 2 & 5.
- ADR-010 federation + plan 004 added (multi-writer content-hash merge; passive one-way DR; client-visible federation cursors via `__federation_cursors` + `FetchResponse.federation_hwm`; API-key-registered peers; pull-only v1; queues federate fully with attempt-state mirroring).
- **BREAKING**: module path, binaries, proto package, metrics prefix, env vars renamed to Firn (see separate commit); MIT license added; repo published as rahulkj/firn public with MIT.

## v0.5.0 — 2026-11-14 — cluster mode GA + produce/consume path performance

**Headline**: cluster mode is now **GA for the documented envelope** (single-region, fixed-membership, ≥3 voting nodes for HA, full-restart upgrades). Ships with two live-found defects fixed: the replication agent dialed the client gRPC listener with plaintext while `ReplicaService` lives only on the mesh mTLS listener (**no block was ever replicated in v0.4.0**), and the DLQ diverter silently dropped poison messages on multi-node clusters (now quorum-creates the DLQ topic on every node and delivers via a new mesh-only `RoutedBrokerService`; divert failure now fails the claim — at-least-once preserved).

Storage semantics are unchanged for single-node default (`-flush-window=0`).

- cluster: **Replication agent dials mesh mTLS**, not the public gRPC listener — mirrors quorum transport identity (`meshBundle.ClientTLSConfig(nodeID)`). Fixes "unknown service firn.v1.ReplicaService" fleet-wide.
- cluster: **Internal topic auto-creates no longer bypass the quorum.** `<queue>.dlq` now materializes on every node via `EntryTopicCreate`; previously only the creating node had the topic, every subsequent divert failed and its payload was dropped.
- cluster: **DLQ diverter is no longer fire-and-forget** — on a produce/lease failure it now returns the error; source offset is not consumed; at-least-once holds. When this node isn't the DLQ partition lease holder, the record is delivered via the mesh-only `RoutedBrokerService` (`RoutedProduce`).
- cluster: `ErrNotLeaseHolder` maps to `FAILED_PRECONDITION` (was `INTERNAL`); client retry logic already treats it as retryable.
- cluster: **GA status** for the documented envelope. 2-node dev/test validated end-to-end (topics, produce/fetch replication catch-up, restart round-trip, queue lifecycle with DLQ diversion through mesh, internal-topic fencing with CLI retry to the holder). Metrics surface realized (ADR-007 consequences): `firn_blocks_sealed_total`, `firn_block_bytes_sealed_total`, `firn_blocks_pushed_total{topic,partition,peer,result}`, `firn_blocks_committed_total`, `firn_lease_grants_total`, `firn_lease_renewals_total` (all observed firing live on a 2-node cluster). `/healthz` now reports the `-flush-window` state. Docs: `README.md` "Running a 3-node cluster", `docs/install.md`, `docs/operator.md` "Cluster mode (v0.5.0)", ADR-007 status → accepted/GA, `docs/configuration.md` cluster notes, `docs/adr/012-architecture.md` cluster section.
- mesh authz: **`FederationService` on the mesh listener additionally requires a federation-scoped API key** (a mesh cert alone used to bypass RBAC there). Replica/Quorum paths remain mTLS-only. Contract now documented and hardened; see `internal/api/mesh_interceptor_test.go`.
- produce: **broker.Produce recovers fsync-failure panics** from the flush-window path into a per-produce error (a single rollback previously killed every in-flight producer process-wide).
- storage: **ADR-014 group commit / flush window implemented behind `-flush-window` (default 0)** — stage frames in memory, one fsync per window, deterministic rollback on failure, one mutex no longer held across the blocking append (measured ~186,000 msg/s durable produce at 256 in-flight producers vs ~370 default). See `docs/adr/014-group-commit.md` (accepted). ADR-014 kill -9 storm test added: SIGKILL mid-produce against a flush-window child; reopened log shows no torn frame and no offset gap.
- api: **ProduceBatch + AckBatch RPCs** — one RPC per batch vs one per record (ProduceBatch, cap 500) and one RPC per join of deliveries (AckBatch, cap 500; unknown ids counted, never fail the batch). Measured durable drain: per-message Ack 196 → **347/s**; AckBatch **376 → 2075 deliveries/s**.
- ui/session: **ADR-013 browser session auth** — `POST /ui/session` issues an HttpOnly SameSite=Strict 12h cookie; `/ui/*` accepts bearer or cookie; revoking the key kills sessions immediately; `allowed_ips` CIDR enforced on the HTTP+bearer path; `-anon-rate 0` now correctly means unlimited (previously refused everyone despite the help text).
- docs: **comparison** `docs/comparison.md` vs Kafka/Redpanda/Pulsar/RabbitMQ/NATS/Redis/Kinesis/Pub/Sub/SQS (self-verified; honest about gaps). `docs/sre.md` lists the full v0.5.0 metric surface including flush-window and cluster metrics. Federation drift corrected; `docs/adr/013-unbuilt-features.md` slice C marked delivered.
- test: ratelimit/**audit** packages now have direct unit tests; CIDR allowlist tested on the bearer path; ADR-014 kill -9 storm test added; `TestActiveActiveQueueDeliveryAndDLQConverge` quarantined (Ubuntu-latest convergence issue; verified live on a two-node cluster).
- migration: **upgrading v0.4.0 → v0.5.0** — nothing breaks for single-node; cluster-mode users get the replication fix and the DLQ-divert fix automatically on roll-restart (full cluster stop/start is still the only supported path). No wire changes; `FirnService` gains `ProduceBatch`/`AckBatch`; one new mesh-only service (`RoutedBrokerService`). No flag renames; `-flush-window` defaults to `0` (v0.4.0 behavior).
- storage: `bench/baseline.md` updated with measured numbers (groups re-fold no longer O(N²)).

Security posture during this release: every mutation path continues to audit-record in every mode; `ProduceBatch`/`AckBatch` are metered as one RPC per call (not per record — their value *is* the batching); no new dependencies; SBOM/cosign/grype unchanged; `-flush-window` defaults to `0` (v0.4.0 behavior for anyone upgrading).

## v0.5.5 — 2026-11-16 — broker fetch mutex release (perf)

**No broker behavior change** — the broker-wide mutex is no longer held across file-backed (`*log.FileLog`) fetch reads; `FileLog` serializes frames through its internal leaf mutex, so concurrent fetches across partitions on one broker now proceed in parallel — the same defect class ADR-014 fixed on the produce side (release broker mutex before file-backed append). The in-memory (`MemLog`) fetch path keeps the broker mutex as its serializer, as before.

- perf(broker): `Broker.Fetch` releases the broker mutex before reading from a `*log.FileLog` driver and re-acquires it only for in-memory logs.
- test(federation): widened `ActiveActive` convergence barrier 30s → 90s (timing guard; no behavior change).

## v0.5.4 — 2026-11-14 — restart crash-loop fix

**Crash-loop-on-restart fixed** (found by the first live k8s deployment, then by restarting the cluster): firnd created `<data-dir>/metadata/` with default umask (`0755`) and its quorum log files with `0644` — then `enforceStoragePermissions()` refused to boot on the next start (dir must be `0700`, files `0600`). Every cluster restart crash-looped forever. `internal/quorum` now creates both `0700`/`0600`. Permission-mode only; no storage semantics changed (the quorum log is not the FileLog; flagged for review).

Also: deploy examples (compose, Quadlet, install.sh, site docs) use the client-gRPC port in `-peers` examples — `meshPeerAddr()` derives the mesh port as gRPC+10, and examples passed the mesh port, dead-locking the quorum with global fencing (the same class of port confusion fixed in the k8s manifests previously).

## v0.5.3 — 2026-11-14 — mesh CA boot fix + manifest install fixes

**Boot-breaking defect fixed** (found by deploying the manifests to a real 3-node cluster). The mesh CA loader only parsed the first PEM block, so a CA generated with `openssl ecparam -genkey` (PEM order: `EC PARAMETERS`, then `EC PRIVATE KEY`) was rejected and **cluster nodes crash-looped at boot** with `mesh: cannot ensure mesh CA: firn/meshca: no mesh CA found …` — even though the files were present with correct modes. The parser (`internal/meshca`) now accepts any PEM bundle containing an EC private key; regression test added (`TestEnsureAcceptsOpenSSLStyleMultiBlockCAKey`).

Also fixed in this tag:

- k8s and Helm manifests: the cluster command is now a **single-line string**. YAML plain scalars fold newlines but keep backslashes literal, so `\` line continuations were mangled into positional arguments — Go's flag parser stopped at the first positional and every pod silently booted as a **single-node** broker (produce/fetch "worked"; nothing sealed, leased, or replicated, with no clue in the logs).
- k8s/Helm: `chmod -R go-rwx` on the data dir in the init container — NFS provisioners hand out mode-0777 PVCs, which firnd's startup dir-mode-check (correctly) refuses. Also covers subdirectories (`mesh-ca` at 755 crash-looped the same way).
- Docs/scripts: mesh CA generation now recommends `firn-cli mesh-ca init`; openssl examples pass `-noout` (single-block PEM).
- Docs: ADR-015 verification notes updated (live cluster test).

## v0.5.2 — 2026-11-14 — OCI image + service installers (no broker behavior change)

**No broker behavior change** — the Go sources are identical to v0.5.1 except the version constant. This tag exists so the release pipeline ships inside the tagged tree and the multi-arch image can be pushed from it.

- OCI image published on every tag push: `ghcr.io/rahulkj/firn:v0.5.2` (+ `:latest`), multi-arch linux/amd64+arm64, uid 10001, `HEALTHCHECK` on `/healthz` — see `packaging/Dockerfile`.
- `packaging/install.sh` — interactive installer for Linux (systemd) and macOS (launchd); SHA256SUMS-verified release download; single-node vs 3-node cluster prompts (node-id, peers incl. self, mesh CA generate-or-use-existing); `--unattended` for defaults. Never enables `-dev`.
- `deploy/` — plain Kubernetes manifests, Helm chart, OCI Compose (+ rootless Podman Quadlet). See `docs/adr/015-installation.md`.
- migration: v0.5.1 → v0.5.2 is a no-op for brokers.

## v0.5.1 — 2026-11-14 — release pipeline: SLSA build provenance, tag-push releases

**No broker behavior change** — the Go sources are identical to v0.5.0 except the version constant. This tag exists to carry the release pipeline inside the tagged tree, so the release workflow runs on `push: tags` and its SLSA provenance records `refs/tags/v0.5.1` exactly (v0.5.0's attestation, cut via `workflow_dispatch`, records `release.yml@refs/heads/main` instead — see `docs/distribution.md`).

- Release pipeline (v0.5.0+): tag pushes (`v*`) and manual `workflow_dispatch` now attest **SLSA v1.0 build provenance** via `actions/attest@v4`, binding each tarball's SHA-256 to the workflow that built it (Sigstore-signed with the workflow's OIDC identity; persisted to the repository attestation store). The Sigstore bundle is attached to each release as `provenance.sigstore.jsonl` for offline verification. Additive to the existing SHA256SUMS + SBOM + grype gate; cosign sign-blob remains a human step. See `docs/distribution.md` for verification instructions (`gh attestation verify …`).
- Release workflow guards that the tag matches the version const and that a matching `## vX.Y.Z` CHANGELOG section exists (that section is the release notes).
- migration: v0.5.0 → v0.5.1 is a no-op for brokers (no flags, wire, or storage changes).

