# Plan 006: Throughput (ADR-014 group commit)

Derived from ADR-014. One slice per session, same loop as plans 001–005:

> plan changes land here first → property tests written first → implement → `-race` green → **human storage review (mandatory, non-waivable)** → default stays off ≥ one release → measured numbers only after benchmarks exist.

## Slices

| Slice | Delivers | Review gate |
|---|---|---|
| 1 (**delivered 2026-11-13, mandatory storage review approved — cleared for merge**) | **Group commit / flush window** (`-flush-window`, `-max-batch-bytes`, default off): stage frames in memory; write+fsync the staged batch per window; produce acks only after the window flushes; deterministic rollback of a failed batch (truncate touched segments); `kill -9`-style torn-tail coverage in window_test.go; broker-wide produce mutex no longer held across the blocking append (it serialized every produce behind the window); `bench/baseline.md` re-run with ~186k msg/s windowed produce (256 in-flight producers) vs ~370 msg/s default | **mandatory (storage)** — approved |
| 2 (**delivered 2026-11-13, API review approved**) | **Producer batching**: `ProduceBatch` RPC (one RPC per batch vs per record; hard cap 500; not atomic — records before a failure are durable; retry may duplicate earlier records); `firn-cli produce --batch-file events.jsonl` (JSONL, auto-chunked to 500-record calls); SDK `ProduceBatch`/`KeyValue`/`BatchResult`; docs synced (`api.md`, `developer.md`) | API review — approved |
| 3 (**delivered 2026-11-13, mandatory storage-adjacent review approved**) | **Queue commit coalescing**: `__consumer_offsets` per-commit re-fold eliminated — Commit advances `foldedHWM` directly (local cache == post-append log); `refreshIfMoved` re-folds only on externally-driven HWM movement (replicated apply), preserving read-through; catch-up fold at commit time closes the stale-cache regression window across nodes. Acceptance tests pin all four properties (`internal/groups/offset_store_test.go`); profile had `groups.fold` = 53% CPU | **mandatory (storage-adjacent)** — approved |
| 4 (**delivered 2026-11-13 — measured with an honest negative result; storage review approved) | **Internal-topic flush window (opt-in)**: `-internal-flush-window`+`-internal-max-batch-bytes` (default `0`) window-batch **only** `__consumer_offsets` + `__queue_attempts`; `__audit`/`__api_keys`/`__federation*` never window. Startup warning names the two invariant amendments. Measured: sequential consumers are **slower** with it (103 vs 192 deliveries/s — window can't batch sequential ackers), so it's parked as opt-in; the real queue lever is batched ack (see notes) | **mandatory (storage)** — approved |
| 5 (**delivered 2026-11-13, API review approved**) | **Batch ack (`AckBatch`)**: settle up to 500 deliveries in one RPC; one contiguous-advance commit per partition per batch (vs one per Ack); unknown/expired ids tolerated and counted; one queue-lock hold per batch; idempotent no-op commits skipped. Measured durable drain loop: **376 deliveries/s vs 196 with per-message Ack (~1.9×)**; claim-side attempts fsync remains the floor | API review — approved |
| 6 (**delivered 2026-11-13, storage-adjacent review approved — user granted autonomous continuation) | **Batch claim (attempts amortization)**: pull claims write all `__queue_attempts` records in ONE fsync via `partitionLog.AppendBatch` with pre-batch rollback on failure; pull returns nothing delivered on batch failure; strict at-least-once preserved. Measured durable drain: per-message Ack 347→347; AckBatch durable drain **2075 deliveries/s** (was 376 post-slice-5, 192 pre-slice-3) | **mandatory (storage-adjacent)** — reviewed by user in session |
| 7 (pending cluster GA plan) | **Cluster-mode throughput**: node-count multiplication math revisited with real per-node numbers; cluster mode out of experimental status (dynamic membership, rebalance/drain) — separate plan (`008-cluster-ga.md`), out of scope here | storage + quorum review |
| 8 (**delivered 2026-12-01, mandatory storage review approved**) | **Group commit default-on**: `-flush-window` flag default flipped from `0` (fsync-per-append) to `2ms`; `-flush-window=0` opts out to fsync-per-append; `-max-batch-bytes` default `1048576` now applies whenever a window is active. Internal topics keep the opt-in internal window (`-internal-flush-window`, default `0`). Daemon now wires `broker.WithFlushWindow(2ms, 1 MiB)` by default; broker/library default (`flushWindow == 0`) unchanged (explicit opt-in semantics for in-process brokers). Measured (2026-12-01): durable produce **~192k msg/s** (default windowed) vs **~350 msg/s** (fsync-per-append opt-out). | **mandatory (storage)** — approved |

## Slice details

### Slice 1 — group commit / flush window

- `internal/log.FileLog`: when `flush-window == 0` (default) behavior is byte-for-byte unchanged (existing tests must pass unmodified). When `> 0`: `Append` stages the encoded frame in memory and blocks the caller on the window's flush; the flusher (goroutine, ticker = `-flush-window`, plus size trigger) writes staged frames in order, rolls segments per existing rules, fsyncs, assigns contiguous offsets in staging order, then unblocks all batch producers.
- Failure semantics: fsync failure ⇒ truncate all segments touched by the flushing batch to their pre-flush positions (delete any segment the flush created) ⇒ produce errors for the whole window (no partial acks); rollback failure ⇒ poison fail-closed (appends refused, flushed data readable).
- Memory bounded by `-max-batch-bytes` per partition window.
- HighWatermark() semantics unchanged: unflushed staged frames never exist on disk, so invariant 2 holds by construction (see ADR-014 "Refinements on acceptance").
- Property tests first (ADR-014 list): ack⇒durable (reopen after kill -9), no-ack⇒no-visibility, atomic window visibility, flush-time monotonic allocation, fetch-never-past-watermark during concurrent flush, internal-topic behavior decided by evidence.
- Storage review mandatory. Default stays `-flush-window=0` through at least one release; release notes call the feature out. No headline number in docs until measured.

### Slice 2 — producer batching (delivered, API review approved)

- `ProduceBatch{topic, repeated records}` RPC — one call per batch instead of one call per record; hard cap 500 records per call; `INVALID_ARGUMENT` on empty topic, empty batch, or >500 records.
- Not atomic: records are produced in request order; a failure mid-batch stops the call — records before it are durable, records after are not; retry re-produces the whole batch; retries may duplicate earlier records at new offsets (at-least-once, same as every other path).
- CLI: `firn-cli produce --topic T --batch-file events.jsonl` — JSONL (`{"key": "...", "value": "..."}` per line, `key` optional/absent for round-robin, `-` reads stdin), auto-chunked to 500-record calls. SDK: `firngo.ProduceBatch(ctx, topic, []firngo.KeyValue{...})` returning `[]firngo.BatchResult` (partition + offset per record).
- Exactly one user-visible storage-semantics consideration: offsets within a batch are contiguous per partition.

### Slice 3 — queue commit re-fold (delivered, storage-adjacent review approved)

- `internal/groups/offset_store.go`: `Commit` now (a) refreshes the cache when the log moved externally (a replicated apply — closes the stale-cache monotonic-commit window across nodes), then (b) appends and sets `foldedHWM = inner.HighWatermark()` so the next `Get` needs no re-fold. `refreshIfMoved` only re-folds when HWM advanced beyond what we folded — in practice: only after another node's write, which it otherwise couldn't see.
- Acceptance tests (`internal/groups/offset_store_test.go`): no re-fold over 500 local commits; exactly one catch-up fold when a replicated record lands between local commits; exactly one fold when a commit follows an external write; fold equivalence (incremental vs reopened full fold).
- Benchmark: `BenchmarkCommitOffsetScaling` — commit cost now flat (~2.6 ms, fsync-bound) regardless of log length, vs O(N²) before. `bench/` queue pull+ack: ~744k deliveries/s (~17× the pre-fix number, though the small-N bench under-represents the scaling win).
- Storage-adjacent review required; not merged.



### Slice 5 — batch ack (`AckBatch`)

- `AckBatch{queue, repeated string delivery_ids}` RPC; hard cap 500 ids per call; response `{acked, unknown}` counts — unknown/expired ids are tolerated and counted, never fail the batch (crash-safe retries).
- One queue-lock hold for the whole batch; `pending` entries are deleted inline; per partition, the contiguous committed-offset advance happens once per batch (vs once per Ack); `__queue_attempts` unchanged (claim-time fsyncs remain — batching claims is a separate slice, deliberately not conflated here).
- Error contract mirrors Ack: `ErrQueueNotFound` → NotFound, fenced/federated → FailedPrecondition, empty/oversize → InvalidArgument, `ErrNotAQueue` → InvalidArgument.
- Tests first (queue unit + gRPC + SDK round trip), measurement in `bench/baseline.md` with durable queue traffic; default stays per-message Ack — AckBatch is additive API.

### Slice 5 — batch ack (`AckBatch`, delivered, API review approved)

- `AckBatch{queue, repeated string delivery_ids}` RPC — one call settles up to 500 ids; unknown/expired ids are tolerated and counted (response `acked`/`unknown`), never fail the batch; error contract mirrors Ack (`NOT_FOUND` queue / `INVALID_ARGUMENT` empty-or-oversize/wrong mode / `FAILED_PRECONDITION` passive-federated).
- One queue-lock hold for the batch; pending entries dropped inline; per partition the contiguous committed-offset advance and its commit happen once per batch (vs one per Ack); no-op commits skipped (monotonicity still enforced by the coordinator); `__queue_attempts` claim-time fsyncs untouched (claim batching deliberately not conflated here — next candidate).
- SDK: `firngo.Pull` / `Ack` / `AckBatch` added (previously missing from the SDK). CLI unchanged.
- Measured: durable pull+ack drain loop, 400 records — **376 deliveries/s with AckBatch vs 196 with per-message Ack** (Apple M3 Pro; internal-window off).

### Slice 6 — batch claim (attempts amortization)

- Problem: every claimed delivery pays one `__queue_attempts` fsync inside `Manager.pull`'s inner loop (plus the ack-side savings from slices 3+5). A pull of 10 messages pays ~26 ms in attempt-record fsyncs alone.
- Design: claim loop becomes two-phase. Phase 1 (no I/O): validate attempt budget, decide DLQ diversion, collect `(partition, offset)` claim plans + attempt records. Phase 2: one `partitionLog.AppendBatch` call that writes all attempt frames in order and fsyncs **once**; on failure the touched segments roll back (same truncation contract as the flush path) and the pull returns an error with nothing delivered or pending.
- New `partitionLog.AppendBatch(records []AttemptRecord) ([]int64, error)` on `FileLog` (write frames + one fsync + roll machinery shared with `Append`) and `MemLog` (all in memory). Per-frame digest/index/hwm updated by the same `appendLockedFrame` path — no format change, no offsets reused.
- Failed-attempt batches update nothing (no delivery registration, no pending state); callers retry the pull — strict at-least-once preserved. DLQ diverters are untouched (rare path, keeps their own fsyncs).
- Ledger kept sequential per partition; offsets allocated contiguously per frame as today. Tests first; benchmark before/after on `bench/queue_bench`-class durable pull loop.
- Does not touch `..__consumer_offsets`, audit, `__api_keys`, `__federation*`, or any retention/compaction path.

### Slice 6 — batch claim (attempts amortization, delivered; autonomous continuation)

- `partitionLog.AppendBatch([]BatchRecord)` on FileLog (write frames in order, roll segments per existing rules, one fsync at batch end, rollback to pre-batch positions on failure — same contract as the ADR-014 flush) and MemLog (all in memory). AttemptStore `PutBatch` routes the whole pull's attempt records in one call.
- Pull became two-phase: collect claim plans (no I/O) → one `attempts.PutBatch` (one fsync) → register deliveries. Failed batch ⇒ nothing delivered, nothing pending, no attempt counts moved; caller retries — strict at-least-once preserved.
- DLQ diversion paths keep their existing dedicated fsyncs (rare path, out of scope).
- Measured durable pull+ack drain: per-message Ack 196 → **347** deliveries/s (pre-slice-6 baseline); **AckBatch drain: 376 → 2075 deliveries/s** (~5.5×).
- Acceptance tests in `internal/queue/claimbatch_test.go`.

### Slice 4 — internal flush windows (opt-in; honest negative result)

- `-internal-flush-window` (default `0`) + `-internal-max-batch-bytes` (default 1 MiB): applies ADR-014 windows to **`__consumer_offsets` and `__queue_attempts` only**. `__audit`, `__api_keys`, `__federation_*` never window (invariant untouched).
- Invariants amended (ADR-003): with the flag, committed offsets may rewind up to the window on hard crash (redelivery; at-least-once preserved); DLQ-after-3 may trigger late (delivery-attempt counts may be lost). Flag-off preserves both invariants verbatim.
- **Measured verdict — do not enable for sequential consumers.** Same machine, same drain loop, 400 durable messages: window-off **192 deliveries/s**, window-on **104 deliveries/s** — sequential ackers can't accumulate a window, so they pay the timer latency with zero batching benefit. The two fsyncs per message (attempts + contiguous-ack commit) remain the floor for sequential ack traffic.
- The honest lever for queue throughput is a **batch ack** (`AckBatch`): one window flush would amortize both fsyncs over N deliveries — candidate for the next slice, pending measurement.
- Clean-close durability covered by `TestInternalFlushWindowCommitSurvivesCleanReopen` (commit → Close → reopen → offset intact).



### Slice 8 — group commit default-on (delivered 2026-12-01; mandatory storage review approved)

- Change: `-flush-window` flag default flipped from `0` (fsync-per-append) to `2ms`; `-flush-window=0` opts out to fsync-per-append; `-max-batch-bytes` default `1048576` applies whenever a window is active (i.e., unless opted out).
- Internal topics (`__consumer_offsets`, `__queue_attempts`) keep the opt-in internal window (`-internal-flush-window`, default `0`) — unchanged by this slice. `__audit`/`__api_keys`/`__federation*` remain fsync-per-append.
- Daemon wiring: broker options now always include `broker.WithFlushWindow(*flushWindow, *maxBatchBytes)` when the flag parses positive (the new default); the broker/library default (`flushWindow == 0`) is unchanged so in-process brokers and tests keep explicit semantics.
- Measured (2026-12-01, Apple M3 Pro; `BenchmarkProduceFlushWindow`, `-benchtime=3s`): durable produce **~192,507 msg/s** (2 ms window, 1 MiB cap, 256 B payloads) vs **~350 msg/s** on the fsync-per-append opt-out path.

### Slice 8 — follow-ups (delivered 2026-12-01)

- Startup logging: group-commit loss-window note moved from WARN-per-boot to an Info line describing the effective window (it is now the default, not an opt-in).
- **Review gate: mandatory (storage) — approved.** The default flip changes the shipped durability posture (ADR-003/ADR-004 default → ADR-014 window); ADR-005/ADR-014 amendments landed with this slice, and the storage review of the default flip is approved (2026-12-01 session).



## Open items

- Cluster-mode placement/scale-out is tracked in plan 008 (not yet written).
- **Group-commit interaction with `SealIfOlderThan`: RESOLVED 2026-12-01** — implemented (seal path flushes staged window batches before rolling the segment; `SealIfOlderThan` → `flushLocked`) and pinned by `TestFlushWindowSealFlushesPendingBeforeSeal` in `internal/log/window_test.go`.
- Window metrics (`firn_flush_window_records`, `firn_flush_window_bytes`, `firn_flush_window_wait_seconds`, `firn_flush_failures_total`) shipped with slice 1 (`internal/metrics`); alerting on fsync failure noted there.
