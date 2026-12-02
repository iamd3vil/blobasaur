# Blobasaur TLA+ Specifications

Formal models of Blobasaur's concurrency and distributed protocols, checked with [everystate](https://github.com/mattzcarey/everystate) (a Rust TLC-compatible TLA+ model checker).

## 1. `AsyncWrite.tla`

Models the `async_write = true` read/write/expiry path across `src/server.rs` and `src/shard_manager.rs`:

- **Inflight cache & tokens**: `Pending::Value { data, expires_at, token }`, `Pending::Deleted(token)`, `queue_pending`, and token-checked `clear_pending_entries`.
- **Key locks**: `state.key_locks` acquired by `DEL` and `EXPIRE` (not by `SET`, `GET`, or `TTL`).
- **Sync `EXPIRE` coordination**:
  - `queue_expire` atomic enqueue-time cache updates (`AllowExpireInflightUpdate`).
  - `conflicts_with_async_in_batch` per-key batch barrier (`AllowExpireBatchBarrier`), for `EXPIRE` and `HEXPIRE` (see "Hash fields" below).
- **Two-phase batch commit**: separates SQLite `tx.commit()` (`WriterCommitBatch`) from `clear_pending_entries` + sync responder replies (`WriterClearAndReply`), exposing the visibility window behind #65.
- **Logical clock (`now`) & expiry**: checks `GET`, `TTL`, `DEL`, `SET ... EX`, and `EXPIRE` across clock ticks.
- **Background expiry cleanup & cached key count**: `CleanupExpired` (`delete_expired` skipping inflight keys) and `keyCount` (`shard_key_counts`, updated from per-batch `rows_affected` deltas only after commit and decremented per cleanup chunk).
- **Graceful shutdown drain**: `TriggerShutdown` + draining `queue` and `deferred` before `WriterStop`.
- **Hash fields**: each field is an entry `ns:field` in `Fields`, with the same inflight cache, queue, and batches as a key (`inflight_hcache`). An async `HSET` or `HSETEX` is a `SetAsync` op, and an async `HDEL` is a `DelAsync` op.
  - `HSET`, `HSETEX`, and `HDEL` hold the field's lock from the existence check (`hash_field_live`) to the queue step. `HSETEX` covers `FNX`/`FXX`, a deadline (a deadline in the past deletes the field), and `KEEPTTL` (`hash_field_live_expires_at`).
  - `HEXPIRE` (and `HEXPIREAT`) holds the field's lock until the writer replies, as `EXPIRE` does. It does not update the cache, so it linearizes when it commits, and the batch barrier holds it back from a batch with an async write to the same field. The spec checks its reply code (`-2`, `0`, `1`, `2`) with `NX`/`XX`/`GT`/`LT`.
  - `HGET` and `HEXISTS` use the two-step read of `GET` on the field.

### Properties verified
- **Safety**: `TypeOK`, `Linearizable` (refinement proof via ghost `absDb` + per-read LP window), `KeyCountAccurate` (`keyCount >= 0` and equals SQLite stored-row count), `QuiescentConsistency`, `LockSafety`, deadlock freedom.
- **Liveness**: `PendingOpEventuallyCommits`, `ExpireEventuallyReplies` (`EXPIRE` and `HEXPIRE`), `ShutdownEventuallyDrains`.

## 2. `ClusterGossip.tla`

Models Blobasaur's cluster routing and Chitchat gossip protocol (`src/cluster.rs`):

- **Slot ownership & handoff**: `local_slots` mutated via `DELSLOTS` / `ADDSLOTS` and published via `update_gossip_data()`.
- **Chitchat anti-entropy & eviction**: versioned `node_info` propagation between reachable live peers, dead/partitioned peer eviction, and periodic `gossip_task` updates to `self.nodes`.
- **Routing (`route_slot`)**: `Local` vs `MOVED` vs `Unserved` (`CLUSTERDOWN`).
- **Faults & recovery**: node crashes/restarts and network partitions/heals.

### Properties verified
- **Safety**: `TypeOK`, `SingleSlotOwner`, `NoOrphanedWrites` (#35), `NoSelfRedirect`, deadlock freedom.
- **Liveness**: `GossipEventuallyConverges` (`<>[]TopologyConverged`), `RoutingEventuallyAccurate` (`<>[]RoutingAccurate`).

## 3. Trace validation: `AsyncWriteTrace.tla`

The model checks above prove properties of the spec. They do not prove that the spec agrees with the code. Trace validation checks this. It records what the real server does and makes sure that the spec can explain each step. If the code changes and the spec does not, the trace check fails.

How it works:

1. `tests/trace_validation_test.rs` starts a real server with `async_write = true`, one shard, and a manual clock (`src/clock.rs`). Clients send random commands:
   - on keys: `SET`, `SET ... EX`, `DEL` (one or two keys), `EXPIRE`, `GET`, and `TTL`;
   - on the fields of the hash `h`: `HSET`, `HSETEX` (with `FNX`/`FXX`, and `EX` or `KEEPTTL`), `HDEL`, `HEXPIRE` (with `NX`/`XX`/`GT`/`LT`), `HGET`, and `HEXISTS`.

   The test ticks the clock 4 times and pauses the clients after each tick, so that the cleanup task can delete expired rows. In rounds 1 and 3, the tick races with the clients. In rounds 2 and 4, the tick comes during the pause, and just before it the test writes one key and one field that expire at the tick. So each run deletes expired keys and fields. Then the test shuts the server down. Each test is one scenario (see below).
2. With the `trace-validation` Cargo feature, the server records an event for each action that `AsyncWrite.tla` models (`src/trace.rs`). Each event is recorded in a critical section under one global lock, so the order of the events is the order of the actions. Each event also records what the code observed: cache hits, read values, TTL replies, existence checks, `KEEPTTL` deadlines, `EXPIRE` and `HEXPIRE` replies, the ops in each batch, and the key count after each commit. At the end, the test records the rows in SQLite.
3. The test writes the trace as `TraceLog` in the TLA+ module `AsyncWriteTraceData.tla`. The module also defines the constants of the run (`TraceKeys`, `TraceFields`, `TraceClients`, `TraceMaxTime`, `TraceBatchSize`, `TraceInitVal`), and the cfg reads them with `<-`. So one cfg serves all scenarios.
4. `AsyncWriteTrace.tla` extends `AsyncWrite.tla`. Each step consumes one event, and must be the action that the event names, with the same parameters and the same observed results. It also checks the safety invariants of `AsyncWrite.tla` along the trace.

Results:

- **Accepted**: the checker reports `Invariant TraceIncomplete is violated`. This is the expected result: one behavior of the spec consumed all events.
- **Rejected**: the checker reports `Deadlock reached`. The spec cannot explain the next event. `check.sh` prints that event and the events before it. The code and the spec disagree at that point, so one of them drifted.
- **Other violation**: the code did something that the spec says is unsafe, for example a read that is not linearizable.

### Scenarios

Each scenario has one more client: the test's own client, which writes the expiring rows (and, in `stop-under-load`, the last writes).

| Scenario | Clients, keys, fields | Batches | What it covers |
| --- | --- | --- | --- |
| `hash` | 3, no keys, `f1` `f2` | 3 ops, 3 ms | Only hash commands: small batches with ops on the same field, `HEXPIRE`s held back by the batch barrier |
| `mixed` | 3, `k1` `k2`, `f1` `f2` | 3 ops, 3 ms | Small batches with ops on the same key or field, batch barrier |
| `unbatched` | 3, `k1` `k2`, `f1` `f2` | 1 op, 0 ms | Each op commits alone |
| `wide` | 4, `k1` `k2` `k3`, `f1` `f2` `f3` | 8 ops, 10 ms | More clients, keys, and fields, large batches, many deferred `EXPIRE`s and `HEXPIRE`s |
| `stop-under-load` | 3, `k1` `k2`, `f1` `f2` | 256 ops, 3 s | The server stops while clients still send commands. No `EXPIRE` or `HEXPIRE`, so a batch waits 3 s. The test sends one last `SET` and `HSET` and stops the server, so the writer commits a batch after `TriggerShutdown` (the drain). |
| `writer-outage` | 3, `k1` `k2`, `f1` `f2` | 3 ops, 3 ms | In each round, another connection holds the SQLite write lock for 300 ms, and the busy timeout is 50 ms. `BEGIN IMMEDIATE` fails, so batches fail (`FailBatch`), as in the #64 reproduction. |

`writer-outage` uses `AsyncWriteTrace_LostWrites.cfg`. A failed batch drops async writes that the server already acknowledged (#64, still open). The spec reports this as a violation of `Linearizable` and `QuiescentConsistency`, so that cfg does not check those two invariants. It still checks each step: the cache is cleared, `EXPIRE` and `HEXPIRE` get an error, and the key count does not change. With `AsyncWriteTrace.cfg`, a `writer-outage` trace fails with `QuiescentConsistency`: the trace of the real server shows #64.

Each scenario also asserts that it covered its case: `stop-under-load` must commit after `TriggerShutdown`, `writer-outage` must have a `FailBatch`, and `hash` must queue a set, a delete, an `HEXPIRE`, a `KEEPTTL` read, and an `HEXISTS`. Each scenario with a batch timeout shorter than the pause must delete an expired key and an expired field.

### Negative fixtures

`check.sh trace` checks that the spec rejects each known-bad trace in `specs/trace-fixtures/`, so a broken trace spec cannot accept everything:

- `StaleRead.tla`: a `GET` returns a stale value from SQLite.
- `KeyCountDrift.tla`: a `SET` over an existing key increments the key count.
- `HashBarrier.tla`: an `HEXPIRE` commits in the same batch as an async `HSET` of its field (no batch barrier).

The hooks are compiled only with the `trace-validation` feature. Without it, `trace::step()` and `Step::emit` are empty and compile away. Do not enable the feature in a release build: it puts all modeled actions under one global lock.

### Limits

- The trace covers only what the scenarios do: one shard, one hash, and no `EXISTS`, sync writes, vacuum, compression, or failed commits after `BEGIN` succeeded. The clients send `HSETEX` with `EX` only (not `PX`, `EXAT`, or `PXAT`) and `HEXPIRE` (not `HEXPIREAT`). These use the same code after the deadline is resolved. An action that the spec does not model is recorded as `Unmodeled`, and the test fails.
- The spec models a multi-key `DEL` as a single-key `DEL` per key by the same client. It does not check the reply count.
- The spec models `HSETEX` and `HEXPIRE` with one field. With more fields, the hook records `Unmodeled`.
- A hash write's reply (`HSET` added, `HDEL` deleted, `HSETEX` `FNX`/`FXX`) can report the existence of the field at any time from its check to its queue step, as for `DEL`. In that time, only a clock tick can change the field, because the command holds the field's lock.
- `HSETEX` compares its deadline with the clock after its checks. A tick between that comparison and the queue step makes it queue a value that has already expired. The spec allows this. `HSETEX ... KEEPTTL` can also read a deadline that passes before the queue step; the spec accepts the deadline that the field had when the command read it.
- Each state of the spec holds the whole queue. A long queue makes the check slow, so keep batches small, or the clients slow (as in `stop-under-load`).
- The spec's `queue` also holds ops that the writer has taken from the channel but not committed. So `QueueCap` in `AsyncWriteTrace.cfg` is large, and the trace does not check backpressure.
- A trace is one random run. Each run uses a new seed. To replay a run, set `BLOBASAUR_TRACE_SEED` to the seed that the test prints. The thread schedule can still differ.
- The client names in the trace (`c1`, `c2`, ...) are in order of each client's first event. They are not the same as the client numbers in the values (`c3-1`).

### When you change the code or the spec

- If you change an action that `AsyncWrite.tla` models, update its hook in `src/trace.rs` and its step in `AsyncWriteTrace.tla`.
- To add a scenario, add a test in `tests/trace_validation_test.rs` that calls `record`. `check.sh trace` checks every scenario that the tests write. If it needs a different cfg, add it to the `case` in `run_trace`.
- Lock order for the trace lock: key locks, then a write-queue permit, then the trace lock, then a moka per-key lock or the writer connection. If you add a hook, keep this order. Otherwise the test can deadlock.

## Configs

| Spec | Config | Purpose | Expected |
| --- | --- | --- | --- |
| `AsyncWrite.tla` | `AsyncWrite.cfg` | Full async path (`queue_expire` + batch barrier) — safety + liveness | Pass |
| `AsyncWrite.tla` | `AsyncWrite_BarrierOnly.cfg` | Batch-barrier-only path for keys (finite-TTL `EXPIRE`) — safety + liveness | Pass |
| `AsyncWrite.tla` | `AsyncWrite_Bug65.cfg` | Disables `EXPIRE` inflight update & batch barrier | Fails `Linearizable` (#65) |
| `AsyncWrite.tla` | `AsyncWrite_Bug64.cfg` | Enables `BEGIN`/`COMMIT` failure dropping async ops | Fails `Linearizable` (#64) |
| `AsyncWrite.tla` | `AsyncWrite_BugKeyCountRollback.cfg` | Applies `batch_delta` on a failed/rolled-back batch | Fails `KeyCountAccurate` |
| `AsyncWrite.tla` | `AsyncWrite_BugCleanupInflight.cfg` | Disables inflight-cache skip in `delete_expired` | Fails `Linearizable` |
| `AsyncWrite.tla` | `AsyncWrite_Hash.cfg` | One hash field: `HSET`, `HSETEX` (`FNX`/`FXX`, deadline, `KEEPTTL`), `HDEL`, `HEXPIRE` (`NX`/`XX`/`GT`/`LT`), `HGET`, `HEXISTS` — safety + liveness | Pass |
| `AsyncWrite.tla` | `AsyncWrite_HashBugBarrier.cfg` | Same, without the batch barrier for `HEXPIRE` | Fails `Linearizable` |
| `ClusterGossip.tla` | `ClusterGossip.cfg` | 3-node cluster with crashes, partitions, slot handoffs — safety + liveness | Pass |
| `ClusterGossip.tla` | `ClusterGossip_Bug35.cfg` | Enables pre-#35 local fallback on unserved slots | Fails `NoOrphanedWrites` (#35) |
| `ClusterGossip.tla` | `ClusterGossip_BugPublishRace.cfg` | Enables unlocked `update_gossip_data()` race (`src/cluster.rs:573-628`) | Fails `GossipEventuallyConverges` |
| `AsyncWriteTrace.tla` | `AsyncWriteTrace.cfg` + a recorded trace | Checks a trace of the real server against `AsyncWrite.tla` (all scenarios but `writer-outage`) | Accepted (`TraceIncomplete` violated) |
| `AsyncWriteTrace.tla` | `AsyncWriteTrace_LostWrites.cfg` + the `writer-outage` trace | Same, for failed batches; skips `Linearizable` and `QuiescentConsistency` (#64) | Accepted (`TraceIncomplete` violated) |
| `AsyncWriteTrace.tla` | `AsyncWriteTrace.cfg` + `trace-fixtures/*.tla` | Known-bad traces: stale `GET`, key count drift, no `HEXPIRE` batch barrier | Rejected (`Deadlock reached`) |

## Running locally

Uses `everystate` by default with no Java runtime required, caching the binary in `~/.cache/everystate/v0.4.2/everystate` (or using `$EVERYSTATE_BIN` if set):

```bash
./specs/check.sh             # every suite
./specs/check.sh async-hash  # only the hash model check
./specs/check.sh trace       # only trace validation (needs cargo)
```

Set `CHECKER=tlc` to run with Java TLC instead (requires Java 11+, cached at `~/.cache/tla2tools/tla2tools.jar` or `$TLA2TOOLS_JAR`), which supports disk-backed queues for larger state spaces.
