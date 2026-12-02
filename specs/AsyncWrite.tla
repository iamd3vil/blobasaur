---------------------------- MODULE AsyncWrite ----------------------------
(*
 * TLA+ specification of Blobasaur's async_write path:
 *   - inflight_cache with per-write tokens (src/shard_manager.rs: Pending, queue_pending, clear_pending_entries)
 *   - key_locks for DEL and EXPIRE (src/server.rs: del_reply, expire_reply)
 *   - queue_expire atomic enqueue-time cache updates (src/shard_manager.rs: queue_expire)
 *   - shard_writer_task batching, conflicts_with_async_in_batch barrier, two-phase
 *     commit -> clear_pending_entries window, batch failure mode, and shutdown drain
 *   - GET and TTL two-step read paths (inflight_cache first, then SQLite WAL)
 *   - Logical clock ticks for expiry consistency (#46, #55, #65)
 *   - Background expiry cleanup (src/shard_manager.rs: delete_expired) and
 *     cached per-shard stored-row count (src/app_state.rs: shard_key_counts)
 *   - Hash fields (src/server.rs: hset_reply, hsetex_reply, hdel_reply,
 *     hexpire_reply, handle_hget, handle_hexists): each field is one "ns:field"
 *     entry in Fields, with the same inflight cache, queue, and batches as a
 *     key. HSET, HSETEX, and HDEL hold the field's lock from their check to
 *     their queue step. HEXPIRE holds it until its reply, as EXPIRE does.
 *
 * Properties checked:
 *   Safety:
 *     - TypeOK
 *     - Linearizable (Herlihy & Wing refinement proof via ghost absDb + per-read LP window)
 *     - QuiescentConsistency (when idle & empty, cache is empty and db matches absDb)
 *     - LockSafety (keyLock only held by clients in DEL/EXPIRE or a hash write)
 *     - KeyCountAccurate (cached keyCount always equals SQLite stored-row count, >= 0)
 *   Liveness (under weak fairness on writer and in-progress client steps):
 *     - ExpireEventuallyReplies (EXPIRE and HEXPIRE)
 *     - PendingOpEventuallyCommits
 *     - ShutdownEventuallyDrains
 *
 * Negative configs prove the model catches real bugs:
 *   - AsyncWrite_Bug65.cfg: AllowExpireInflightUpdate = FALSE, AllowExpireBatchBarrier = FALSE -> #65
 *   - AsyncWrite_Bug64.cfg: AllowBatchFailure = TRUE -> #64
 *   - AsyncWrite_BugKeyCountRollback.cfg: AllowBatchFailure = TRUE, ApplyDeltaOnFailure = TRUE -> key_count drift
 *   - AsyncWrite_BugCleanupInflight.cfg: EnableCleanup = TRUE, CleanupSkipsInflight = FALSE -> stale NIL read
 *   - AsyncWrite_HashBugBarrier.cfg: AllowExpireBatchBarrier = FALSE with hash fields -> stale HGET
 *)

EXTENDS Integers, Sequences, FiniteSets, TLC

CONSTANTS
    Keys,                       \* Set of keys, e.g. {"k1"}
    Fields,                     \* Set of hash fields as "ns:field", e.g. {"h:f1"}; disjoint from Keys
    Values,                     \* Set of client-written values, e.g. {"v1", "v2"}
    InitVal,                    \* Initial committed value for each key, e.g. "v0"
    Clients,                    \* Set of clients, e.g. {"c1", "c2"}
    MaxTime,                    \* Logical clock upper bound, e.g. 1
    BatchSize,                  \* Max ops per SQLite transaction, e.g. 2
    QueueCap,                   \* Shard mpsc channel capacity, e.g. 2
    MaxOps,                     \* Bound on total write ops issued per trace
    AllowExpireInflightUpdate,  \* TRUE = queue_expire updates inflight_cache at enqueue time
    AllowExpireBatchBarrier,    \* TRUE = conflicts_with_async_in_batch splits batch before uncached Expire
    AllowBatchFailure,          \* TRUE = writer can fail BEGIN/COMMIT and drop async ops (#64)
    ExpireUpdatesFiniteTtl,     \* TRUE = queue_expire replaces finite-TTL SET on EXPIRE 0 (Bug A on 303b939)
    ReadTsAfterCacheMiss,       \* TRUE = GET/TTL/DEL read Utc::now() after cache miss (Bug B on 303b939)
    EnableCleanup,              \* TRUE = background shard_cleanup_task deletes expired rows
    CleanupSkipsInflight,       \* TRUE = delete_expired skips keys present in inflight_cache
    ApplyDeltaOnFailure         \* TRUE = buggy writer applies batch_delta even on failed/rolled-back batch

NIL  == "NIL"
NONE == "NONE"
INF  == MaxTime + 10            \* Sentinel for expires_at = NULL (persistent)

\* Every entry in the DB and the inflight caches: plain keys and hash fields
AllKeys == Keys \cup Fields

EmptyEntry == [val |-> NIL, exp |-> 0]
NoCache    == [kind |-> "None", val |-> NIL, exp |-> 0, tok |-> 0]
NoOp       == [kind |-> "None", key |-> NONE, val |-> NIL, exp |-> 0, cond |-> "none", tok |-> 0, client |-> NONE, lin |-> TRUE]
\* Arguments of a hash write command (HSET, HSETEX, HDEL):
\*   cmd:  "HSET" | "HSETEX" | "HDEL"
\*   cond: "none" | "fnx" | "fxx"          HSETEX FNX / FXX
\*   mode: "none" | "ex" | "keep"          no expiry, a deadline (EX/PX/EXAT/PXAT), KEEPTTL
\*   exp:  the deadline when mode = "ex"
NoOpt      == [cmd |-> "none", cond |-> "none", mode |-> "none", exp |-> 0, val |-> NIL]
IdleClient == [pc |-> "idle", key |-> NONE, allowed |-> {}, expected |-> -1, readTs |-> 0, opt |-> NoOpt]

VARIABLES
    db,             \* [AllKeys -> [val: AllValues, exp: ExpValues]]  Committed SQLite WAL state
    keyCount,       \* Int                                         Cached shard_key_counts[shard]
    cache,          \* [AllKeys -> CacheEntry]                     inflight_cache / inflight_hcache
    queue,          \* Seq(Op)                                     mpsc channel to shard writer
    batch,          \* Seq(Op)                                     Current batch in process_batch
    deferred,       \* Op (NoOp when empty)                        deferred_operation in shard_writer_task
    writerPc,       \* "idle" | "committed" | "stopped"
    keyLock,        \* [AllKeys -> Clients \cup {NONE}]            state.key_locks
    client,         \* [Clients -> ClientRec]
    nextTok,        \* Next monotonically increasing pending token
    opsIssued,      \* Total write ops issued (bounded by MaxOps)
    now,            \* Logical wall clock in 0..MaxTime
    shutdown,       \* CancellationToken for graceful shutdown
    absDb,          \* Ghost: atomic sequential KV state for linearizability refinement
    linViolated     \* Ghost: set TRUE if any client reply violates linearizability

vars == <<db, keyCount, cache, queue, batch, deferred, writerPc, keyLock, client,
          nextTok, opsIssued, now, shutdown, absDb, linViolated>>

\* ---------------------------------------------------------------------------
\* Helpers matching SQLite queries & shard_manager::is_expired
\* ---------------------------------------------------------------------------

HasDeferred == deferred.kind # "None"
HasCache(cEntry) == cEntry.kind # "None"

IsLive(entry, t) ==
    entry.val # NIL /\ (entry.exp = INF \/ entry.exp > t)

ReadVal(entry, t) ==
    IF IsLive(entry, t) THEN entry.val ELSE NIL

ReadTtl(entry, t) ==
    IF ~IsLive(entry, t) THEN -2
    ELSE IF entry.exp = INF THEN -1
    ELSE entry.exp - t

CacheIsLive(cEntry, t) ==
    cEntry.kind = "Val" /\ (cEntry.exp = INF \/ cEntry.exp > t)

CacheReadVal(cEntry, t) ==
    IF CacheIsLive(cEntry, t) THEN cEntry.val ELSE NIL

CacheReadTtl(cEntry, t) ==
    IF ~CacheIsLive(cEntry, t) THEN -2
    ELSE IF cEntry.exp = INF THEN -1
    ELSE cEntry.exp - t

\* Stored SQLite row count (includes expired rows until cleanup deletes them)
StoredRowCount(dState) ==
    Cardinality({k \in AllKeys : dState[k].val # NIL})

\* HEXPIRE's reply for one field at time t (mirrors handle_hexpire_operation):
\* -2 no live field, 0 condition not met, 1 deadline set, 2 field deleted.
\* A persistent field (exp = INF) has an infinite TTL for GT and LT.
HExpireCode(entry, op, t) ==
    IF ~IsLive(entry, t) THEN -2
    ELSE LET cur == entry.exp
             ok  == CASE op.cond = "none" -> TRUE
                      [] op.cond = "NX"   -> cur = INF
                      [] op.cond = "XX"   -> cur # INF
                      [] op.cond = "GT"   -> cur # INF /\ op.exp > cur
                      [] op.cond = "LT"   -> cur = INF \/ op.exp < cur
         IN IF ~ok THEN 0 ELSE IF op.exp <= t THEN 2 ELSE 1

\* The deadline that HSETEX KEEPTTL keeps: a live field's, else none (INF)
KeepExp(entry, t) == IF IsLive(entry, t) THEN entry.exp ELSE INF
CacheKeepExp(cEntry, t) == IF CacheIsLive(cEntry, t) THEN cEntry.exp ELSE INF

\* Row delta produced by a single op inside process_batch (mirrors rows_affected())
\* Note: SetAsync over an expired-but-uncleaned row executes UPDATE (delta 0).
\* Async HSET/HSETEX are SetAsync ops and async HDEL is a DelAsync op.
OpDelta(dState, op, t) ==
    CASE op.kind = "SetAsync" -> IF dState[op.key].val = NIL THEN 1 ELSE 0
      [] op.kind = "DelAsync" -> IF dState[op.key].val # NIL THEN -1 ELSE 0
      [] op.kind = "Expire"   -> 0
      [] op.kind = "HExpire"  -> IF HExpireCode(dState[op.key], op, t) = 2 THEN -1 ELSE 0

\* Apply a single op to a DB state at time t
ApplyOp(state, op, t) ==
    CASE op.kind = "SetAsync" ->
            [state EXCEPT ![op.key] = [val |-> op.val, exp |-> op.exp]]
      [] op.kind = "DelAsync" ->
            [state EXCEPT ![op.key] = EmptyEntry]
      [] op.kind = "Expire" ->
            IF IsLive(state[op.key], t)
            THEN [state EXCEPT ![op.key].exp = op.exp]
            ELSE state
      [] op.kind = "HExpire" ->
            CASE HExpireCode(state[op.key], op, t) = 2 -> [state EXCEPT ![op.key] = EmptyEntry]
              [] HExpireCode(state[op.key], op, t) = 1 -> [state EXCEPT ![op.key].exp = op.exp]
              [] OTHER -> state

\* Whether op conflicts with an earlier async op for the same key in b
\* (mirrors shard_manager::conflicts_with_async_in_batch). An HExpire never
\* updates the cache, so it always splits the batch.
ConflictsWithBatch(b, op) ==
    /\ AllowExpireBatchBarrier
    /\ \/ op.kind = "Expire" /\ op.tok = 0
       \/ op.kind = "HExpire"
    /\ \E i \in 1..Len(b) :
        b[i].kind \in {"SetAsync", "DelAsync"} /\ b[i].key = op.key

\* Sync ops that hold a key lock and wait for the writer's reply
IsSyncExpire(op) == op.kind \in {"Expire", "HExpire"}

\* Clear matching tokens in cache for every op in b
\* (mirrors shard_manager::clear_pending_entries)
ClearCacheForBatch(cMap, b) ==
    [k \in AllKeys |->
        IF HasCache(cMap[k]) /\ \E i \in 1..Len(b) :
            b[i].key = k /\ b[i].tok > 0 /\ b[i].tok = cMap[k].tok
        THEN NoCache
        ELSE cMap[k]]

\* Update in-flight readers' allowed return sets when absDb or now changes.
\* A read spanning [readTs, t] may linearize at readTs (e.g., against an EXPIRE
\* invoked at readTs that commits at t) or at the current wall-clock time t.
UpdateReaders(cMap, newAbs, t) ==
    [c \in Clients |->
        LET rt == cMap[c].readTs IN
        CASE cMap[c].pc = "get_db" ->
                [cMap[c] EXCEPT !.allowed = @ \cup {ReadVal(newAbs[cMap[c].key], rt), ReadVal(newAbs[cMap[c].key], t)}]
          [] cMap[c].pc = "ttl_db" ->
                [cMap[c] EXCEPT !.allowed = @ \cup {ReadTtl(newAbs[cMap[c].key], rt), ReadTtl(newAbs[cMap[c].key], t)}]
          [] cMap[c].pc \in {"del_db", "h_check_db"} ->
                [cMap[c] EXCEPT !.allowed = @ \cup {IsLive(newAbs[cMap[c].key], rt), IsLive(newAbs[cMap[c].key], t)}]
          [] OTHER -> cMap[c]]

\* Linearize any unlinearized Expire ops for key k already queued ahead of a new
\* async write for k (since FIFO execution orders them before the new write).
RECURSIVE LinearizeQueuedExpires(_, _, _, _)
LinearizeQueuedExpires(seq, k, aDb, t) ==
    IF Len(seq) = 0 THEN << <<>>, aDb >>
    ELSE LET h == Head(seq)
             res == IF h.kind = "Expire" /\ h.key = k /\ ~h.lin
                    THEN << [h EXCEPT !.lin = TRUE], ApplyOp(aDb, h, t) >>
                    ELSE << h, aDb >>
             rest == LinearizeQueuedExpires(Tail(seq), k, res[2], t)
         IN << <<res[1]>> \o rest[1], rest[2] >>

UpdateReadersAfterSeq(cMap, oldAbs, newAbs, t) ==
    UpdateReaders(UpdateReaders(cMap, oldAbs, t), newAbs, t)

\* ---------------------------------------------------------------------------
\* Initial State
\* ---------------------------------------------------------------------------

Init ==
    /\ db          = [k \in AllKeys |-> [val |-> InitVal, exp |-> INF]]
    /\ keyCount    = Cardinality(AllKeys)
    /\ cache       = [k \in AllKeys |-> NoCache]
    /\ queue       = <<>>
    /\ batch       = <<>>
    /\ deferred    = NoOp
    /\ writerPc    = "idle"
    /\ keyLock     = [k \in AllKeys |-> NONE]
    /\ client      = [c \in Clients |-> IdleClient]
    /\ nextTok     = 1
    /\ opsIssued   = 0
    /\ now         = 0
    /\ shutdown    = FALSE
    /\ absDb       = [k \in AllKeys |-> [val |-> InitVal, exp |-> INF]]
    /\ linViolated = FALSE

\* ---------------------------------------------------------------------------
\* Client Actions
\* ---------------------------------------------------------------------------

\* SET k v [EX] (async_write = true, src/server.rs:handle_set)
\* Note: SET does not acquire key_locks; queue_pending updates cache & channel atomically.
ClientSet(c, k, v, exp) ==
    /\ ~shutdown
    /\ client[c].pc = "idle"
    /\ opsIssued < MaxOps
    /\ Len(queue) < QueueCap
    /\ LET tok == nextTok
           bLin == LinearizeQueuedExpires(batch, k, absDb, now)
           dLin == IF HasDeferred /\ deferred.kind = "Expire" /\ deferred.key = k /\ ~deferred.lin
                   THEN << [deferred EXCEPT !.lin = TRUE], ApplyOp(bLin[2], deferred, now) >>
                   ELSE << deferred, bLin[2] >>
           qLin == LinearizeQueuedExpires(queue, k, dLin[2], now)
           preAbs == qLin[2]
           newOp  == [kind |-> "SetAsync", key |-> k, val |-> v, exp |-> exp, cond |-> "none", tok |-> tok, client |-> c, lin |-> TRUE]
           newAbs == [preAbs EXCEPT ![k] = [val |-> v, exp |-> exp]]
       IN
       /\ batch'     = bLin[1]
       /\ deferred'  = dLin[1]
       /\ queue'     = Append(qLin[1], newOp)
       /\ cache'     = [cache EXCEPT ![k] = [kind |-> "Val", val |-> v, exp |-> exp, tok |-> tok]]
       /\ nextTok'   = nextTok + 1
       /\ opsIssued' = opsIssued + 1
       /\ absDb'     = newAbs
       /\ client'    = UpdateReadersAfterSeq(client, preAbs, newAbs, now)
       /\ UNCHANGED <<db, keyCount, writerPc, keyLock, now, shutdown, linViolated>>

\* DEL k step 1: acquire key_lock and check inflight_cache (src/server.rs:del_reply)
ClientDelStart(c, k) ==
    /\ ~shutdown
    /\ client[c].pc = "idle"
    /\ keyLock[k] = NONE
    /\ opsIssued < MaxOps
    /\ IF HasCache(cache[k]) THEN
           IF CacheIsLive(cache[k], now) THEN
               /\ keyLock'   = [keyLock EXCEPT ![k] = c]
               /\ opsIssued' = opsIssued + 1
               /\ client'    = [client EXCEPT ![c] = [pc |-> "del_queue", key |-> k,
                                                      allowed |-> {IsLive(absDb[k], now)}, expected |-> -1, readTs |-> now, opt |-> NoOpt]]
               /\ UNCHANGED <<db, keyCount, cache, queue, batch, deferred, writerPc, nextTok,
                              now, shutdown, absDb, linViolated>>
           ELSE
               /\ opsIssued'   = opsIssued + 1
               /\ linViolated' = (linViolated \/ IsLive(absDb[k], now))
               /\ UNCHANGED <<db, keyCount, cache, queue, batch, deferred, writerPc, keyLock,
                              client, nextTok, now, shutdown, absDb>>
       ELSE
           /\ keyLock'   = [keyLock EXCEPT ![k] = c]
           /\ opsIssued' = opsIssued + 1
           /\ client'    = [client EXCEPT ![c] = [pc |-> "del_db", key |-> k,
                                                  allowed |-> {IsLive(absDb[k], now)}, expected |-> -1, readTs |-> now, opt |-> NoOpt]]
           /\ UNCHANGED <<db, keyCount, cache, queue, batch, deferred, writerPc, nextTok,
                          now, shutdown, absDb, linViolated>>

\* DEL k step 2a: check SQLite while holding key_lock
ClientDelDb(c) ==
    /\ client[c].pc = "del_db"
    /\ LET k == client[c].key
           rt == IF ReadTsAfterCacheMiss THEN now ELSE client[c].readTs
           exists == IsLive(db[k], rt)
       IN
       IF exists THEN
           /\ client' = [client EXCEPT ![c].pc = "del_queue",
                                       ![c].allowed = @ \cup {IsLive(absDb[k], rt)}]
           /\ UNCHANGED <<db, keyCount, cache, queue, batch, deferred, writerPc, keyLock,
                          nextTok, opsIssued, now, shutdown, absDb, linViolated>>
       ELSE
           /\ keyLock' = [keyLock EXCEPT ![k] = NONE]
           /\ client'  = [client EXCEPT ![c] = IdleClient]
           /\ linViolated' = (linViolated \/ (FALSE \notin client[c].allowed))
           /\ UNCHANGED <<db, keyCount, cache, queue, batch, deferred, writerPc, nextTok,
                          opsIssued, now, shutdown, absDb>>

\* DEL k step 2b: queue DeleteAsync and release key_lock
ClientDelQueue(c) ==
    /\ client[c].pc = "del_queue"
    /\ LET k == client[c].key IN
       IF shutdown THEN
           /\ keyLock' = [keyLock EXCEPT ![k] = NONE]
           /\ client'  = [client EXCEPT ![c] = IdleClient]
           /\ UNCHANGED <<db, keyCount, cache, queue, batch, deferred, writerPc, nextTok,
                          opsIssued, now, shutdown, absDb, linViolated>>
       ELSE
           /\ Len(queue) < QueueCap
           /\ LET tok == nextTok
                  bLin == LinearizeQueuedExpires(batch, k, absDb, now)
                  dLin == IF HasDeferred /\ deferred.kind = "Expire" /\ deferred.key = k /\ ~deferred.lin
                          THEN << [deferred EXCEPT !.lin = TRUE], ApplyOp(bLin[2], deferred, now) >>
                          ELSE << deferred, bLin[2] >>
                  qLin == LinearizeQueuedExpires(queue, k, dLin[2], now)
                  preAbs == qLin[2]
                  newOp  == [kind |-> "DelAsync", key |-> k, val |-> NIL, exp |-> 0, cond |-> "none", tok |-> tok, client |-> c, lin |-> TRUE]
                  newAbs == [preAbs EXCEPT ![k] = EmptyEntry]
                  updatedClients == UpdateReadersAfterSeq(client, preAbs, newAbs, now)
              IN
              /\ batch'     = bLin[1]
              /\ deferred'  = dLin[1]
              /\ queue'     = Append(qLin[1], newOp)
              /\ cache'     = [cache EXCEPT ![k] = [kind |-> "Del", val |-> NIL, exp |-> 0, tok |-> tok]]
              /\ keyLock'   = [keyLock EXCEPT ![k] = NONE]
              /\ nextTok'   = nextTok + 1
              /\ absDb'     = newAbs
              /\ client'    = [updatedClients EXCEPT ![c] = IdleClient]
              /\ linViolated' = (linViolated \/ (TRUE \notin (client[c].allowed \cup {IsLive(preAbs[k], now)})))
              /\ UNCHANGED <<db, keyCount, writerPc, opsIssued, now, shutdown>>

\* EXPIRE k newExp (sync, holds key_lock until responder replies; src/server.rs:expire_reply)
ClientExpireStart(c, k, newExp) ==
    /\ ~shutdown
    /\ client[c].pc = "idle"
    /\ keyLock[k] = NONE
    /\ opsIssued < MaxOps
    /\ Len(queue) < QueueCap
    /\ LET canUpdateCache ==
            /\ AllowExpireInflightUpdate
            /\ CacheIsLive(cache[k], now)
            /\ (cache[k].exp = INF \/ (ExpireUpdatesFiniteTtl /\ newExp <= now))
           tok == IF canUpdateCache THEN nextTok ELSE 0
           newCache ==
            IF ~canUpdateCache THEN cache
            ELSE IF newExp <= now
                 THEN [cache EXCEPT ![k] = [kind |-> "Del", val |-> NIL, exp |-> 0, tok |-> tok]]
                 ELSE [cache EXCEPT ![k] = [kind |-> "Val", val |-> cache[k].val, exp |-> newExp, tok |-> tok]]
           newAbs ==
            IF canUpdateCache THEN [absDb EXCEPT ![k].exp = newExp] ELSE absDb
           newOp == [kind |-> "Expire", key |-> k, val |-> NIL, exp |-> newExp, cond |-> "none",
                     tok |-> tok, client |-> c, lin |-> canUpdateCache]
           updatedClients ==
            IF canUpdateCache THEN UpdateReaders(client, newAbs, now) ELSE client
       IN
       /\ keyLock'   = [keyLock EXCEPT ![k] = c]
       /\ cache'     = newCache
       /\ queue'     = Append(queue, newOp)
       /\ nextTok'   = IF canUpdateCache THEN nextTok + 1 ELSE nextTok
       /\ opsIssued' = opsIssued + 1
       /\ absDb'     = newAbs
       /\ client'    = [updatedClients EXCEPT ![c] =
                            [pc |-> "expire_wait", key |-> k, allowed |-> {},
                             expected |-> IF canUpdateCache THEN 1 ELSE -1, readTs |-> now, opt |-> NoOpt]]
       /\ UNCHANGED <<db, keyCount, batch, deferred, writerPc, now, shutdown, linViolated>>

\* GET k step 1: check inflight_cache (src/server.rs:handle_get)
ClientGetStart(c, k) ==
    /\ client[c].pc = "idle"
    /\ IF HasCache(cache[k]) THEN
           LET res == CacheReadVal(cache[k], now) IN
           /\ linViolated' = (linViolated \/ (res # ReadVal(absDb[k], now)))
           /\ UNCHANGED <<db, keyCount, cache, queue, batch, deferred, writerPc, keyLock,
                          client, nextTok, opsIssued, now, shutdown, absDb>>
       ELSE
           /\ client' = [client EXCEPT ![c] = [pc |-> "get_db", key |-> k,
                                               allowed |-> {ReadVal(absDb[k], now)}, expected |-> -1, readTs |-> now, opt |-> NoOpt]]
           /\ UNCHANGED <<db, keyCount, cache, queue, batch, deferred, writerPc, keyLock,
                          nextTok, opsIssued, now, shutdown, absDb, linViolated>>

\* GET k step 2: read SQLite after cache miss
ClientGetDb(c) ==
    /\ client[c].pc = "get_db"
    /\ LET rt  == IF ReadTsAfterCacheMiss THEN now ELSE client[c].readTs
           res == ReadVal(db[client[c].key], rt)
       IN
       /\ linViolated' = (linViolated \/ (res \notin client[c].allowed))
       /\ client'      = [client EXCEPT ![c] = IdleClient]
       /\ UNCHANGED <<db, keyCount, cache, queue, batch, deferred, writerPc, keyLock,
                      nextTok, opsIssued, now, shutdown, absDb>>

\* TTL k step 1: check inflight_cache (src/server.rs:handle_ttl)
ClientTtlStart(c, k) ==
    /\ client[c].pc = "idle"
    /\ IF HasCache(cache[k]) THEN
           LET res == CacheReadTtl(cache[k], now) IN
           /\ linViolated' = (linViolated \/ (res # ReadTtl(absDb[k], now)))
           /\ UNCHANGED <<db, keyCount, cache, queue, batch, deferred, writerPc, keyLock,
                          client, nextTok, opsIssued, now, shutdown, absDb>>
       ELSE
           /\ client' = [client EXCEPT ![c] = [pc |-> "ttl_db", key |-> k,
                                               allowed |-> {ReadTtl(absDb[k], now)}, expected |-> -1, readTs |-> now, opt |-> NoOpt]]
           /\ UNCHANGED <<db, keyCount, cache, queue, batch, deferred, writerPc, keyLock,
                          nextTok, opsIssued, now, shutdown, absDb, linViolated>>

\* TTL k step 2: read SQLite after cache miss
ClientTtlDb(c) ==
    /\ client[c].pc = "ttl_db"
    /\ LET rt  == IF ReadTsAfterCacheMiss THEN now ELSE client[c].readTs
           res == ReadTtl(db[client[c].key], rt)
       IN
       /\ linViolated' = (linViolated \/ (res \notin client[c].allowed))
       /\ client'      = [client EXCEPT ![c] = IdleClient]
       /\ UNCHANGED <<db, keyCount, cache, queue, batch, deferred, writerPc, keyLock,
                      nextTok, opsIssued, now, shutdown, absDb>>

\* ---------------------------------------------------------------------------
\* Hash Field Actions (async_write = true, single field per command)
\* ---------------------------------------------------------------------------

\* Whether a hash write checks that the field exists (hash_field_live)
HashNeedsCheck(o) == o.cmd \in {"HSET", "HDEL"} \/ o.cond # "none"

\* Whether a hash write goes on after its check found `existed`
HashProceeds(o, existed) ==
    CASE o.cmd = "HDEL"   -> existed
      [] o.cond = "fnx"   -> ~existed
      [] o.cond = "fxx"   -> existed
      [] OTHER            -> TRUE

\* HSET / HSETEX / HDEL step 1: acquire the field's lock and resolve the
\* HSETEX deadline (src/server.rs: hset_reply, hsetex_reply, hdel_reply)
ClientHashStart(c, f, o) ==
    /\ ~shutdown
    /\ client[c].pc = "idle"
    /\ keyLock[f] = NONE
    /\ opsIssued < MaxOps
    /\ keyLock'   = [keyLock EXCEPT ![f] = c]
    /\ opsIssued' = opsIssued + 1
    /\ client'    = [client EXCEPT ![c] =
                        [pc |-> IF HashNeedsCheck(o) THEN "h_check" ELSE "h_ready",
                         key |-> f, allowed |-> {}, expected |-> -1, readTs |-> now, opt |-> o]]
    /\ UNCHANGED <<db, keyCount, cache, queue, batch, deferred, writerPc, nextTok,
                   now, shutdown, absDb, linViolated>>

\* The check found `existed`. `allowed` holds the existence that a reply may
\* report (as in DEL). If the command stops here, it replies 0 and releases
\* the lock. Otherwise it remembers `existed` in `expected` for its reply.
HashChecked(c, existed, allowed) ==
    LET f == client[c].key IN
    IF HashProceeds(client[c].opt, existed) THEN
        /\ client' = [client EXCEPT ![c].pc = "h_ready",
                                    ![c].allowed = allowed,
                                    ![c].expected = IF existed THEN 1 ELSE 0]
        /\ UNCHANGED <<db, keyCount, cache, queue, batch, deferred, writerPc, keyLock,
                       nextTok, opsIssued, now, shutdown, absDb, linViolated>>
    ELSE
        /\ keyLock'     = [keyLock EXCEPT ![f] = NONE]
        /\ client'      = [client EXCEPT ![c] = IdleClient]
        /\ linViolated' = (linViolated \/ (existed \notin allowed))
        /\ UNCHANGED <<db, keyCount, cache, queue, batch, deferred, writerPc, nextTok,
                       opsIssued, now, shutdown, absDb>>

\* Hash write step 2: check inflight_hcache (hash_field_live)
ClientHashCheck(c) ==
    /\ client[c].pc = "h_check"
    /\ LET f == client[c].key
           allowed == {IsLive(absDb[f], now)}
       IN
       IF HasCache(cache[f]) THEN
           HashChecked(c, CacheIsLive(cache[f], now), allowed)
       ELSE
           /\ client' = [client EXCEPT ![c].pc = "h_check_db",
                                       ![c].allowed = allowed,
                                       ![c].readTs = now]
           /\ UNCHANGED <<db, keyCount, cache, queue, batch, deferred, writerPc, keyLock,
                          nextTok, opsIssued, now, shutdown, absDb, linViolated>>

\* Hash write step 2b: check SQLite after a cache miss, at the check's read_ts
ClientHashCheckDb(c) ==
    /\ client[c].pc = "h_check_db"
    /\ LET rt == IF ReadTsAfterCacheMiss THEN now ELSE client[c].readTs
       IN HashChecked(c, IsLive(db[client[c].key], rt), client[c].allowed)

\* HSETEX KEEPTTL: read the field's live deadline from inflight_hcache
\* (hash_field_live_expires_at). The deadline must be the one of the field at
\* the read: the field's lock blocks every other write to it.
ClientHashKeepTtl(c) ==
    /\ client[c].pc = "h_ready"
    /\ client[c].opt.mode = "keep"
    /\ LET f == client[c].key IN
       IF HasCache(cache[f]) THEN
           LET e == CacheKeepExp(cache[f], now) IN
           /\ client' = [client EXCEPT ![c].pc = "h_set",
                                       ![c].opt.mode = IF e = INF THEN "none" ELSE "ex",
                                       ![c].opt.exp = e]
           /\ linViolated' = (linViolated \/ (e # KeepExp(absDb[f], now)))
           /\ UNCHANGED <<db, keyCount, cache, queue, batch, deferred, writerPc, keyLock,
                          nextTok, opsIssued, now, shutdown, absDb>>
       ELSE
           /\ client' = [client EXCEPT ![c].pc = "h_keep_db", ![c].readTs = now]
           /\ UNCHANGED <<db, keyCount, cache, queue, batch, deferred, writerPc, keyLock,
                          nextTok, opsIssued, now, shutdown, absDb, linViolated>>

\* HSETEX KEEPTTL: read the live deadline from SQLite after a cache miss
ClientHashKeepTtlDb(c) ==
    /\ client[c].pc = "h_keep_db"
    /\ LET f  == client[c].key
           rt == IF ReadTsAfterCacheMiss THEN now ELSE client[c].readTs
           e  == KeepExp(db[f], rt)
       IN
       /\ client' = [client EXCEPT ![c].pc = "h_set",
                                   ![c].opt.mode = IF e = INF THEN "none" ELSE "ex",
                                   ![c].opt.exp = e]
       \* As for GET, the read can linearize at read_ts or now: cleanup can
       \* delete the expired row in between.
       /\ linViolated' = (linViolated \/ (e \notin {KeepExp(absDb[f], rt), KeepExp(absDb[f], now)}))
       /\ UNCHANGED <<db, keyCount, cache, queue, batch, deferred, writerPc, keyLock,
                      nextTok, opsIssued, now, shutdown, absDb>>

\* The writer is gone: the command replies with an error and queues nothing
HashAbort(c) ==
    /\ keyLock' = [keyLock EXCEPT ![client[c].key] = NONE]
    /\ client'  = [client EXCEPT ![c] = IdleClient]
    /\ UNCHANGED <<db, keyCount, cache, queue, batch, deferred, writerPc, nextTok,
                   opsIssued, now, shutdown, absDb, linViolated>>

\* The existence that the command saw (expected = 1 or 0) must be one that
\* the field had during the command, or at its queue step
HashReplyOk(c, f) ==
    \/ client[c].expected = -1
    \/ (client[c].expected = 1) \in (client[c].allowed \cup {IsLive(absDb[f], now)})

\* Hash write last step: queue an async write (HSetAsync / HSetExAsync) and its
\* cache entry, then release the lock. HSET replies "added" from its check.
\* HSETEX checks its deadline after its other steps, so the deadline can pass
\* between that check and this step: then it writes an already-expired value.
ClientHashSet(c) ==
    /\ client[c].pc \in {"h_ready", "h_set"}
    /\ client[c].opt.cmd # "HDEL"
    /\ client[c].pc = "h_ready" => client[c].opt.mode # "keep"
    /\ (client[c].pc = "h_ready" /\ client[c].opt.mode = "ex") => client[c].opt.exp > client[c].readTs
    /\ LET f   == client[c].key
           o   == client[c].opt
           exp == IF o.mode = "ex" THEN o.exp ELSE INF
       IN
       IF shutdown THEN HashAbort(c)
       ELSE
           /\ Len(queue) < QueueCap
           /\ LET tok    == nextTok
                  newOp  == [kind |-> "SetAsync", key |-> f, val |-> o.val, exp |-> exp, cond |-> "none",
                             tok |-> tok, client |-> c, lin |-> TRUE]
                  newAbs == [absDb EXCEPT ![f] = [val |-> o.val, exp |-> exp]]
              IN
              /\ queue'       = Append(queue, newOp)
              /\ cache'       = [cache EXCEPT ![f] = [kind |-> "Val", val |-> o.val, exp |-> exp, tok |-> tok]]
              /\ keyLock'     = [keyLock EXCEPT ![f] = NONE]
              /\ nextTok'     = nextTok + 1
              /\ absDb'       = newAbs
              /\ client'      = [UpdateReaders(client, newAbs, now) EXCEPT ![c] = IdleClient]
              /\ linViolated' = (linViolated \/ ~HashReplyOk(c, f))
              /\ UNCHANGED <<db, keyCount, batch, deferred, writerPc, opsIssued, now, shutdown>>

\* Hash write last step: queue an async delete (HDeleteAsync) and its cache
\* marker, then release the lock. HDEL deletes a field that it found; HSETEX
\* deletes its fields when its deadline has passed (delete_hash_field).
ClientHashDel(c) ==
    /\ client[c].pc = "h_ready"
    /\ \/ client[c].opt.cmd = "HDEL"
       \/ /\ client[c].opt.cmd = "HSETEX"
          /\ client[c].opt.mode = "ex"
          /\ client[c].opt.exp <= now
    /\ LET f == client[c].key IN
       IF shutdown THEN HashAbort(c)
       ELSE
           /\ Len(queue) < QueueCap
           /\ LET tok    == nextTok
                  newOp  == [kind |-> "DelAsync", key |-> f, val |-> NIL, exp |-> 0, cond |-> "none",
                             tok |-> tok, client |-> c, lin |-> TRUE]
                  newAbs == [absDb EXCEPT ![f] = EmptyEntry]
              IN
              /\ queue'       = Append(queue, newOp)
              /\ cache'       = [cache EXCEPT ![f] = [kind |-> "Del", val |-> NIL, exp |-> 0, tok |-> tok]]
              /\ keyLock'     = [keyLock EXCEPT ![f] = NONE]
              /\ nextTok'     = nextTok + 1
              /\ absDb'       = newAbs
              /\ client'      = [UpdateReaders(client, newAbs, now) EXCEPT ![c] = IdleClient]
              /\ linViolated' = (linViolated \/ ~HashReplyOk(c, f))
              /\ UNCHANGED <<db, keyCount, batch, deferred, writerPc, opsIssued, now, shutdown>>

\* HEXPIRE / HEXPIREAT f (sync, holds the field's lock until the writer
\* replies; src/server.rs: hexpire_reply). It never updates inflight_hcache,
\* so it linearizes when it commits (lin = FALSE), and the batch barrier holds
\* it back from a batch with an async write to the same field.
ClientHExpireStart(c, f, newExp, cond) ==
    /\ ~shutdown
    /\ client[c].pc = "idle"
    /\ keyLock[f] = NONE
    /\ opsIssued < MaxOps
    /\ Len(queue) < QueueCap
    /\ keyLock'   = [keyLock EXCEPT ![f] = c]
    /\ queue'     = Append(queue, [kind |-> "HExpire", key |-> f, val |-> NIL, exp |-> newExp, cond |-> cond,
                                   tok |-> 0, client |-> c, lin |-> FALSE])
    /\ opsIssued' = opsIssued + 1
    /\ client'    = [client EXCEPT ![c] = [pc |-> "hexpire_wait", key |-> f, allowed |-> {},
                                           expected |-> -1, readTs |-> now, opt |-> NoOpt]]
    /\ UNCHANGED <<db, keyCount, cache, batch, deferred, writerPc, nextTok, now, shutdown,
                   absDb, linViolated>>

\* ---------------------------------------------------------------------------
\* Shard Writer Actions (src/shard_manager.rs: shard_writer_task + process_batch)
\* ---------------------------------------------------------------------------

RECURSIVE TakeBatch(_, _, _, _)
TakeBatch(b0, q, rem, def) ==
    IF rem = 0 \/ Len(q) = 0 THEN << b0, q, def >>
    ELSE LET h == Head(q) IN
         IF ConflictsWithBatch(b0, h)
         THEN << b0, Tail(q), h >>
         ELSE TakeBatch(Append(b0, h), Tail(q), rem - 1, def)

RECURSIVE CommitBatchGhost(_, _, _, _, _)
CommitBatchGhost(dState, aState, seq, t, cMap) ==
    IF Len(seq) = 0 THEN << dState, aState, FALSE, 0 >>
    ELSE LET op == Head(seq)
             delta  == OpDelta(dState, op, t)
             nextDb == ApplyOp(dState, op, t)
             found  == IF IsLive(dState[op.key], t) THEN 1 ELSE 0
             badReply ==
                \/ /\ op.kind = "Expire"
                   /\ op.tok > 0
                   /\ cMap[op.client].expected # found
                \* HEXPIRE replies from SQLite; it linearizes here, so the
                \* reply must be the one of the atomic state
                \/ /\ op.kind = "HExpire"
                   /\ HExpireCode(dState[op.key], op, t) # HExpireCode(aState[op.key], op, t)
             nextAbs ==
                IF IsSyncExpire(op) /\ ~op.lin
                THEN ApplyOp(aState, op, t)
                ELSE aState
             rest == CommitBatchGhost(nextDb, nextAbs, Tail(seq), t, cMap)
         IN << rest[1], rest[2], badReply \/ rest[3], delta + rest[4] >>

\* Phase 1 of process_batch: form batch, execute tx.commit(), and apply batch_delta to key_count
WriterCommitBatch ==
    /\ writerPc = "idle"
    /\ (HasDeferred \/ Len(queue) > 0)
    /\ LET start == IF HasDeferred
                    THEN << <<deferred>>, queue, BatchSize - 1 >>
                    ELSE << <<Head(queue)>>, Tail(queue), BatchSize - 1 >>
       IN
       \E takeLimit \in 0..start[3] :
           LET formed == TakeBatch(start[1], start[2], takeLimit, NoOp)
               b      == formed[1]
               remQ   == formed[2]
               newDef == formed[3]
               res    == CommitBatchGhost(db, absDb, b, now, client)
               newDb  == res[1]
               newAbs == res[2]
               badExp == res[3]
               delta  == res[4]
           IN
           /\ batch'       = b
           /\ queue'       = remQ
           /\ deferred'    = newDef
           /\ db'          = newDb
           /\ keyCount'    = keyCount + delta
           /\ absDb'       = newAbs
           /\ writerPc'    = "committed"
           /\ client'      = UpdateReaders(client, newAbs, now)
           /\ linViolated' = (linViolated \/ badExp)
           /\ UNCHANGED <<cache, keyLock, nextTok, opsIssued, now, shutdown>>

\* Phase 2 of process_batch: clear_pending_entries + send sync responders
WriterClearAndReply ==
    /\ writerPc = "committed"
    /\ LET expireClients == {batch[i].client : i \in {j \in 1..Len(batch) : IsSyncExpire(batch[j])}}
           expireKeys    == {batch[i].key    : i \in {j \in 1..Len(batch) : IsSyncExpire(batch[j])}}
       IN
       /\ cache'    = ClearCacheForBatch(cache, batch)
       /\ client'   = [c \in Clients |-> IF c \in expireClients THEN IdleClient ELSE client[c]]
       /\ keyLock'  = [k \in AllKeys |-> IF k \in expireKeys THEN NONE ELSE keyLock[k]]
       /\ batch'    = <<>>
       /\ writerPc' = "idle"
       /\ UNCHANGED <<db, keyCount, queue, deferred, nextTok, opsIssued, now, shutdown, absDb, linViolated>>

\* Failed BEGIN, implicit rollback, or failed COMMIT: drops async ops, clears cache, replies ERR.
\* Real code keeps keyCount unchanged; ApplyDeltaOnFailure = TRUE models a broken counter update.
\* Like WriterCommitBatch, the batch can hold fewer ops than BatchSize (batch timeout).
WriterFailBatch ==
    /\ AllowBatchFailure
    /\ writerPc = "idle"
    /\ (HasDeferred \/ Len(queue) > 0)
    /\ LET start == IF HasDeferred
                    THEN << <<deferred>>, queue, BatchSize - 1 >>
                    ELSE << <<Head(queue)>>, Tail(queue), BatchSize - 1 >>
       IN
       \E takeLimit \in 0..start[3] :
           LET formed == TakeBatch(start[1], start[2], takeLimit, NoOp)
               b      == formed[1]
               delta  == CommitBatchGhost(db, absDb, b, now, client)[4]
               expireClients == {b[i].client : i \in {j \in 1..Len(b) : IsSyncExpire(b[j])}}
               expireKeys    == {b[i].key    : i \in {j \in 1..Len(b) : IsSyncExpire(b[j])}}
           IN
           /\ queue'    = formed[2]
           /\ deferred' = formed[3]
           /\ keyCount' = IF ApplyDeltaOnFailure THEN keyCount + delta ELSE keyCount
           /\ cache'    = ClearCacheForBatch(cache, b)
           /\ client'   = [c \in Clients |-> IF c \in expireClients THEN IdleClient ELSE client[c]]
           /\ keyLock'  = [k \in AllKeys |-> IF k \in expireKeys THEN NONE ELSE keyLock[k]]
           /\ UNCHANGED <<db, batch, writerPc, nextTok, opsIssued, now, shutdown, absDb, linViolated>>

\* Background shard_cleanup_task -> delete_expired. It shares the shard's single writer
\* connection, so it never runs inside WriterCommitBatch (the open transaction). It can
\* run in any writer state between steps: process_batch returns the connection before
\* clear_pending_entries, and the cleanup task runs until shutdown aborts it after the
\* writer stops.
CleanupExpired(k) ==
    /\ EnableCleanup
    /\ db[k].val # NIL
    /\ db[k].exp <= now
    /\ (CleanupSkipsInflight => ~HasCache(cache[k]))
    /\ db'       = [db EXCEPT ![k] = EmptyEntry]
    /\ keyCount' = keyCount - 1
    /\ UNCHANGED <<cache, queue, batch, deferred, writerPc, keyLock, client,
                   nextTok, opsIssued, now, shutdown, absDb, linViolated>>

\* ---------------------------------------------------------------------------
\* Clock Tick & Graceful Shutdown
\* ---------------------------------------------------------------------------

Tick ==
    /\ now < MaxTime
    /\ LET nextNow == now + 1 IN
       /\ now'    = nextNow
       /\ client' = UpdateReaders(client, absDb, nextNow)
       /\ UNCHANGED <<db, keyCount, cache, queue, batch, deferred, writerPc, keyLock,
                      nextTok, opsIssued, shutdown, absDb, linViolated>>

TriggerShutdown ==
    /\ ~shutdown
    /\ shutdown' = TRUE
    /\ UNCHANGED <<db, keyCount, cache, queue, batch, deferred, writerPc, keyLock, client,
                   nextTok, opsIssued, now, absDb, linViolated>>

WriterStop ==
    /\ shutdown
    /\ writerPc = "idle"
    /\ Len(queue) = 0
    /\ ~HasDeferred
    /\ writerPc' = "stopped"
    /\ UNCHANGED <<db, keyCount, cache, queue, batch, deferred, keyLock, client,
                   nextTok, opsIssued, now, shutdown, absDb, linViolated>>

\* ---------------------------------------------------------------------------
\* Next-State Relation & Fairness
\* ---------------------------------------------------------------------------

\* Hash write commands that the model checker tries, at time t
HashOps(t) ==
    [cmd: {"HSET"}, cond: {"none"}, mode: {"none"}, exp: {0}, val: Values]
    \cup {[NoOpt EXCEPT !.cmd = "HDEL"]}
    \cup [cmd: {"HSETEX"}, cond: {"none", "fnx", "fxx"}, mode: {"ex"}, exp: {t, t + 1}, val: Values]
    \cup [cmd: {"HSETEX"}, cond: {"none", "fnx", "fxx"}, mode: {"keep"}, exp: {0}, val: Values]

HExpireConds == {"none", "NX", "XX", "GT", "LT"}

\* The steps of a hash write after its start
HashStep(c) ==
    \/ ClientHashCheck(c)
    \/ ClientHashCheckDb(c)
    \/ ClientHashKeepTtl(c)
    \/ ClientHashKeepTtlDb(c)
    \/ ClientHashSet(c)
    \/ ClientHashDel(c)

ClientStep ==
    \E c \in Clients :
        \/ \E k \in Keys, v \in Values, exp \in {now + 1, INF} : ClientSet(c, k, v, exp)
        \/ \E k \in Keys : ClientDelStart(c, k)
        \/ ClientDelDb(c)
        \/ ClientDelQueue(c)
        \/ \E k \in Keys, newExp \in {now, now + 1} : ClientExpireStart(c, k, newExp)
        \* GET, and HGET / HEXISTS on a field
        \/ \E k \in AllKeys : ClientGetStart(c, k)
        \/ ClientGetDb(c)
        \/ \E k \in Keys : ClientTtlStart(c, k)
        \/ ClientTtlDb(c)
        \/ \E f \in Fields, o \in HashOps(now) : ClientHashStart(c, f, o)
        \/ HashStep(c)
        \/ \E f \in Fields, newExp \in {now, now + 1}, cond \in HExpireConds :
               ClientHExpireStart(c, f, newExp, cond)

WriterStep ==
    \/ WriterCommitBatch
    \/ WriterClearAndReply
    \/ WriterFailBatch
    \/ \E k \in AllKeys : CleanupExpired(k)
    \/ WriterStop

Next ==
    \/ ClientStep
    \/ WriterStep
    \/ Tick
    \/ TriggerShutdown

Fairness ==
    /\ WF_vars(WriterCommitBatch)
    /\ WF_vars(WriterClearAndReply)
    /\ WF_vars(WriterStop)
    /\ \A c \in Clients : WF_vars(ClientDelDb(c) \/ ClientDelQueue(c) \/ HashStep(c))

Spec == Init /\ [][Next]_vars /\ Fairness

\* ---------------------------------------------------------------------------
\* Invariants (Safety)
\* ---------------------------------------------------------------------------

TypeOK ==
    /\ writerPc \in {"idle", "committed", "stopped"}
    /\ keyCount \in Int
    /\ now \in 0..MaxTime
    /\ opsIssued \in 0..MaxOps
    /\ Len(queue) <= QueueCap
    /\ Len(batch) <= BatchSize
    /\ shutdown \in BOOLEAN
    /\ linViolated \in BOOLEAN

Linearizable == ~linViolated

KeyCountAccurate ==
    /\ keyCount >= 0
    /\ keyCount = StoredRowCount(db)

QuiescentConsistency ==
    (writerPc \in {"idle", "stopped"} /\ Len(queue) = 0 /\ Len(batch) = 0 /\ ~HasDeferred)
    => /\ \A k \in AllKeys : ~HasCache(cache[k])
       /\ \A k \in AllKeys : ReadVal(db[k], now) = ReadVal(absDb[k], now)
       /\ \A k \in AllKeys : ReadTtl(db[k], now) = ReadTtl(absDb[k], now)

LockSafety ==
    \A k \in AllKeys :
        keyLock[k] # NONE =>
            client[keyLock[k]].pc \in {"del_db", "del_queue", "expire_wait", "hexpire_wait",
                                       "h_check", "h_check_db", "h_ready", "h_keep_db", "h_set"}

\* ---------------------------------------------------------------------------
\* Temporal Properties (Liveness)
\* ---------------------------------------------------------------------------

TokenInFlight(tok) ==
    \/ \E i \in 1..Len(queue) : queue[i].tok = tok
    \/ \E i \in 1..Len(batch) : batch[i].tok = tok
    \/ (HasDeferred /\ deferred.tok = tok)
    \/ \E k \in AllKeys : HasCache(cache[k]) /\ cache[k].tok = tok

PendingOpEventuallyCommits ==
    \A tok \in 1..(MaxOps + 1) : TokenInFlight(tok) ~> ~TokenInFlight(tok)

ExpireEventuallyReplies ==
    \A c \in Clients : (client[c].pc \in {"expire_wait", "hexpire_wait"}) ~> (client[c].pc = "idle")

ShutdownEventuallyDrains ==
    shutdown ~> ( /\ writerPc = "stopped"
                  /\ Len(queue) = 0
                  /\ Len(batch) = 0
                  /\ ~HasDeferred
                  /\ \A k \in AllKeys : ~HasCache(cache[k])
                  /\ \A k \in AllKeys : ReadVal(db[k], now) = ReadVal(absDb[k], now) )

=============================================================================
