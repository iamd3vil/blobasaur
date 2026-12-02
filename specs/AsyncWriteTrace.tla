-------------------------- MODULE AsyncWriteTrace --------------------------
(*
 * Trace validation for AsyncWrite.tla.
 *
 * tests/trace_validation_test.rs runs a random concurrent workload against a
 * real async_write server and records each step that AsyncWrite.tla models
 * (src/trace.rs). It writes the steps as TraceLog in AsyncWriteTraceData.tla.
 * This spec checks that TraceLog is a behavior of AsyncWrite.tla: each step
 * consumes one event, and must be the action that the event names, with its
 * parameters and with the results that the code observed (cache hits, read
 * values, TTLs, EXPIRE and HEXPIRE replies, batch contents, key counts,
 * final DB rows). Hash fields are entries "ns:field" in Fields.
 *
 * Run it with `./specs/check.sh trace`. Results:
 *   - Accepted: "Invariant TraceIncomplete is violated". A behavior of the
 *     spec consumed every event.
 *   - Rejected: "Deadlock reached". The spec cannot explain the next event:
 *     TraceLog[l] in the last state of the error trace. The code and the spec
 *     disagree there, so one of them drifted.
 *   - Any other violated invariant: the code did something that the spec
 *     says is unsafe, e.g. a non-linearizable read.
 *)

EXTENDS AsyncWrite, AsyncWriteTraceData

VARIABLE l      \* Index of the next event in TraceLog

traceVars == <<vars, l>>

E == TraceLog[l]

\* Trace times: -1 is "no expiry"
Exp(x) == IF x = -1 THEN INF ELSE x

\* EXPIRE replies (key found) of the Expire ops in b, applied in order to d at t
\* (mirrors CommitBatchGhost and the EXPIRE UPDATE in process_batch)
RECURSIVE ExpireFound(_, _, _)
ExpireFound(d, b, t) ==
    IF Len(b) = 0 THEN <<>>
    ELSE LET op   == Head(b)
             rest == ExpireFound(ApplyOp(d, op, t), Tail(b), t)
         IN IF op.kind = "Expire" THEN <<IsLive(d[op.key], t)>> \o rest ELSE rest

\* HEXPIRE reply codes of the HExpire ops in b, applied in order to d at t
RECURSIVE HExpireCodes(_, _, _)
HExpireCodes(d, b, t) ==
    IF Len(b) = 0 THEN <<>>
    ELSE LET op   == Head(b)
             rest == HExpireCodes(ApplyOp(d, op, t), Tail(b), t)
         IN IF op.kind = "HExpire" THEN <<HExpireCode(d[op.key], op, t)>> \o rest ELSE rest

\* The arguments of a hash write, from an HStart event
HashOpt(e) ==
    [cmd  |-> e.cmd,
     cond |-> e.cond,
     mode |-> e.mode,
     exp  |-> IF e.mode = "ex" THEN Exp(e.exp) ELSE 0,
     val  |-> e.v]

\* What shard_manager::pending_exists_at reports for k
CacheState(k) ==
    IF ~HasCache(cache[k]) THEN "none"
    ELSE IF CacheIsLive(cache[k], now) THEN "live"
    ELSE "dead"

\* The db entry that the final SQLite rows give for k
RowEntry(rows, k) ==
    IF \E i \in 1..Len(rows) : rows[i][1] = k
    THEN LET i == CHOOSE i \in 1..Len(rows) : rows[i][1] = k
         IN [val |-> rows[i][2], exp |-> Exp(rows[i][3])]
    ELSE EmptyEntry

\* ---------------------------------------------------------------------------
\* One step per event kind
\* ---------------------------------------------------------------------------

SetStep ==
    /\ E.ev = "Set"
    /\ ClientSet(E.c, E.k, E.v, Exp(E.exp))

DelStartStep ==
    /\ E.ev = "DelStart"
    /\ E.cache = CacheState(E.k)
    /\ ClientDelStart(E.c, E.k)

DelDbStep ==
    /\ E.ev = "DelDb"
    /\ client[E.c].pc = "del_db"
    /\ IsLive(db[client[E.c].key], client[E.c].readTs) = E.exists
    /\ ClientDelDb(E.c)

DelQueueStep ==
    /\ E.ev = "DelQueue"
    /\ ClientDelQueue(E.c)

ExpireStartStep ==
    /\ E.ev = "ExpireStart"
    /\ ClientExpireStart(E.c, E.k, E.exp)
    /\ (queue'[Len(queue')].tok > 0) = E.cached

GetStartStep ==
    /\ E.ev = "GetStart"
    /\ E.hit = HasCache(cache[E.k])
    /\ E.hit => CacheReadVal(cache[E.k], now) = E.res
    /\ ClientGetStart(E.c, E.k)

GetDbStep ==
    /\ E.ev = "GetDb"
    /\ client[E.c].pc = "get_db"
    /\ ReadVal(db[client[E.c].key], client[E.c].readTs) = E.res
    /\ ClientGetDb(E.c)

TtlStartStep ==
    /\ E.ev = "TtlStart"
    /\ E.hit = HasCache(cache[E.k])
    /\ E.hit => CacheReadTtl(cache[E.k], now) = E.res
    /\ ClientTtlStart(E.c, E.k)

TtlDbStep ==
    /\ E.ev = "TtlDb"
    /\ client[E.c].pc = "ttl_db"
    /\ ReadTtl(db[client[E.c].key], client[E.c].readTs) = E.res
    /\ ClientTtlDb(E.c)

\* Hash fields. HGET uses GetStart and GetDb with the field's "ns:field" key.

HStartStep ==
    /\ E.ev = "HStart"
    /\ E.k \in Fields
    /\ ClientHashStart(E.c, E.k, HashOpt(E))

HCheckStep ==
    /\ E.ev = "HCheck"
    /\ client[E.c].pc = "h_check"
    /\ E.cache = CacheState(client[E.c].key)
    /\ ClientHashCheck(E.c)

HCheckDbStep ==
    /\ E.ev = "HCheckDb"
    /\ client[E.c].pc = "h_check_db"
    /\ IsLive(db[client[E.c].key], client[E.c].readTs) = E.exists
    /\ ClientHashCheckDb(E.c)

HKeepTtlStep ==
    /\ E.ev = "HKeepTtl"
    /\ client[E.c].pc = "h_ready"
    /\ E.hit = HasCache(cache[client[E.c].key])
    /\ E.hit => CacheKeepExp(cache[client[E.c].key], now) = Exp(E.exp)
    /\ ClientHashKeepTtl(E.c)

HKeepTtlDbStep ==
    /\ E.ev = "HKeepTtlDb"
    /\ client[E.c].pc = "h_keep_db"
    /\ KeepExp(db[client[E.c].key], client[E.c].readTs) = Exp(E.exp)
    /\ ClientHashKeepTtlDb(E.c)

\* The queued op carries the field, value, and deadline of the event
HQueueSetStep ==
    /\ E.ev = "HQueueSet"
    /\ client[E.c].key = E.k
    /\ ClientHashSet(E.c)
    /\ Len(queue') = Len(queue) + 1
    /\ queue'[Len(queue')].val = E.v
    /\ queue'[Len(queue')].exp = Exp(E.exp)

HQueueDelStep ==
    /\ E.ev = "HQueueDel"
    /\ client[E.c].key = E.k
    /\ ClientHashDel(E.c)
    /\ Len(queue') = Len(queue) + 1

HExpireStartStep ==
    /\ E.ev = "HExpireStart"
    /\ E.k \in Fields
    /\ ClientHExpireStart(E.c, E.k, E.exp, E.cond)

\* HEXISTS reads as HGET does; it replies whether the value is live
HExistsStartStep ==
    /\ E.ev = "HExistsStart"
    /\ E.k \in Fields
    /\ E.hit = HasCache(cache[E.k])
    /\ E.hit => CacheIsLive(cache[E.k], now) = E.res
    /\ ClientGetStart(E.c, E.k)

HExistsDbStep ==
    /\ E.ev = "HExistsDb"
    /\ client[E.c].pc = "get_db"
    /\ IsLive(db[client[E.c].key], client[E.c].readTs) = E.res
    /\ ClientGetDb(E.c)

CommitStep ==
    /\ E.ev = "Commit"
    /\ WriterCommitBatch
    /\ Len(batch') = Len(E.batch)
    /\ \A i \in 1..Len(E.batch) :
        /\ batch'[i].kind = E.batch[i][1]
        /\ batch'[i].key  = E.batch[i][2]
    /\ (deferred'.kind # "None") = E.deferred
    /\ keyCount' = E.kc
    /\ ExpireFound(db, batch', now) = E.found
    /\ HExpireCodes(db, batch', now) = E.hcodes

ClearAndReplyStep ==
    /\ E.ev = "ClearAndReply"
    /\ WriterClearAndReply

\* WriterFailBatch leaves batch unchanged, so the failed ops are matched
\* against the ops that were waiting: the deferred op, then the queue.
FailBatchStep ==
    /\ E.ev = "FailBatch"
    /\ WriterFailBatch
    /\ LET waiting == (IF HasDeferred THEN <<deferred>> ELSE <<>>) \o queue
       IN /\ Len(E.batch) <= Len(waiting)
          /\ \A i \in 1..Len(E.batch) :
              /\ waiting[i].kind = E.batch[i][1]
              /\ waiting[i].key  = E.batch[i][2]
          /\ Len(queue') = Len(waiting) - Len(E.batch) - (IF E.deferred THEN 1 ELSE 0)
    /\ (deferred'.kind # "None") = E.deferred
    /\ keyCount' = E.kc

CleanupStep ==
    /\ E.ev = "Cleanup"
    /\ CleanupExpired(E.k)

TickStep ==
    /\ E.ev = "Tick"
    /\ Tick

TriggerShutdownStep ==
    /\ E.ev = "TriggerShutdown"
    /\ TriggerShutdown

WriterStopStep ==
    /\ E.ev = "WriterStop"
    /\ WriterStop

\* The SQLite rows after shutdown are exactly the spec's db
CheckDbStep ==
    /\ E.ev = "CheckDb"
    /\ \A i \in 1..Len(E.rows) : E.rows[i][1] \in AllKeys
    /\ \A k \in AllKeys : db[k] = RowEntry(E.rows, k)
    /\ UNCHANGED vars

\* ---------------------------------------------------------------------------
\* Trace behavior
\* ---------------------------------------------------------------------------

TraceInit ==
    /\ Init
    /\ l = 1

TraceNext ==
    /\ l <= Len(TraceLog)
    /\ l' = l + 1
    /\ \/ SetStep
       \/ DelStartStep
       \/ DelDbStep
       \/ DelQueueStep
       \/ ExpireStartStep
       \/ GetStartStep
       \/ GetDbStep
       \/ TtlStartStep
       \/ TtlDbStep
       \/ HStartStep
       \/ HCheckStep
       \/ HCheckDbStep
       \/ HKeepTtlStep
       \/ HKeepTtlDbStep
       \/ HQueueSetStep
       \/ HQueueDelStep
       \/ HExpireStartStep
       \/ HExistsStartStep
       \/ HExistsDbStep
       \/ CommitStep
       \/ ClearAndReplyStep
       \/ FailBatchStep
       \/ CleanupStep
       \/ TickStep
       \/ TriggerShutdownStep
       \/ WriterStopStep
       \/ CheckDbStep

TraceSpec == TraceInit /\ [][TraceNext]_traceVars

\* Violated exactly when a behavior has consumed the whole trace
TraceIncomplete == l <= Len(TraceLog)

=============================================================================
