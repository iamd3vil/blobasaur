---------------------------- MODULE AsyncWriteTraceData ----------------------------
\* Negative fixture for AsyncWriteTrace.tla (see specs/README.md). An async
\* HSET of h:f1 is queued, then an HEXPIRE of the same field. The writer
\* commits both in one batch, as if conflicts_with_async_in_batch did not hold
\* the HEXPIRE back. The spec must reject the Commit event.

EXTENDS Integers

TraceKeys == {}
TraceFields == {"h:f1"}
TraceClients == {"c1", "c2"}
TraceInitVal == "v0"
TraceMaxTime == 1
TraceBatchSize == 3

TraceLog == <<
  [ev |-> "HStart", c |-> "c1", k |-> "h:f1", cmd |-> "HSET", cond |-> "none", mode |-> "none", exp |-> -1, v |-> "a"],
  [ev |-> "HCheck", c |-> "c1", cache |-> "none"],
  [ev |-> "HCheckDb", c |-> "c1", exists |-> TRUE],
  [ev |-> "HQueueSet", c |-> "c1", k |-> "h:f1", v |-> "a", exp |-> -1],
  [ev |-> "HExpireStart", c |-> "c2", k |-> "h:f1", exp |-> 0, cond |-> "none"],
  [ev |-> "Commit", batch |-> <<<<"SetAsync", "h:f1">>, <<"HExpire", "h:f1">>>>, deferred |-> FALSE, kc |-> 0, found |-> <<>>, hcodes |-> <<2>>],
  [ev |-> "ClearAndReply"]
>>

=============================================================================
