---------------------------- MODULE AsyncWriteTraceData ----------------------------
\* Negative fixture for AsyncWriteTrace.tla (see specs/README.md). A SET over an
\* existing key commits, but the cached key count goes up as if it inserted a
\* new row. `./specs/check.sh trace` expects the spec to reject this trace at
\* the Commit event.

EXTENDS Integers

TraceKeys == {"k1", "k2"}
TraceFields == {}
TraceClients == {"c1", "c2"}
TraceInitVal == "v0"
TraceMaxTime == 1
TraceBatchSize == 3

TraceLog == <<
  [ev |-> "Set", c |-> "c1", k |-> "k1", v |-> "a", exp |-> -1],
  [ev |-> "Commit", batch |-> <<<<"SetAsync", "k1">>>>, deferred |-> FALSE, kc |-> 3, found |-> <<>>, hcodes |-> <<>>],
  [ev |-> "ClearAndReply"]
>>

=============================================================================
