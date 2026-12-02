---------------------------- MODULE AsyncWriteTraceData ----------------------------
\* Negative fixture for AsyncWriteTrace.tla (see specs/README.md). A GET reads
\* the old value from SQLite after the new value was committed and its cache
\* entry was cleared. `./specs/check.sh trace` expects the spec to reject this
\* trace at the last event.

EXTENDS Integers

TraceKeys == {"k1", "k2"}
TraceFields == {}
TraceClients == {"c1", "c2"}
TraceInitVal == "v0"
TraceMaxTime == 1
TraceBatchSize == 3

TraceLog == <<
  [ev |-> "Set", c |-> "c1", k |-> "k1", v |-> "a", exp |-> -1],
  [ev |-> "Commit", batch |-> <<<<"SetAsync", "k1">>>>, deferred |-> FALSE, kc |-> 2, found |-> <<>>, hcodes |-> <<>>],
  [ev |-> "ClearAndReply"],
  [ev |-> "GetStart", c |-> "c2", k |-> "k1", hit |-> FALSE, res |-> "NIL"],
  [ev |-> "GetDb", c |-> "c2", res |-> "v0"]
>>

=============================================================================
