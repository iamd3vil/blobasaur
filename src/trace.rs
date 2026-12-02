//! Trace validation hooks for the async write path.
//!
//! With the `trace-validation` feature, the server records each step that
//! `specs/AsyncWrite.tla` models as an [`Event`], and
//! `specs/AsyncWriteTrace.tla` checks that the recorded trace is a behavior
//! of that spec. Without the feature, every hook here is empty and compiles
//! away.
//!
//! Each step is a critical section: [`step`] takes one global lock, the
//! caller does the action, and [`Step::emit`] records it before the lock is
//! released. So the order of the events is the order of the actions. To
//! prevent deadlocks, every caller takes the locks in this order:
//!
//! 1. key locks (`AppState::key_locks`),
//! 2. a write-queue permit,
//! 3. the trace lock,
//! 4. a moka per-key lock or the shard's writer connection.

use crate::redis::protocol::HExpireCondition;
use crate::shard_manager::{ShardWriteOperation, namespaced_key};
use std::collections::VecDeque;

/// How the inflight cache decides a key's existence, as `del_reply` sees it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CacheState {
    /// No queued op for the key: the DB decides.
    None,
    /// A queued SET that has not expired.
    Live,
    /// A queued DEL, or a queued SET that has already expired.
    Dead,
}

impl CacheState {
    /// From the result of `shard_manager::pending_exists_at`.
    pub fn from_pending(pending: Option<bool>) -> Self {
        match pending {
            None => CacheState::None,
            Some(true) => CacheState::Live,
            Some(false) => CacheState::Dead,
        }
    }
}

/// One step of the model. Expiry times are absolute Unix seconds; `None` is
/// no expiry. Values are the stored bytes as (lossy) UTF-8. A hash field's
/// key is `namespace:field`, as in the inflight hash cache.
// Only the test that writes the trace reads the fields.
#[allow(dead_code)]
#[derive(Debug, Clone)]
pub enum Event {
    /// `ClientSet`: an async SET queued its op and its cache entry.
    Set {
        key: String,
        value: String,
        expires_at: Option<i64>,
    },
    /// `ClientDelStart`: DEL checked the inflight cache.
    DelStart { key: String, cache: CacheState },
    /// `ClientDelDb`: DEL checked SQLite after a cache miss.
    DelDb { exists: bool },
    /// `ClientDelQueue`: an async DEL queued its op and its cache marker.
    DelQueue,
    /// `ClientExpireStart`: EXPIRE queued its op. `cached` is whether it also
    /// updated the inflight cache.
    ExpireStart {
        key: String,
        expires_at: i64,
        cached: bool,
    },
    /// `ClientGetStart`: GET checked the inflight cache. `value` is the reply
    /// on a hit.
    GetStart {
        key: String,
        hit: bool,
        value: Option<String>,
    },
    /// `ClientGetDb`: GET read SQLite after a cache miss.
    GetDb { value: Option<String> },
    /// `ClientTtlStart`: TTL checked the inflight cache. `ttl` is the reply on
    /// a hit.
    TtlStart { key: String, hit: bool, ttl: i64 },
    /// `ClientTtlDb`: TTL read SQLite after a cache miss.
    TtlDb { ttl: i64 },
    /// `ClientHashStart`: HSET, HSETEX, or HDEL took its field's lock and
    /// resolved its HSETEX deadline.
    HStart {
        key: String,
        /// `HSET`, `HSETEX`, or `HDEL`.
        cmd: &'static str,
        /// `none`, `fnx`, or `fxx`.
        cond: &'static str,
        /// `none`, `ex` (a deadline), or `keep` (KEEPTTL).
        mode: &'static str,
        expires_at: Option<i64>,
        value: Option<String>,
    },
    /// `ClientHashCheck`: a hash write checked the inflight hash cache.
    HCheck { cache: CacheState },
    /// `ClientHashCheckDb`: a hash write checked SQLite after a cache miss.
    HCheckDb { exists: bool },
    /// `ClientHashKeepTtl`: HSETEX KEEPTTL read the field's live deadline
    /// from the inflight hash cache.
    HKeepTtl { hit: bool, expires_at: Option<i64> },
    /// `ClientHashKeepTtlDb`: HSETEX KEEPTTL read the field's live deadline
    /// from SQLite after a cache miss.
    HKeepTtlDb { expires_at: Option<i64> },
    /// `ClientHashSet`: an async HSET or HSETEX queued its op and its cache
    /// entry.
    HQueueSet {
        key: String,
        value: String,
        expires_at: Option<i64>,
    },
    /// `ClientHashDel`: an async HDEL (or HSETEX with a past deadline) queued
    /// its op and its cache marker.
    HQueueDel { key: String },
    /// `ClientHExpireStart`: HEXPIRE queued its op.
    HExpireStart {
        key: String,
        expires_at: i64,
        /// `none`, `NX`, `XX`, `GT`, or `LT`.
        cond: &'static str,
    },
    /// `ClientGetStart` for HEXISTS: it checked the inflight hash cache.
    /// `exists` is the reply on a hit.
    HExistsStart {
        key: String,
        hit: bool,
        exists: bool,
    },
    /// `ClientGetDb` for HEXISTS: it read SQLite after a cache miss.
    HExistsDb { exists: bool },
    /// `WriterCommitBatch`: the writer committed a batch.
    Commit {
        /// `(kind, key)` of each op, in batch order.
        batch: Vec<(&'static str, String)>,
        /// Whether an op was held back for the next batch.
        deferred: bool,
        /// The shard's cached key count after the commit.
        key_count: i64,
        /// EXPIRE results (key found), in batch order.
        found: Vec<bool>,
        /// HEXPIRE result codes, in batch order.
        hcodes: Vec<i64>,
    },
    /// `WriterClearAndReply`: the writer cleared the batch's cache entries and
    /// replied to its sync ops.
    ClearAndReply,
    /// `WriterFailBatch`: the batch failed. Its async ops are dropped, its
    /// cache entries are cleared, and its sync ops got an error.
    FailBatch {
        /// `(kind, key)` of each op, in batch order.
        batch: Vec<(&'static str, String)>,
        /// Whether an op was held back for the next batch.
        deferred: bool,
        /// The shard's cached key count after the failure.
        key_count: i64,
    },
    /// `CleanupExpired`: the cleanup task deleted an expired row.
    Cleanup { key: String },
    /// `Tick`: the clock advanced by one second.
    Tick,
    /// `TriggerShutdown`: the writers were told to drain and stop.
    TriggerShutdown,
    /// `WriterStop`: the writer drained its queue and stopped.
    WriterStop,
    /// The rows in SQLite after shutdown: `(key, value, expires_at)`.
    CheckDb {
        rows: Vec<(String, String, Option<i64>)>,
    },
    /// Something the model does not describe, e.g. a sync write or a DB error.
    /// The trace spec rejects it.
    Unmodeled(String),
}

impl Event {
    /// The event for an async op that `queue_pending` queues.
    pub fn queued(op: &ShardWriteOperation) -> Self {
        match op {
            ShardWriteOperation::SetAsync {
                key,
                data,
                expires_at,
                ..
            } => Event::Set {
                key: key.clone(),
                value: text(data),
                expires_at: *expires_at,
            },
            ShardWriteOperation::DeleteAsync { .. } => Event::DelQueue,
            ShardWriteOperation::HSetAsync {
                namespace,
                key,
                data,
                keep_ttl: false,
                ..
            } => Event::HQueueSet {
                key: namespaced_key(namespace, key),
                value: text(data),
                expires_at: None,
            },
            ShardWriteOperation::HSetExAsync {
                namespace,
                key,
                data,
                expires_at,
                ..
            } => Event::HQueueSet {
                key: namespaced_key(namespace, key),
                value: text(data),
                expires_at: Some(*expires_at),
            },
            ShardWriteOperation::HDeleteAsync { namespace, key, .. } => Event::HQueueDel {
                key: namespaced_key(namespace, key),
            },
            other => Event::Unmodeled(format!("queued {}", op_kind(other))),
        }
    }

    /// The `Commit` event for `batch`.
    pub fn commit(
        batch: &VecDeque<ShardWriteOperation>,
        key_count: i64,
        found: impl IntoIterator<Item = bool>,
        hcodes: impl IntoIterator<Item = i64>,
    ) -> Self {
        Event::Commit {
            batch: batch_ops(batch),
            deferred: deferred(),
            key_count,
            found: found.into_iter().collect(),
            hcodes: hcodes.into_iter().collect(),
        }
    }

    /// The `FailBatch` event for `batch`.
    pub fn fail_batch(batch: &VecDeque<ShardWriteOperation>, key_count: i64) -> Self {
        Event::FailBatch {
            batch: batch_ops(batch),
            deferred: deferred(),
            key_count,
        }
    }

    /// Whether this is a client step, which the trace names by its client.
    #[cfg_attr(not(feature = "trace-validation"), allow(dead_code))]
    fn is_client_step(&self) -> bool {
        matches!(
            self,
            Event::Set { .. }
                | Event::DelStart { .. }
                | Event::DelDb { .. }
                | Event::DelQueue
                | Event::ExpireStart { .. }
                | Event::GetStart { .. }
                | Event::GetDb { .. }
                | Event::TtlStart { .. }
                | Event::TtlDb { .. }
                | Event::HStart { .. }
                | Event::HCheck { .. }
                | Event::HCheckDb { .. }
                | Event::HKeepTtl { .. }
                | Event::HKeepTtlDb { .. }
                | Event::HQueueSet { .. }
                | Event::HQueueDel { .. }
                | Event::HExpireStart { .. }
                | Event::HExistsStart { .. }
                | Event::HExistsDb { .. }
        )
    }
}

/// An HEXPIRE condition as the spec names it.
pub fn hexpire_cond(condition: Option<HExpireCondition>) -> &'static str {
    match condition {
        None => "none",
        Some(HExpireCondition::Nx) => "NX",
        Some(HExpireCondition::Xx) => "XX",
        Some(HExpireCondition::Gt) => "GT",
        Some(HExpireCondition::Lt) => "LT",
    }
}

/// Stored bytes as text for the trace.
pub fn text(data: &[u8]) -> String {
    String::from_utf8_lossy(data).into_owned()
}

/// `(kind, key)` of each op in `batch`.
fn batch_ops(batch: &VecDeque<ShardWriteOperation>) -> Vec<(&'static str, String)> {
    batch.iter().map(|op| (op_kind(op), op_key(op))).collect()
}

/// The op kind as the spec names it. An async HSET or HSETEX is a
/// `SetAsync`, and an async HDEL is a `DelAsync`: the writer applies them as
/// it applies SET and DEL. The spec does not model the other kinds.
fn op_kind(op: &ShardWriteOperation) -> &'static str {
    match op {
        ShardWriteOperation::SetAsync { .. }
        | ShardWriteOperation::HSetAsync {
            keep_ttl: false, ..
        }
        | ShardWriteOperation::HSetExAsync { .. } => "SetAsync",
        ShardWriteOperation::DeleteAsync { .. } | ShardWriteOperation::HDeleteAsync { .. } => {
            "DelAsync"
        }
        ShardWriteOperation::Expire { .. } => "Expire",
        ShardWriteOperation::HExpire { .. } => "HExpire",
        ShardWriteOperation::HSetAsync { keep_ttl: true, .. } => "HSetAsyncKeepTtl",
        ShardWriteOperation::Set { .. } => "Set",
        ShardWriteOperation::Delete { .. } => "Delete",
        ShardWriteOperation::HSet { .. } => "HSet",
        ShardWriteOperation::HSetEx { .. } => "HSetEx",
        ShardWriteOperation::HDelete { .. } => "HDelete",
        ShardWriteOperation::Vacuum { .. } => "Vacuum",
    }
}

/// The op's key; `namespace:field` for a hash field.
fn op_key(op: &ShardWriteOperation) -> String {
    match op {
        ShardWriteOperation::Set { key, .. }
        | ShardWriteOperation::SetAsync { key, .. }
        | ShardWriteOperation::Delete { key, .. }
        | ShardWriteOperation::DeleteAsync { key, .. }
        | ShardWriteOperation::Expire { key, .. } => key.clone(),
        ShardWriteOperation::HSet { namespace, key, .. }
        | ShardWriteOperation::HSetAsync { namespace, key, .. }
        | ShardWriteOperation::HSetEx { namespace, key, .. }
        | ShardWriteOperation::HSetExAsync { namespace, key, .. }
        | ShardWriteOperation::HDelete { namespace, key, .. }
        | ShardWriteOperation::HDeleteAsync { namespace, key, .. }
        | ShardWriteOperation::HExpire { namespace, key, .. } => namespaced_key(namespace, key),
        ShardWriteOperation::Vacuum { .. } => String::new(),
    }
}

#[cfg(feature = "trace-validation")]
pub use recording::*;

#[cfg(not(feature = "trace-validation"))]
pub use disabled::*;

#[cfg(not(feature = "trace-validation"))]
mod disabled {
    use super::Event;

    /// A critical section of the trace. Without the feature it is empty.
    pub struct Step;

    /// Starts a step. Without the feature it does nothing.
    #[inline(always)]
    pub async fn step() -> Step {
        Step
    }

    impl Step {
        /// Records `event`. Without the feature it does nothing.
        #[inline(always)]
        pub fn emit(&mut self, _event: impl FnOnce() -> Event) {}

        /// Whether events are recorded. Always false without the feature.
        #[inline(always)]
        pub fn is_recording(&self) -> bool {
            false
        }

        /// Ends the step. Without the feature it does nothing.
        #[inline(always)]
        pub fn end(self) {}
    }

    /// Records an event as one step. Without the feature it does nothing.
    #[inline(always)]
    pub async fn record_step(_event: impl FnOnce() -> Event) {}

    /// Notes whether the writer held an op back for the next batch.
    #[inline(always)]
    pub fn set_deferred(_deferred: bool) {}

    #[inline(always)]
    pub(super) fn deferred() -> bool {
        false
    }
}

#[cfg(feature = "trace-validation")]
mod recording {
    use super::{CacheState, Event};
    use std::collections::HashMap;
    use std::fmt::Write as _;
    use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
    use tokio::sync::{Mutex, MutexGuard};
    use tokio::task::Id;

    type Record = (Option<Id>, Event);

    static RECORDING: AtomicBool = AtomicBool::new(false);
    /// The manual clock in Unix seconds, or `i64::MIN` for the real clock.
    static CLOCK: AtomicI64 = AtomicI64::new(i64::MIN);
    static DEFERRED: AtomicBool = AtomicBool::new(false);
    static LOG: Mutex<Vec<Record>> = Mutex::const_new(Vec::new());

    /// A critical section of the trace: holds the trace lock while recording.
    pub struct Step(Option<MutexGuard<'static, Vec<Record>>>);

    /// Starts a step: takes the trace lock while recording.
    pub async fn step() -> Step {
        if RECORDING.load(Ordering::Acquire) {
            Step(Some(LOG.lock().await))
        } else {
            Step(None)
        }
    }

    impl Step {
        /// Records `event`, attributed to the current tokio task.
        pub fn emit(&mut self, event: impl FnOnce() -> Event) {
            if let Some(log) = &mut self.0 {
                log.push((tokio::task::try_id(), event()));
            }
        }

        /// Whether this step records events.
        pub fn is_recording(&self) -> bool {
            self.0.is_some()
        }

        /// Ends the step: releases the trace lock.
        pub fn end(self) {}
    }

    /// Records an event as one step, if recording.
    pub async fn record_step(event: impl FnOnce() -> Event) {
        step().await.emit(event);
    }

    /// Notes whether the writer held an op back for the next batch.
    pub fn set_deferred(deferred: bool) {
        DEFERRED.store(deferred, Ordering::Relaxed);
    }

    pub(super) fn deferred() -> bool {
        DEFERRED.load(Ordering::Relaxed)
    }

    /// The manual clock, if one is set.
    pub fn manual_now() -> Option<i64> {
        let now = CLOCK.load(Ordering::Acquire);
        (now != i64::MIN).then_some(now)
    }

    /// Replaces the real clock with a manual clock at `secs`.
    pub fn set_clock(secs: i64) {
        CLOCK.store(secs, Ordering::Release);
    }

    /// Starts recording a new trace.
    pub async fn start() {
        let mut log = LOG.lock().await;
        log.clear();
        RECORDING.store(true, Ordering::Release);
    }

    /// Advances the manual clock by one second, as one step.
    pub async fn tick() {
        let mut step = step().await;
        CLOCK.fetch_add(1, Ordering::AcqRel);
        step.emit(|| Event::Tick);
    }

    /// Records `event` as one step.
    pub async fn record(event: Event) {
        step().await.emit(|| event);
    }

    /// Stops recording and returns the trace.
    pub async fn finish() -> Trace {
        let mut log = LOG.lock().await;
        RECORDING.store(false, Ordering::Release);
        Trace(std::mem::take(&mut *log))
    }

    /// The constants of a run, which the trace spec needs.
    pub struct TraceModel {
        /// The manual clock's start, in Unix seconds.
        pub base: i64,
        /// Every key; each starts as `init_val` with no expiry.
        pub keys: Vec<String>,
        /// Every hash field as `namespace:field`; each starts as `init_val`
        /// with no expiry.
        pub fields: Vec<String>,
        pub init_val: String,
        /// The most clients that the trace can have.
        pub clients: usize,
        /// The number of clock ticks.
        pub max_time: usize,
        /// The writer's `batch_size`.
        pub batch_size: usize,
    }

    /// A recorded trace.
    pub struct Trace(Vec<Record>);

    impl Trace {
        /// The number of events.
        pub fn len(&self) -> usize {
            self.0.len()
        }

        /// Whether the trace has no events.
        pub fn is_empty(&self) -> bool {
            self.0.is_empty()
        }

        /// The events, in order.
        pub fn events(&self) -> impl Iterator<Item = &Event> {
            self.0.iter().map(|(_, event)| event)
        }

        /// The number of events of each kind, for coverage reports.
        pub fn counts(&self) -> Vec<(&'static str, usize)> {
            let mut counts: Vec<(&'static str, usize)> = Vec::new();
            for (_, event) in &self.0 {
                let name = event_name(event);
                match counts.iter_mut().find(|(n, _)| *n == name) {
                    Some((_, count)) => *count += 1,
                    None => counts.push((name, 1)),
                }
            }
            counts
        }

        /// The number of `name` events after the first `marker` event.
        pub fn count_after(&self, marker: &str, name: &str) -> usize {
            self.0
                .iter()
                .map(|(_, event)| event_name(event))
                .skip_while(|n| *n != marker)
                .filter(|n| *n == name)
                .count()
        }

        /// The number of distinct clients in the trace.
        pub fn client_count(&self) -> usize {
            self.client_names().len()
        }

        fn client_names(&self) -> HashMap<Id, String> {
            let mut names = HashMap::new();
            for (task, event) in &self.0 {
                if event.is_client_step() {
                    let task = task.expect("client steps run inside a tokio task");
                    let next = format!("c{}", names.len() + 1);
                    names.entry(task).or_insert(next);
                }
            }
            names
        }

        /// The trace as the TLA+ module `AsyncWriteTraceData`, with times
        /// relative to `model.base` (the manual clock's start). Clients are
        /// named `c1`, `c2`, ... in order of their first step.
        pub fn to_tla(&self, model: &TraceModel) -> String {
            let base = model.base;
            let names = self.client_names();
            let keys: Vec<String> = model.keys.iter().map(|k| str_lit(k)).collect();
            let fields: Vec<String> = model.fields.iter().map(|f| str_lit(f)).collect();
            let clients: Vec<String> = (1..=model.clients)
                .map(|i| str_lit(&format!("c{i}")))
                .collect();
            let mut out = String::from(
                "---------------------------- MODULE AsyncWriteTraceData ----------------------------\n\
                 \\* Generated by tests/trace_validation_test.rs. Do not edit.\n\
                 \\* Expiry -1 means no expiry; times are seconds since the trace started.\n\n\
                 EXTENDS Integers\n\n",
            );
            let _ = writeln!(out, "\\* Constants of the run, for AsyncWriteTrace.cfg");
            let _ = writeln!(out, "TraceKeys == {{{}}}", keys.join(", "));
            let _ = writeln!(out, "TraceFields == {{{}}}", fields.join(", "));
            let _ = writeln!(out, "TraceClients == {{{}}}", clients.join(", "));
            let _ = writeln!(out, "TraceInitVal == {}", str_lit(&model.init_val));
            let _ = writeln!(out, "TraceMaxTime == {}", model.max_time);
            let _ = writeln!(out, "TraceBatchSize == {}\n", model.batch_size);
            out.push_str("TraceLog == <<\n");
            for (i, (task, event)) in self.0.iter().enumerate() {
                let client = if event.is_client_step() {
                    task.and_then(|t| names.get(&t)).map(|name| str_lit(name))
                } else {
                    None
                };
                let sep = if i + 1 < self.0.len() { "," } else { "" };
                let _ = writeln!(out, "  {}{sep}", record_lit(event, client.as_deref(), base));
            }
            out.push_str(">>\n\n=============================================================================\n");
            out
        }
    }

    fn event_name(event: &Event) -> &'static str {
        match event {
            Event::Set { .. } => "Set",
            Event::DelStart { .. } => "DelStart",
            Event::DelDb { .. } => "DelDb",
            Event::DelQueue => "DelQueue",
            Event::ExpireStart { .. } => "ExpireStart",
            Event::GetStart { .. } => "GetStart",
            Event::GetDb { .. } => "GetDb",
            Event::TtlStart { .. } => "TtlStart",
            Event::TtlDb { .. } => "TtlDb",
            Event::HStart { .. } => "HStart",
            Event::HCheck { .. } => "HCheck",
            Event::HCheckDb { .. } => "HCheckDb",
            Event::HKeepTtl { .. } => "HKeepTtl",
            Event::HKeepTtlDb { .. } => "HKeepTtlDb",
            Event::HQueueSet { .. } => "HQueueSet",
            Event::HQueueDel { .. } => "HQueueDel",
            Event::HExpireStart { .. } => "HExpireStart",
            Event::HExistsStart { .. } => "HExistsStart",
            Event::HExistsDb { .. } => "HExistsDb",
            Event::Commit { .. } => "Commit",
            Event::ClearAndReply => "ClearAndReply",
            Event::FailBatch { .. } => "FailBatch",
            Event::Cleanup { .. } => "Cleanup",
            Event::Tick => "Tick",
            Event::TriggerShutdown => "TriggerShutdown",
            Event::WriterStop => "WriterStop",
            Event::CheckDb { .. } => "CheckDb",
            Event::Unmodeled(_) => "Unmodeled",
        }
    }

    fn str_lit(s: &str) -> String {
        format!("\"{}\"", s.replace('\\', "\\\\").replace('"', "\\\""))
    }

    fn batch_lit(batch: &[(&'static str, String)]) -> String {
        seq_lit(batch, |(kind, key)| {
            format!("<<{}, {}>>", str_lit(kind), str_lit(key))
        })
    }

    fn cache_lit(cache: CacheState) -> &'static str {
        match cache {
            CacheState::None => "none",
            CacheState::Live => "live",
            CacheState::Dead => "dead",
        }
    }

    fn bool_lit(b: bool) -> &'static str {
        if b { "TRUE" } else { "FALSE" }
    }

    fn value_lit(value: &Option<String>) -> String {
        str_lit(value.as_deref().unwrap_or("NIL"))
    }

    fn seq_lit<T>(items: &[T], f: impl Fn(&T) -> String) -> String {
        let items: Vec<String> = items.iter().map(f).collect();
        format!("<<{}>>", items.join(", "))
    }

    /// Seconds since `base`, or -1 for no expiry.
    fn time_lit(expires_at: Option<i64>, base: i64) -> String {
        match expires_at {
            None => "-1".to_string(),
            Some(t) => {
                assert!(
                    t >= base,
                    "expiry {t} is before the trace started at {base}"
                );
                (t - base).to_string()
            }
        }
    }

    fn record_lit(event: &Event, client: Option<&str>, base: i64) -> String {
        let mut fields = vec![format!("ev |-> {}", str_lit(event_name(event)))];
        if let Some(client) = client {
            fields.push(format!("c |-> {client}"));
        }
        match event {
            Event::Set {
                key,
                value,
                expires_at,
            } => {
                fields.push(format!("k |-> {}", str_lit(key)));
                fields.push(format!("v |-> {}", str_lit(value)));
                fields.push(format!("exp |-> {}", time_lit(*expires_at, base)));
            }
            Event::DelStart { key, cache } => {
                fields.push(format!("k |-> {}", str_lit(key)));
                fields.push(format!("cache |-> {}", str_lit(cache_lit(*cache))));
            }
            Event::DelDb { exists } => fields.push(format!("exists |-> {}", bool_lit(*exists))),
            Event::ExpireStart {
                key,
                expires_at,
                cached,
            } => {
                fields.push(format!("k |-> {}", str_lit(key)));
                fields.push(format!("exp |-> {}", time_lit(Some(*expires_at), base)));
                fields.push(format!("cached |-> {}", bool_lit(*cached)));
            }
            Event::GetStart { key, hit, value } => {
                fields.push(format!("k |-> {}", str_lit(key)));
                fields.push(format!("hit |-> {}", bool_lit(*hit)));
                fields.push(format!("res |-> {}", value_lit(value)));
            }
            Event::GetDb { value } => fields.push(format!("res |-> {}", value_lit(value))),
            Event::TtlStart { key, hit, ttl } => {
                fields.push(format!("k |-> {}", str_lit(key)));
                fields.push(format!("hit |-> {}", bool_lit(*hit)));
                fields.push(format!("res |-> {ttl}"));
            }
            Event::TtlDb { ttl } => fields.push(format!("res |-> {ttl}")),
            Event::HStart {
                key,
                cmd,
                cond,
                mode,
                expires_at,
                value,
            } => {
                fields.push(format!("k |-> {}", str_lit(key)));
                fields.push(format!("cmd |-> {}", str_lit(cmd)));
                fields.push(format!("cond |-> {}", str_lit(cond)));
                fields.push(format!("mode |-> {}", str_lit(mode)));
                fields.push(format!("exp |-> {}", time_lit(*expires_at, base)));
                fields.push(format!("v |-> {}", value_lit(value)));
            }
            Event::HCheck { cache } => {
                fields.push(format!("cache |-> {}", str_lit(cache_lit(*cache))))
            }
            Event::HCheckDb { exists } => fields.push(format!("exists |-> {}", bool_lit(*exists))),
            Event::HKeepTtl { hit, expires_at } => {
                fields.push(format!("hit |-> {}", bool_lit(*hit)));
                fields.push(format!("exp |-> {}", time_lit(*expires_at, base)));
            }
            Event::HKeepTtlDb { expires_at } => {
                fields.push(format!("exp |-> {}", time_lit(*expires_at, base)))
            }
            Event::HQueueSet {
                key,
                value,
                expires_at,
            } => {
                fields.push(format!("k |-> {}", str_lit(key)));
                fields.push(format!("v |-> {}", str_lit(value)));
                fields.push(format!("exp |-> {}", time_lit(*expires_at, base)));
            }
            Event::HQueueDel { key } => fields.push(format!("k |-> {}", str_lit(key))),
            Event::HExpireStart {
                key,
                expires_at,
                cond,
            } => {
                fields.push(format!("k |-> {}", str_lit(key)));
                fields.push(format!("exp |-> {}", time_lit(Some(*expires_at), base)));
                fields.push(format!("cond |-> {}", str_lit(cond)));
            }
            Event::HExistsStart { key, hit, exists } => {
                fields.push(format!("k |-> {}", str_lit(key)));
                fields.push(format!("hit |-> {}", bool_lit(*hit)));
                fields.push(format!("res |-> {}", bool_lit(*exists)));
            }
            Event::HExistsDb { exists } => fields.push(format!("res |-> {}", bool_lit(*exists))),
            Event::Commit {
                batch,
                deferred,
                key_count,
                found,
                hcodes,
            } => {
                fields.push(format!("batch |-> {}", batch_lit(batch)));
                fields.push(format!("deferred |-> {}", bool_lit(*deferred)));
                fields.push(format!("kc |-> {key_count}"));
                fields.push(format!(
                    "found |-> {}",
                    seq_lit(found, |f| bool_lit(*f).to_string())
                ));
                fields.push(format!("hcodes |-> {}", seq_lit(hcodes, i64::to_string)));
            }
            Event::FailBatch {
                batch,
                deferred,
                key_count,
            } => {
                fields.push(format!("batch |-> {}", batch_lit(batch)));
                fields.push(format!("deferred |-> {}", bool_lit(*deferred)));
                fields.push(format!("kc |-> {key_count}"));
            }
            Event::Cleanup { key } => fields.push(format!("k |-> {}", str_lit(key))),
            Event::CheckDb { rows } => fields.push(format!(
                "rows |-> {}",
                seq_lit(rows, |(key, value, expires_at)| format!(
                    "<<{}, {}, {}>>",
                    str_lit(key),
                    str_lit(value),
                    time_lit(*expires_at, base)
                ))
            )),
            Event::Unmodeled(what) => fields.push(format!("what |-> {}", str_lit(what))),
            Event::DelQueue
            | Event::ClearAndReply
            | Event::Tick
            | Event::TriggerShutdown
            | Event::WriterStop => {}
        }
        format!("[{}]", fields.join(", "))
    }
}
