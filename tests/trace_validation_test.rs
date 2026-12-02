//! Trace validation of the async write path against `specs/AsyncWrite.tla`.
//!
//! Each test is one scenario. It runs a random concurrent workload of SET,
//! SET EX, DEL (one or two keys), EXPIRE, GET and TTL on keys, and HSET,
//! HSETEX (FNX/FXX, EX, KEEPTTL), HDEL, HEXPIRE (NX/XX/GT/LT), HGET and
//! HEXISTS on the fields of one hash, against an `async_write` server, with a
//! manual clock that ticks a few times, then shuts the server down. With the
//! `trace-validation` feature, the server records each step that the spec
//! models. The test writes the trace as the
//! TLA+ module `<out>/<scenario>/AsyncWriteTraceData.tla`, and
//! `specs/check.sh trace` checks it against the spec with
//! `specs/AsyncWriteTrace.tla`.
//!
//! ```sh
//! ./specs/check.sh trace                          # record all scenarios, check them
//! BLOBASAUR_TRACE_SEED=42 ./specs/check.sh trace  # replay a workload seed
//! ```
//!
//! The trace records the constants of its run (keys, fields, clients, ticks,
//! batch size), so the cfg does not need to change when a scenario changes.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::Duration;

use blobasaur::config::{Cfg, SqliteConfig};
use blobasaur::server;
use blobasaur::shard_manager::namespace_table;
use blobasaur::trace::{self, Event, TraceModel};
use sqlx::{Connection, SqliteConnection};
use tempfile::TempDir;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Mutex;
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;

/// The manual clock's start, in Unix seconds. The trace counts from here.
const BASE: i64 = 1_000_000_000;
/// Every key and hash field starts as this value with no expiry, as in the
/// spec's `Init`.
const INIT_VAL: &str = "v0";
/// The hash that holds the scenario's fields. The spec names a field
/// `h:<field>`, as the inflight hash cache does.
const HASH: &str = "h";
/// Clock ticks per run: `MaxTime` in the trace.
const TICKS: usize = 4;
/// Real time that clients run before each tick, and after it (or, in every
/// second round, the time between the pause and the tick).
const RUN_BEFORE_TICK: Duration = Duration::from_millis(700);
const RUN_AFTER_TICK: Duration = Duration::from_millis(300);
/// Real time that clients pause after each round. The cleanup task runs every
/// second, so it runs while nothing is queued and can delete expired rows.
const PAUSE: Duration = Duration::from_millis(1100);
/// In the writer-outage scenario: how long another connection holds the
/// SQLite write lock in each round, and the server's busy timeout. The lock
/// is held for much longer than the timeout, so the writer's batches fail.
const OUTAGE: Duration = Duration::from_millis(300);
const OUTAGE_BUSY_TIMEOUT_MS: u64 = 50;

const RUN: u8 = 0;
const PAUSED: u8 = 1;
const STOP: u8 = 2;

/// The recorder and the manual clock are global, so scenarios run one at a
/// time.
static SERIAL: Mutex<()> = Mutex::const_new(());

/// How a scenario runs.
#[derive(Clone, Copy)]
struct Scenario {
    name: &'static str,
    clients: usize,
    keys: &'static [&'static str],
    /// Fields of the hash `HASH`. Each command goes to a key or a field.
    fields: &'static [&'static str],
    batch_size: usize,
    batch_timeout_ms: u64,
    /// Whether clients send EXPIRE and HEXPIRE. Each waits for its batch to
    /// commit.
    expire: bool,
    /// Each client waits this many ms (at random, half open) between commands.
    gap_ms: (u64, u64),
    /// Stop the server while clients still send commands, right after one
    /// more SET, so that the writer drains a non-empty batch at shutdown.
    stop_under_load: bool,
    /// Hold the SQLite write lock from another connection in each round, so
    /// that the writer's batches fail.
    writer_outage: bool,
}

/// xorshift64*: a small seeded generator, so a seed replays a workload.
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Rng(seed.max(1))
    }

    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

fn cfg(dir: &TempDir, scenario: &Scenario, async_write: bool) -> Cfg {
    Cfg {
        data_dir: dir.path().to_string_lossy().into_owned(),
        num_shards: 1,
        storage_compression: None,
        async_write: Some(async_write),
        batch_size: Some(scenario.batch_size),
        // Setup writes are sync: don't make each one wait for a batch.
        batch_timeout_ms: Some(if async_write {
            scenario.batch_timeout_ms
        } else {
            0
        }),
        write_queue_capacity: Some(16),
        addr: None,
        cluster: None,
        metrics: None,
        sqlite: scenario.writer_outage.then_some(SqliteConfig {
            cache_size_mb: None,
            busy_timeout_ms: Some(OUTAGE_BUSY_TIMEOUT_MS),
            synchronous: None,
            mmap_size: None,
            max_connections: None,
            auto_upgrade_legacy_auto_vacuum: None,
            auto_upgrade_legacy_auto_vacuum_concurrency: None,
        }),
        shutdown_timeout_secs: Some(20),
        max_request_size_mb: None,
        cleanup_chunk_size: None,
        cleanup_interval_secs: Some(1),
    }
}

struct Server {
    addr: SocketAddr,
    shutdown: CancellationToken,
    handle: JoinHandle<miette::Result<()>>,
}

impl Server {
    async fn start(cfg: Cfg) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let shutdown = CancellationToken::new();
        let handle = tokio::spawn(server::run(cfg, listener, shutdown.clone()));
        let mut client = Client::connect(addr).await;
        assert_eq!(client.call(&["PING"]).await.as_deref(), Some("+PONG"));
        Server {
            addr,
            shutdown,
            handle,
        }
    }

    async fn stop(self) {
        self.shutdown.cancel();
        timeout(Duration::from_secs(30), self.handle)
            .await
            .expect("shutdown hung")
            .unwrap()
            .expect("shutdown reported an error");
    }
}

struct Client(BufReader<TcpStream>);

impl Client {
    async fn connect(addr: SocketAddr) -> Self {
        Client(BufReader::new(TcpStream::connect(addr).await.unwrap()))
    }

    /// Sends a command and returns its reply: the first line, the value of
    /// a bulk string, or `*` and the lines of an array of simple replies.
    /// `None` if the server closed the connection.
    async fn call(&mut self, args: &[&str]) -> Option<String> {
        let mut req = format!("*{}\r\n", args.len());
        for arg in args {
            req.push_str(&format!("${}\r\n{}\r\n", arg.len(), arg));
        }
        self.0.get_mut().write_all(req.as_bytes()).await.ok()?;
        let line = self.line().await?;
        if let Some(len) = line.strip_prefix('*') {
            let mut items = Vec::new();
            for _ in 0..len.parse::<usize>().unwrap() {
                items.push(self.line().await?);
            }
            return Some(format!("*{}", items.join(",")));
        }
        match line.strip_prefix('$') {
            Some("-1") | None => Some(line),
            Some(len) => {
                let mut value = vec![0; len.parse::<usize>().unwrap() + 2];
                self.0.read_exact(&mut value).await.ok()?;
                value.truncate(value.len() - 2);
                Some(String::from_utf8(value).unwrap())
            }
        }
    }

    async fn line(&mut self) -> Option<String> {
        let mut line = String::new();
        if self.0.read_line(&mut line).await.ok()? == 0 {
            return None;
        }
        Some(line.trim_end().to_string())
    }
}

/// One client's random commands until `phase` is `STOP`, or until the server
/// closes the connection in the stop-under-load scenario.
async fn run_client(
    addr: SocketAddr,
    id: usize,
    seed: u64,
    scenario: Scenario,
    phase: Arc<AtomicU8>,
) {
    let may_be_cut = scenario.stop_under_load;
    // A failed batch replies to EXPIRE and HEXPIRE with an error.
    let errors_allowed = scenario.writer_outage;
    let mut rng = Rng::new(seed ^ (id as u64 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15));
    let mut client = Client::connect(addr).await;
    let mut n = 0;
    loop {
        match phase.load(Ordering::Relaxed) {
            RUN => {}
            PAUSED => {
                tokio::time::sleep(Duration::from_millis(10)).await;
                continue;
            }
            _ => return,
        }
        n += 1;
        let value = format!("c{id}-{n}");
        let on_field =
            !scenario.fields.is_empty() && (scenario.keys.is_empty() || rng.below(2) == 0);
        let reply = if on_field {
            field_command(&mut client, &mut rng, &scenario, &value).await
        } else {
            key_command(&mut client, &mut rng, &scenario, &value).await
        };
        let Some(reply) = reply else {
            assert!(may_be_cut, "client {id}: the server closed the connection");
            return;
        };
        assert!(
            errors_allowed || !reply.starts_with('-'),
            "client {id}: command failed: {reply}"
        );
        let (min, max) = scenario.gap_ms;
        tokio::time::sleep(Duration::from_millis(min + rng.below(max - min))).await;
    }
}

fn pick(rng: &mut Rng, items: &[&'static str]) -> &'static str {
    items[rng.below(items.len() as u64) as usize]
}

/// A random command on a key.
async fn key_command(
    client: &mut Client,
    rng: &mut Rng,
    scenario: &Scenario,
    value: &str,
) -> Option<String> {
    let key = pick(rng, scenario.keys);
    let other = pick(rng, scenario.keys);
    match rng.below(100) {
        0..=14 => client.call(&["SET", key, value]).await,
        15..=29 => {
            let secs = (1 + rng.below(2)).to_string();
            client.call(&["SET", key, value, "EX", &secs]).await
        }
        30..=36 => client.call(&["DEL", key]).await,
        37..=39 => client.call(&["DEL", key, other]).await,
        40..=54 if scenario.expire => {
            let secs = rng.below(3).to_string();
            client.call(&["EXPIRE", key, &secs]).await
        }
        40..=79 => client.call(&["GET", key]).await,
        _ => client.call(&["TTL", key]).await,
    }
}

/// A random command on a field of the hash `HASH`.
async fn field_command(
    client: &mut Client,
    rng: &mut Rng,
    scenario: &Scenario,
    value: &str,
) -> Option<String> {
    let field = pick(rng, scenario.fields);
    match rng.below(100) {
        0..=14 => client.call(&["HSET", HASH, field, value]).await,
        15..=34 => {
            // HSETEX h [FNX|FXX] [EX s|KEEPTTL] FIELDS 1 field value
            let mut args = vec!["HSETEX", HASH];
            match rng.below(4) {
                0 => args.push("FNX"),
                1 => args.push("FXX"),
                _ => {}
            }
            let secs = rng.below(3).to_string();
            match rng.below(4) {
                0 | 1 => args.extend(["EX", &secs]),
                2 => args.push("KEEPTTL"),
                _ => {}
            }
            args.extend(["FIELDS", "1", field, value]);
            client.call(&args).await
        }
        35..=44 => client.call(&["HDEL", HASH, field]).await,
        45..=59 if scenario.expire => {
            // HEXPIRE h s [NX|XX|GT|LT] FIELDS 1 field
            let secs = rng.below(3).to_string();
            let mut args = vec!["HEXPIRE", HASH, &secs];
            if let Some(cond) = ["NX", "XX", "GT", "LT"].get(rng.below(8) as usize) {
                args.push(cond);
            }
            args.extend(["FIELDS", "1", field]);
            client.call(&args).await
        }
        45..=79 => client.call(&["HGET", HASH, field]).await,
        _ => client.call(&["HEXISTS", HASH, field]).await,
    }
}

/// Writes the first key and the first field with a TTL of one second, so they
/// expire at the next tick.
async fn write_expiring(client: &mut Client, scenario: &Scenario) {
    if let Some(key) = scenario.keys.first() {
        let reply = client.call(&["SET", key, "expiring", "EX", "1"]).await;
        assert_eq!(reply.as_deref(), Some("+OK"));
    }
    if let Some(field) = scenario.fields.first() {
        let args = ["HSETEX", HASH, "EX", "1", "FIELDS", "1", field, "expiring"];
        assert_eq!(client.call(&args).await.as_deref(), Some(":1"));
    }
}

/// Holds the SQLite write lock from another connection for `OUTAGE`.
async fn writer_outage(dir: &TempDir) {
    let url = format!("sqlite:{}/shard_0.db", dir.path().display());
    let mut conn = SqliteConnection::connect(&url).await.unwrap();
    sqlx::query("BEGIN IMMEDIATE")
        .execute(&mut conn)
        .await
        .unwrap();
    tokio::time::sleep(OUTAGE).await;
    sqlx::query("ROLLBACK").execute(&mut conn).await.unwrap();
}

/// Every row in the shard, as `(key, value, expires_at)`. A field of the
/// hash `HASH` is named `h:<field>`.
async fn rows(dir: &TempDir) -> Vec<(String, String, Option<i64>)> {
    let url = format!("sqlite:{}/shard_0.db", dir.path().display());
    let mut conn = SqliteConnection::connect(&url).await.unwrap();
    let mut tables = vec![("blobs".to_string(), String::new())];
    let hash_table = namespace_table(HASH);
    let has_hash: Option<(String,)> =
        sqlx::query_as("SELECT name FROM sqlite_master WHERE type = 'table' AND name = ?")
            .bind(&hash_table)
            .fetch_optional(&mut conn)
            .await
            .unwrap();
    if has_hash.is_some() {
        tables.push((hash_table, format!("{HASH}:")));
    }
    let mut out = Vec::new();
    for (table, prefix) in tables {
        let rows: Vec<(String, Vec<u8>, Option<i64>)> = sqlx::query_as(&format!(
            "SELECT key, data, expires_at FROM \"{table}\" ORDER BY key"
        ))
        .fetch_all(&mut conn)
        .await
        .unwrap();
        out.extend(rows.into_iter().map(|(key, data, expires_at)| {
            (
                format!("{prefix}{key}"),
                String::from_utf8(data).unwrap(),
                expires_at,
            )
        }));
    }
    out
}

fn out_dir() -> PathBuf {
    std::env::var_os("BLOBASAUR_TRACE_OUT")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join("trace-validation"))
}

fn seed() -> u64 {
    std::env::var("BLOBASAUR_TRACE_SEED")
        .ok()
        .map(|s| s.parse().expect("BLOBASAUR_TRACE_SEED is a u64"))
        .unwrap_or_else(|| {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos() as u64
        })
}

/// Runs `scenario`, writes its trace, and returns it.
async fn record(scenario: Scenario) -> trace::Trace {
    let _serial = SERIAL.lock().await;
    let seed = seed();
    eprintln!(
        "{}: workload seed {seed} (set BLOBASAUR_TRACE_SEED to replay)",
        scenario.name
    );
    trace::set_clock(BASE);
    let dir = TempDir::new().unwrap();

    // The spec starts with every key and field set to InitVal and nothing
    // queued, so set them up with sync writes before recording.
    let setup = Server::start(cfg(&dir, &scenario, false)).await;
    let mut client = Client::connect(setup.addr).await;
    for key in scenario.keys {
        assert_eq!(
            client.call(&["SET", key, INIT_VAL]).await.as_deref(),
            Some("+OK")
        );
    }
    for field in scenario.fields {
        assert_eq!(
            client
                .call(&["HSET", HASH, field, INIT_VAL])
                .await
                .as_deref(),
            Some(":1")
        );
    }
    setup.stop().await;

    trace::start().await;
    let server = Server::start(cfg(&dir, &scenario, true)).await;
    let phase = Arc::new(AtomicU8::new(RUN));
    let clients: Vec<_> = (0..scenario.clients)
        .map(|id| {
            tokio::spawn(run_client(
                server.addr,
                id + 1,
                seed,
                scenario,
                phase.clone(),
            ))
        })
        .collect();
    // The test's own client: it writes rows that expire, and the last writes
    // of the stop-under-load scenario.
    let mut extra = Client::connect(server.addr).await;
    for round in 0..TICKS {
        if scenario.writer_outage {
            tokio::time::sleep(RUN_BEFORE_TICK - OUTAGE).await;
            writer_outage(&dir).await;
        } else {
            tokio::time::sleep(RUN_BEFORE_TICK).await;
        }
        if round % 2 == 0 {
            // The tick races with client commands, then the clients pause.
            trace::tick().await;
            tokio::time::sleep(RUN_AFTER_TICK).await;
            phase.store(PAUSED, Ordering::Relaxed);
        } else {
            // The tick comes while the clients pause, so the rows that expire
            // at it are not written again before the cleanup task runs. A key
            // and a field that expire at the tick make sure that it has some.
            phase.store(PAUSED, Ordering::Relaxed);
            write_expiring(&mut extra, &scenario).await;
            tokio::time::sleep(RUN_AFTER_TICK).await;
            trace::tick().await;
        }
        // The cleanup task deletes expired rows that nothing has queued.
        tokio::time::sleep(PAUSE).await;
        phase.store(RUN, Ordering::Relaxed);
    }
    tokio::time::sleep(RUN_BEFORE_TICK).await;
    if scenario.stop_under_load {
        // The batch timeout is far longer than this, so the SET is still in
        // the writer's batch when the server stops.
        let key = scenario.keys[0];
        assert_eq!(
            extra.call(&["SET", key, "last"]).await.as_deref(),
            Some("+OK")
        );
        if let Some(field) = scenario.fields.first() {
            let reply = extra.call(&["HSET", HASH, field, "last"]).await;
            assert!(matches!(reply.as_deref(), Some(":0" | ":1")), "{reply:?}");
        }
        server.stop().await;
        phase.store(STOP, Ordering::Relaxed);
        for client in clients {
            client.await.unwrap();
        }
    } else {
        phase.store(STOP, Ordering::Relaxed);
        for client in clients {
            client.await.unwrap();
        }
        server.stop().await;
    }
    trace::record(Event::CheckDb {
        rows: rows(&dir).await,
    })
    .await;
    let trace = trace::finish().await;

    let out = out_dir().join(scenario.name);
    std::fs::create_dir_all(&out).unwrap();
    let path = out.join("AsyncWriteTraceData.tla");
    let model = TraceModel {
        base: BASE,
        keys: scenario.keys.iter().map(|k| k.to_string()).collect(),
        fields: scenario
            .fields
            .iter()
            .map(|f| format!("{HASH}:{f}"))
            .collect(),
        init_val: INIT_VAL.to_string(),
        // And the test's own client.
        clients: scenario.clients + 1,
        max_time: TICKS,
        batch_size: scenario.batch_size,
    };
    std::fs::write(&path, trace.to_tla(&model)).unwrap();
    eprintln!(
        "{}: wrote {} events to {}: {:?}",
        scenario.name,
        trace.len(),
        path.display(),
        trace.counts()
    );

    assert!(
        trace.client_count() <= model.clients,
        "more clients in the trace than the scenario has"
    );
    assert_eq!(
        count(&trace, "Unmodeled"),
        0,
        "the trace has steps the spec does not model"
    );
    // The rows from `write_expiring` commit long before the cleanup task
    // runs, unless a batch waits longer than the pause.
    if scenario.batch_timeout_ms < PAUSE.as_millis() as u64 {
        let field_prefix = format!("{HASH}:");
        let (fields, keys): (Vec<&str>, Vec<&str>) = trace
            .events()
            .filter_map(|event| match event {
                Event::Cleanup { key } => Some(key.as_str()),
                _ => None,
            })
            .partition(|key| key.starts_with(&field_prefix));
        assert!(
            scenario.keys.is_empty() || !keys.is_empty(),
            "no cleanup of an expired key"
        );
        assert!(
            scenario.fields.is_empty() || !fields.is_empty(),
            "no cleanup of an expired field"
        );
    }
    trace
}

fn count(trace: &trace::Trace, name: &str) -> usize {
    trace
        .counts()
        .into_iter()
        .find(|(n, _)| *n == name)
        .map_or(0, |(_, count)| count)
}

/// Only hash commands, on two fields: small batches that often hold ops for
/// the same field, and HEXPIREs held back by the batch barrier.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn trace_hash() {
    let trace = record(Scenario {
        name: "hash",
        clients: 3,
        keys: &[],
        fields: &["f1", "f2"],
        batch_size: 3,
        batch_timeout_ms: 3,
        expire: true,
        gap_ms: (1, 7),
        stop_under_load: false,
        writer_outage: false,
    })
    .await;
    for event in [
        "HQueueSet",
        "HQueueDel",
        "HExpireStart",
        "HKeepTtl",
        "HExistsStart",
    ] {
        assert!(count(&trace, event) > 0, "no {event} in the trace");
    }
}

/// Small batches that often hold ops for the same key.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn trace_mixed() {
    record(Scenario {
        name: "mixed",
        clients: 3,
        keys: &["k1", "k2"],
        fields: &["f1", "f2"],
        batch_size: 3,
        batch_timeout_ms: 3,
        expire: true,
        gap_ms: (1, 7),
        stop_under_load: false,
        writer_outage: false,
    })
    .await;
}

/// One op per batch: no batch barrier, every op commits alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn trace_unbatched() {
    let trace = record(Scenario {
        name: "unbatched",
        clients: 3,
        keys: &["k1", "k2"],
        fields: &["f1", "f2"],
        batch_size: 1,
        batch_timeout_ms: 0,
        expire: true,
        gap_ms: (1, 7),
        stop_under_load: false,
        writer_outage: false,
    })
    .await;
    assert!(count(&trace, "Commit") > 0);
}

/// More clients and keys, and large batches: many EXPIREs are held back by
/// the batch barrier.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn trace_wide() {
    record(Scenario {
        name: "wide",
        clients: 4,
        keys: &["k1", "k2", "k3"],
        fields: &["f1", "f2", "f3"],
        batch_size: 8,
        batch_timeout_ms: 10,
        expire: true,
        gap_ms: (1, 7),
        stop_under_load: false,
        writer_outage: false,
    })
    .await;
}

/// The server stops while clients still send commands. A batch waits 3 s and
/// never fills (about 100 writes in 3 s), and nothing forces a commit (no
/// EXPIRE), so the writer commits the last ops after `TriggerShutdown`. The
/// clients are slow so that the spec's queue stays short enough to check.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn trace_stop_under_load() {
    let trace = record(Scenario {
        name: "stop-under-load",
        clients: 3,
        keys: &["k1", "k2"],
        fields: &["f1", "f2"],
        batch_size: 256,
        batch_timeout_ms: 3000,
        expire: false,
        gap_ms: (20, 40),
        stop_under_load: true,
        writer_outage: false,
    })
    .await;
    assert!(
        trace.count_after("TriggerShutdown", "Commit") > 0,
        "the writer had nothing to drain at shutdown"
    );
}

/// Another connection holds the SQLite write lock for longer than the busy
/// timeout, so batches fail and drop their async writes (#64). Checked with
/// AsyncWriteTrace_LostWrites.cfg.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn trace_writer_outage() {
    let trace = record(Scenario {
        name: "writer-outage",
        clients: 3,
        keys: &["k1", "k2"],
        fields: &["f1", "f2"],
        batch_size: 3,
        batch_timeout_ms: 3,
        expire: true,
        gap_ms: (1, 7),
        stop_under_load: false,
        writer_outage: true,
    })
    .await;
    assert!(count(&trace, "FailBatch") > 0, "no batch failed");
}
