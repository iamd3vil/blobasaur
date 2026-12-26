use crate::AppState;
use crate::cluster::{ClusterManager, SlotRange};
use crate::config::Cfg;
use crate::metrics::Timer;
use crate::redis::command;
use crate::redis::protocol::ExpireOption;
use crate::redis::{
    HExpireCondition, ParseError, RedisCommand, VacuumCommandMode, VacuumShardTarget,
    decode_request, parse_command, serialize_frame,
};
use crate::shard_manager::{
    self, Pending, ShardWriteOperation, ShardWriter, VacuumMode, VacuumResult, VacuumStats,
};
use bytes::{Buf, Bytes, BytesMut};
use futures::FutureExt;
use redis_protocol::resp2::types::BytesFrame;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

/// Runs blobasaur on `listener` until `shutdown` is cancelled, then shuts down
/// without losing acknowledged writes:
/// 1. stop accepting connections,
/// 2. stop reading new commands and let in-flight ones reply,
/// 3. drain every shard writer (commit all queued ops) and await it,
/// 4. stop background tasks and the cluster manager,
/// 5. checkpoint the WAL and close the pools.
///
/// Returns an error if shard writers could not drain within
/// `shutdown_timeout_secs`; acknowledged writes may have been lost then.
pub async fn run(
    cfg: Cfg,
    listener: TcpListener,
    shutdown: CancellationToken,
) -> miette::Result<()> {
    use miette::{Context, miette};

    // Initialize metrics if enabled
    let prometheus_handle = if cfg.metrics.as_ref().is_some_and(|m| m.enabled) {
        Some(crate::metrics::init_metrics_exporter().wrap_err("initializing metrics exporter")?)
    } else {
        None
    };

    // This vector will be populated by AppState::new
    let mut shard_receivers = Vec::with_capacity(cfg.num_shards);

    // Initialize AppState, AppState::new will populate shard_receivers
    let state = Arc::new(
        AppState::new(cfg.clone(), &mut shard_receivers)
            .await
            .wrap_err("initializing AppState")?,
    );

    // Initialize metrics
    state.metrics.record_server_startup();

    // Writers get their own token: they must keep running while in-flight
    // commands finish, and only drain once connections are done.
    let writers_shutdown = CancellationToken::new();
    let mut writers = Vec::with_capacity(cfg.num_shards);
    for (i, receiver) in shard_receivers.into_iter().enumerate() {
        writers.push(tokio::spawn(shard_manager::shard_writer_task(
            ShardWriter {
                shard_id: i,
                pool: state.write_db_pools[i].clone(),
                receiver,
                batch_size: cfg.batch_size.unwrap_or(1),
                batch_timeout_ms: cfg.batch_timeout_ms.unwrap_or(0),
                inflight_cache: state.inflight_cache.clone(),
                inflight_hcache: state.inflight_hcache.clone(),
                metrics: state.metrics.clone(),
                key_count: state.shard_key_counts[i].clone(),
                shutdown: writers_shutdown.clone(),
            },
        )));
    }

    let mut background = Vec::new();

    // Spawn cleanup tasks for each shard
    for (i, write_pool) in state.write_db_pools.iter().enumerate() {
        // Expiry cleanup deletes rows, so it shares the shard's single writer
        // connection: taking turns with the writer instead of holding the SQLite
        // write lock from another connection, which made writer batches fail
        // with SQLITE_BUSY.
        background.push(tokio::spawn(shard_manager::shard_cleanup_task(
            i,
            write_pool.clone(),
            cfg.cleanup_interval_secs(),
            cfg.cleanup_chunk_size(),
            state.inflight_cache.clone(),
            state.inflight_hcache.clone(),
            state.shard_key_counts[i].clone(),
        )));
    }

    // Start HTTP metrics server if enabled
    if let Some(handle) = prometheus_handle {
        let metrics_addr = cfg
            .metrics
            .as_ref()
            .and_then(|m| m.addr.clone())
            .unwrap_or_else(|| "0.0.0.0:9090".to_string());

        let sampled = state.clone();
        let sample = move || sampled.record_gauges();
        background.push(tokio::spawn(async move {
            if let Err(e) =
                crate::http_server::run_metrics_server(handle, &metrics_addr, sample).await
            {
                tracing::error!("Failed to run metrics server: {}", e);
            }
        }));
    }

    let connections = TaskTracker::new();
    let server_result = run_redis_server(state.clone(), listener, &connections, &shutdown).await;
    if let Err(e) = &server_result {
        tracing::error!("Redis listener failed, shutting down: {}", e);
        shutdown.cancel();
    }

    let drain_timeout = cfg.shutdown_timeout();
    let deadline = tokio::time::Instant::now() + drain_timeout;
    tracing::info!(
        "Shutdown started: no longer accepting connections, draining {} active connections and {} shard writers (timeout {:?})",
        connections.len(),
        writers.len(),
        drain_timeout
    );

    connections.close();
    if tokio::time::timeout_at(deadline, connections.wait())
        .await
        .is_err()
    {
        tracing::warn!(
            "{} connections still running a command at the drain deadline; their writes will be rejected",
            connections.len()
        );
    }

    writers_shutdown.cancel();
    let mut drain_failed = false;
    for (shard_id, writer) in writers.iter_mut().enumerate() {
        match tokio::time::timeout_at(deadline, writer).await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => {
                tracing::error!(
                    "Shard {} writer task failed during shutdown: {}",
                    shard_id,
                    e
                );
                drain_failed = true;
            }
            Err(_) => {
                let sender = &state.shard_senders[shard_id];
                tracing::error!(
                    "SHUTDOWN TIMEOUT: shard {} writer did not drain within {:?}; {} queued ops (plus the batch being committed) were acknowledged but NOT persisted",
                    shard_id,
                    drain_timeout,
                    sender.queue_depth()
                );
                drain_failed = true;
            }
        }
    }

    for task in &background {
        task.abort();
    }
    if let Some(cluster_manager) = &state.cluster_manager {
        cluster_manager.shutdown().await;
    }

    if drain_failed {
        return Err(miette!(
            "shutdown drain incomplete: acknowledged writes may have been lost"
        ));
    }

    for (shard_id, pool) in state.write_db_pools.iter().enumerate() {
        if let Err(e) = shard_manager::wal_checkpoint_truncate(pool).await {
            tracing::warn!(
                "Shard {} WAL checkpoint on shutdown failed: {}",
                shard_id,
                e
            );
        }
    }
    for pool in state
        .db_pools
        .iter()
        .chain(&state.write_db_pools)
        .chain(&state.check_db_pools)
    {
        pool.close().await;
    }

    server_result.map_err(|e| miette!("Failed to run Redis server: {}", e))?;
    tracing::info!("Shutdown complete: all acknowledged writes persisted");
    Ok(())
}

/// Accepts connections until `shutdown` is cancelled. Connection tasks are
/// spawned on `connections` so the caller can wait for them to finish.
pub async fn run_redis_server(
    state: Arc<AppState>,
    listener: TcpListener,
    connections: &TaskTracker,
    shutdown: &CancellationToken,
) -> std::io::Result<()> {
    tracing::info!("Blobasaur server listening on {}", listener.local_addr()?);

    loop {
        let (stream, addr) = tokio::select! {
            accepted = listener.accept() => accepted?,
            _ = shutdown.cancelled() => return Ok(()),
        };
        tracing::debug!("New Blobasaur connection from {}", addr);

        let state_clone = state.clone();
        let shutdown = shutdown.clone();
        // Record new connection
        state.metrics.record_connection();

        connections.spawn(async move {
            if let Err(e) = handle_connection(stream, state_clone.clone(), shutdown).await {
                tracing::error!("Error handling connection from {}: {}", addr, e);
                state_clone.metrics.record_error("connection");
            }
            // Record dropped connection
            state_clone.metrics.record_connection_dropped();
        });
    }
}

/// Read size hint per socket read; the buffer still grows to fit large requests.
const READ_CHUNK: usize = 64 * 1024;

/// A read buffer that grew past this is replaced once everything in it has
/// been consumed; see [`release_large_buffer`].
const LARGE_READ_BUFFER: usize = 1024 * 1024;

/// A request split off the buffer still shares the buffer's allocation. Once
/// the buffer has grown large (`grown_to`, its biggest capacity since the last
/// reset) and nothing is left in it, start a fresh one. The last request's
/// value then owns that allocation alone, so the writer can take it without a
/// copy, and the allocation is freed with the request instead of being kept
/// for the connection's lifetime. `grown_to` is tracked separately because
/// `capacity()` shrinks as requests are split off the front.
fn release_large_buffer(buffer: &mut BytesMut, grown_to: &mut usize) {
    if buffer.is_empty() && *grown_to > LARGE_READ_BUFFER {
        *buffer = BytesMut::with_capacity(READ_CHUNK);
        *grown_to = READ_CHUNK;
    }
}

#[derive(Default)]
struct ClientState {
    id: i64,
    name: String,
    lib_name: String,
    lib_ver: String,
}

async fn handle_connection(
    mut stream: TcpStream,
    state: Arc<AppState>,
    shutdown: CancellationToken,
) -> Result<(), Box<dyn std::error::Error>> {
    let max_request_size = state.cfg.max_request_size();
    let mut buffer = BytesMut::with_capacity(READ_CHUNK);
    let mut grown_to = READ_CHUNK;
    let mut client = ClientState {
        id: state.connections_received.fetch_add(1, Ordering::Relaxed) + 1,
        ..Default::default()
    };

    loop {
        // Run every complete request already buffered before reading more.
        loop {
            // Shutting down: close instead of starting the next pipelined command.
            if shutdown.is_cancelled() {
                return Ok(());
            }
            let request = match decode_request(&mut buffer, max_request_size) {
                Ok(Some(request)) => request,
                Ok(None) => break,
                Err(e) => {
                    // Like Redis, reply once and close. Resyncing mid-stream could
                    // run bytes from inside a value as commands.
                    tracing::warn!("Protocol error, closing connection: {}", e);
                    state.metrics.record_error("protocol");
                    let error_resp = BytesFrame::Error(format!("ERR Protocol error: {}", e).into());
                    stream.write_all(&serialize_frame(&error_resp)).await?;
                    return Ok(());
                }
            };
            release_large_buffer(&mut buffer, &mut grown_to);

            match parse_command(request) {
                Ok(command) => {
                    let quit = matches!(command, RedisCommand::Quit);
                    if let Err(e) =
                        handle_redis_command(&mut stream, &state, &mut client, command).await
                    {
                        tracing::error!("Error handling command: {}", e);
                        return Err(e);
                    }
                    if quit {
                        return Ok(());
                    }
                }
                Err(ParseError::Invalid(msg)) => {
                    tracing::warn!("Invalid command: {}", msg);
                    let error_resp = BytesFrame::Error(format!("ERR {}", msg).into());
                    stream.write_all(&serialize_frame(&error_resp)).await?;
                }
                Err(e) => {
                    tracing::error!("Command parse error: {}", e);
                    let error_resp = BytesFrame::Error("ERR protocol error".into());
                    stream.write_all(&serialize_frame(&error_resp)).await?;
                }
            }
        }

        buffer.reserve(READ_CHUNK);
        // After growing, the data starts at the front, so this is the allocation.
        grown_to = grown_to.max(buffer.capacity());
        let read = tokio::select! {
            read = stream.read_buf(&mut buffer) => read,
            _ = shutdown.cancelled() => return Ok(()),
        };
        match read {
            Ok(0) => return Ok(()), // Connection closed
            Ok(n) => tracing::debug!(
                "Read {} bytes from socket, buffer size is now {}",
                n,
                buffer.len()
            ),
            Err(e) => {
                tracing::error!("Failed to read from socket: {}", e);
                return Err(Box::new(e));
            }
        }
    }
}

// Helper function to find the end of a complete message

const BYTES_PER_MB: u64 = 1024 * 1024;

#[derive(Debug)]
enum ShardVacuumStatus {
    Ok,
    ExecutionError,
    Cancelled,
    InvalidShard,
}

impl ShardVacuumStatus {
    fn as_str(&self) -> &'static str {
        match self {
            ShardVacuumStatus::Ok => "ok",
            ShardVacuumStatus::ExecutionError => "execution_error",
            ShardVacuumStatus::Cancelled => "cancelled",
            ShardVacuumStatus::InvalidShard => "invalid_shard",
        }
    }
}

#[derive(Debug)]
struct ShardVacuumDispatchResult {
    shard_id: usize,
    status: ShardVacuumStatus,
    error: Option<String>,
    vacuum_result: Option<VacuumResult>,
}

async fn handle_redis_command(
    stream: &mut TcpStream,
    state: &Arc<AppState>,
    client: &mut ClientState,
    command: RedisCommand,
) -> Result<(), Box<dyn std::error::Error>> {
    let timer = Timer::start();
    let cmd_name = command.name();

    let result = handle_redis_command_inner(stream, state, client, command).await;

    // Record command metrics
    state.commands_processed.fetch_add(1, Ordering::Relaxed);
    state.metrics.record_command(&cmd_name, timer.start);

    if result.is_err() {
        state.metrics.record_error("protocol");
    }

    result
}

async fn check_key_route(state: &AppState, key: &str) -> Result<(), BytesFrame> {
    let Some(cluster_manager) = state.cluster_manager.as_ref() else {
        return Ok(());
    };
    match cluster_manager.route_key(key).await.into_error() {
        Some(err) => Err(BytesFrame::Error(err.into())),
        None => Ok(()),
    }
}

fn routes_by_field(state: &AppState) -> bool {
    state
        .cluster_manager
        .as_ref()
        .is_some_and(ClusterManager::routes_by_field)
}

async fn check_hash_route(state: &AppState, namespace: &str, key: &str) -> Result<(), BytesFrame> {
    let Some(cluster_manager) = state.cluster_manager.as_ref() else {
        return Ok(());
    };
    match cluster_manager
        .route_hash(namespace, key)
        .await
        .into_error()
    {
        Some(err) => Err(BytesFrame::Error(err.into())),
        None => Ok(()),
    }
}

async fn handle_redis_command_inner(
    stream: &mut TcpStream,
    state: &Arc<AppState>,
    client: &mut ClientState,
    command: RedisCommand,
) -> Result<(), Box<dyn std::error::Error>> {
    match command {
        RedisCommand::Get { key } => {
            if let Err(response) = check_key_route(state, &key).await {
                stream.write_all(&serialize_frame(&response)).await?;
                return Ok(());
            }
            handle_get(stream, state, key).await?;
        }
        RedisCommand::Set {
            key,
            value,
            expire_option,
        } => {
            if let Err(response) = check_key_route(state, &key).await {
                stream.write_all(&serialize_frame(&response)).await?;
                return Ok(());
            }
            handle_set(stream, state, key, value, expire_option).await?;
        }
        RedisCommand::Del { keys } => {
            handle_del_multiple(stream, state, keys).await?;
        }
        RedisCommand::Exists { key } => {
            if let Err(response) = check_key_route(state, &key).await {
                stream.write_all(&serialize_frame(&response)).await?;
                return Ok(());
            }
            handle_exists(stream, state, key).await?;
        }
        RedisCommand::Ping { message } => {
            handle_ping(stream, message).await?;
        }
        RedisCommand::Info { sections } => {
            handle_info(stream, state, &sections).await?;
        }
        RedisCommand::CommandCount => {
            stream
                .write_all(&serialize_frame(&BytesFrame::Integer(
                    command::count() as i64
                )))
                .await?;
        }
        RedisCommand::Command => {
            let response = command::info(&[], routes_by_field(state));
            stream.write_all(&serialize_frame(&response)).await?;
        }
        RedisCommand::CommandInfo(names) => {
            let response = command::info(&names, routes_by_field(state));
            stream.write_all(&serialize_frame(&response)).await?;
        }
        RedisCommand::CommandGetKeys(args) => {
            let response = command::get_keys(args, routes_by_field(state));
            stream.write_all(&serialize_frame(&response)).await?;
        }
        RedisCommand::HGet { namespace, key } => {
            handle_hget(stream, state, namespace, key).await?;
        }
        RedisCommand::HSet {
            namespace,
            key,
            value,
        } => {
            handle_hset(stream, state, namespace, key, value).await?;
        }
        RedisCommand::HSetEx {
            key,
            fnx,
            fxx,
            expire_option,
            fields,
        } => {
            handle_hsetex(stream, state, key, fnx, fxx, expire_option, fields).await?;
        }
        RedisCommand::HDel { namespace, key } => {
            handle_hdel(stream, state, namespace, key).await?;
        }
        RedisCommand::HExists { namespace, key } => {
            handle_hexists(stream, state, namespace, key).await?;
        }
        RedisCommand::HExpire {
            key,
            seconds,
            condition,
            fields,
        } => {
            handle_hexpire(stream, state, key, seconds, condition, fields).await?;
        }
        RedisCommand::HExpireAt {
            key,
            unix_time_seconds,
            condition,
            fields,
        } => {
            handle_hexpireat(stream, state, key, unix_time_seconds, condition, fields).await?;
        }
        RedisCommand::ClusterNodes => {
            handle_cluster_nodes(stream, state).await?;
        }
        RedisCommand::ClusterInfo => {
            handle_cluster_info(stream, state).await?;
        }
        RedisCommand::ClusterSlots => {
            handle_cluster_slots(stream, state).await?;
        }
        RedisCommand::ClusterAddSlots { slots } => {
            handle_cluster_addslots(stream, state, slots).await?;
        }
        RedisCommand::ClusterDelSlots { slots } => {
            handle_cluster_delslots(stream, state, slots).await?;
        }
        RedisCommand::ClusterKeySlot { key } => {
            handle_cluster_keyslot(stream, key).await?;
        }
        RedisCommand::Ttl { key } => {
            if let Err(response) = check_key_route(state, &key).await {
                stream.write_all(&serialize_frame(&response)).await?;
                return Ok(());
            }
            handle_ttl(stream, state, key).await?;
        }
        RedisCommand::Expire { key, seconds } => {
            if let Err(response) = check_key_route(state, &key).await {
                stream.write_all(&serialize_frame(&response)).await?;
                return Ok(());
            }
            handle_expire(stream, state, key, seconds).await?;
        }
        RedisCommand::BlobasaurVacuum {
            target,
            mode,
            budget_mb,
            dry_run,
        } => {
            handle_blobasaur_vacuum(stream, state, target, mode, budget_mb, dry_run).await?;
        }
        RedisCommand::Hello { protover, setname } => {
            handle_hello(stream, state, client, protover, setname).await?;
        }
        RedisCommand::ClientId => {
            stream
                .write_all(&serialize_frame(&BytesFrame::Integer(client.id)))
                .await?;
        }
        RedisCommand::ClientInfo => {
            let info = format!(
                "id={} addr={} laddr={} name={} db=0 resp=2 lib-name={} lib-ver={}\n",
                client.id,
                stream.peer_addr()?,
                stream.local_addr()?,
                client.name,
                client.lib_name,
                client.lib_ver
            );
            stream
                .write_all(&serialize_frame(&BytesFrame::BulkString(info.into())))
                .await?;
        }
        RedisCommand::ClientGetName => {
            let reply = if client.name.is_empty() {
                BytesFrame::Null
            } else {
                BytesFrame::BulkString(client.name.clone().into())
            };
            stream.write_all(&serialize_frame(&reply)).await?;
        }
        RedisCommand::ClientSetName(name) => {
            client.name = name;
            stream.write_all(b"+OK\r\n").await?;
        }
        RedisCommand::ClientSetLibName(name) => {
            client.lib_name = name;
            stream.write_all(b"+OK\r\n").await?;
        }
        RedisCommand::ClientSetLibVer(version) => {
            client.lib_ver = version;
            stream.write_all(b"+OK\r\n").await?;
        }
        RedisCommand::Quit => {
            // handle_connection closes the connection after this reply.
            let response = BytesFrame::SimpleString("OK".into());
            stream.write_all(&serialize_frame(&response)).await?;
        }
        RedisCommand::Unknown(cmd) => {
            tracing::warn!("Unknown command: {}", cmd);
            let response = BytesFrame::Error(format!("ERR unknown command '{}'", cmd).into());
            stream.write_all(&serialize_frame(&response)).await?;
        }
    }
    Ok(())
}

async fn compress_if_enabled(
    state: &Arc<AppState>,
    data: Bytes,
) -> Result<Bytes, Box<dyn std::error::Error>> {
    if state.cfg.is_compression()
        && let Some(compressor) = &state.compressor
    {
        return Ok(compressor.compress(&data).await?.into());
    }
    Ok(data)
}

async fn decompress_if_enabled(
    state: &Arc<AppState>,
    data: Bytes,
) -> Result<Bytes, Box<dyn std::error::Error>> {
    if state.cfg.is_compression()
        && let Some(compressor) = &state.compressor
    {
        return Ok(compressor.decompress(&data).await?.into());
    }
    Ok(data)
}

/// Writes `data` as a bulk string reply. Unlike `serialize_frame`, this doesn't
/// copy the value into a frame buffer first.
async fn write_bulk(stream: &mut TcpStream, data: &[u8]) -> std::io::Result<()> {
    let header = format!("${}\r\n", data.len());
    let mut reply = Buf::chain(header.as_bytes(), data).chain(&b"\r\n"[..]);
    stream.write_all_buf(&mut reply).await
}

async fn handle_get(
    stream: &mut TcpStream,
    state: &Arc<AppState>,
    key: String,
) -> Result<(), Box<dyn std::error::Error>> {
    // Capture before checking inflight_cache so a reader that missed the cache
    // evaluates SQLite expiry at the same point in time, preventing an
    // intermediate SET EX row from reading as expired after a newer persistent
    // SET already overwrote it in inflight_cache.
    let read_ts = chrono::Utc::now().timestamp();

    // First check inflight cache for pending writes
    match state.inflight_cache.get(&key).await {
        Some(Pending::Value {
            data, expires_at, ..
        }) if !shard_manager::is_expired_at(expires_at, read_ts) => {
            state.metrics.record_read("get", "inflight", "hit");
            // Decompress if needed
            let data = decompress_if_enabled(state, data).await?;

            state.metrics.value_size_get_bytes.record(data.len() as f64);
            write_bulk(stream, &data).await?;
            return Ok(());
        }
        // A queued DEL, or a queued SET that has already expired.
        Some(_) => {
            state.metrics.record_read("get", "inflight", "miss");
            stream
                .write_all(&serialize_frame(&BytesFrame::Null))
                .await?;
            return Ok(());
        }
        None => {}
    }

    let shard_index = state.get_shard(&key);
    let pool = &state.db_pools[shard_index];

    let query = sqlx::query_as::<_, (Vec<u8>,)>(
        "SELECT data FROM blobs WHERE key = ? AND (expires_at IS NULL OR expires_at > ?)",
    )
    .bind(&key)
    .bind(read_ts);
    let shard_metrics = &state.shard_senders[shard_index].metrics;
    match async {
        query
            .fetch_optional(&mut *shard_metrics.acquire(pool, "read").await?)
            .await
    }
    .await
    {
        Ok(Some(row)) => {
            state.metrics.record_read("get", "sqlite", "hit");
            // Decompress if needed
            let data = decompress_if_enabled(state, row.0.into()).await?;

            state.metrics.value_size_get_bytes.record(data.len() as f64);
            write_bulk(stream, &data).await?;
        }
        Ok(None) => {
            state.metrics.record_read("get", "sqlite", "miss");
            let response = BytesFrame::Null;
            stream.write_all(&serialize_frame(&response)).await?;
        }
        Err(e) => {
            state.metrics.record_read("get", "sqlite", "error");
            tracing::error!("Failed to GET key {}: {}", key, e);
            let response = BytesFrame::Error("ERR database error".into());
            stream.write_all(&serialize_frame(&response)).await?;
            state.metrics.record_error("storage");
        }
    }

    Ok(())
}

async fn handle_set(
    stream: &mut TcpStream,
    state: &Arc<AppState>,
    key: String,
    value: Bytes,
    expire_option: Option<ExpireOption>,
) -> Result<(), Box<dyn std::error::Error>> {
    let shard_index = state.get_shard(&key);
    let sender = &state.shard_senders[shard_index];

    // An EXAT already past leaves no key, as in Redis and HSETEX: delete it
    // rather than store a dead row that counts as a key until cleanup. EX and
    // PX are at least a second away, and SET doesn't parse PXAT.
    if let Some(ExpireOption::ExAt(deadline)) = expire_option
        && deadline <= chrono::Utc::now().timestamp()
    {
        let response = delete_blob(state, key, shard_index).await;
        stream.write_all(&serialize_frame(&response)).await?;
        return Ok(());
    }

    let value_len = value.len() as f64;
    let value = compress_if_enabled(state, value).await?;
    let stored_len = value.len() as f64;
    let keep_ttl = expire_option == Some(ExpireOption::KeepTtl);

    // Check if async_write is enabled
    if state.cfg.async_write.unwrap_or(false) {
        // Async mode: respond immediately after queueing. The inflight cache
        // serves the value until it commits.
        let queued = if keep_ttl {
            // Held until the write is queued, so no EXPIRE (which isn't
            // always in the inflight cache) is in flight while the expiry is
            // resolved. Plain SETs don't take it; queue_set_keep_ttl covers them.
            let _guard = state.key_locks.lock_keys(&[key.as_str()]).await;
            let pool = &state.check_db_pools[shard_index];
            match shard_manager::queue_set_keep_ttl(
                &state.inflight_cache,
                sender,
                pool,
                key.clone(),
                value,
            )
            .await
            {
                Ok(Ok(())) => Ok(()),
                Ok(Err(e)) => {
                    tracing::error!("Failed to read KEEPTTL expiry for key {}: {}", key, e);
                    Err(BytesFrame::Error("ERR database error".into()))
                }
                Err(_) => {
                    tracing::error!(
                        "Failed to send ASYNC SET operation to shard {}",
                        shard_index
                    );
                    Err(BytesFrame::Error("ERR internal error".into()))
                }
            }
        } else {
            let expires_at = option_expires_at(expire_option);
            let token = shard_manager::next_pending_token();
            let operation = ShardWriteOperation::SetAsync {
                key: key.clone(),
                data: value.clone(),
                expires_at,
                token,
            };
            let pending = Pending::Value {
                data: value,
                expires_at,
                token,
            };
            shard_manager::queue_pending(&state.inflight_cache, sender, key, pending, operation)
                .await
                .map_err(|_| {
                    tracing::error!(
                        "Failed to send ASYNC SET operation to shard {}",
                        shard_index
                    );
                    BytesFrame::Error("ERR internal error".into())
                })
        };

        match queued {
            Ok(()) => {
                state.metrics.value_size_set_bytes.record(value_len);
                state.metrics.stored_value_size_set_bytes.record(stored_len);
                let response = BytesFrame::SimpleString("OK".into());
                stream.write_all(&serialize_frame(&response)).await?;
                state.metrics.record_storage_operation();
            }
            Err(response) => {
                stream.write_all(&serialize_frame(&response)).await?;
                state.metrics.record_error("storage");
            }
        }
    } else {
        // Calculate expires_at timestamp if TTL is provided. The writer
        // resolves KEEPTTL against the row when it commits.
        let expires_at = option_expires_at(expire_option);

        // Sync mode: wait for completion
        let (responder_tx, responder_rx) = oneshot::channel();

        let operation = ShardWriteOperation::Set {
            key,
            data: value,
            expires_at,
            keep_ttl,
            responder: responder_tx,
        };

        if sender.send(operation).await.is_err() {
            tracing::error!("Failed to send SET operation to shard {}", shard_index);
            let response = BytesFrame::Error("ERR internal error".into());
            stream.write_all(&serialize_frame(&response)).await?;
            state.metrics.record_error("storage");
        } else {
            match responder_rx.await {
                Ok(Ok(())) => {
                    state.metrics.value_size_set_bytes.record(value_len);
                    state.metrics.stored_value_size_set_bytes.record(stored_len);
                    let response = BytesFrame::SimpleString("OK".into());
                    stream.write_all(&serialize_frame(&response)).await?;
                    state.metrics.record_storage_operation();
                }
                Ok(Err(e)) => {
                    tracing::error!("Shard writer failed for SET: {}", e);
                    let response = BytesFrame::Error("ERR database error".into());
                    stream.write_all(&serialize_frame(&response)).await?;
                    state.metrics.record_error("storage");
                }
                Err(_) => {
                    tracing::error!("Shard writer task cancelled or panicked for SET");
                    let response = BytesFrame::Error("ERR internal error".into());
                    stream.write_all(&serialize_frame(&response)).await?;
                    state.metrics.record_error("storage");
                }
            }
        }
    }

    Ok(())
}

/// Deletes `key` for a SET whose expiry has already passed, replying OK, as
/// [`delete_hash_field`] does for HSETEX. In async mode reads see the key as
/// gone until the delete commits.
async fn delete_blob(state: &Arc<AppState>, key: String, shard_index: usize) -> BytesFrame {
    let sender = &state.shard_senders[shard_index];

    if state.cfg.async_write.unwrap_or(false) {
        let token = shard_manager::next_pending_token();
        let operation = ShardWriteOperation::DeleteAsync {
            key: key.clone(),
            token,
        };
        let pending = Pending::Deleted(token);
        if shard_manager::queue_pending(&state.inflight_cache, sender, key, pending, operation)
            .await
            .is_err()
        {
            tracing::error!(
                "Failed to send ASYNC DELETE operation to shard {}",
                shard_index
            );
            return BytesFrame::Error("ERR internal error".into());
        }
    } else {
        let (responder_tx, responder_rx) = oneshot::channel();
        let operation = ShardWriteOperation::Delete {
            key,
            responder: responder_tx,
        };
        if sender.send(operation).await.is_err() {
            tracing::error!("Failed to send DELETE operation to shard {}", shard_index);
            return BytesFrame::Error("ERR internal error".into());
        }
        match responder_rx.await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => {
                tracing::error!("Shard writer failed for DELETE: {}", e);
                return BytesFrame::Error("ERR database error".into());
            }
            Err(_) => {
                tracing::error!("Shard writer task cancelled or panicked for DELETE");
                return BytesFrame::Error("ERR internal error".into());
            }
        }
    }
    state.metrics.record_storage_operation();
    BytesFrame::SimpleString("OK".into())
}

async fn handle_del_multiple(
    stream: &mut TcpStream,
    state: &Arc<AppState>,
    keys: Vec<String>,
) -> Result<(), Box<dyn std::error::Error>> {
    let response = del_reply(state, keys).await;
    stream.write_all(&serialize_frame(&response)).await?;
    Ok(())
}

/// DEL's reply. Like every command that takes key locks, it releases them
/// before the reply is written, so a client slow to read can't hold them.
/// Waits for every sync write a command already sent, in send order, pairing
/// each reply with its context. A command must settle them all before it
/// replies, even with an error, so its locks outlive every write it started.
async fn settle<C, T>(
    pending: Vec<(C, oneshot::Receiver<T>)>,
) -> Vec<(C, Result<T, oneshot::error::RecvError>)> {
    let mut settled = Vec::with_capacity(pending.len());
    for (context, responder_rx) in pending {
        settled.push((context, responder_rx.await));
    }
    settled
}

async fn del_reply(state: &Arc<AppState>, mut keys: Vec<String>) -> BytesFrame {
    // Route every key before deleting any, so a redirect or unserved slot leaves them all.
    for key in &keys {
        if let Err(response) = check_key_route(state, key).await {
            return response;
        }
    }

    // A key named twice is deleted and counted once, as in Redis.
    keys.sort_unstable();
    keys.dedup();
    // Held until every delete is queued or committed, so concurrent DELs
    // can't all see a key and all count it as deleted.
    let key_refs: Vec<&str> = keys.iter().map(String::as_str).collect();
    let _guards = state.key_locks.lock_keys(&key_refs).await;

    let mut deleted_count = 0;
    // Sync deletes are all sent before any is awaited, so they share writer
    // batches instead of committing (and waiting out batch_timeout_ms) one by one.
    let mut pending_deletes = Vec::new();
    for key in keys {
        let shard_index = state.get_shard(&key);
        let pool = &state.check_db_pools[shard_index];

        // A queued async SET is in the inflight cache but not the DB yet. It
        // counts as existing: skipping the delete would let that SET commit
        // afterwards and bring the key back. A queued DEL means it's gone.
        // Otherwise check the DB. A failed check (e.g. the shard file is
        // locked or unreadable) must not be reported as "key not found".
        let read_ts = chrono::Utc::now().timestamp();
        let exists =
            match shard_manager::pending_exists_at(&state.inflight_cache, &key, read_ts).await {
                Some(exists) => exists,
                None => match sqlx::query(
                    "SELECT 1 FROM blobs WHERE key = ? AND (expires_at IS NULL OR expires_at > ?)",
                )
                .bind(&key)
                .bind(read_ts)
                .fetch_optional(pool)
                .await
                {
                    Ok(row) => row.is_some(),
                    Err(e) => {
                        tracing::error!("Failed to check DEL existence for key {}: {}", key, e);
                        settle(pending_deletes).await;
                        return BytesFrame::Error("ERR database error".into());
                    }
                },
            };

        if !exists {
            continue; // Key doesn't exist, skip
        }

        let sender = &state.shard_senders[shard_index];

        if state.cfg.async_write.unwrap_or(false) {
            // Async mode: respond immediately after queueing. Reads see the
            // key as gone until the delete commits.
            let token = shard_manager::next_pending_token();
            let operation = ShardWriteOperation::DeleteAsync {
                key: key.clone(),
                token,
            };
            let pending = Pending::Deleted(token);

            if shard_manager::queue_pending(&state.inflight_cache, sender, key, pending, operation)
                .await
                .is_err()
            {
                tracing::error!(
                    "Failed to send ASYNC DELETE operation to shard {}",
                    shard_index
                );
                return BytesFrame::Error("ERR internal error".into());
            }
            deleted_count += 1;
        } else {
            // Sync mode: wait for completion
            let (responder_tx, responder_rx) = oneshot::channel();
            let operation = ShardWriteOperation::Delete {
                key,
                responder: responder_tx,
            };

            if sender.send(operation).await.is_err() {
                tracing::error!("Failed to send DELETE operation to shard {}", shard_index);
                settle(pending_deletes).await;
                return BytesFrame::Error("ERR internal error".into());
            }
            pending_deletes.push(((), responder_rx));
        }
    }

    // Settle every delete before replying, then report the first failure.
    let mut first_error = None;
    for ((), result) in settle(pending_deletes).await {
        match result {
            Ok(Ok(())) => deleted_count += 1,
            Ok(Err(e)) => {
                tracing::error!("Shard writer failed for DELETE: {}", e);
                first_error.get_or_insert("ERR database error");
            }
            Err(_) => {
                tracing::error!("Shard writer task cancelled or panicked for DELETE");
                first_error.get_or_insert("ERR internal error");
            }
        }
    }
    if let Some(error) = first_error {
        return BytesFrame::Error(error.into());
    }

    BytesFrame::Integer(deleted_count)
}

async fn handle_exists(
    stream: &mut TcpStream,
    state: &Arc<AppState>,
    key: String,
) -> Result<(), Box<dyn std::error::Error>> {
    let read_ts = chrono::Utc::now().timestamp();

    // A queued async SET or DEL decides it, as it does for GET.
    if let Some(exists) =
        shard_manager::pending_exists_at(&state.inflight_cache, &key, read_ts).await
    {
        stream
            .write_all(&serialize_frame(&BytesFrame::Integer(exists as i64)))
            .await?;
        return Ok(());
    }

    let shard_index = state.get_shard(&key);
    let pool = &state.db_pools[shard_index];

    match sqlx::query(
        "SELECT 1 FROM blobs WHERE key = ? AND (expires_at IS NULL OR expires_at > ?)",
    )
    .bind(&key)
    .bind(read_ts)
    .fetch_optional(pool)
    .await
    {
        Ok(Some(_)) => {
            let response = BytesFrame::Integer(1);
            stream.write_all(&serialize_frame(&response)).await?;
        }
        Ok(None) => {
            let response = BytesFrame::Integer(0);
            stream.write_all(&serialize_frame(&response)).await?;
        }
        Err(e) => {
            tracing::error!("Failed to check EXISTS for key {}: {}", key, e);
            let response = BytesFrame::Error("ERR database error".into());
            stream.write_all(&serialize_frame(&response)).await?;
        }
    }

    Ok(())
}

async fn handle_ping(
    stream: &mut TcpStream,
    message: Option<Bytes>,
) -> Result<(), Box<dyn std::error::Error>> {
    let response = match message {
        Some(msg) => BytesFrame::BulkString(msg),
        None => BytesFrame::SimpleString("PONG".into()),
    };
    stream.write_all(&serialize_frame(&response)).await?;
    Ok(())
}

fn format_keyspace_info(total_keys: u64) -> String {
    format!("# Keyspace\r\ndb0:keys={total_keys},expires=0,avg_ttl=0\r\n")
}

fn server_mode(state: &AppState) -> &'static str {
    if state.cluster_manager.is_some() {
        "cluster"
    } else {
        "standalone"
    }
}

async fn handle_info(
    stream: &mut TcpStream,
    state: &Arc<AppState>,
    sections: &[String],
) -> Result<(), Box<dyn std::error::Error>> {
    let requested = |name: &str| sections.iter().any(|s| s.eq_ignore_ascii_case(name));
    let all =
        sections.is_empty() || requested("all") || requested("default") || requested("everything");
    let mut parts = Vec::new();
    if all || requested("server") {
        parts.push(format!(
            "# Server\r\n\
             redis_version:{}\r\n\
             redis_mode:{}\r\n\
             process_id:{}\r\n\
             tcp_port:{}\r\n\
             uptime_in_seconds:{}\r\n",
            env!("CARGO_PKG_VERSION"),
            server_mode(state),
            std::process::id(),
            stream.local_addr()?.port(),
            state.started_at.elapsed().as_secs(),
        ));
    }
    if all || requested("stats") {
        parts.push(format!(
            "# Stats\r\ntotal_connections_received:{}\r\ntotal_commands_processed:{}\r\n",
            state.connections_received.load(Ordering::Relaxed),
            state.commands_processed.load(Ordering::Relaxed),
        ));
    }
    if all || requested("replication") {
        parts.push("# Replication\r\nrole:master\r\nconnected_slaves:0\r\n".to_owned());
    }
    if all || requested("cluster") {
        parts.push(format!(
            "# Cluster\r\ncluster_enabled:{}\r\n",
            u8::from(state.cluster_manager.is_some())
        ));
    }
    if all || requested("keyspace") {
        parts.push(format_keyspace_info(state.total_key_count()));
    }
    if all || requested("blobasaur") {
        parts.push(format!(
            "# Blobasaur\r\n\
             blobasaur_version:{}\r\n\
             shards:{}\r\n\
             data_dir:{}\r\n\
             async_write:{}\r\n\
             batch_size:{}\r\n\
             batch_timeout_ms:{}\r\n\
             write_queue_capacity:{}\r\n",
            env!("CARGO_PKG_VERSION"),
            state.cfg.num_shards,
            state.cfg.data_dir,
            state.cfg.async_write.unwrap_or(false),
            state.cfg.batch_size.unwrap_or(1),
            state.cfg.batch_timeout_ms.unwrap_or(0),
            state.cfg.write_queue_capacity()
        ));
    }
    let info = parts.join("\r\n");
    let response = BytesFrame::BulkString(info.into_bytes().into());
    stream.write_all(&serialize_frame(&response)).await?;
    Ok(())
}

async fn handle_hello(
    stream: &mut TcpStream,
    state: &AppState,
    client: &mut ClientState,
    protover: Option<u64>,
    setname: Option<String>,
) -> Result<(), Box<dyn std::error::Error>> {
    // Only RESP2 is supported. If the client requests a different protocol
    // version, return NOPROTO so it can fall back to RESP2.
    if let Some(ver) = protover
        && ver != 2
    {
        let response = BytesFrame::Error(
            format!(
                "NOPROTO unsupported protocol version {}, only RESP2 is supported",
                ver
            )
            .into(),
        );
        stream.write_all(&serialize_frame(&response)).await?;
        return Ok(());
    }

    if let Some(name) = setname {
        client.name = name;
    }

    // Return server info as a RESP2 flat array of key-value pairs
    let response = BytesFrame::Array(vec![
        BytesFrame::BulkString("server".into()),
        BytesFrame::BulkString("blobasaur".into()),
        BytesFrame::BulkString("version".into()),
        BytesFrame::BulkString(env!("CARGO_PKG_VERSION").into()),
        BytesFrame::BulkString("proto".into()),
        BytesFrame::Integer(2),
        BytesFrame::BulkString("id".into()),
        BytesFrame::Integer(client.id),
        BytesFrame::BulkString("mode".into()),
        BytesFrame::BulkString(server_mode(state).into()),
        BytesFrame::BulkString("role".into()),
        BytesFrame::BulkString("master".into()),
        BytesFrame::BulkString("modules".into()),
        BytesFrame::Array(vec![]),
    ]);
    stream.write_all(&serialize_frame(&response)).await?;
    Ok(())
}

fn is_valid_hash_namespace(namespace: &str) -> bool {
    !namespace.is_empty()
        && namespace
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
}

async fn validate_hash_namespace(
    stream: &mut TcpStream,
    namespace: &str,
) -> Result<bool, Box<dyn std::error::Error>> {
    if is_valid_hash_namespace(namespace) {
        return Ok(true);
    }

    let response = BytesFrame::Error(
        "ERR invalid hash namespace: must be non-empty and contain only [A-Za-z0-9_]".into(),
    );
    stream.write_all(&serialize_frame(&response)).await?;
    Ok(false)
}

/// Whether a live hash field exists, for the commands that check before
/// writing. A queued async write or delete of the field decides it; otherwise
/// the DB does. The inflight cache must be checked first: an entry is cleared
/// only once its op has committed, so a miss means the DB already has it. A DB
/// check made first could run before a queued op commits, and the cache check
/// after it clears.
async fn hash_field_live(
    state: &AppState,
    pool: &sqlx::SqlitePool,
    namespace: &str,
    key: &str,
) -> Result<bool, sqlx::Error> {
    let read_ts = chrono::Utc::now().timestamp();
    let namespaced_key = state.namespaced_key(namespace, key);
    if let Some(exists) =
        shard_manager::pending_exists_at(&state.inflight_hcache, &namespaced_key, read_ts).await
    {
        return Ok(exists);
    }

    let table_name = shard_manager::namespace_table(namespace);
    let query = format!(
        "SELECT 1 FROM {} WHERE key = ? AND (expires_at IS NULL OR expires_at > ?)",
        table_name
    );
    match sqlx::query(sqlx::AssertSqlSafe(query))
        .bind(key)
        .bind(read_ts)
        .fetch_optional(pool)
        .await
    {
        Ok(row) => Ok(row.is_some()),
        Err(e) if shard_manager::is_missing_table(&e, &table_name) => Ok(false),
        Err(e) => Err(e),
    }
}

/// Returns the existing live expiry of a hash field (checking the inflight
/// cache first, then SQLite), or `None` if the field is absent, expired, or
/// persistent. Used by async `HSETEX ... KEEPTTL` so the cached entry carries
/// the deadline that the writer will preserve.
async fn hash_field_live_expires_at(
    state: &Arc<AppState>,
    pool: &sqlx::SqlitePool,
    namespace: &str,
    key: &str,
) -> Result<Option<i64>, sqlx::Error> {
    let read_ts = chrono::Utc::now().timestamp();
    let namespaced_key = state.namespaced_key(namespace, key);
    if let Some(pending) = state.inflight_hcache.get(&namespaced_key).await {
        return Ok(match pending {
            Pending::Value { expires_at, .. }
                if !shard_manager::is_expired_at(expires_at, read_ts) =>
            {
                expires_at
            }
            _ => None,
        });
    }
    let table_name = shard_manager::namespace_table(namespace);
    let query = format!(
        "SELECT expires_at FROM {} WHERE key = ? AND (expires_at IS NULL OR expires_at > ?)",
        table_name
    );
    match sqlx::query_as::<_, (Option<i64>,)>(sqlx::AssertSqlSafe(query))
        .bind(key)
        .bind(read_ts)
        .fetch_optional(pool)
        .await
    {
        Ok(Some((expires_at,))) => Ok(expires_at),
        Ok(None) => Ok(None),
        Err(e) if shard_manager::is_missing_table(&e, &table_name) => Ok(None),
        Err(e) => Err(e),
    }
}

async fn handle_hget(
    stream: &mut TcpStream,
    state: &Arc<AppState>,
    namespace: String,
    key: String,
) -> Result<(), Box<dyn std::error::Error>> {
    if !validate_hash_namespace(stream, &namespace).await? {
        return Ok(());
    }

    // Check if we should handle this hash operation locally in a cluster
    if let Err(response) = check_hash_route(state, &namespace, &key).await {
        stream.write_all(&serialize_frame(&response)).await?;
        return Ok(());
    }

    let read_ts = chrono::Utc::now().timestamp();

    // First check inflight cache for pending writes
    let namespaced_key = state.namespaced_key(&namespace, &key);
    match state.inflight_hcache.get(&namespaced_key).await {
        Some(Pending::Value {
            data, expires_at, ..
        }) if !shard_manager::is_expired_at(expires_at, read_ts) => {
            state.metrics.record_read("hget", "inflight", "hit");
            // Decompress if needed
            let data = decompress_if_enabled(state, data).await?;

            state
                .metrics
                .value_size_hget_bytes
                .record(data.len() as f64);
            write_bulk(stream, &data).await?;
            return Ok(());
        }
        // A queued HDEL, or a queued HSETEX that has already expired.
        Some(_) => {
            state.metrics.record_read("hget", "inflight", "miss");
            stream
                .write_all(&serialize_frame(&BytesFrame::Null))
                .await?;
            return Ok(());
        }
        None => {}
    }

    let shard_index = state.get_shard(&key);
    let pool = &state.db_pools[shard_index];
    let table_name = shard_manager::namespace_table(&namespace);

    let query = format!(
        "SELECT data FROM {} WHERE key = ? AND (expires_at IS NULL OR expires_at > ?)",
        table_name
    );

    let query = sqlx::query_as::<_, (Vec<u8>,)>(sqlx::AssertSqlSafe(query))
        .bind(&key)
        .bind(read_ts);
    let shard_metrics = &state.shard_senders[shard_index].metrics;
    match async {
        query
            .fetch_optional(&mut *shard_metrics.acquire(pool, "read").await?)
            .await
    }
    .await
    {
        Ok(Some(row)) => {
            state.metrics.record_read("hget", "sqlite", "hit");
            // Decompress if needed
            let data = decompress_if_enabled(state, row.0.into()).await?;

            state
                .metrics
                .value_size_hget_bytes
                .record(data.len() as f64);
            write_bulk(stream, &data).await?;
        }
        Ok(None) => {
            state.metrics.record_read("hget", "sqlite", "miss");
            let response = BytesFrame::Null;
            stream.write_all(&serialize_frame(&response)).await?;
        }
        Err(e) if shard_manager::is_missing_table(&e, &table_name) => {
            state.metrics.record_read("hget", "sqlite", "miss");
            stream
                .write_all(&serialize_frame(&BytesFrame::Null))
                .await?;
        }
        Err(e) => {
            state.metrics.record_read("hget", "sqlite", "error");
            tracing::error!("Failed to HGET namespace {} key {}: {}", namespace, key, e);
            let response = BytesFrame::Error("ERR database error".into());
            stream.write_all(&serialize_frame(&response)).await?;
        }
    }

    Ok(())
}

async fn handle_hset(
    stream: &mut TcpStream,
    state: &Arc<AppState>,
    namespace: String,
    key: String,
    value: Bytes,
) -> Result<(), Box<dyn std::error::Error>> {
    if !validate_hash_namespace(stream, &namespace).await? {
        return Ok(());
    }
    let response = hset_reply(state, namespace, key, value).await?;
    stream.write_all(&serialize_frame(&response)).await?;
    Ok(())
}

/// HSET's reply; it releases its key lock before the reply is written, as DEL.
async fn hset_reply(
    state: &Arc<AppState>,
    namespace: String,
    key: String,
    value: Bytes,
) -> Result<BytesFrame, Box<dyn std::error::Error>> {
    // Check if we should handle this hash operation locally in a cluster
    if let Err(response) = check_hash_route(state, &namespace, &key).await {
        return Ok(response);
    }

    let value_len = value.len() as f64;

    let shard_index = state.get_shard(&key);
    let pool = &state.check_db_pools[shard_index];

    // Held until the write is queued or committed, so concurrent HSETs of a
    // new field can't all report it as added.
    let _guard = state
        .key_locks
        .lock_fields(&namespace, &[key.as_str()])
        .await;

    let existed_before = match hash_field_live(state, pool, &namespace, &key).await {
        Ok(exists) => exists,
        Err(e) => {
            tracing::error!(
                "Failed to check HSET existence for namespace {} key {}: {}",
                namespace,
                key,
                e
            );
            return Ok(BytesFrame::Error("ERR database error".into()));
        }
    };
    let added = BytesFrame::Integer(if existed_before { 0 } else { 1 });

    let sender = &state.shard_senders[shard_index];

    // Compress data if storage compression is enabled
    let value = compress_if_enabled(state, value).await?;
    let stored_len = value.len() as f64;

    if state.cfg.async_write.unwrap_or(false) {
        // Async mode: respond immediately after queueing. The inflight cache
        // serves the value until it commits.
        let namespaced_key = state.namespaced_key(&namespace, &key);
        let token = shard_manager::next_pending_token();
        let operation = ShardWriteOperation::HSetAsync {
            namespace,
            keep_ttl: false,
            key,
            data: value.clone(),
            token,
        };
        let pending = Pending::Value {
            data: value,
            expires_at: None,
            token,
        };

        if shard_manager::queue_pending(
            &state.inflight_hcache,
            sender,
            namespaced_key,
            pending,
            operation,
        )
        .await
        .is_err()
        {
            tracing::error!(
                "Failed to send ASYNC HSET operation to shard {}",
                shard_index
            );
            return Ok(BytesFrame::Error("ERR internal error".into()));
        }
    } else {
        // Sync mode: wait for completion
        let (responder_tx, responder_rx) = oneshot::channel();
        let operation = ShardWriteOperation::HSet {
            namespace,
            keep_ttl: false,
            key,
            data: value,
            responder: responder_tx,
        };

        if sender.send(operation).await.is_err() {
            tracing::error!("Failed to send HSET operation to shard {}", shard_index);
            return Ok(BytesFrame::Error("ERR internal error".into()));
        }
        match responder_rx.await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => {
                tracing::error!("Shard writer failed for HSET: {}", e);
                return Ok(BytesFrame::Error("ERR database error".into()));
            }
            Err(_) => {
                tracing::error!("Shard writer task cancelled or panicked for HSET");
                return Ok(BytesFrame::Error("ERR internal error".into()));
            }
        }
    }

    state.metrics.value_size_hset_bytes.record(value_len);
    state
        .metrics
        .stored_value_size_hset_bytes
        .record(stored_len);
    Ok(added)
}

async fn handle_hsetex(
    stream: &mut TcpStream,
    state: &Arc<AppState>,
    key: String,
    fnx: bool,
    fxx: bool,
    expire_option: Option<crate::redis::protocol::ExpireOption>,
    fields: Vec<(String, Bytes)>,
) -> Result<(), Box<dyn std::error::Error>> {
    // In Blobasaur, the hash key is the namespace, and fields are the actual keys
    let namespace = key;

    if !validate_hash_namespace(stream, &namespace).await? {
        return Ok(());
    }

    let response = hsetex_reply(state, namespace, fnx, fxx, expire_option, fields).await?;
    stream.write_all(&serialize_frame(&response)).await?;
    Ok(())
}

/// HSETEX's reply; it releases its key locks before the reply is written, as
/// DEL.
async fn hsetex_reply(
    state: &Arc<AppState>,
    namespace: String,
    fnx: bool,
    fxx: bool,
    expire_option: Option<crate::redis::protocol::ExpireOption>,
    fields: Vec<(String, Bytes)>,
) -> Result<BytesFrame, Box<dyn std::error::Error>> {
    // Route every field before locking or checking FNX/FXX, so a redirect or
    // unserved slot leaves the hash untouched and isn't masked by another field.
    for (field_key, _) in &fields {
        if let Err(response) = check_hash_route(state, &namespace, field_key).await {
            return Ok(response);
        }
    }

    // Held until every write is queued or committed, so the FNX/FXX condition
    // still holds when the writes land. Plain HSETEX checks nothing but still
    // takes them, so its writes can't land between another command's check and
    // write.
    let field_refs: Vec<&str> = fields
        .iter()
        .map(|(field_key, _)| field_key.as_str())
        .collect();
    let _guards = state.key_locks.lock_fields(&namespace, &field_refs).await;

    // Resolved only now, so time spent waiting for the locks doesn't shorten
    // a relative TTL.
    let keep_ttl = expire_option == Some(ExpireOption::KeepTtl);
    let expires_at = option_expires_at(expire_option);

    // Check every field before writing any, so a failed FNX/FXX condition
    // leaves the hash untouched.
    let mut checked = Vec::with_capacity(fields.len());
    for (field_key, field_value) in fields {
        let shard_index = state.get_shard(&field_key);

        // Only FNX/FXX depend on whether the field exists.
        if fnx || fxx {
            let pool = &state.check_db_pools[shard_index];
            let exists = match hash_field_live(state, pool, &namespace, &field_key).await {
                Ok(exists) => exists,
                Err(e) => {
                    tracing::error!(
                        "Failed to check field existence for namespace {} key {}: {}",
                        namespace,
                        field_key,
                        e
                    );
                    return Ok(BytesFrame::Error("ERR database error".into()));
                }
            };

            // FNX sets only if no field exists, FXX only if all of them do.
            if (fnx && exists) || (fxx && !exists) {
                return Ok(BytesFrame::Integer(0));
            }
        }

        checked.push((field_key, field_value, shard_index));
    }

    if expires_at.is_some_and(|deadline| deadline <= chrono::Utc::now().timestamp()) {
        for (field, _, shard) in checked {
            let reply = delete_hash_field(state, namespace.clone(), field, shard).await;
            if matches!(reply, BytesFrame::Error(_)) {
                return Ok(reply);
            }
        }
        return Ok(BytesFrame::Integer(1));
    }

    // A field repeated in one command is written in order, so the last value wins.
    // Sync writes are all sent before any is awaited, so they share writer
    // batches instead of committing (and waiting out batch_timeout_ms) one by one.
    let mut pending_writes = Vec::new();
    for (field_key, field_value, shard_index) in checked {
        let value_len = field_value.len() as f64;
        let sender = &state.shard_senders[shard_index];

        // Compress data if storage compression is enabled
        // The boxed error isn't Send, so keep only its message across the await.
        let compressed_value = match compress_if_enabled(state, field_value)
            .await
            .map_err(|e| e.to_string())
        {
            Ok(value) => value,
            Err(message) => {
                settle(pending_writes).await;
                return Err(message.into());
            }
        };
        let stored_len = compressed_value.len() as f64;

        if state.cfg.async_write.unwrap_or(false) {
            // The inflight cache serves the value until it commits.
            let pending_expires_at = if keep_ttl {
                let pool = &state.check_db_pools[shard_index];
                match hash_field_live_expires_at(state, pool, &namespace, &field_key).await {
                    Ok(exp) => exp,
                    Err(e) => {
                        tracing::error!(
                            "Failed to read KEEPTTL expiry for namespace {} key {}: {}",
                            namespace,
                            field_key,
                            e
                        );
                        return Ok(BytesFrame::Error("ERR database error".into()));
                    }
                }
            } else {
                expires_at
            };
            let namespaced_key = state.namespaced_key(&namespace, &field_key);
            let token = shard_manager::next_pending_token();
            let pending = Pending::Value {
                data: compressed_value.clone(),
                expires_at: pending_expires_at,
                token,
            };
            // Commit the exact resolved expiry that `inflight_hcache` advertises
            // (including KEEPTTL): re-evaluating `expires_at > now` at commit time
            // would turn an already-passed deadline into NULL (permanent) after
            // async reads had already returned nil.
            let operation = if let Some(exp) = pending_expires_at {
                ShardWriteOperation::HSetExAsync {
                    namespace: namespace.clone(),
                    key: field_key,
                    data: compressed_value,
                    expires_at: exp,
                    token,
                }
            } else {
                ShardWriteOperation::HSetAsync {
                    namespace: namespace.clone(),
                    keep_ttl: false,
                    key: field_key,
                    data: compressed_value,
                    token,
                }
            };

            if shard_manager::queue_pending(
                &state.inflight_hcache,
                sender,
                namespaced_key,
                pending,
                operation,
            )
            .await
            .is_err()
            {
                tracing::error!(
                    "Failed to send ASYNC HSETEX operation to shard {}",
                    shard_index
                );
                return Ok(BytesFrame::Error("ERR internal error".into()));
            }
            state.metrics.value_size_hset_bytes.record(value_len);
            state
                .metrics
                .stored_value_size_hset_bytes
                .record(stored_len);
        } else {
            // Sync mode: wait for completion
            let (responder_tx, responder_rx) = oneshot::channel();

            let operation = if let Some(exp) = expires_at {
                ShardWriteOperation::HSetEx {
                    namespace: namespace.clone(),
                    key: field_key,
                    data: compressed_value,
                    expires_at: exp,
                    responder: responder_tx,
                }
            } else {
                ShardWriteOperation::HSet {
                    namespace: namespace.clone(),
                    keep_ttl,
                    key: field_key,
                    data: compressed_value,
                    responder: responder_tx,
                }
            };

            if sender.send(operation).await.is_err() {
                tracing::error!("Failed to send HSETEX operation to shard {}", shard_index);
                settle(pending_writes).await;
                return Ok(BytesFrame::Error("ERR internal error".into()));
            }
            // Sizes are recorded once the write commits, so failures don't count.
            pending_writes.push(((value_len, stored_len), responder_rx));
        }
    }

    // Settle every write before replying, then report the first failure.
    let mut first_error = None;
    for ((value_len, stored_len), result) in settle(pending_writes).await {
        match result {
            Ok(Ok(())) => {
                state.metrics.value_size_hset_bytes.record(value_len);
                state
                    .metrics
                    .stored_value_size_hset_bytes
                    .record(stored_len);
            }
            Ok(Err(e)) => {
                tracing::error!("Shard writer failed for HSETEX: {}", e);
                first_error.get_or_insert("ERR database error");
            }
            Err(_) => {
                tracing::error!("Shard writer task cancelled or panicked for HSETEX");
                first_error.get_or_insert("ERR internal error");
            }
        }
    }
    if let Some(error) = first_error {
        return Ok(BytesFrame::Error(error.into()));
    }

    // Unlike HSET, HSETEX doesn't count new fields: Redis replies 1 once it
    // has set every field (and 0 above, when FNX/FXX sets none).
    Ok(BytesFrame::Integer(1))
}

async fn handle_hdel(
    stream: &mut TcpStream,
    state: &Arc<AppState>,
    namespace: String,
    key: String,
) -> Result<(), Box<dyn std::error::Error>> {
    if !validate_hash_namespace(stream, &namespace).await? {
        return Ok(());
    }
    let response = hdel_reply(state, namespace, key).await;
    stream.write_all(&serialize_frame(&response)).await?;
    Ok(())
}

/// HDEL's reply; it releases its key lock before the reply is written, as DEL.
async fn hdel_reply(state: &Arc<AppState>, namespace: String, key: String) -> BytesFrame {
    // Check if we should handle this hash operation locally in a cluster
    if let Err(response) = check_hash_route(state, &namespace, &key).await {
        return response;
    }

    let shard_index = state.get_shard(&key);
    let pool = &state.check_db_pools[shard_index];

    // Held until the delete is queued or committed, as in DEL.
    let _guard = state
        .key_locks
        .lock_fields(&namespace, &[key.as_str()])
        .await;

    // A queued async HSET counts as existing: skipping the delete would let
    // that HSET commit afterwards and bring the field back. A failed check
    // must surface instead of being reported as "not found".
    let exists = match hash_field_live(state, pool, &namespace, &key).await {
        Ok(exists) => exists,
        Err(e) => {
            tracing::error!(
                "Failed to check HDEL existence for namespace {} key {}: {}",
                namespace,
                key,
                e
            );
            return BytesFrame::Error("ERR database error".into());
        }
    };

    if !exists {
        // Redis HDEL returns the number of keys deleted
        return BytesFrame::Integer(0);
    }

    delete_hash_field(state, namespace, key, shard_index).await
}

async fn delete_hash_field(
    state: &Arc<AppState>,
    namespace: String,
    key: String,
    shard_index: usize,
) -> BytesFrame {
    let sender = &state.shard_senders[shard_index];

    if state.cfg.async_write.unwrap_or(false) {
        // Async mode: respond immediately after queueing. Reads see the field
        // as gone until the delete commits.
        let namespaced_key = state.namespaced_key(&namespace, &key);
        let token = shard_manager::next_pending_token();
        let operation = ShardWriteOperation::HDeleteAsync {
            namespace,
            key,
            token,
        };
        let pending = Pending::Deleted(token);

        if shard_manager::queue_pending(
            &state.inflight_hcache,
            sender,
            namespaced_key,
            pending,
            operation,
        )
        .await
        .is_err()
        {
            tracing::error!(
                "Failed to send ASYNC HDEL operation to shard {}",
                shard_index
            );
            return BytesFrame::Error("ERR internal error".into());
        }
        BytesFrame::Integer(1)
    } else {
        // Sync mode: wait for completion
        let (responder_tx, responder_rx) = oneshot::channel();
        let operation = ShardWriteOperation::HDelete {
            namespace,
            key,
            responder: responder_tx,
        };

        if sender.send(operation).await.is_err() {
            tracing::error!("Failed to send HDEL operation to shard {}", shard_index);
            return BytesFrame::Error("ERR internal error".into());
        }
        match responder_rx.await {
            Ok(Ok(())) => BytesFrame::Integer(1),
            Ok(Err(e)) => {
                tracing::error!("Shard writer failed for HDEL: {}", e);
                BytesFrame::Error("ERR database error".into())
            }
            Err(_) => {
                tracing::error!("Shard writer task cancelled or panicked for HDEL");
                BytesFrame::Error("ERR internal error".into())
            }
        }
    }
}

async fn handle_hexists(
    stream: &mut TcpStream,
    state: &Arc<AppState>,
    namespace: String,
    key: String,
) -> Result<(), Box<dyn std::error::Error>> {
    if !validate_hash_namespace(stream, &namespace).await? {
        return Ok(());
    }

    // Check if we should handle this hash operation locally in a cluster
    if let Err(response) = check_hash_route(state, &namespace, &key).await {
        stream.write_all(&serialize_frame(&response)).await?;
        return Ok(());
    }

    let read_ts = chrono::Utc::now().timestamp();

    // A queued async HSET or HDEL decides it, as it does for HGET.
    if let Some(exists) = shard_manager::pending_exists_at(
        &state.inflight_hcache,
        &state.namespaced_key(&namespace, &key),
        read_ts,
    )
    .await
    {
        stream
            .write_all(&serialize_frame(&BytesFrame::Integer(exists as i64)))
            .await?;
        return Ok(());
    }

    let shard_index = state.get_shard(&key);
    let pool = &state.db_pools[shard_index];
    let table_name = shard_manager::namespace_table(&namespace);

    let query = format!(
        "SELECT 1 FROM {} WHERE key = ? AND (expires_at IS NULL OR expires_at > ?)",
        table_name
    );

    match sqlx::query(sqlx::AssertSqlSafe(query))
        .bind(&key)
        .bind(read_ts)
        .fetch_optional(pool)
        .await
    {
        Ok(Some(_)) => {
            let response = BytesFrame::Integer(1);
            stream.write_all(&serialize_frame(&response)).await?;
        }
        Ok(None) => {
            let response = BytesFrame::Integer(0);
            stream.write_all(&serialize_frame(&response)).await?;
        }
        Err(e) if shard_manager::is_missing_table(&e, &table_name) => {
            stream
                .write_all(&serialize_frame(&BytesFrame::Integer(0)))
                .await?;
        }
        Err(e) => {
            tracing::error!(
                "Failed to check HEXISTS for namespace {} key {}: {}",
                namespace,
                key,
                e
            );
            let response = BytesFrame::Error("ERR database error".into());
            stream.write_all(&serialize_frame(&response)).await?;
        }
    }

    Ok(())
}

async fn handle_hexpire(
    stream: &mut TcpStream,
    state: &Arc<AppState>,
    key: String,
    seconds: i64,
    condition: Option<HExpireCondition>,
    fields: Vec<String>,
) -> Result<(), Box<dyn std::error::Error>> {
    let deadline = Deadline::In(seconds);
    handle_hexpire_internal(stream, state, key, deadline, condition, fields).await
}

async fn handle_hexpireat(
    stream: &mut TcpStream,
    state: &Arc<AppState>,
    key: String,
    unix_time_seconds: i64,
    condition: Option<HExpireCondition>,
    fields: Vec<String>,
) -> Result<(), Box<dyn std::error::Error>> {
    let deadline = Deadline::At(unix_time_seconds);
    handle_hexpire_internal(stream, state, key, deadline, condition, fields).await
}

/// When an expiry set by a command falls: `In` seconds from when the command
/// gets its key locks, or `At` a Unix time. A relative one is resolved only
/// once the locks are held, so time spent waiting for them doesn't shorten it.
#[derive(Clone, Copy)]
enum Deadline {
    In(i64),
    At(i64),
}

/// `now` in whole seconds, rounded up.
fn whole_secs_up(now: chrono::DateTime<chrono::Utc>) -> i64 {
    now.timestamp() + i64::from(now.timestamp_subsec_nanos() > 0)
}

/// The stored expiry for a TTL of `seconds` from `now`. Expiry is in whole
/// seconds and a key is expired from that second on, so `now` rounds up and
/// the key lives at least `seconds`. A TTL of zero or less is already due.
fn expiry_from(now: chrono::DateTime<chrono::Utc>, seconds: i64) -> i64 {
    if seconds <= 0 {
        return now.timestamp() + seconds;
    }
    whole_secs_up(now) + seconds
}

fn expiry_in(seconds: i64) -> i64 {
    expiry_from(chrono::Utc::now(), seconds)
}

/// The expiry an EX/PX/EXAT/PXAT option sets, resolved now; `None` for
/// KEEPTTL or no option.
fn option_expires_at(option: Option<ExpireOption>) -> Option<i64> {
    match option {
        Some(ExpireOption::Ex(seconds)) => Some(expiry_in(seconds as i64)),
        // Rounded up (the parser has range-checked it).
        Some(ExpireOption::Px(millis)) => Some(expiry_in(millis.div_ceil(1000) as i64)),
        Some(ExpireOption::ExAt(timestamp)) => Some(timestamp),
        Some(ExpireOption::PxAt(timestamp)) => Some(pxat_secs(timestamp)),
        Some(ExpireOption::KeepTtl) | None => None,
    }
}

/// A Unix time in milliseconds as a whole-second expiry, rounded up so the
/// field doesn't expire before the millisecond asked for.
fn pxat_secs(millis: i64) -> i64 {
    millis.div_euclid(1000) + i64::from(millis.rem_euclid(1000) > 0)
}

impl Deadline {
    fn resolve(self) -> i64 {
        match self {
            Deadline::In(seconds) => expiry_in(seconds),
            Deadline::At(timestamp) => timestamp,
        }
    }
}

/// Shared implementation for HEXPIRE and HEXPIREAT.
async fn handle_hexpire_internal(
    stream: &mut TcpStream,
    state: &Arc<AppState>,
    key: String,
    deadline: Deadline,
    condition: Option<HExpireCondition>,
    fields: Vec<String>,
) -> Result<(), Box<dyn std::error::Error>> {
    // In Blobasaur, the hash key is the namespace, and fields are the actual keys
    let namespace = key;

    if !validate_hash_namespace(stream, &namespace).await? {
        return Ok(());
    }

    let response = hexpire_reply(state, namespace, deadline, condition, fields).await;
    if matches!(response, BytesFrame::Array(_)) {
        state.metrics.record_storage_operation();
    }
    stream.write_all(&serialize_frame(&response)).await?;
    Ok(())
}

/// HEXPIRE's reply; it releases its key locks before the reply is written, as
/// DEL.
async fn hexpire_reply(
    state: &Arc<AppState>,
    namespace: String,
    deadline: Deadline,
    condition: Option<HExpireCondition>,
    fields: Vec<String>,
) -> BytesFrame {
    // Route every field before expiring any, so a redirect or unserved slot leaves them all.
    for field_key in &fields {
        if let Err(response) = check_hash_route(state, &namespace, field_key).await {
            return response;
        }
    }

    // An expiry in the past removes a field, so this orders against the
    // commands that check one, as in HDEL.
    let field_refs: Vec<&str> = fields.iter().map(String::as_str).collect();
    let _guards = state.key_locks.lock_fields(&namespace, &field_refs).await;
    let expires_at = deadline.resolve();

    // Every op is sent before any is awaited, so they share writer batches
    // instead of committing (and waiting out batch_timeout_ms) one by one.
    let mut pending = Vec::with_capacity(fields.len());
    for field_key in fields {
        let shard_index = state.get_shard(&field_key);
        let sender = &state.shard_senders[shard_index];

        let (responder_tx, responder_rx) = oneshot::channel();

        let operation = ShardWriteOperation::HExpire {
            namespace: namespace.clone(),
            key: field_key.clone(),
            expires_at,
            condition,
            responder: responder_tx,
        };

        if sender.send(operation).await.is_err() {
            tracing::error!("Failed to send HEXPIRE operation to shard {}", shard_index);
            state.metrics.record_error("storage");
            settle(pending).await;
            return BytesFrame::Error("ERR internal error".into());
        }
        pending.push((field_key, responder_rx));
    }

    // Settle every op before replying, then report the first failure.
    let mut field_results: Vec<i64> = Vec::with_capacity(pending.len());
    let mut failed = false;
    for (field_key, result) in settle(pending).await {
        match result {
            Ok(Ok(result_code)) => field_results.push(result_code),
            Ok(Err(e)) => {
                tracing::error!(
                    "HEXPIRE operation failed for namespace {} key {}: {}",
                    namespace,
                    field_key,
                    e
                );
                state.metrics.record_error("storage");
                failed = true;
            }
            Err(_) => {
                tracing::error!("Shard writer task cancelled or panicked for HEXPIRE");
                state.metrics.record_error("storage");
                failed = true;
            }
        }
    }
    if failed {
        return BytesFrame::Error("ERR internal error".into());
    }

    // Return array of integers, one per field
    BytesFrame::Array(field_results.into_iter().map(BytesFrame::Integer).collect())
}

// Cluster command handlers
async fn handle_cluster_nodes(
    stream: &mut TcpStream,
    state: &Arc<AppState>,
) -> Result<(), Box<dyn std::error::Error>> {
    tracing::debug!("Handling CLUSTER NODES command");
    if let Some(ref cluster_manager) = state.cluster_manager {
        let nodes_info = cluster_manager.get_cluster_nodes().await;
        let response = BytesFrame::BulkString(nodes_info.into());
        stream.write_all(&serialize_frame(&response)).await?;
    } else {
        let response = BytesFrame::Error("ERR This instance has cluster support disabled".into());
        stream.write_all(&serialize_frame(&response)).await?;
    }
    Ok(())
}

async fn handle_cluster_info(
    stream: &mut TcpStream,
    state: &Arc<AppState>,
) -> Result<(), Box<dyn std::error::Error>> {
    if let Some(ref cluster_manager) = state.cluster_manager {
        let cluster_info = cluster_manager.get_cluster_info().await;
        let response = BytesFrame::BulkString(cluster_info.into());
        stream.write_all(&serialize_frame(&response)).await?;
    } else {
        let response = BytesFrame::Error("ERR This instance has cluster support disabled".into());
        stream.write_all(&serialize_frame(&response)).await?;
    }
    Ok(())
}

/// Redis CLUSTER SLOTS reply: one `[start, end, [ip, port, node_id]]` entry per range.
fn cluster_slots_frame(ranges: &[SlotRange]) -> BytesFrame {
    BytesFrame::Array(
        ranges
            .iter()
            .map(|range| {
                BytesFrame::Array(vec![
                    BytesFrame::Integer(range.start as i64),
                    BytesFrame::Integer(range.end as i64),
                    BytesFrame::Array(vec![
                        BytesFrame::BulkString(range.ip.clone().into()),
                        BytesFrame::Integer(range.port as i64),
                        BytesFrame::BulkString(range.node_id.clone().into()),
                    ]),
                ])
            })
            .collect(),
    )
}

async fn handle_cluster_slots(
    stream: &mut TcpStream,
    state: &Arc<AppState>,
) -> Result<(), Box<dyn std::error::Error>> {
    let response = if let Some(ref cluster_manager) = state.cluster_manager {
        cluster_slots_frame(&cluster_manager.get_cluster_slots().await)
    } else {
        BytesFrame::Error("ERR This instance has cluster support disabled".into())
    };
    stream.write_all(&serialize_frame(&response)).await?;
    Ok(())
}

async fn handle_cluster_addslots(
    stream: &mut TcpStream,
    state: &Arc<AppState>,
    slots: Vec<u16>,
) -> Result<(), Box<dyn std::error::Error>> {
    if let Some(ref cluster_manager) = state.cluster_manager {
        match cluster_manager.add_slots(slots).await {
            Ok(()) => {
                let response = BytesFrame::SimpleString("OK".into());
                stream.write_all(&serialize_frame(&response)).await?;
            }
            Err(e) => {
                tracing::error!("Failed to add slots: {}", e);
                let response = BytesFrame::Error("ERR failed to add slots".into());
                stream.write_all(&serialize_frame(&response)).await?;
            }
        }
    } else {
        let response = BytesFrame::Error("ERR This instance has cluster support disabled".into());
        stream.write_all(&serialize_frame(&response)).await?;
    }
    Ok(())
}

async fn handle_cluster_delslots(
    stream: &mut TcpStream,
    state: &Arc<AppState>,
    slots: Vec<u16>,
) -> Result<(), Box<dyn std::error::Error>> {
    if let Some(ref cluster_manager) = state.cluster_manager {
        match cluster_manager.remove_slots(slots).await {
            Ok(()) => {
                let response = BytesFrame::SimpleString("OK".into());
                stream.write_all(&serialize_frame(&response)).await?;
            }
            Err(e) => {
                tracing::error!("Failed to remove slots: {}", e);
                let response = BytesFrame::Error("ERR failed to remove slots".into());
                stream.write_all(&serialize_frame(&response)).await?;
            }
        }
    } else {
        let response = BytesFrame::Error("ERR This instance has cluster support disabled".into());
        stream.write_all(&serialize_frame(&response)).await?;
    }
    Ok(())
}

async fn handle_cluster_keyslot(
    stream: &mut TcpStream,
    key: String,
) -> Result<(), Box<dyn std::error::Error>> {
    let slot = ClusterManager::calculate_slot(&key);
    let response = BytesFrame::Integer(slot as i64);
    stream.write_all(&serialize_frame(&response)).await?;
    Ok(())
}

async fn handle_ttl(
    stream: &mut TcpStream,
    state: &Arc<AppState>,
    key: String,
) -> Result<(), Box<dyn std::error::Error>> {
    let now = chrono::Utc::now();

    // A queued SET or DEL decides it, as it does for GET.
    if let Some(pending) = state.inflight_cache.get(&key).await {
        let ttl = match pending {
            Pending::Value {
                expires_at: None, ..
            } => -1,
            Pending::Value {
                expires_at: Some(expires_at),
                ..
            } if expires_at > now.timestamp() => expires_at - whole_secs_up(now),
            _ => -2,
        };
        stream
            .write_all(&serialize_frame(&BytesFrame::Integer(ttl)))
            .await?;
        return Ok(());
    }

    let shard_index = state.get_shard(&key);
    let pool = &state.db_pools[shard_index];

    match sqlx::query_as::<_, (Option<i64>,)>(
        "SELECT expires_at FROM blobs WHERE key = ? AND (expires_at IS NULL OR expires_at > ?)",
    )
    .bind(&key)
    .bind(now.timestamp())
    .fetch_optional(pool)
    .await
    {
        Ok(Some((expires_at,))) => {
            let ttl = match expires_at {
                // Counted from `now` rounded up, as expiry_from sets it, so
                // a fresh EX 100 reports 100.
                Some(expires_at) => expires_at - whole_secs_up(now),
                None => -1, // Key exists but has no expiration
            };
            let response = BytesFrame::Integer(ttl);
            stream.write_all(&serialize_frame(&response)).await?;
        }
        Ok(None) => {
            // Key doesn't exist or is expired
            let response = BytesFrame::Integer(-2);
            stream.write_all(&serialize_frame(&response)).await?;
        }
        Err(e) => {
            tracing::error!("TTL query error for key {}: {}", key, e);
            let response = BytesFrame::Error("ERR internal error".into());
            stream.write_all(&serialize_frame(&response)).await?;
            state.metrics.record_error("storage");
        }
    }

    Ok(())
}

async fn handle_expire(
    stream: &mut TcpStream,
    state: &Arc<AppState>,
    key: String,
    seconds: u64,
) -> Result<(), Box<dyn std::error::Error>> {
    let response = expire_reply(state, key, seconds).await;
    stream.write_all(&serialize_frame(&response)).await?;
    Ok(())
}

/// EXPIRE's reply; it releases its key lock before the reply is written, as
/// DEL.
async fn expire_reply(state: &Arc<AppState>, key: String, seconds: u64) -> BytesFrame {
    let shard_index = state.get_shard(&key);
    let sender = &state.shard_senders[shard_index];

    // EXPIRE 0 removes the key, so this orders against DEL's check.
    let _guard = state.key_locks.lock_keys(&[key.as_str()]).await;
    // Resolved only now, so time spent waiting for the lock doesn't shorten
    // the TTL.
    let expires_at = expiry_in(seconds as i64);

    let (responder_tx, responder_rx) = oneshot::channel();

    let send_result = if state.cfg.async_write.unwrap_or(false) {
        shard_manager::queue_expire(&state.inflight_cache, sender, key, expires_at, responder_tx)
            .await
    } else {
        let operation = ShardWriteOperation::Expire {
            key,
            expires_at,
            token: None,
            responder: responder_tx,
        };
        sender.send(operation).await
    };

    if send_result.is_err() {
        tracing::error!("Failed to send EXPIRE operation to shard {}", shard_index);
        state.metrics.record_error("storage");
        return BytesFrame::Error("ERR internal error".into());
    }
    match responder_rx.await {
        // 1 if the key was found and its expiry set, 0 if it wasn't found.
        Ok(Ok(found)) => {
            state.metrics.record_storage_operation();
            BytesFrame::Integer(found as i64)
        }
        Ok(Err(e)) => {
            tracing::error!("EXPIRE operation failed: {}", e);
            state.metrics.record_error("storage");
            BytesFrame::Error("ERR internal error".into())
        }
        Err(_) => {
            tracing::error!("Shard writer task cancelled or panicked for EXPIRE");
            state.metrics.record_error("storage");
            BytesFrame::Error("ERR internal error".into())
        }
    }
}

fn vacuum_mode_from_command(mode: VacuumCommandMode) -> VacuumMode {
    match mode {
        VacuumCommandMode::Incremental => VacuumMode::Incremental,
        VacuumCommandMode::Full => VacuumMode::Full,
    }
}

fn vacuum_mode_name(mode: VacuumCommandMode) -> &'static str {
    match mode {
        VacuumCommandMode::Incremental => "incremental",
        VacuumCommandMode::Full => "full",
    }
}

fn vacuum_mode_name_internal(mode: VacuumMode) -> &'static str {
    match mode {
        VacuumMode::Incremental => "incremental",
        VacuumMode::Full => "full",
    }
}

fn maybe_integer(value: Option<u64>) -> BytesFrame {
    value
        .map(|v| BytesFrame::Integer(i64::try_from(v).unwrap_or(i64::MAX)))
        .unwrap_or(BytesFrame::Null)
}

fn vacuum_stats_to_frame(stats: VacuumStats) -> BytesFrame {
    BytesFrame::Array(vec![
        BytesFrame::BulkString("page_size".as_bytes().to_vec().into()),
        BytesFrame::Integer(i64::try_from(stats.page_size).unwrap_or(i64::MAX)),
        BytesFrame::BulkString("page_count".as_bytes().to_vec().into()),
        BytesFrame::Integer(i64::try_from(stats.page_count).unwrap_or(i64::MAX)),
        BytesFrame::BulkString("freelist_count".as_bytes().to_vec().into()),
        BytesFrame::Integer(i64::try_from(stats.freelist_count).unwrap_or(i64::MAX)),
    ])
}

fn shard_vacuum_result_to_frame(result: ShardVacuumDispatchResult) -> BytesFrame {
    let (
        duration_ms,
        before,
        after,
        incremental_pages_requested,
        estimated_reclaimed_pages,
        errors,
    ) = if let Some(vacuum_result) = &result.vacuum_result {
        (
            BytesFrame::Integer(
                i64::try_from(vacuum_result.duration.as_millis()).unwrap_or(i64::MAX),
            ),
            vacuum_result
                .before
                .map(vacuum_stats_to_frame)
                .unwrap_or(BytesFrame::Null),
            vacuum_result
                .after
                .map(vacuum_stats_to_frame)
                .unwrap_or(BytesFrame::Null),
            maybe_integer(vacuum_result.incremental_pages_requested),
            maybe_integer(vacuum_result.estimated_reclaimed_pages),
            BytesFrame::Array(
                vacuum_result
                    .errors
                    .iter()
                    .map(|err| BytesFrame::BulkString(err.as_bytes().to_vec().into()))
                    .collect(),
            ),
        )
    } else {
        (
            BytesFrame::Null,
            BytesFrame::Null,
            BytesFrame::Null,
            BytesFrame::Null,
            BytesFrame::Null,
            BytesFrame::Array(vec![]),
        )
    };

    BytesFrame::Array(vec![
        BytesFrame::BulkString("shard".as_bytes().to_vec().into()),
        BytesFrame::Integer(i64::try_from(result.shard_id).unwrap_or(i64::MAX)),
        BytesFrame::BulkString("status".as_bytes().to_vec().into()),
        BytesFrame::BulkString(result.status.as_str().as_bytes().to_vec().into()),
        BytesFrame::BulkString("error".as_bytes().to_vec().into()),
        result
            .error
            .map(|err| BytesFrame::BulkString(err.as_bytes().to_vec().into()))
            .unwrap_or(BytesFrame::Null),
        BytesFrame::BulkString("duration_ms".as_bytes().to_vec().into()),
        duration_ms,
        BytesFrame::BulkString("before".as_bytes().to_vec().into()),
        before,
        BytesFrame::BulkString("after".as_bytes().to_vec().into()),
        after,
        BytesFrame::BulkString("incremental_pages_requested".as_bytes().to_vec().into()),
        incremental_pages_requested,
        BytesFrame::BulkString("estimated_reclaimed_pages".as_bytes().to_vec().into()),
        estimated_reclaimed_pages,
        BytesFrame::BulkString("execution_errors".as_bytes().to_vec().into()),
        errors,
    ])
}

async fn run_shard_vacuum(
    state: &Arc<AppState>,
    shard_id: usize,
    mode: VacuumMode,
    budget_mb: u64,
    dry_run: bool,
) -> ShardVacuumDispatchResult {
    let mode_name = vacuum_mode_name_internal(mode);

    let sender = match state.shard_senders.get(shard_id) {
        Some(sender) => sender,
        None => {
            state
                .metrics
                .record_vacuum_run(mode_name, "invalid_shard", None);

            return ShardVacuumDispatchResult {
                shard_id,
                status: ShardVacuumStatus::InvalidShard,
                error: Some(format!("shard {} does not exist on this node", shard_id)),
                vacuum_result: None,
            };
        }
    };

    let budget_bytes = budget_mb.saturating_mul(BYTES_PER_MB);
    let (responder_tx, responder_rx) = oneshot::channel();

    if sender
        .send(ShardWriteOperation::Vacuum {
            mode,
            budget_bytes,
            dry_run,
            responder: responder_tx,
        })
        .await
        .is_err()
    {
        state
            .metrics
            .record_vacuum_run(mode_name, "dispatch_error", None);
        state
            .metrics
            .record_vacuum_shard_failure(shard_id, mode_name, "error");

        return ShardVacuumDispatchResult {
            shard_id,
            status: ShardVacuumStatus::ExecutionError,
            error: Some("failed to dispatch vacuum operation to shard writer".to_string()),
            vacuum_result: None,
        };
    }

    // No server-side timeout: the CLI's --timeout-sec controls the overall
    // deadline via the network-level timeout in send_redis_command_with_timeout.
    // A hardcoded server timeout causes false failures for large/full vacuums.
    match responder_rx.await {
        Ok(vacuum_result) => {
            if vacuum_result.errors.is_empty() {
                ShardVacuumDispatchResult {
                    shard_id,
                    status: ShardVacuumStatus::Ok,
                    error: None,
                    vacuum_result: Some(vacuum_result),
                }
            } else {
                let summary = vacuum_result.errors.join("; ");
                ShardVacuumDispatchResult {
                    shard_id,
                    status: ShardVacuumStatus::ExecutionError,
                    error: Some(summary),
                    vacuum_result: Some(vacuum_result),
                }
            }
        }
        Err(_) => {
            state
                .metrics
                .record_vacuum_run(mode_name, "cancelled", None);
            state
                .metrics
                .record_vacuum_shard_failure(shard_id, mode_name, "error");

            ShardVacuumDispatchResult {
                shard_id,
                status: ShardVacuumStatus::Cancelled,
                error: Some("shard writer cancelled vacuum response".to_string()),
                vacuum_result: None,
            }
        }
    }
}

/// Non-blocking check for a closed peer. Pipelined bytes count as still connected.
fn client_disconnected(stream: &TcpStream) -> bool {
    let mut buf = [0_u8; 1];
    match stream.peek(&mut buf).now_or_never() {
        Some(Ok(0)) | Some(Err(_)) => true,
        Some(Ok(_)) | None => false,
    }
}

async fn handle_blobasaur_vacuum(
    stream: &mut TcpStream,
    state: &Arc<AppState>,
    target: VacuumShardTarget,
    mode: VacuumCommandMode,
    budget_mb: u64,
    dry_run: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let mode_internal = vacuum_mode_from_command(mode);
    let shard_ids: Vec<usize> = match target {
        VacuumShardTarget::All => (0..state.shard_senders.len()).collect(),
        VacuumShardTarget::Shard(shard_id) => vec![shard_id],
    };

    let mut shard_results = Vec::with_capacity(shard_ids.len());
    for shard_id in shard_ids {
        // Nobody is waiting for the result (e.g. the CLI hit --timeout-sec), so don't
        // start more shards; otherwise a retried run queues a second pass behind this one.
        if client_disconnected(stream) {
            tracing::warn!(
                shard_id,
                completed_shards = shard_results.len(),
                "Client disconnected during vacuum; skipping remaining shards"
            );
            return Ok(());
        }

        let shard_result =
            run_shard_vacuum(state, shard_id, mode_internal, budget_mb, dry_run).await;

        if matches!(shard_result.status, ShardVacuumStatus::Ok) {
            tracing::info!(
                shard_id,
                status = shard_result.status.as_str(),
                "Shard vacuum finished"
            );
        } else {
            tracing::warn!(
                shard_id,
                status = shard_result.status.as_str(),
                error = ?shard_result.error,
                "Shard vacuum finished with error; continuing with remaining shards"
            );
        }

        shard_results.push(shard_vacuum_result_to_frame(shard_result));
    }

    let response = BytesFrame::Array(vec![
        BytesFrame::BulkString("mode".as_bytes().to_vec().into()),
        BytesFrame::BulkString(vacuum_mode_name(mode).as_bytes().to_vec().into()),
        BytesFrame::BulkString("budget_mb".as_bytes().to_vec().into()),
        BytesFrame::Integer(i64::try_from(budget_mb).unwrap_or(i64::MAX)),
        BytesFrame::BulkString("dry_run".as_bytes().to_vec().into()),
        BytesFrame::Integer(if dry_run { 1 } else { 0 }),
        BytesFrame::BulkString("results".as_bytes().to_vec().into()),
        BytesFrame::Array(shard_results),
    ]);

    stream.write_all(&serialize_frame(&response)).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::ClusterManager;
    use crate::config::{Cfg, SqliteConfig};
    use crate::redis::parse_resp_with_remaining;
    use crate::shard_manager::{self, ShardWriteOperation};
    use futures::future::{BoxFuture, join_all};
    use tempfile::TempDir;
    use tokio::net::{TcpListener, TcpStream};
    use tokio::time::{Duration, timeout};

    #[test]
    fn cluster_slots_frame_matches_redis_format() {
        let ranges = [
            SlotRange {
                start: 0,
                end: 8191,
                node_id: "node-1".to_string(),
                ip: "10.0.0.1".to_string(),
                port: 6379,
            },
            SlotRange {
                start: 8192,
                end: 16383,
                node_id: "node-2".to_string(),
                ip: "10.0.0.2".to_string(),
                port: 6380,
            },
        ];
        let entry = |start, end, ip: &str, port, id: &str| {
            BytesFrame::Array(vec![
                BytesFrame::Integer(start),
                BytesFrame::Integer(end),
                BytesFrame::Array(vec![
                    BytesFrame::BulkString(ip.to_string().into()),
                    BytesFrame::Integer(port),
                    BytesFrame::BulkString(id.to_string().into()),
                ]),
            ])
        };
        assert_eq!(
            cluster_slots_frame(&ranges),
            BytesFrame::Array(vec![
                entry(0, 8191, "10.0.0.1", 6379, "node-1"),
                entry(8192, 16383, "10.0.0.2", 6380, "node-2"),
            ])
        );
        assert_eq!(cluster_slots_frame(&[]), BytesFrame::Array(vec![]));
    }

    #[test]
    fn expiry_rounds_now_up_so_a_ttl_is_never_cut_short() {
        let at = |millis| chrono::DateTime::from_timestamp_millis(millis).unwrap();
        // A key is expired once the clock's whole second reaches expires_at.
        // Set at 10.950s with EX 1, it must live until 11.950s at least.
        assert_eq!(expiry_from(at(10_950), 1), 12);
        assert_eq!(expiry_from(at(10_001), 100), 111);
        // On a whole second there's nothing to round.
        assert_eq!(expiry_from(at(10_000), 1), 11);
        // Zero or less is already due, as EXPIRE 0 needs.
        assert_eq!(expiry_from(at(10_950), 0), 10);
        assert_eq!(expiry_from(at(10_950), -5), 5);
        // TTL counts from the same rounded-up second.
        assert_eq!(
            expiry_from(at(10_950), 100) - whole_secs_up(at(10_950)),
            100
        );
        // In the key's last second, TTL is 0: the key still exists.
        assert_eq!(expiry_from(at(10_950), 1) - whole_secs_up(at(11_050)), 0);
    }

    #[test]
    fn pxat_rounds_up_to_the_next_whole_second() {
        // Exact multiples are already whole seconds.
        assert_eq!(pxat_secs(0), 0);
        assert_eq!(pxat_secs(12_000), 12);
        assert_eq!(pxat_secs(-2_000), -2);
        // Anything else rounds up, towards +infinity for negatives too.
        assert_eq!(pxat_secs(12_001), 13);
        assert_eq!(pxat_secs(12_999), 13);
        assert_eq!(pxat_secs(-1_500), -1);
        assert_eq!(pxat_secs(-1), 0);
        // The extremes don't overflow.
        assert_eq!(pxat_secs(i64::MAX), i64::MAX / 1000 + 1);
        assert_eq!(pxat_secs(i64::MIN), i64::MIN / 1000);
    }

    #[test]
    fn large_request_owns_its_buffer_after_release() {
        let value = vec![7u8; 2 * LARGE_READ_BUFFER];
        let request = format!("*3\r\n$3\r\nSET\r\n$1\r\nk\r\n${}\r\n", value.len());
        let mut request = request.into_bytes();
        request.extend_from_slice(&value);
        request.extend_from_slice(b"\r\n");

        // The request fills its buffer exactly, so no capacity is left after it
        // is split off. grown_to is what handle_connection records on reserve.
        let mut buffer = BytesMut::with_capacity(request.len());
        buffer.extend_from_slice(&request);
        let mut grown_to = buffer.capacity();

        let frame = decode_request(&mut buffer, usize::MAX).unwrap().unwrap();
        release_large_buffer(&mut buffer, &mut grown_to);
        let BytesFrame::Array(mut args) = frame else {
            panic!("expected an array");
        };
        let Some(BytesFrame::BulkString(data)) = args.pop() else {
            panic!("expected a bulk string");
        };
        drop(args);
        assert_eq!(data, value);
        assert!(
            data.is_unique(),
            "buffer still shares the request's allocation"
        );
        assert_eq!(grown_to, READ_CHUNK);
    }

    #[test]
    fn small_requests_keep_their_buffer() {
        let mut buffer = BytesMut::with_capacity(READ_CHUNK);
        buffer.reserve(2 * READ_CHUNK);
        let mut grown_to = buffer.capacity();
        buffer.extend_from_slice(b"*1\r\n$4\r\nPING\r\n");
        decode_request(&mut buffer, usize::MAX).unwrap().unwrap();
        let before = buffer.as_ptr();
        release_large_buffer(&mut buffer, &mut grown_to);
        assert_eq!(buffer.as_ptr(), before, "small buffer was replaced");
    }

    struct TestContext {
        state: Arc<AppState>,
        writer_handles: Vec<tokio::task::JoinHandle<()>>,
        /// Receivers of shard writers not started yet; see [`Self::resume`].
        paused_receivers: Vec<tokio::sync::mpsc::Receiver<ShardWriteOperation>>,
        _temp_dir: TempDir,
    }

    impl TestContext {
        async fn new(async_write: bool) -> Self {
            Self::new_with_shards(async_write, 1).await
        }

        async fn new_with_shards(async_write: bool, num_shards: usize) -> Self {
            let temp_dir = TempDir::new().expect("temp dir");
            let cfg = Cfg {
                data_dir: temp_dir.path().to_string_lossy().into_owned(),
                num_shards,
                storage_compression: None,
                async_write: Some(async_write),
                batch_size: Some(1),
                batch_timeout_ms: Some(0),
                write_queue_capacity: None,
                addr: None,
                cluster: None,
                metrics: None,
                shutdown_timeout_secs: None,
                max_request_size_mb: None,
                cleanup_chunk_size: None,
                cleanup_interval_secs: None,
                sqlite: None,
            };

            Self::from_cfg(temp_dir, cfg).await
        }

        async fn from_cfg(temp_dir: TempDir, cfg: Cfg) -> Self {
            let mut ctx = Self::paused_from_cfg(temp_dir, cfg).await;
            ctx.resume();
            ctx
        }

        /// One shard whose writer doesn't run until [`Self::resume`], so async
        /// ops stay queued.
        async fn new_paused(async_write: bool) -> Self {
            let temp_dir = TempDir::new().expect("temp dir");
            let mut cfg = single_read_connection_cfg(&temp_dir, async_write);
            cfg.sqlite = None;
            cfg.batch_size = Some(16);
            Self::paused_from_cfg(temp_dir, cfg).await
        }

        async fn paused_from_cfg(temp_dir: TempDir, cfg: Cfg) -> Self {
            let mut paused_receivers = Vec::new();
            let state = Arc::new(AppState::new(cfg, &mut paused_receivers).await.unwrap());
            TestContext {
                state,
                writer_handles: Vec::new(),
                paused_receivers,
                _temp_dir: temp_dir,
            }
        }

        fn resume(&mut self) {
            let state = &self.state;
            for (i, receiver) in self.paused_receivers.drain(..).enumerate() {
                self.writer_handles
                    .push(tokio::spawn(shard_manager::shard_writer_task(
                        ShardWriter {
                            shard_id: i,
                            pool: state.write_db_pools[i].clone(),
                            receiver,
                            batch_size: state.cfg.batch_size.unwrap_or(1),
                            batch_timeout_ms: state.cfg.batch_timeout_ms.unwrap_or(0),
                            inflight_cache: state.inflight_cache.clone(),
                            inflight_hcache: state.inflight_hcache.clone(),
                            metrics: state.metrics.clone(),
                            key_count: state.shard_key_counts[i].clone(),
                            shutdown: CancellationToken::new(),
                        },
                    )));
            }
        }

        async fn shutdown(self) {
            let TestContext {
                state,
                writer_handles,
                ..
            } = self;
            drop(state);
            for handle in writer_handles {
                let _ = handle.await;
            }
        }
    }

    fn single_read_connection_cfg(temp_dir: &TempDir, async_write: bool) -> Cfg {
        Cfg {
            data_dir: temp_dir.path().to_string_lossy().into_owned(),
            num_shards: 1,
            storage_compression: None,
            async_write: Some(async_write),
            batch_size: Some(1),
            batch_timeout_ms: Some(0),
            write_queue_capacity: None,
            addr: None,
            cluster: None,
            metrics: None,
            shutdown_timeout_secs: None,
            max_request_size_mb: None,
            cleanup_chunk_size: None,
            cleanup_interval_secs: None,
            sqlite: Some(SqliteConfig {
                cache_size_mb: None,
                busy_timeout_ms: Some(250),
                synchronous: None,
                mmap_size: None,
                max_connections: Some(1),
                auto_upgrade_legacy_auto_vacuum: None,
                auto_upgrade_legacy_auto_vacuum_concurrency: None,
            }),
        }
    }

    async fn tcp_pair() -> (TcpStream, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind listener");
        let addr = listener.local_addr().expect("local addr");
        let client = TcpStream::connect(addr).await.expect("connect client");
        let (server, _) = listener.accept().await.expect("accept server");
        (server, client)
    }

    async fn read_response(mut client: TcpStream) -> BytesFrame {
        let mut buf = Vec::new();
        client
            .read_to_end(&mut buf)
            .await
            .expect("read response bytes");
        let (frame, _) = parse_resp_with_remaining(&buf).expect("parse response");
        frame
    }

    async fn respond_with<F>(ctx: &TestContext, f: F) -> BytesFrame
    where
        F: FnOnce(
            Arc<AppState>,
            TcpStream,
        ) -> BoxFuture<'static, Result<(), Box<dyn std::error::Error>>>,
    {
        let (server_stream, client_stream) = tcp_pair().await;
        let state = ctx.state.clone();
        f(state, server_stream).await.unwrap();
        read_response(client_stream).await
    }

    fn assert_integer_response(frame: BytesFrame, expected: i64) {
        match frame {
            BytesFrame::Integer(v) => assert_eq!(v, expected),
            other => panic!("Expected integer {}, got {:?}", expected, other),
        }
    }

    fn assert_simple_string(frame: BytesFrame, expected: &str) {
        match frame {
            BytesFrame::SimpleString(s) => assert_eq!(s, expected),
            other => panic!("Expected simple string {}, got {:?}", expected, other),
        }
    }

    fn assert_bulk_string(frame: BytesFrame, expected: &[u8]) {
        match frame {
            BytesFrame::BulkString(data) => assert_eq!(data.as_ref(), expected),
            other => panic!(
                "Expected bulk string {:?}, got {:?}",
                String::from_utf8_lossy(expected),
                other
            ),
        }
    }

    fn assert_null(frame: BytesFrame) {
        match frame {
            BytesFrame::Null => {}
            other => panic!("Expected null bulk string, got {:?}", other),
        }
    }

    fn assert_array_len(frame: BytesFrame, expected_len: usize) {
        match frame {
            BytesFrame::Array(items) => assert_eq!(items.len(), expected_len),
            other => panic!("Expected array len {}, got {:?}", expected_len, other),
        }
    }

    fn assert_error_contains(frame: BytesFrame, expected: &str) {
        match frame {
            BytesFrame::Error(msg) => {
                assert!(
                    msg.to_string().contains(expected),
                    "expected error to contain '{}', got '{}'",
                    expected,
                    msg
                )
            }
            other => panic!("Expected error containing {}, got {:?}", expected, other),
        }
    }

    #[test]
    fn hash_namespace_validation_rules() {
        assert!(is_valid_hash_namespace("users_123"));
        assert!(!is_valid_hash_namespace(""));
        assert!(!is_valid_hash_namespace("users-prod"));
    }

    fn bulk_str(frame: &BytesFrame) -> Option<String> {
        match frame {
            BytesFrame::BulkString(bytes) => {
                Some(String::from_utf8_lossy(bytes.as_ref()).to_string())
            }
            _ => None,
        }
    }

    fn array_field<'a>(items: &'a [BytesFrame], field_name: &str) -> Option<&'a BytesFrame> {
        let mut idx = 0;
        while idx + 1 < items.len() {
            if let Some(name) = bulk_str(&items[idx])
                && name == field_name
            {
                return Some(&items[idx + 1]);
            }
            idx += 2;
        }
        None
    }

    #[tokio::test]
    async fn hset_returns_added_field_count() {
        let ctx = TestContext::new(false).await;

        let (mut server_stream, client_stream) = tcp_pair().await;
        handle_hset(
            &mut server_stream,
            &ctx.state,
            "users".to_string(),
            "alice".to_string(),
            Bytes::from_static(b"one"),
        )
        .await
        .unwrap();
        server_stream.shutdown().await.unwrap();
        assert_integer_response(read_response(client_stream).await, 1);

        let (mut server_stream, client_stream) = tcp_pair().await;
        handle_hset(
            &mut server_stream,
            &ctx.state,
            "users".to_string(),
            "alice".to_string(),
            Bytes::from_static(b"two"),
        )
        .await
        .unwrap();
        server_stream.shutdown().await.unwrap();
        assert_integer_response(read_response(client_stream).await, 0);

        ctx.shutdown().await;
    }

    #[tokio::test]
    async fn hsetex_replies_1_whether_fields_are_new_or_updated() {
        let ctx = TestContext::new(false).await;

        let (mut server_stream, client_stream) = tcp_pair().await;
        handle_hsetex(
            &mut server_stream,
            &ctx.state,
            "sessions".to_string(),
            false,
            false,
            None,
            vec![
                ("user1".to_string(), Bytes::from_static(b"alpha")),
                ("user2".to_string(), Bytes::from_static(b"beta")),
            ],
        )
        .await
        .unwrap();
        server_stream.shutdown().await.unwrap();
        assert_integer_response(read_response(client_stream).await, 1);

        let (mut server_stream, client_stream) = tcp_pair().await;
        handle_hsetex(
            &mut server_stream,
            &ctx.state,
            "sessions".to_string(),
            false,
            false,
            None,
            vec![
                ("user1".to_string(), Bytes::from_static(b"updated")),
                ("user3".to_string(), Bytes::from_static(b"gamma")),
            ],
        )
        .await
        .unwrap();
        server_stream.shutdown().await.unwrap();
        assert_integer_response(read_response(client_stream).await, 1);

        // Only existing fields, without FXX.
        let (mut server_stream, client_stream) = tcp_pair().await;
        handle_hsetex(
            &mut server_stream,
            &ctx.state,
            "sessions".to_string(),
            false,
            false,
            None,
            vec![
                ("user1".to_string(), Bytes::from_static(b"again")),
                ("user2".to_string(), Bytes::from_static(b"again")),
            ],
        )
        .await
        .unwrap();
        server_stream.shutdown().await.unwrap();
        assert_integer_response(read_response(client_stream).await, 1);

        ctx.shutdown().await;
    }

    type CommandFuture = BoxFuture<'static, Result<(), Box<dyn std::error::Error>>>;

    /// Runs `clients` copies of a command at once and returns their integer
    /// replies. They interleave at every await, so without the key lock each
    /// one's existence check runs before any of their writes land.
    async fn concurrent_integer_replies(
        ctx: &TestContext,
        clients: usize,
        command: impl Fn(usize, Arc<AppState>, TcpStream) -> CommandFuture,
    ) -> Vec<i64> {
        let command = &command;
        let replies = join_all(
            (0..clients).map(|i| respond_with(ctx, move |state, stream| command(i, state, stream))),
        )
        .await;
        replies
            .into_iter()
            .map(|frame| match frame {
                BytesFrame::Integer(n) => n,
                other => panic!("Expected integer, got {:?}", other),
            })
            .collect()
    }

    async fn hget_value(ctx: &TestContext, namespace: &str, field: &str) -> BytesFrame {
        let (namespace, field) = (namespace.to_string(), field.to_string());
        respond_with(ctx, |state, mut stream| {
            Box::pin(async move { handle_hget(&mut stream, &state, namespace, field).await })
        })
        .await
    }

    /// Waits for `key`'s queued async write to commit, so checks of it read
    /// the DB (and yield) instead of the inflight cache.
    async fn wait_for_commit(cache: &moka::future::Cache<String, Pending>, key: &str) {
        timeout(Duration::from_secs(5), async {
            while cache.contains_key(key) {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("async write didn't commit");
    }

    const CLIENTS: usize = 8;
    const ROUNDS: usize = 20;

    #[tokio::test]
    async fn concurrent_hsetex_fnx_has_one_winner() {
        for async_write in [false, true] {
            let ctx = TestContext::new(async_write).await;
            for round in 0..ROUNDS {
                // A new namespace each round, so each winner's write also
                // creates its namespace table. Half the clients spell it in
                // upper case: distinct cases get distinct tables and one winner each.
                let namespace = format!("ns{round}");
                let upper_namespace = namespace.to_ascii_uppercase();
                let field = "lock".to_string();
                let replies = concurrent_integer_replies(&ctx, CLIENTS, |i, state, mut stream| {
                    let namespace = if i % 2 == 0 {
                        namespace.clone()
                    } else {
                        upper_namespace.clone()
                    };
                    let field = field.clone();
                    Box::pin(async move {
                        let value = Bytes::from(format!("client{i}"));
                        handle_hsetex(
                            &mut stream,
                            &state,
                            namespace,
                            true,
                            false,
                            Some(crate::redis::protocol::ExpireOption::Ex(100_000)),
                            vec![(field, value)],
                        )
                        .await
                    })
                })
                .await;
                let lower_winners: Vec<usize> = (0..CLIENTS)
                    .filter(|&i| i % 2 == 0 && replies[i] == 1)
                    .collect();
                let upper_winners: Vec<usize> = (0..CLIENTS)
                    .filter(|&i| i % 2 == 1 && replies[i] == 1)
                    .collect();
                assert_eq!(
                    lower_winners.len(),
                    1,
                    "async_write={async_write}: lower winners {replies:?}"
                );
                assert_eq!(
                    upper_winners.len(),
                    1,
                    "async_write={async_write}: upper winners {replies:?}"
                );
                let expected_lower = format!("client{}", lower_winners[0]);
                let expected_upper = format!("client{}", upper_winners[0]);
                assert_bulk_string(
                    hget_value(&ctx, &namespace, &field).await,
                    expected_lower.as_bytes(),
                );
                assert_bulk_string(
                    hget_value(&ctx, &upper_namespace, &field).await,
                    expected_upper.as_bytes(),
                );
            }
            ctx.shutdown().await;
        }
    }

    #[tokio::test]
    async fn hsetex_fxx_never_revives_a_concurrently_deleted_field() {
        for async_write in [false, true] {
            let ctx = TestContext::new(async_write).await;
            for round in 0..ROUNDS {
                let field = format!("f{round}");
                let frame = respond_with(&ctx, |state, mut stream| {
                    let field = field.clone();
                    Box::pin(async move {
                        handle_hset(&mut stream, &state, "ns".into(), field, "v0".into()).await
                    })
                })
                .await;
                assert_integer_response(frame, 1);
                wait_for_commit(&ctx.state.inflight_hcache, &format!("ns:{field}")).await;

                // Client 0 deletes the field, the rest overwrite it only if it
                // still exists. Whatever order they run in, the field ends up
                // deleted: an FXX write after the HDEL must not bring it back.
                concurrent_integer_replies(&ctx, CLIENTS, |i, state, mut stream| {
                    let field = field.clone();
                    Box::pin(async move {
                        if i == 0 {
                            handle_hdel(&mut stream, &state, "ns".into(), field).await
                        } else {
                            handle_hsetex(
                                &mut stream,
                                &state,
                                "ns".to_string(),
                                false,
                                true,
                                None,
                                vec![(field, Bytes::from(format!("client{i}")))],
                            )
                            .await
                        }
                    })
                })
                .await;
                assert_null(hget_value(&ctx, "ns", &field).await);
            }

            // Control: with no HDEL racing them, every FXX write lands and
            // replies 1.
            let frame = respond_with(&ctx, |state, mut stream| {
                Box::pin(async move {
                    handle_hset(&mut stream, &state, "ns".into(), "kept".into(), "v0".into()).await
                })
            })
            .await;
            assert_integer_response(frame, 1);
            let replies = concurrent_integer_replies(&ctx, CLIENTS, |i, state, mut stream| {
                Box::pin(async move {
                    handle_hsetex(
                        &mut stream,
                        &state,
                        "ns".to_string(),
                        false,
                        true,
                        None,
                        vec![("kept".to_string(), Bytes::from(format!("client{i}")))],
                    )
                    .await
                })
            })
            .await;
            assert_eq!(replies, [1; CLIENTS], "async_write={async_write}");
            let BytesFrame::BulkString(value) = hget_value(&ctx, "ns", "kept").await else {
                panic!("FXX control field is missing");
            };
            assert!(
                value.starts_with(b"client"),
                "async_write={async_write}: no FXX write landed"
            );
            ctx.shutdown().await;
        }
    }

    #[tokio::test]
    async fn concurrent_del_counts_the_key_once() {
        for async_write in [false, true] {
            let ctx = TestContext::new(async_write).await;
            for round in 0..ROUNDS {
                let key = format!("k{round}");
                let frame = respond_with(&ctx, |state, mut stream| {
                    let key = key.clone();
                    Box::pin(
                        async move { handle_set(&mut stream, &state, key, "v".into(), None).await },
                    )
                })
                .await;
                assert_simple_string(frame, "OK");
                wait_for_commit(&ctx.state.inflight_cache, &key).await;

                let replies = concurrent_integer_replies(&ctx, CLIENTS, |_, state, mut stream| {
                    let key = key.clone();
                    Box::pin(
                        async move { handle_del_multiple(&mut stream, &state, vec![key]).await },
                    )
                })
                .await;
                assert_eq!(
                    replies.iter().sum::<i64>(),
                    1,
                    "async_write={async_write}: {replies:?}"
                );
            }
            ctx.shutdown().await;
        }
    }

    #[tokio::test]
    async fn concurrent_multi_key_dels_each_count_a_key_once() {
        for async_write in [false, true] {
            let ctx = TestContext::new(async_write).await;
            for round in 0..ROUNDS {
                let (a, b) = (format!("a{round}"), format!("b{round}"));
                for key in [&a, &b] {
                    let key = key.clone();
                    let frame = respond_with(&ctx, |state, mut stream| {
                        Box::pin(async move {
                            handle_set(&mut stream, &state, key, "v".into(), None).await
                        })
                    })
                    .await;
                    assert_simple_string(frame, "OK");
                }
                wait_for_commit(&ctx.state.inflight_cache, &a).await;
                wait_for_commit(&ctx.state.inflight_cache, &b).await;

                // DEL a b, DEL b a and DEL a a b race: one of them deletes
                // both keys, and a key named twice counts once.
                let replies = concurrent_integer_replies(&ctx, 3, |i, state, mut stream| {
                    let keys = match i {
                        0 => vec![a.clone(), b.clone()],
                        1 => vec![b.clone(), a.clone()],
                        _ => vec![a.clone(), a.clone(), b.clone()],
                    };
                    Box::pin(async move { handle_del_multiple(&mut stream, &state, keys).await })
                })
                .await;
                let mut sorted = replies.clone();
                sorted.sort_unstable();
                assert_eq!(sorted, [0, 0, 2], "async_write={async_write}: {replies:?}");
            }
            ctx.shutdown().await;
        }
    }

    #[tokio::test]
    async fn hash_namespaces_are_case_sensitive() {
        for async_write in [false, true] {
            let ctx = TestContext::new(async_write).await;

            // Exact reproduction from #24: Users and users stay completely isolated.
            let frame = respond_with(&ctx, |state, mut stream| {
                Box::pin(async move {
                    handle_hset(
                        &mut stream,
                        &state,
                        "Users".into(),
                        "alice".into(),
                        "upper".into(),
                    )
                    .await
                })
            })
            .await;
            assert_integer_response(frame, 1);

            let frame = respond_with(&ctx, |state, mut stream| {
                Box::pin(async move {
                    handle_hset(
                        &mut stream,
                        &state,
                        "users".into(),
                        "alice".into(),
                        "lower".into(),
                    )
                    .await
                })
            })
            .await;
            assert_integer_response(frame, 1);

            // Both reads see their own value immediately (including inflight cache in async mode).
            assert_bulk_string(hget_value(&ctx, "Users", "alice").await, b"upper");
            assert_bulk_string(hget_value(&ctx, "users", "alice").await, b"lower");

            wait_for_commit(
                &ctx.state.inflight_hcache,
                &ctx.state.namespaced_key("Users", "alice"),
            )
            .await;
            wait_for_commit(
                &ctx.state.inflight_hcache,
                &ctx.state.namespaced_key("users", "alice"),
            )
            .await;

            // Both reads still see their own value from SQLite.
            assert_bulk_string(hget_value(&ctx, "Users", "alice").await, b"upper");
            assert_bulk_string(hget_value(&ctx, "users", "alice").await, b"lower");

            // HDEL on `users` removes only `users`, leaving `Users` untouched.
            let frame = respond_with(&ctx, |state, mut stream| {
                Box::pin(async move {
                    handle_hdel(&mut stream, &state, "users".into(), "alice".into()).await
                })
            })
            .await;
            assert_integer_response(frame, 1);
            assert_null(hget_value(&ctx, "users", "alice").await);
            assert_bulk_string(hget_value(&ctx, "Users", "alice").await, b"upper");

            // HEXISTS and HEXPIRE stay isolated too.
            let frame = respond_with(&ctx, |state, mut stream| {
                Box::pin(async move {
                    handle_hexists(&mut stream, &state, "users".into(), "alice".into()).await
                })
            })
            .await;
            assert_integer_response(frame, 0);
            let frame = respond_with(&ctx, |state, mut stream| {
                Box::pin(async move {
                    handle_hexists(&mut stream, &state, "Users".into(), "alice".into()).await
                })
            })
            .await;
            assert_integer_response(frame, 1);

            let frame = respond_with(&ctx, |state, mut stream| {
                Box::pin(async move {
                    handle_hexpire(
                        &mut stream,
                        &state,
                        "users".into(),
                        60,
                        None,
                        vec!["alice".into()],
                    )
                    .await
                })
            })
            .await;
            assert_eq!(frame, BytesFrame::Array(vec![BytesFrame::Integer(-2)]));

            // Both namespaces are recorded in blob_namespaces with distinct tables.
            let shard_idx = ctx.state.get_shard("alice");
            let meta: Vec<(String, String)> = sqlx::query_as(
                "SELECT namespace, table_name FROM blob_namespaces ORDER BY namespace",
            )
            .fetch_all(&ctx.state.db_pools[shard_idx])
            .await
            .unwrap();
            assert_eq!(
                meta,
                vec![
                    ("Users".to_string(), shard_manager::namespace_table("Users")),
                    ("users".to_string(), shard_manager::namespace_table("users")),
                ]
            );
            assert_ne!(meta[0].1, meta[1].1);

            ctx.shutdown().await;
        }
    }

    #[tokio::test]
    async fn startup_migrates_legacy_namespace_tables_in_place() {
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path().join("shard_0.db");
        let pool = sqlx::SqlitePool::connect(&format!("sqlite:{}?mode=rwc", db_path.display()))
            .await
            .unwrap();

        // Simulate a legacy (user_version = 0) shard with lowercase and mixed-case tables.
        sqlx::query(
            "CREATE TABLE blobs (
                key TEXT PRIMARY KEY,
                data BLOB,
                created_at INTEGER NOT NULL,
                updated_at INTEGER NOT NULL,
                expires_at INTEGER,
                version INTEGER NOT NULL DEFAULT 0
            )",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "CREATE TABLE blobs_workspaces (
                key TEXT PRIMARY KEY,
                data BLOB,
                created_at INTEGER NOT NULL,
                updated_at INTEGER NOT NULL,
                expires_at INTEGER,
                version INTEGER NOT NULL DEFAULT 0
            )",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "CREATE INDEX idx_workspaces_expires_at ON blobs_workspaces(expires_at) WHERE expires_at IS NOT NULL",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO blobs_workspaces (key, data, created_at, updated_at, expires_at, version)
             VALUES ('ws1', ?, 0, 0, NULL, 1)",
        )
        .bind(b"legacy-data".as_slice())
        .execute(&pool)
        .await
        .unwrap();
        pool.close().await;

        let mut cfg = single_read_connection_cfg(&temp_dir, false);
        cfg.sqlite = None;
        let ctx = TestContext::from_cfg(temp_dir, cfg).await;

        // Legacy data is readable under its original namespace and isolated from different casing.
        assert_bulk_string(hget_value(&ctx, "workspaces", "ws1").await, b"legacy-data");
        assert_null(hget_value(&ctx, "Workspaces", "ws1").await);

        let frame = respond_with(&ctx, |state, mut stream| {
            Box::pin(async move {
                handle_hset(
                    &mut stream,
                    &state,
                    "Workspaces".into(),
                    "ws1".into(),
                    "upper-data".into(),
                )
                .await
            })
        })
        .await;
        assert_integer_response(frame, 1);
        assert_bulk_string(hget_value(&ctx, "workspaces", "ws1").await, b"legacy-data");
        assert_bulk_string(hget_value(&ctx, "Workspaces", "ws1").await, b"upper-data");

        let version: i64 = sqlx::query_scalar("PRAGMA user_version")
            .fetch_one(&ctx.state.db_pools[0])
            .await
            .unwrap();
        assert_eq!(version, shard_manager::SHARD_SCHEMA_VERSION);

        ctx.shutdown().await;
    }

    #[tokio::test]
    async fn startup_rejects_future_schema_version_without_creating_blobs_table() {
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path().join("shard_0.db");
        let pool = sqlx::SqlitePool::connect(&format!("sqlite:{}?mode=rwc", db_path.display()))
            .await
            .unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "PRAGMA user_version = {}",
            shard_manager::SHARD_SCHEMA_VERSION + 1
        )))
        .execute(&pool)
        .await
        .unwrap();
        pool.close().await;

        let mut cfg = single_read_connection_cfg(&temp_dir, false);
        cfg.sqlite = None;
        let mut receivers = Vec::new();
        let err = match AppState::new(cfg, &mut receivers).await {
            Ok(_) => panic!("future schema version must be rejected"),
            Err(err) => err,
        };
        assert!(err.to_string().contains("unsupported schema version"));

        // Verify startup did not create a `blobs` table in the future-version shard.
        let ro_pool = sqlx::SqlitePool::connect(&format!("sqlite:{}?mode=ro", db_path.display()))
            .await
            .unwrap();
        let blobs_exists: Option<(String,)> = sqlx::query_as(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'blobs'",
        )
        .fetch_optional(&ro_pool)
        .await
        .unwrap();
        assert_eq!(blobs_exists, None);
        ro_pool.close().await;
    }

    #[tokio::test]
    async fn waiting_for_a_key_lock_doesnt_shorten_a_relative_ttl() {
        let ctx = TestContext::new(false).await;
        let frame = respond_with(&ctx, |state, mut stream| {
            Box::pin(async move {
                handle_hset(&mut stream, &state, "ns".into(), "f".into(), "v".into()).await
            })
        })
        .await;
        assert_integer_response(frame, 1);

        // Hold the field's lock across a second boundary. HEXPIRE's TTL
        // counts from when it gets the lock, so its expiry can't be earlier
        // than the release plus the TTL.
        const TTL: i64 = 100;
        let guard = ctx.state.key_locks.lock_fields("ns", &["f"]).await;
        let hexpire = respond_with(&ctx, |state, mut stream| {
            Box::pin(async move {
                handle_hexpire(
                    &mut stream,
                    &state,
                    "ns".into(),
                    TTL,
                    None,
                    vec!["f".into()],
                )
                .await
            })
        });
        let release = async {
            tokio::time::sleep(Duration::from_millis(1200)).await;
            let released_at = chrono::Utc::now().timestamp();
            drop(guard);
            released_at
        };
        let (frame, released_at) = tokio::join!(hexpire, release);
        match frame {
            BytesFrame::Array(codes) => assert_eq!(codes, [BytesFrame::Integer(1)]),
            other => panic!("Expected HEXPIRE codes, got {:?}", other),
        }
        let ns_table = shard_manager::namespace_table("ns");
        let (expires_at,): (i64,) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT expires_at FROM {ns_table} WHERE key = 'f'"
        )))
        .fetch_one(&ctx.state.db_pools[0])
        .await
        .unwrap();
        assert!(
            expires_at >= released_at + TTL,
            "expiry {expires_at} counts from before the lock was released at {released_at}"
        );
        ctx.shutdown().await;
    }

    #[tokio::test]
    async fn namespaces_get_their_own_expiry_index() {
        let ctx = TestContext::new(false).await;
        for namespace in ["foo", "FOO", "BLOBS_FOO"] {
            let frame = respond_with(&ctx, |state, mut stream| {
                Box::pin(async move {
                    handle_hset(
                        &mut stream,
                        &state,
                        namespace.into(),
                        "f".into(),
                        "v".into(),
                    )
                    .await
                })
            })
            .await;
            assert_integer_response(frame, 1);
        }
        let mut expected = vec![
            shard_manager::namespace_table("foo"),
            shard_manager::namespace_table("FOO"),
            shard_manager::namespace_table("BLOBS_FOO"),
        ];
        expected.sort();
        let indexes: Vec<(String,)> = sqlx::query_as(
            "SELECT tbl_name FROM sqlite_master WHERE type = 'index' AND name LIKE '%_expires_at'
             AND tbl_name IN (?, ?, ?) ORDER BY tbl_name",
        )
        .bind(&expected[0])
        .bind(&expected[1])
        .bind(&expected[2])
        .fetch_all(&ctx.state.db_pools[0])
        .await
        .unwrap();
        let tables: Vec<String> = indexes.into_iter().map(|(table,)| table).collect();
        assert_eq!(tables, expected);
        ctx.shutdown().await;
    }

    #[tokio::test]
    async fn concurrent_hset_and_hdel_count_the_field_once() {
        for async_write in [false, true] {
            let ctx = TestContext::new(async_write).await;
            for round in 0..ROUNDS {
                let field = format!("f{round}");
                let added = concurrent_integer_replies(&ctx, CLIENTS, |i, state, mut stream| {
                    let field = field.clone();
                    Box::pin(async move {
                        let value = Bytes::from(format!("client{i}"));
                        handle_hset(&mut stream, &state, "ns".into(), field, value).await
                    })
                })
                .await;
                assert_eq!(
                    added.iter().sum::<i64>(),
                    1,
                    "HSET async_write={async_write}: {added:?}"
                );

                let deleted = concurrent_integer_replies(&ctx, CLIENTS, |_, state, mut stream| {
                    let field = field.clone();
                    Box::pin(
                        async move { handle_hdel(&mut stream, &state, "ns".into(), field).await },
                    )
                })
                .await;
                assert_eq!(
                    deleted.iter().sum::<i64>(),
                    1,
                    "HDEL async_write={async_write}: {deleted:?}"
                );
            }
            ctx.shutdown().await;
        }
    }

    #[tokio::test]
    async fn hset_async_returns_integer_count() {
        let ctx = TestContext::new(true).await;

        let (mut server_stream, client_stream) = tcp_pair().await;
        handle_hset(
            &mut server_stream,
            &ctx.state,
            "flags".to_string(),
            "feature".to_string(),
            Bytes::from_static(b"enabled"),
        )
        .await
        .unwrap();
        server_stream.shutdown().await.unwrap();
        assert_integer_response(read_response(client_stream).await, 1);

        ctx.shutdown().await;
    }

    #[tokio::test]
    async fn hset_rejects_invalid_namespace_sync_mode() {
        let ctx = TestContext::new(false).await;

        let frame = respond_with(&ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_hset(
                    &mut stream,
                    &state,
                    "has-dash".to_string(),
                    "field".to_string(),
                    Bytes::from_static(b"value"),
                )
                .await
            })
        })
        .await;
        assert_error_contains(frame, "invalid hash namespace");

        ctx.shutdown().await;
    }

    #[tokio::test]
    async fn hset_rejects_invalid_namespace_async_mode() {
        let ctx = TestContext::new(true).await;

        let frame = respond_with(&ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_hset(
                    &mut stream,
                    &state,
                    "has-dash".to_string(),
                    "field".to_string(),
                    Bytes::from_static(b"value"),
                )
                .await
            })
        })
        .await;
        assert_error_contains(frame, "invalid hash namespace");

        ctx.shutdown().await;
    }

    #[tokio::test]
    async fn other_hash_commands_reject_invalid_namespace() {
        let ctx = TestContext::new(false).await;

        let frame = respond_with(&ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_hget(
                    &mut stream,
                    &state,
                    "has-dash".to_string(),
                    "field".to_string(),
                )
                .await
            })
        })
        .await;
        assert_error_contains(frame, "invalid hash namespace");

        let frame = respond_with(&ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_hdel(
                    &mut stream,
                    &state,
                    "has-dash".to_string(),
                    "field".to_string(),
                )
                .await
            })
        })
        .await;
        assert_error_contains(frame, "invalid hash namespace");

        let frame = respond_with(&ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_hexists(
                    &mut stream,
                    &state,
                    "has-dash".to_string(),
                    "field".to_string(),
                )
                .await
            })
        })
        .await;
        assert_error_contains(frame, "invalid hash namespace");

        let frame = respond_with(&ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_hsetex(
                    &mut stream,
                    &state,
                    "has-dash".to_string(),
                    false,
                    false,
                    None,
                    vec![("field".to_string(), Bytes::from_static(b"value"))],
                )
                .await
            })
        })
        .await;
        assert_error_contains(frame, "invalid hash namespace");

        ctx.shutdown().await;
    }

    #[tokio::test]
    async fn set_and_get_return_expected_frames() {
        let ctx = TestContext::new(false).await;

        let frame = respond_with(&ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_set(
                    &mut stream,
                    &state,
                    "k1".to_string(),
                    Bytes::from_static(b"v1"),
                    None,
                )
                .await
            })
        })
        .await;
        assert_simple_string(frame, "OK");

        let frame = respond_with(&ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_get(&mut stream, &state, "k1".to_string()).await
            })
        })
        .await;
        assert_bulk_string(frame, b"v1");

        let frame = respond_with(&ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_get(&mut stream, &state, "missing".to_string()).await
            })
        })
        .await;
        assert_null(frame);

        ctx.shutdown().await;
    }

    #[tokio::test]
    async fn sync_write_completes_while_read_pool_connection_is_occupied() {
        let temp_dir = TempDir::new().expect("temp dir");
        let cfg = single_read_connection_cfg(&temp_dir, false);
        let ctx = TestContext::from_cfg(temp_dir, cfg).await;

        let read_conn = ctx.state.db_pools[0]
            .acquire()
            .await
            .expect("occupy read pool connection");

        let (responder, response_rx) = tokio::sync::oneshot::channel();
        ctx.state.shard_senders[0]
            .send(ShardWriteOperation::Set {
                key: "dedicated-writer".to_string(),
                data: Bytes::from_static(b"value"),
                expires_at: None,
                keep_ttl: false,
                responder,
            })
            .await
            .expect("queue write");

        let write_result = timeout(Duration::from_secs(1), response_rx)
            .await
            .expect("write should not be blocked by a busy read pool")
            .expect("writer task dropped response channel");
        assert!(write_result.is_ok(), "writer task should persist the value");

        drop(read_conn);

        let persisted = sqlx::query_scalar::<_, Vec<u8>>("SELECT data FROM blobs WHERE key = ?")
            .bind("dedicated-writer")
            .fetch_one(&ctx.state.db_pools[0])
            .await
            .expect("read back persisted value");
        assert_eq!(persisted, b"value");

        ctx.shutdown().await;
    }

    #[tokio::test]
    async fn del_completes_while_read_pool_connection_is_occupied() {
        let temp_dir = TempDir::new().expect("temp dir");
        let cfg = single_read_connection_cfg(&temp_dir, false);
        let ctx = TestContext::from_cfg(temp_dir, cfg).await;

        let frame = respond_with(&ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_set(
                    &mut stream,
                    &state,
                    "delete-me".to_string(),
                    Bytes::from_static(b"value"),
                    None,
                )
                .await
            })
        })
        .await;
        assert_simple_string(frame, "OK");

        let read_conn = ctx.state.db_pools[0]
            .acquire()
            .await
            .expect("occupy read pool connection");

        let frame = timeout(
            Duration::from_secs(1),
            respond_with(&ctx, |state, stream| {
                Box::pin(async move {
                    let mut stream = stream;
                    handle_del_multiple(&mut stream, &state, vec!["delete-me".to_string()]).await
                })
            }),
        )
        .await
        .expect("DEL should not block on the read pool");
        assert_integer_response(frame, 1);

        drop(read_conn);

        let remaining = sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM blobs WHERE key = ?")
            .bind("delete-me")
            .fetch_one(&ctx.state.db_pools[0])
            .await
            .expect("check deleted row");
        assert_eq!(remaining, 0);

        ctx.shutdown().await;
    }

    #[tokio::test]
    async fn async_writes_ack_while_writer_connection_is_occupied() {
        let temp_dir = TempDir::new().expect("temp dir");
        let cfg = single_read_connection_cfg(&temp_dir, true);
        let ctx = TestContext::from_cfg(temp_dir, cfg).await;

        for field in ["alice", "bob"] {
            let frame = respond_with(&ctx, |state, stream| {
                Box::pin(async move {
                    let mut stream = stream;
                    handle_hset(
                        &mut stream,
                        &state,
                        "users".to_string(),
                        field.to_string(),
                        Bytes::from_static(b"first"),
                    )
                    .await
                })
            })
            .await;
            assert_integer_response(frame, 1);
        }
        let frame = respond_with(&ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_set(
                    &mut stream,
                    &state,
                    "k".to_string(),
                    Bytes::from_static(b"v"),
                    None,
                )
                .await
            })
        })
        .await;
        assert_simple_string(frame, "OK");

        // Wait for the seeds to commit, so the checks below go to the DB.
        timeout(Duration::from_secs(5), async {
            while ctx.state.inflight_hcache.get("users:alice").await.is_some()
                || ctx.state.inflight_hcache.get("users:bob").await.is_some()
                || ctx.state.inflight_cache.get("k").await.is_some()
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("seed writes did not commit");

        // As if the writer were mid-commit: it holds its only connection.
        let writer_conn = ctx.state.write_db_pools[0]
            .acquire()
            .await
            .expect("occupy writer connection");

        let frame = timeout(
            Duration::from_secs(1),
            respond_with(&ctx, |state, stream| {
                Box::pin(async move {
                    let mut stream = stream;
                    handle_hset(
                        &mut stream,
                        &state,
                        "users".to_string(),
                        "alice".to_string(),
                        Bytes::from_static(b"second"),
                    )
                    .await
                })
            }),
        )
        .await
        .expect("async HSET should not wait for the writer connection");
        assert_integer_response(frame, 0);

        let frame = timeout(
            Duration::from_secs(1),
            respond_with(&ctx, |state, stream| {
                Box::pin(async move {
                    let mut stream = stream;
                    handle_hdel(&mut stream, &state, "users".to_string(), "bob".to_string()).await
                })
            }),
        )
        .await
        .expect("async HDEL should not wait for the writer connection");
        assert_integer_response(frame, 1);

        let frame = timeout(
            Duration::from_secs(1),
            respond_with(&ctx, |state, stream| {
                Box::pin(async move {
                    let mut stream = stream;
                    handle_del_multiple(&mut stream, &state, vec!["k".to_string()]).await
                })
            }),
        )
        .await
        .expect("async DEL should not wait for the writer connection");
        assert_integer_response(frame, 1);

        drop(writer_conn);
        ctx.shutdown().await;
    }

    #[tokio::test]
    async fn hdel_completes_while_read_pool_connection_is_occupied() {
        let temp_dir = TempDir::new().expect("temp dir");
        let cfg = single_read_connection_cfg(&temp_dir, false);
        let ctx = TestContext::from_cfg(temp_dir, cfg).await;

        let frame = respond_with(&ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_hset(
                    &mut stream,
                    &state,
                    "users".to_string(),
                    "alice".to_string(),
                    Bytes::from_static(b"value"),
                )
                .await
            })
        })
        .await;
        assert_integer_response(frame, 1);

        let read_conn = ctx.state.db_pools[0]
            .acquire()
            .await
            .expect("occupy read pool connection");

        let frame = timeout(
            Duration::from_secs(1),
            respond_with(&ctx, |state, stream| {
                Box::pin(async move {
                    let mut stream = stream;
                    handle_hdel(
                        &mut stream,
                        &state,
                        "users".to_string(),
                        "alice".to_string(),
                    )
                    .await
                })
            }),
        )
        .await
        .expect("HDEL should not block on the read pool");
        assert_integer_response(frame, 1);

        drop(read_conn);

        let users_table = shard_manager::namespace_table("users");
        let remaining = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
            "SELECT COUNT(*) FROM {users_table} WHERE key = ?"
        )))
        .bind("alice")
        .fetch_one(&ctx.state.db_pools[0])
        .await
        .expect("check deleted hash field");
        assert_eq!(remaining, 0);

        ctx.shutdown().await;
    }

    #[tokio::test]
    async fn hset_and_hsetex_complete_while_read_pool_connection_is_occupied() {
        let temp_dir = TempDir::new().expect("temp dir");
        let cfg = single_read_connection_cfg(&temp_dir, false);
        let ctx = TestContext::from_cfg(temp_dir, cfg).await;

        let read_conn = ctx.state.db_pools[0]
            .acquire()
            .await
            .expect("occupy read pool connection");

        let frame = timeout(
            Duration::from_secs(1),
            respond_with(&ctx, |state, stream| {
                Box::pin(async move {
                    let mut stream = stream;
                    handle_hset(
                        &mut stream,
                        &state,
                        "users".to_string(),
                        "alice".to_string(),
                        Bytes::from_static(b"first"),
                    )
                    .await
                })
            }),
        )
        .await
        .expect("HSET should not block on the read pool");
        assert_integer_response(frame, 1);

        let frame = timeout(
            Duration::from_secs(1),
            respond_with(&ctx, |state, stream| {
                Box::pin(async move {
                    let mut stream = stream;
                    handle_hsetex(
                        &mut stream,
                        &state,
                        "users".to_string(),
                        true,
                        false,
                        None,
                        vec![("bob".to_string(), Bytes::from_static(b"second"))],
                    )
                    .await
                })
            }),
        )
        .await
        .expect("HSETEX should not block on the read pool");
        assert_integer_response(frame, 1);

        drop(read_conn);

        let users_table = shard_manager::namespace_table("users");
        let alice = sqlx::query_scalar::<_, Vec<u8>>(sqlx::AssertSqlSafe(format!(
            "SELECT data FROM {users_table} WHERE key = ?"
        )))
        .bind("alice")
        .fetch_one(&ctx.state.db_pools[0])
        .await
        .expect("read back alice");
        assert_eq!(alice, b"first");

        let bob = sqlx::query_scalar::<_, Vec<u8>>(sqlx::AssertSqlSafe(format!(
            "SELECT data FROM {users_table} WHERE key = ?"
        )))
        .bind("bob")
        .fetch_one(&ctx.state.db_pools[0])
        .await
        .expect("read back bob");
        assert_eq!(bob, b"second");

        ctx.shutdown().await;
    }

    #[tokio::test]
    async fn del_and_hdel_return_error_when_existence_check_fails() {
        let ctx = TestContext::new(false).await;
        // Simulates the existence check failing.
        ctx.state.check_db_pools[0].close().await;

        let frame = respond_with(&ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_del_multiple(&mut stream, &state, vec!["some-key".to_string()]).await
            })
        })
        .await;
        assert_error_contains(frame, "database error");

        let frame = respond_with(&ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_hdel(&mut stream, &state, "ns".to_string(), "field".to_string()).await
            })
        })
        .await;
        assert_error_contains(frame, "database error");

        ctx.shutdown().await;
    }

    #[tokio::test]
    async fn client_disconnected_detects_closed_peer() {
        let (server, client) = tcp_pair().await;
        assert!(!client_disconnected(&server));

        drop(client);
        let detected = timeout(Duration::from_secs(1), async {
            while !client_disconnected(&server) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        assert!(detected.is_ok(), "closed peer should be detected");
    }

    #[tokio::test]
    async fn hget_and_hexists_miss_when_namespace_table_is_absent() {
        let ctx = TestContext::new(false).await;

        let frame = respond_with(&ctx, |state, mut stream| {
            Box::pin(async move {
                handle_hget(
                    &mut stream,
                    &state,
                    "never_written".to_string(),
                    "f".to_string(),
                )
                .await
            })
        })
        .await;
        assert_null(frame);

        let frame = respond_with(&ctx, |state, mut stream| {
            Box::pin(async move {
                handle_hexists(
                    &mut stream,
                    &state,
                    "never_written".to_string(),
                    "f".to_string(),
                )
                .await
            })
        })
        .await;
        assert_integer_response(frame, 0);

        ctx.shutdown().await;
    }

    #[tokio::test]
    async fn async_del_and_exists_count_writes_still_queued() {
        let ctx = TestContext::new(true).await;
        // An acked async SET/HSET whose op hasn't committed yet: in the inflight
        // cache, not in the DB.
        let value = Bytes::from_static(b"v");
        ctx.state
            .inflight_cache
            .insert(
                "queued".to_string(),
                Pending::Value {
                    data: value.clone(),
                    expires_at: None,
                    token: shard_manager::next_pending_token(),
                },
            )
            .await;
        ctx.state
            .inflight_hcache
            .insert(
                ctx.state.namespaced_key("ns", "field"),
                Pending::Value {
                    data: value,
                    expires_at: None,
                    token: shard_manager::next_pending_token(),
                },
            )
            .await;

        let frame = respond_with(&ctx, |state, mut stream| {
            Box::pin(async move { handle_exists(&mut stream, &state, "queued".to_string()).await })
        })
        .await;
        assert_integer_response(frame, 1);

        let frame = respond_with(&ctx, |state, mut stream| {
            Box::pin(async move {
                handle_hexists(&mut stream, &state, "ns".to_string(), "field".to_string()).await
            })
        })
        .await;
        assert_integer_response(frame, 1);

        // Overwriting a queued field is an update, not a new field.
        let frame = respond_with(&ctx, |state, mut stream| {
            Box::pin(async move {
                handle_hset(
                    &mut stream,
                    &state,
                    "ns".to_string(),
                    "field".to_string(),
                    Bytes::from_static(b"v2"),
                )
                .await
            })
        })
        .await;
        assert_integer_response(frame, 0);

        // Skipping these deletes would let the queued writes commit afterwards
        // and bring the keys back.
        let frame = respond_with(&ctx, |state, mut stream| {
            Box::pin(async move {
                handle_del_multiple(&mut stream, &state, vec!["queued".to_string()]).await
            })
        })
        .await;
        assert_integer_response(frame, 1);

        let frame = respond_with(&ctx, |state, mut stream| {
            Box::pin(async move {
                handle_hdel(&mut stream, &state, "ns".to_string(), "field".to_string()).await
            })
        })
        .await;
        assert_integer_response(frame, 1);

        let frame = respond_with(&ctx, |state, mut stream| {
            Box::pin(async move { handle_exists(&mut stream, &state, "queued".to_string()).await })
        })
        .await;
        assert_integer_response(frame, 0);

        ctx.shutdown().await;
    }

    #[tokio::test]
    async fn reads_see_async_deletes_still_queued() {
        let mut ctx = TestContext::new_paused(true).await;
        // A committed key and field.
        let pool = &ctx.state.write_db_pools[0];
        sqlx::query(
            "INSERT INTO blobs (key, data, created_at, updated_at) VALUES ('k', 'v', 0, 0)",
        )
        .execute(pool)
        .await
        .unwrap();
        let ns_table = shard_manager::namespace_table("ns");
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "CREATE TABLE {ns_table} (key TEXT PRIMARY KEY, data BLOB, created_at INTEGER NOT NULL,
             updated_at INTEGER NOT NULL, expires_at INTEGER, version INTEGER NOT NULL DEFAULT 0)"
        )))
        .execute(pool)
        .await
        .unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO {ns_table} (key, data, created_at, updated_at) VALUES ('f', 'v', 0, 0)"
        )))
        .execute(pool)
        .await
        .unwrap();

        // The writer is paused, so these deletes stay queued and the rows stay
        // in the DB. Reads must still see them as gone.
        let frame = respond_with(&ctx, |state, mut stream| {
            Box::pin(async move {
                handle_del_multiple(&mut stream, &state, vec!["k".to_string()]).await
            })
        })
        .await;
        assert_integer_response(frame, 1);
        let frame = respond_with(&ctx, |state, mut stream| {
            Box::pin(async move { handle_get(&mut stream, &state, "k".to_string()).await })
        })
        .await;
        assert_null(frame);
        let frame = respond_with(&ctx, |state, mut stream| {
            Box::pin(async move { handle_exists(&mut stream, &state, "k".to_string()).await })
        })
        .await;
        assert_integer_response(frame, 0);
        let frame = respond_with(&ctx, |state, mut stream| {
            Box::pin(async move { handle_ttl(&mut stream, &state, "k".to_string()).await })
        })
        .await;
        assert_integer_response(frame, -2);
        let frame = respond_with(&ctx, |state, mut stream| {
            Box::pin(async move {
                handle_del_multiple(&mut stream, &state, vec!["k".to_string()]).await
            })
        })
        .await;
        assert_integer_response(frame, 0);

        let frame = respond_with(&ctx, |state, mut stream| {
            Box::pin(async move {
                handle_hdel(&mut stream, &state, "ns".to_string(), "f".to_string()).await
            })
        })
        .await;
        assert_integer_response(frame, 1);
        let frame = respond_with(&ctx, |state, mut stream| {
            Box::pin(async move {
                handle_hget(&mut stream, &state, "ns".to_string(), "f".to_string()).await
            })
        })
        .await;
        assert_null(frame);
        let frame = respond_with(&ctx, |state, mut stream| {
            Box::pin(async move {
                handle_hexists(&mut stream, &state, "ns".to_string(), "f".to_string()).await
            })
        })
        .await;
        assert_integer_response(frame, 0);
        let frame = respond_with(&ctx, |state, mut stream| {
            Box::pin(async move {
                handle_hdel(&mut stream, &state, "ns".to_string(), "f".to_string()).await
            })
        })
        .await;
        assert_integer_response(frame, 0);
        // FXX needs the field to exist.
        let frame = respond_with(&ctx, |state, mut stream| {
            Box::pin(async move {
                let fields = vec![("f".to_string(), Bytes::from_static(b"fxx"))];
                handle_hsetex(
                    &mut stream,
                    &state,
                    "ns".to_string(),
                    false,
                    true,
                    None,
                    fields,
                )
                .await
            })
        })
        .await;
        assert_integer_response(frame, 0);
        // Re-adding a deleted field creates it.
        let frame = respond_with(&ctx, |state, mut stream| {
            Box::pin(async move {
                handle_hset(
                    &mut stream,
                    &state,
                    "ns".to_string(),
                    "f".to_string(),
                    Bytes::from_static(b"v2"),
                )
                .await
            })
        })
        .await;
        assert_integer_response(frame, 1);

        // Once the queue commits (EXPIRE is synchronous, so it waits for the
        // ops ahead of it), the DB agrees and the cache is empty.
        ctx.resume();
        respond_with(&ctx, |state, mut stream| {
            Box::pin(async move { handle_expire(&mut stream, &state, "k".to_string(), 10).await })
        })
        .await;
        assert!(!ctx.state.inflight_cache.contains_key("k"));
        assert!(!ctx.state.inflight_hcache.contains_key("ns:f"));
        let frame = respond_with(&ctx, |state, mut stream| {
            Box::pin(async move { handle_get(&mut stream, &state, "k".to_string()).await })
        })
        .await;
        assert_null(frame);
        let frame = respond_with(&ctx, |state, mut stream| {
            Box::pin(async move {
                handle_hget(&mut stream, &state, "ns".to_string(), "f".to_string()).await
            })
        })
        .await;
        assert_bulk_string(frame, b"v2");

        ctx.shutdown().await;
    }

    #[tokio::test]
    async fn pipelined_async_empty_writes_never_serve_stale_reads() {
        let ctx = TestContext::new(true).await;
        // Pre-create the namespace table (leaving f and f2 absent) so the
        // second pipelined HSET cannot see a stale table-absent check if the
        // first HSET commits before pending_exists runs.
        let ns_table = shard_manager::namespace_table("ns");
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "CREATE TABLE {ns_table} (key TEXT PRIMARY KEY, data BLOB, created_at INTEGER NOT NULL,
             updated_at INTEGER NOT NULL, expires_at INTEGER, version INTEGER NOT NULL DEFAULT 0)"
        )))
        .execute(&ctx.state.write_db_pools[0])
        .await
        .unwrap();
        let (server_stream, mut client_stream) = tcp_pair().await;
        let shutdown = CancellationToken::new();
        let state_clone = ctx.state.clone();
        let shutdown_clone = shutdown.clone();
        let conn_task = tokio::spawn(async move {
            let _ = handle_connection(server_stream, state_clone, shutdown_clone).await;
        });

        let encode_cmd = |parts: &[&[u8]]| {
            let mut out = format!("*{}\r\n", parts.len()).into_bytes();
            for part in parts {
                out.extend_from_slice(format!("${}\r\n", part.len()).as_bytes());
                out.extend_from_slice(part);
                out.extend_from_slice(b"\r\n");
            }
            out
        };

        async fn read_replies(
            stream: &mut TcpStream,
            buf: &mut Vec<u8>,
            count: usize,
        ) -> Vec<BytesFrame> {
            let mut replies = Vec::with_capacity(count);
            let mut tmp = [0u8; 4096];
            while replies.len() < count {
                let mut consumed = 0;
                while replies.len() < count {
                    match parse_resp_with_remaining(&buf[consumed..]) {
                        Ok((frame, remaining)) => {
                            consumed = buf.len() - remaining.len();
                            replies.push(frame);
                        }
                        Err(crate::redis::ParseError::Incomplete) => break,
                        Err(e) => panic!("unexpected parse error: {e}"),
                    }
                }
                if consumed > 0 {
                    buf.drain(..consumed);
                }
                if replies.len() < count {
                    let n = timeout(Duration::from_secs(5), stream.read(&mut tmp))
                        .await
                        .expect("timed out waiting for reply")
                        .expect("read failed");
                    assert!(n > 0, "connection closed before all replies arrived");
                    buf.extend_from_slice(&tmp[..n]);
                }
            }
            replies
        }

        let mut read_buf = Vec::new();

        // Repro from #26: pipeline SET k "", SET k "x{i}", SET k "" 50 times,
        // then GET k immediately after the last ack.
        let mut payload = Vec::new();
        for i in 0..50 {
            let val = format!("x{i}");
            payload.extend_from_slice(&encode_cmd(&[b"SET", b"k", b""]));
            payload.extend_from_slice(&encode_cmd(&[b"SET", b"k", val.as_bytes()]));
            payload.extend_from_slice(&encode_cmd(&[b"SET", b"k", b""]));
        }
        client_stream.write_all(&payload).await.unwrap();
        let replies = read_replies(&mut client_stream, &mut read_buf, 150).await;
        for reply in replies {
            assert_simple_string(reply, "OK");
        }
        client_stream
            .write_all(&encode_cmd(&[b"GET", b"k"]))
            .await
            .unwrap();
        let reply = read_replies(&mut client_stream, &mut read_buf, 1)
            .await
            .pop()
            .unwrap();
        assert_bulk_string(reply, b"");

        // Same pattern with HSET/HGET on inflight_hcache.
        payload.clear();
        for i in 0..50 {
            let val = format!("x{i}");
            payload.extend_from_slice(&encode_cmd(&[b"HSET", b"ns", b"f", b""]));
            payload.extend_from_slice(&encode_cmd(&[b"HSET", b"ns", b"f", val.as_bytes()]));
            payload.extend_from_slice(&encode_cmd(&[b"HSET", b"ns", b"f", b""]));
        }
        client_stream.write_all(&payload).await.unwrap();
        let replies = read_replies(&mut client_stream, &mut read_buf, 150).await;
        for (idx, reply) in replies.into_iter().enumerate() {
            assert_integer_response(reply, if idx == 0 { 1 } else { 0 });
        }
        client_stream
            .write_all(&encode_cmd(&[b"HGET", b"ns", b"f"]))
            .await
            .unwrap();
        let reply = read_replies(&mut client_stream, &mut read_buf, 1)
            .await
            .pop()
            .unwrap();
        assert_bulk_string(reply, b"");

        // Same pattern with HSETEX/HGET on inflight_hcache.
        payload.clear();
        for i in 0..50 {
            let val = format!("x{i}");
            payload.extend_from_slice(&encode_cmd(&[
                b"HSETEX", b"ns", b"EX", b"60", b"FIELDS", b"1", b"f2", b"",
            ]));
            payload.extend_from_slice(&encode_cmd(&[
                b"HSETEX",
                b"ns",
                b"EX",
                b"60",
                b"FIELDS",
                b"1",
                b"f2",
                val.as_bytes(),
            ]));
            payload.extend_from_slice(&encode_cmd(&[
                b"HSETEX", b"ns", b"EX", b"60", b"FIELDS", b"1", b"f2", b"",
            ]));
        }
        client_stream.write_all(&payload).await.unwrap();
        let replies = read_replies(&mut client_stream, &mut read_buf, 150).await;
        for reply in replies {
            assert_integer_response(reply, 1);
        }
        client_stream
            .write_all(&encode_cmd(&[b"HGET", b"ns", b"f2"]))
            .await
            .unwrap();
        let reply = read_replies(&mut client_stream, &mut read_buf, 1)
            .await
            .pop()
            .unwrap();
        assert_bulk_string(reply, b"");

        // Intervening DEL must not make the final empty SET read as missing.
        payload.clear();
        for _ in 0..50 {
            payload.extend_from_slice(&encode_cmd(&[b"SET", b"k2", b""]));
            payload.extend_from_slice(&encode_cmd(&[b"DEL", b"k2"]));
            payload.extend_from_slice(&encode_cmd(&[b"SET", b"k2", b""]));
        }
        client_stream.write_all(&payload).await.unwrap();
        let replies = read_replies(&mut client_stream, &mut read_buf, 150).await;
        for chunk in replies.chunks(3) {
            assert_simple_string(chunk[0].clone(), "OK");
            assert_integer_response(chunk[1].clone(), 1);
            assert_simple_string(chunk[2].clone(), "OK");
        }
        payload.clear();
        payload.extend_from_slice(&encode_cmd(&[b"GET", b"k2"]));
        payload.extend_from_slice(&encode_cmd(&[b"EXISTS", b"k2"]));
        client_stream.write_all(&payload).await.unwrap();
        let mut replies = read_replies(&mut client_stream, &mut read_buf, 2)
            .await
            .into_iter();
        assert_bulk_string(replies.next().unwrap(), b"");
        assert_integer_response(replies.next().unwrap(), 1);

        drop(client_stream);
        shutdown.cancel();
        let _ = conn_task.await;
        ctx.shutdown().await;
    }

    async fn hget_frame(ctx: &TestContext, field: &'static str) -> BytesFrame {
        respond_with(ctx, move |state, mut stream| {
            Box::pin(async move {
                handle_hget(&mut stream, &state, "ns".to_string(), field.to_string()).await
            })
        })
        .await
    }

    #[tokio::test]
    async fn application_metrics_count_hget_lookups_by_source() {
        use crate::metrics::rendered_value;
        // Every handle the context creates binds to this recorder.
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let _guard = metrics::set_default_local_recorder(&recorder);
        let mut ctx = TestContext::new_paused(true).await;
        let reads = |output: &str, source: &str, result: &str| {
            rendered_value(
                output,
                &format!(
                    r#"blobasaur_reads_total{{command="hget",source="{source}",result="{result}"}}"#
                ),
            )
        };

        // No namespace table yet: a SQLite miss, not an error.
        assert_null(hget_frame(&ctx, "f").await);
        respond_with(&ctx, |state, mut stream| {
            Box::pin(async move {
                handle_hset(
                    &mut stream,
                    &state,
                    "ns".to_string(),
                    "f".to_string(),
                    Bytes::from_static(b"v"),
                )
                .await
            })
        })
        .await;
        assert_bulk_string(hget_frame(&ctx, "f").await, b"v");

        ctx.state.record_gauges();
        let output = recorder.handle().render();
        assert_eq!(reads(&output, "sqlite", "miss"), 1.0);
        assert_eq!(reads(&output, "inflight", "hit"), 1.0);
        assert_eq!(
            rendered_value(&output, r#"blobasaur_write_queue_depth{shard="0"}"#),
            1.0
        );
        assert_eq!(
            rendered_value(&output, r#"blobasaur_async_writes_pending{shard="0"}"#),
            1.0
        );

        // EXPIRE is synchronous, so it waits for the HSET ahead of it.
        ctx.resume();
        respond_with(&ctx, |state, mut stream| {
            Box::pin(async move { handle_expire(&mut stream, &state, "k".to_string(), 10).await })
        })
        .await;
        assert_bulk_string(hget_frame(&ctx, "f").await, b"v");
        assert_null(hget_frame(&ctx, "gone").await);

        ctx.state.record_gauges();
        let output = recorder.handle().render();
        assert_eq!(reads(&output, "sqlite", "hit"), 1.0);
        assert_eq!(reads(&output, "sqlite", "miss"), 2.0);
        assert_eq!(
            rendered_value(&output, r#"blobasaur_write_queue_depth{shard="0"}"#),
            0.0
        );
        assert_eq!(
            rendered_value(&output, r#"blobasaur_async_writes_pending{shard="0"}"#),
            0.0
        );
        assert_eq!(
            rendered_value(
                &output,
                r#"blobasaur_sqlite_pool_acquire_seconds_count{shard="0",pool="read",result="ok"}"#
            ),
            3.0
        );
        for state in ["idle", "in_use"] {
            rendered_value(
                &output,
                &format!(
                    r#"blobasaur_sqlite_pool_connections{{shard="0",pool="read",state="{state}"}}"#
                ),
            );
        }

        // Sampling and rendering again doesn't move any counter.
        ctx.state.record_gauges();
        let again = recorder.handle().render();
        assert_eq!(reads(&again, "sqlite", "hit"), 1.0);
        assert_eq!(reads(&again, "sqlite", "miss"), 2.0);
        assert_eq!(reads(&again, "inflight", "hit"), 1.0);

        ctx.shutdown().await;
    }

    #[tokio::test]
    async fn application_metrics_and_info_report_cached_key_count() {
        use crate::metrics::rendered_value;
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let _guard = metrics::set_default_local_recorder(&recorder);
        let ctx = TestContext::new(false).await;
        let keys_gauge = || {
            ctx.state.record_gauges();
            rendered_value(&recorder.handle().render(), r#"blobasaur_keys{shard="0"}"#)
        };

        assert_eq!(keys_gauge(), 0.0);

        // Insert a key, overwrite it, and insert a namespaced field.
        for (k, v) in [("k1", b"v1"), ("k1", b"v2")] {
            respond_with(&ctx, |state, mut stream| {
                Box::pin(async move {
                    handle_set(
                        &mut stream,
                        &state,
                        k.to_string(),
                        Bytes::from_static(v),
                        None,
                    )
                    .await
                })
            })
            .await;
        }
        respond_with(&ctx, |state, mut stream| {
            Box::pin(async move {
                handle_hset(
                    &mut stream,
                    &state,
                    "ns".to_string(),
                    "f1".to_string(),
                    Bytes::from_static(b"hv"),
                )
                .await
            })
        })
        .await;
        assert_eq!(keys_gauge(), 2.0);

        // Bare INFO and INFO keyspace (case-insensitive) reflect the same cached total.
        for section in [None, Some("keyspace"), Some("KEYSPACE")] {
            let sections: Vec<_> = section.into_iter().map(str::to_string).collect();
            let info = respond_with(&ctx, |state, mut stream| {
                Box::pin(async move { handle_info(&mut stream, &state, &sections).await })
            })
            .await;
            match info {
                BytesFrame::BulkString(bytes) => {
                    let text = std::str::from_utf8(&bytes).unwrap();
                    assert!(
                        text.contains("# Keyspace\r\ndb0:keys=2,expires=0,avg_ttl=0\r\n"),
                        "unexpected INFO ({section:?}) output:\n{text}"
                    );
                }
                other => panic!("Expected bulk string from INFO ({section:?}), got {other:?}"),
            }
        }

        // Delete both keys.
        respond_with(&ctx, |state, mut stream| {
            Box::pin(async move {
                handle_del_multiple(&mut stream, &state, vec!["k1".to_string()]).await
            })
        })
        .await;
        respond_with(&ctx, |state, mut stream| {
            Box::pin(async move {
                handle_hdel(&mut stream, &state, "ns".to_string(), "f1".to_string()).await
            })
        })
        .await;
        assert_eq!(keys_gauge(), 0.0);

        ctx.shutdown().await;
    }

    #[tokio::test]
    async fn del_and_exists_return_counts() {
        let ctx = TestContext::new(false).await;

        respond_with(&ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_set(
                    &mut stream,
                    &state,
                    "to_delete".to_string(),
                    Bytes::from_static(b"v"),
                    None,
                )
                .await
            })
        })
        .await;

        let frame = respond_with(&ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_del_multiple(&mut stream, &state, vec!["to_delete".to_string()]).await
            })
        })
        .await;
        assert_integer_response(frame, 1);

        let frame = respond_with(&ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_del_multiple(&mut stream, &state, vec!["absent".to_string()]).await
            })
        })
        .await;
        assert_integer_response(frame, 0);

        let frame = respond_with(&ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_exists(&mut stream, &state, "absent".to_string()).await
            })
        })
        .await;
        assert_integer_response(frame, 0);

        ctx.shutdown().await;
    }

    #[tokio::test]
    async fn hash_read_delete_and_exists_returns() {
        let ctx = TestContext::new(false).await;

        // Seed field
        respond_with(&ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_hset(
                    &mut stream,
                    &state,
                    "ns".to_string(),
                    "field1".to_string(),
                    Bytes::from_static(b"hash val"),
                )
                .await
            })
        })
        .await;

        let frame = respond_with(&ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_hget(&mut stream, &state, "ns".to_string(), "field1".to_string()).await
            })
        })
        .await;
        assert_bulk_string(frame, b"hash val");

        let frame = respond_with(&ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_hexists(&mut stream, &state, "ns".to_string(), "field1".to_string()).await
            })
        })
        .await;
        assert_integer_response(frame, 1);

        let frame = respond_with(&ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_hdel(&mut stream, &state, "ns".to_string(), "field1".to_string()).await
            })
        })
        .await;
        assert_integer_response(frame, 1);

        let frame = respond_with(&ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_hdel(&mut stream, &state, "ns".to_string(), "field1".to_string()).await
            })
        })
        .await;
        assert_integer_response(frame, 0);

        let frame = respond_with(&ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_hexists(&mut stream, &state, "ns".to_string(), "field1".to_string()).await
            })
        })
        .await;
        assert_integer_response(frame, 0);

        let frame = respond_with(&ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_hget(&mut stream, &state, "ns".to_string(), "field1".to_string()).await
            })
        })
        .await;
        assert_null(frame);

        ctx.shutdown().await;
    }

    #[tokio::test]
    async fn ttl_and_expire_returns_match_redis() {
        let ctx = TestContext::new(false).await;

        let frame = respond_with(&ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_ttl(&mut stream, &state, "nope".to_string()).await
            })
        })
        .await;
        assert_integer_response(frame, -2);

        respond_with(&ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_set(
                    &mut stream,
                    &state,
                    "ttl_key".to_string(),
                    Bytes::from_static(b"val"),
                    None,
                )
                .await
            })
        })
        .await;

        let frame = respond_with(&ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_ttl(&mut stream, &state, "ttl_key".to_string()).await
            })
        })
        .await;
        assert_integer_response(frame, -1);

        let frame = respond_with(&ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_expire(&mut stream, &state, "ttl_key".to_string(), 30).await
            })
        })
        .await;
        assert_integer_response(frame, 1);

        let frame = respond_with(&ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_ttl(&mut stream, &state, "ttl_key".to_string()).await
            })
        })
        .await;
        if let BytesFrame::Integer(v) = frame {
            assert!(
                (1..=30).contains(&v),
                "expected ttl between 1 and 30, got {}",
                v
            );
        } else {
            panic!("Expected TTL integer");
        }

        let frame = respond_with(&ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_expire(&mut stream, &state, "missing_key".to_string(), 10).await
            })
        })
        .await;
        assert_integer_response(frame, 0);

        ctx.shutdown().await;
    }

    #[tokio::test]
    async fn ping_info_command_quit_and_cluster_keyslot_returns() {
        let ctx = TestContext::new(false).await;

        let frame = respond_with(&ctx, |_, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_ping(&mut stream, None).await
            })
        });
        assert_simple_string(frame.await, "PONG");

        let frame = respond_with(&ctx, |_, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_ping(&mut stream, Some("hey".into())).await
            })
        });
        assert_bulk_string(frame.await, b"hey");

        let frame = respond_with(&ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_info(&mut stream, &state, &[]).await
            })
        });
        match frame.await {
            BytesFrame::BulkString(bytes) => {
                let text = std::str::from_utf8(&bytes).unwrap();
                let expected = format!("redis_version:{}\r\n", env!("CARGO_PKG_VERSION"));
                assert!(
                    text.contains(&expected),
                    "expected INFO to contain {expected:?}, got:\n{text}"
                );
            }
            other => panic!("Expected bulk string from INFO, got {:?}", other),
        }

        let frame = respond_with(&ctx, |state, mut stream| {
            Box::pin(async move {
                handle_redis_command_inner(
                    &mut stream,
                    &state,
                    &mut ClientState::default(),
                    RedisCommand::Command,
                )
                .await
            })
        });
        assert_array_len(frame.await, command::count());

        let frame = respond_with(&ctx, |_, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_cluster_keyslot(&mut stream, "abc".into()).await
            })
        });
        assert_integer_response(frame.await, ClusterManager::calculate_slot("abc") as i64);

        let frame = respond_with(&ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                let _ = handle_redis_command_inner(
                    &mut stream,
                    &state,
                    &mut ClientState::default(),
                    RedisCommand::Quit,
                )
                .await;
                Ok(())
            })
        });
        assert_simple_string(frame.await, "OK");

        ctx.shutdown().await;
    }

    #[tokio::test]
    async fn blobasaur_vacuum_shard_all_returns_per_shard_results() {
        let ctx = TestContext::new_with_shards(false, 2).await;

        let frame = respond_with(&ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_redis_command_inner(
                    &mut stream,
                    &state,
                    &mut ClientState::default(),
                    RedisCommand::BlobasaurVacuum {
                        target: VacuumShardTarget::All,
                        mode: VacuumCommandMode::Incremental,
                        budget_mb: 16,
                        dry_run: true,
                    },
                )
                .await
            })
        })
        .await;

        let top = match frame {
            BytesFrame::Array(items) => items,
            other => panic!("expected array response, got {:?}", other),
        };

        let results_frame = array_field(&top, "results").expect("results field must exist");
        let results = match results_frame {
            BytesFrame::Array(items) => items,
            other => panic!("expected results array, got {:?}", other),
        };
        assert_eq!(results.len(), 2, "expected one result per local shard");

        for item in results {
            let shard_fields = match item {
                BytesFrame::Array(fields) => fields,
                other => panic!("expected shard result array, got {:?}", other),
            };
            let status = array_field(shard_fields, "status")
                .and_then(bulk_str)
                .expect("status should be present");
            assert_eq!(status, "ok");
        }

        ctx.shutdown().await;
    }

    #[tokio::test]
    async fn blobasaur_vacuum_invalid_shard_returns_runtime_error_result() {
        let ctx = TestContext::new(false).await;

        let frame = respond_with(&ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_redis_command_inner(
                    &mut stream,
                    &state,
                    &mut ClientState::default(),
                    RedisCommand::BlobasaurVacuum {
                        target: VacuumShardTarget::Shard(99),
                        mode: VacuumCommandMode::Incremental,
                        budget_mb: 8,
                        dry_run: true,
                    },
                )
                .await
            })
        })
        .await;

        let top = match frame {
            BytesFrame::Array(items) => items,
            other => panic!("expected array response, got {:?}", other),
        };

        let results = match array_field(&top, "results") {
            Some(BytesFrame::Array(items)) => items,
            Some(other) => panic!("expected results array, got {:?}", other),
            None => panic!("results field missing"),
        };
        assert_eq!(results.len(), 1);

        let shard_fields = match &results[0] {
            BytesFrame::Array(fields) => fields,
            other => panic!("expected shard array, got {:?}", other),
        };

        let status = array_field(shard_fields, "status")
            .and_then(bulk_str)
            .expect("status should exist");
        assert_eq!(status, "invalid_shard");

        ctx.shutdown().await;
    }

    #[tokio::test]
    async fn hexpire_sets_expiration_on_existing_fields() {
        let ctx = TestContext::new(false).await;

        // Seed fields
        respond_with(&ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_hset(
                    &mut stream,
                    &state,
                    "ns".to_string(),
                    "field1".to_string(),
                    Bytes::from_static(b"val1"),
                )
                .await
            })
        })
        .await;

        respond_with(&ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_hset(
                    &mut stream,
                    &state,
                    "ns".to_string(),
                    "field2".to_string(),
                    Bytes::from_static(b"val2"),
                )
                .await
            })
        })
        .await;

        // Set expiration on both fields + one nonexistent field
        let frame = respond_with(&ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_hexpire(
                    &mut stream,
                    &state,
                    "ns".to_string(),
                    30,
                    None,
                    vec![
                        "field1".to_string(),
                        "field2".to_string(),
                        "field3".to_string(),
                    ],
                )
                .await
            })
        })
        .await;

        // Should return array [1, 1, -2]
        match frame {
            BytesFrame::Array(items) => {
                assert_eq!(items.len(), 3);
                assert_eq!(items[0], BytesFrame::Integer(1));
                assert_eq!(items[1], BytesFrame::Integer(1));
                assert_eq!(items[2], BytesFrame::Integer(-2));
            }
            other => panic!("Expected array, got {:?}", other),
        }

        ctx.shutdown().await;
    }

    #[tokio::test]
    async fn hexpire_rejects_invalid_namespace() {
        let ctx = TestContext::new(false).await;

        let frame = respond_with(&ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_hexpire(
                    &mut stream,
                    &state,
                    "has-dash".to_string(),
                    10,
                    None,
                    vec!["field".to_string()],
                )
                .await
            })
        })
        .await;
        assert_error_contains(frame, "invalid hash namespace");

        ctx.shutdown().await;
    }

    #[tokio::test]
    async fn hexpire_nx_only_sets_when_no_expiration() {
        let ctx = TestContext::new(false).await;

        // Seed field without expiration
        respond_with(&ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_hset(
                    &mut stream,
                    &state,
                    "ns".to_string(),
                    "field1".to_string(),
                    Bytes::from_static(b"val1"),
                )
                .await
            })
        })
        .await;

        // NX should succeed (no expiration set yet)
        let frame = respond_with(&ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_hexpire(
                    &mut stream,
                    &state,
                    "ns".to_string(),
                    60,
                    Some(HExpireCondition::Nx),
                    vec!["field1".to_string()],
                )
                .await
            })
        })
        .await;
        match frame {
            BytesFrame::Array(items) => {
                assert_eq!(items.len(), 1);
                assert_eq!(items[0], BytesFrame::Integer(1));
            }
            other => panic!("Expected array, got {:?}", other),
        }

        // NX should fail now (expiration already set)
        let frame = respond_with(&ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_hexpire(
                    &mut stream,
                    &state,
                    "ns".to_string(),
                    120,
                    Some(HExpireCondition::Nx),
                    vec!["field1".to_string()],
                )
                .await
            })
        })
        .await;
        match frame {
            BytesFrame::Array(items) => {
                assert_eq!(items.len(), 1);
                assert_eq!(items[0], BytesFrame::Integer(0));
            }
            other => panic!("Expected array, got {:?}", other),
        }

        ctx.shutdown().await;
    }

    #[tokio::test]
    async fn hexpire_immediate_expiry_still_respects_conditions() {
        let ctx = TestContext::new(false).await;

        // Seed field without expiration.
        respond_with(&ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_hset(
                    &mut stream,
                    &state,
                    "ns".to_string(),
                    "field1".to_string(),
                    Bytes::from_static(b"val1"),
                )
                .await
            })
        })
        .await;

        // XX should reject because field has no TTL, even with immediate expiration.
        let frame = respond_with(&ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_hexpire(
                    &mut stream,
                    &state,
                    "ns".to_string(),
                    0,
                    Some(HExpireCondition::Xx),
                    vec!["field1".to_string()],
                )
                .await
            })
        })
        .await;
        match frame {
            BytesFrame::Array(items) => {
                assert_eq!(items.len(), 1);
                assert_eq!(items[0], BytesFrame::Integer(0));
            }
            other => panic!("Expected array, got {:?}", other),
        }

        // Field should remain untouched.
        let frame = respond_with(&ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_hget(&mut stream, &state, "ns".to_string(), "field1".to_string()).await
            })
        })
        .await;
        assert_bulk_string(frame, b"val1");

        ctx.shutdown().await;
    }

    #[tokio::test]
    async fn hexpire_treats_logically_expired_fields_as_missing() {
        let ctx = TestContext::new(false).await;

        // Seed field.
        respond_with(&ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_hset(
                    &mut stream,
                    &state,
                    "ns".to_string(),
                    "field1".to_string(),
                    Bytes::from_static(b"val1"),
                )
                .await
            })
        })
        .await;

        // Mark row as expired in-place (without cleanup deleting it yet).
        let shard_index = ctx.state.get_shard("field1");
        let pool = &ctx.state.db_pools[shard_index];
        let past = chrono::Utc::now().timestamp() - 60;
        let ns_table = shard_manager::namespace_table("ns");
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE {ns_table} SET expires_at = ? WHERE key = ?"
        )))
        .bind(past)
        .bind("field1")
        .execute(pool)
        .await
        .expect("failed to force field expiration");

        // Expired field should be treated as missing and not revived.
        let frame = respond_with(&ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_hexpire(
                    &mut stream,
                    &state,
                    "ns".to_string(),
                    60,
                    None,
                    vec!["field1".to_string()],
                )
                .await
            })
        })
        .await;
        match frame {
            BytesFrame::Array(items) => {
                assert_eq!(items.len(), 1);
                assert_eq!(items[0], BytesFrame::Integer(-2));
            }
            other => panic!("Expected array, got {:?}", other),
        }

        let frame = respond_with(&ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_hget(&mut stream, &state, "ns".to_string(), "field1".to_string()).await
            })
        })
        .await;
        assert_null(frame);

        ctx.shutdown().await;
    }

    // Expired rows that cleanup has not removed yet must count as missing.

    /// Calls a command handler and returns its reply.
    macro_rules! run {
        ($ctx:expr, $handler:ident($($arg:expr),*)) => {
            respond_with(&$ctx, |state, stream| {
                Box::pin(async move {
                    let mut stream = stream;
                    $handler(&mut stream, &state, $($arg),*).await
                })
            })
            .await
        };
    }

    async fn set_expires_at(ctx: &TestContext, table: &str, key: &str, at: i64) {
        let pool = &ctx.state.db_pools[ctx.state.get_shard(key)];
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE {table} SET expires_at = ? WHERE key = ?"
        )))
        .bind(at)
        .bind(key)
        .execute(pool)
        .await
        .unwrap();
    }

    fn past() -> i64 {
        chrono::Utc::now().timestamp() - 60
    }

    fn v(bytes: &'static [u8]) -> Bytes {
        Bytes::from_static(bytes)
    }

    #[tokio::test]
    async fn expire_and_del_treat_expired_key_as_missing() {
        let ctx = TestContext::new(false).await;
        run!(ctx, handle_set("k".into(), v(b"old"), None));
        set_expires_at(&ctx, "blobs", "k", past()).await;

        assert_integer_response(run!(ctx, handle_expire("k".into(), 100)), 0);
        assert_null(run!(ctx, handle_get("k".into())));
        assert_integer_response(run!(ctx, handle_del_multiple(vec!["k".into()])), 0);
        ctx.shutdown().await;
    }

    #[tokio::test]
    async fn hash_writes_treat_expired_field_as_missing() {
        let ctx = TestContext::new(false).await;
        let ns_table = shard_manager::namespace_table("ns");
        for field in ["f", "d", "x", "n"] {
            run!(ctx, handle_hset("ns".into(), field.into(), v(b"v1")));
            set_expires_at(&ctx, &ns_table, field, past()).await;
        }

        // HSET over an expired field adds it and makes it visible.
        assert_integer_response(run!(ctx, handle_hset("ns".into(), "f".into(), v(b"v2"))), 1);
        assert_bulk_string(hget_frame(&ctx, "f").await, b"v2");

        assert_integer_response(run!(ctx, handle_hdel("ns".into(), "d".into())), 0);

        let fxx = vec![("x".to_string(), v(b"v2"))];
        assert_integer_response(
            run!(ctx, handle_hsetex("ns".into(), false, true, None, fxx)),
            0,
        );
        assert_null(hget_frame(&ctx, "x").await);

        let fnx = vec![("n".to_string(), v(b"v2"))];
        assert_integer_response(
            run!(ctx, handle_hsetex("ns".into(), true, false, None, fnx)),
            1,
        );
        assert_bulk_string(hget_frame(&ctx, "n").await, b"v2");
        ctx.shutdown().await;
    }

    #[tokio::test]
    async fn hset_clears_ttl_of_live_field() {
        let ctx = TestContext::new(false).await;
        let ns_table = shard_manager::namespace_table("ns");
        run!(ctx, handle_hset("ns".into(), "f".into(), v(b"v1")));
        let future = chrono::Utc::now().timestamp() + 1000;
        set_expires_at(&ctx, &ns_table, "f", future).await;

        assert_integer_response(run!(ctx, handle_hset("ns".into(), "f".into(), v(b"v2"))), 0);
        let pool = &ctx.state.db_pools[ctx.state.get_shard("f")];
        let expires_at: Option<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT expires_at FROM {ns_table} WHERE key = 'f'"
        )))
        .fetch_one(pool)
        .await
        .unwrap();
        assert_eq!(expires_at, None);
        ctx.shutdown().await;
    }

    /// Parses `parts` as a client request and runs it.
    async fn run_request(ctx: &TestContext, parts: &[&str]) -> BytesFrame {
        let request = BytesFrame::Array(
            parts
                .iter()
                .map(|part| BytesFrame::BulkString(part.as_bytes().to_vec().into()))
                .collect(),
        );
        let command = parse_command(request).unwrap();
        respond_with(ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_redis_command(&mut stream, &state, &mut ClientState::default(), command)
                    .await
            })
        })
        .await
    }

    #[tokio::test]
    async fn hash_expiry_options_after_fields_take_effect() {
        let ctx = TestContext::new(false).await;
        let ns_table = shard_manager::namespace_table("ns");
        let expires_at = |key: &'static str| {
            let pool = ctx.state.db_pools[ctx.state.get_shard(key)].clone();
            let query = format!("SELECT expires_at FROM {ns_table} WHERE key = ?");
            async move {
                sqlx::query_scalar::<_, Option<i64>>(sqlx::AssertSqlSafe(query))
                    .bind(key)
                    .fetch_one(&pool)
                    .await
                    .unwrap()
            }
        };

        // HSETEX with the expiry after the fields sets the TTL.
        let before = chrono::Utc::now().timestamp();
        assert_integer_response(
            run_request(&ctx, &["HSETEX", "ns", "FIELDS", "1", "f", "v", "EX", "60"]).await,
            1,
        );
        let after = chrono::Utc::now().timestamp();
        let f_expiry = expires_at("f")
            .await
            .expect("EX 60 after FIELDS was ignored");
        assert!((before + 60..=after + 61).contains(&f_expiry), "{f_expiry}");

        // A condition after the fields is applied, not dropped: NX on a field
        // that has a TTL leaves it alone.
        let codes = |frame: BytesFrame| match frame {
            BytesFrame::Array(codes) => codes,
            other => panic!("Expected HEXPIRE codes, got {:?}", other),
        };
        let reply = run_request(&ctx, &["HEXPIRE", "ns", "500", "FIELDS", "1", "f", "NX"]).await;
        assert_eq!(codes(reply), [BytesFrame::Integer(0)]);
        assert_eq!(expires_at("f").await, Some(f_expiry));

        // XX after the fields on a field with no TTL leaves it alone.
        run!(ctx, handle_hset("ns".into(), "g".into(), v(b"v")));
        let reply = run_request(
            &ctx,
            &["HEXPIREAT", "ns", "4102444800", "FIELDS", "1", "g", "XX"],
        )
        .await;
        assert_eq!(codes(reply), [BytesFrame::Integer(0)]);
        assert_eq!(expires_at("g").await, None);

        // And conditions that hold still set the expiry.
        let reply = run_request(
            &ctx,
            &["HEXPIREAT", "ns", "4102444800", "FIELDS", "1", "g", "NX"],
        )
        .await;
        assert_eq!(codes(reply), [BytesFrame::Integer(1)]);
        assert_eq!(expires_at("g").await, Some(4102444800));
        ctx.shutdown().await;
    }

    async fn ttl_of(ctx: &TestContext, key: &str) -> i64 {
        // Read once any queued async write has committed, so this checks
        // what was stored.
        wait_for_commit(&ctx.state.inflight_cache, key).await;
        match run_request(ctx, &["TTL", key]).await {
            BytesFrame::Integer(ttl) => ttl,
            other => panic!("Expected integer TTL, got {other:?}"),
        }
    }

    async fn stored_expiry(ctx: &TestContext, key: &str) -> Option<i64> {
        wait_for_commit(&ctx.state.inflight_cache, key).await;
        let (expires_at,): (Option<i64>,) =
            sqlx::query_as("SELECT expires_at FROM blobs WHERE key = ?")
                .bind(key)
                .fetch_one(&ctx.state.db_pools[ctx.state.get_shard(key)])
                .await
                .unwrap();
        expires_at
    }

    /// A Unix time `seconds` from now, as a request argument.
    fn unix_in(seconds: i64) -> String {
        (chrono::Utc::now().timestamp() + seconds).to_string()
    }

    // Each reply and TTL here was checked against Redis 8.12.0.
    #[tokio::test]
    async fn set_exat_and_keepttl_match_redis() {
        for async_write in [false, true] {
            let ctx = TestContext::new(async_write).await;
            let set = |parts: &'static [&'static str]| run_request(&ctx, parts);
            // Expiries are compared as stored: a TTL read can be a second
            // short if the clock ticks between setting and reading it.
            let at = unix_in(100);
            assert_simple_string(
                run_request(&ctx, &["SET", "a", "v", "EXAT", &at]).await,
                "OK",
            );
            let at = Some(at.parse().unwrap());
            assert_eq!(stored_expiry(&ctx, "a").await, at);
            assert_simple_string(set(&["SET", "a", "w", "KEEPTTL"]).await, "OK");
            assert_eq!(stored_expiry(&ctx, "a").await, at);
            assert_bulk_string(set(&["GET", "a"]).await, b"w");
            // A SET without an expiry option still clears it.
            assert_simple_string(set(&["SET", "a", "x"]).await, "OK");
            assert_eq!(ttl_of(&ctx, "a").await, -1);

            // KEEPTTL on a missing key sets no expiry.
            assert_simple_string(set(&["SET", "b", "v", "KEEPTTL"]).await, "OK");
            assert_eq!(ttl_of(&ctx, "b").await, -1);
            assert_bulk_string(set(&["GET", "b"]).await, b"v");

            // EXAT replaces an earlier EX.
            assert_simple_string(set(&["SET", "c", "v", "EX", "100"]).await, "OK");
            let at = unix_in(50);
            assert_simple_string(
                run_request(&ctx, &["SET", "c", "w", "EXAT", &at]).await,
                "OK",
            );
            assert_eq!(stored_expiry(&ctx, "c").await, Some(at.parse().unwrap()));

            // An EXAT in the past is accepted and leaves no key.
            let at = unix_in(-10);
            assert_simple_string(
                run_request(&ctx, &["SET", "p", "v", "EXAT", &at]).await,
                "OK",
            );
            assert_null(set(&["GET", "p"]).await);
            assert_integer_response(set(&["EXISTS", "p"]).await, 0);
            assert_eq!(ttl_of(&ctx, "p").await, -2);
            assert_simple_string(set(&["SET", "q", "v", "EXAT", "1"]).await, "OK");
            assert_null(set(&["GET", "q"]).await);

            // EXPIRE 0 deletes the key, so there's no expiry left to keep.
            assert_simple_string(set(&["SET", "e", "v", "EX", "100"]).await, "OK");
            assert_integer_response(set(&["EXPIRE", "e", "0"]).await, 1);
            assert_simple_string(set(&["SET", "e", "w", "KEEPTTL"]).await, "OK");
            assert_eq!(ttl_of(&ctx, "e").await, -1);
            assert_bulk_string(set(&["GET", "e"]).await, b"w");

            // Nor on a key whose expiry has passed.
            assert_simple_string(set(&["SET", "g", "v", "EX", "100"]).await, "OK");
            wait_for_commit(&ctx.state.inflight_cache, "g").await;
            set_expires_at(&ctx, "blobs", "g", past()).await;
            assert_simple_string(set(&["SET", "g", "w", "KEEPTTL"]).await, "OK");
            assert_eq!(ttl_of(&ctx, "g").await, -1);
            assert_bulk_string(set(&["GET", "g"]).await, b"w");
            ctx.shutdown().await;
        }
    }

    /// A SET whose EXAT has passed deletes the key, as HSETEX does, instead
    /// of storing a dead row that counts as a key until cleanup runs.
    #[tokio::test]
    async fn set_with_past_exat_deletes_the_key() {
        for async_write in [false, true] {
            let ctx = TestContext::new(async_write).await;
            let rows = || async {
                let (rows,): (i64,) = sqlx::query_as("SELECT COUNT(*) FROM blobs")
                    .fetch_one(&ctx.state.db_pools[0])
                    .await
                    .unwrap();
                rows
            };
            assert_simple_string(run_request(&ctx, &["SET", "k", "v"]).await, "OK");
            wait_for_commit(&ctx.state.inflight_cache, "k").await;
            assert_eq!((rows().await, ctx.state.total_key_count()), (1, 1));

            // An existing key, then a missing one.
            for key in ["k", "missing"] {
                let at = unix_in(-10);
                let frame = run_request(&ctx, &["SET", key, "w", "EXAT", &at]).await;
                assert_simple_string(frame, "OK");
                assert_null(run_request(&ctx, &["GET", key]).await);
                wait_for_commit(&ctx.state.inflight_cache, key).await;
                assert_eq!(
                    (rows().await, ctx.state.total_key_count()),
                    (0, 0),
                    "async_write={async_write} key={key}"
                );
            }
            ctx.shutdown().await;
        }
    }

    /// Async KEEPTTL keeps the expiry of the last write to the key: a queued
    /// one if there is one, else the committed row's.
    #[tokio::test]
    async fn async_keepttl_keeps_the_expiry_of_the_latest_write() {
        let mut ctx = TestContext::new_paused(true).await;
        let queued_expiry = |key: &'static str| {
            let cache = ctx.state.inflight_cache.clone();
            async move {
                match cache.get(key).await {
                    Some(Pending::Value { expires_at, .. }) => expires_at,
                    other => panic!("{key}: expected a queued value, got {other:?}"),
                }
            }
        };
        let far = chrono::Utc::now().timestamp() + 1000;
        sqlx::query(
            "INSERT INTO blobs (key, data, created_at, updated_at, expires_at)
             VALUES ('db', 'v', 0, 0, ?), ('n', 'v', 0, 0, ?)",
        )
        .bind(far)
        .bind(far)
        .execute(&ctx.state.write_db_pools[0])
        .await
        .unwrap();

        // Only committed: the row's expiry.
        assert_simple_string(
            run_request(&ctx, &["SET", "db", "w", "KEEPTTL"]).await,
            "OK",
        );
        assert_eq!(queued_expiry("db").await, Some(far));

        // A queued write's expiry wins over the row's, even when it has none.
        assert_simple_string(run_request(&ctx, &["SET", "n", "v2"]).await, "OK");
        assert_simple_string(run_request(&ctx, &["SET", "n", "w", "KEEPTTL"]).await, "OK");
        assert_eq!(queued_expiry("n").await, None);

        assert_simple_string(
            run_request(&ctx, &["SET", "q", "v", "EX", "100"]).await,
            "OK",
        );
        let queued = queued_expiry("q").await;
        assert!(queued.is_some());
        assert_simple_string(run_request(&ctx, &["SET", "q", "w", "KEEPTTL"]).await, "OK");
        assert_eq!(queued_expiry("q").await, queued);
        assert_bulk_string(run_request(&ctx, &["GET", "q"]).await, b"w");

        // A queued DEL, or a queued write that has expired, leaves no key.
        assert_simple_string(
            run_request(&ctx, &["SET", "d", "v", "EX", "100"]).await,
            "OK",
        );
        assert_integer_response(run_request(&ctx, &["DEL", "d"]).await, 1);
        assert_simple_string(run_request(&ctx, &["SET", "d", "w", "KEEPTTL"]).await, "OK");
        assert_eq!(queued_expiry("d").await, None);
        ctx.state
            .inflight_cache
            .insert(
                "x".into(),
                Pending::Value {
                    data: v(b"old"),
                    expires_at: Some(past()),
                    token: shard_manager::next_pending_token(),
                },
            )
            .await;
        assert_simple_string(run_request(&ctx, &["SET", "x", "w", "KEEPTTL"]).await, "OK");
        assert_eq!(queued_expiry("x").await, None);

        // The writes commit the expiry they advertised.
        ctx.resume();
        for (key, expiry) in [
            ("db", Some(far)),
            ("n", None),
            ("q", queued),
            ("d", None),
            ("x", None),
        ] {
            assert_eq!(stored_expiry(&ctx, key).await, expiry, "{key}");
            assert_bulk_string(run_request(&ctx, &["GET", key]).await, b"w");
        }
        ctx.shutdown().await;
    }

    /// A queued EXPIRE isn't always in the inflight cache, so an async
    /// KEEPTTL must wait for it on the key lock instead of reading around it.
    #[tokio::test]
    async fn async_keepttl_waits_for_an_expire_in_flight() {
        use sqlx::{Connection, SqliteConnection, sqlite::SqliteConnectOptions};
        use std::str::FromStr;

        let ctx = TestContext::new(true).await;
        sqlx::query(
            "INSERT INTO blobs (key, data, created_at, updated_at, expires_at) VALUES ('k', 'v', 0, 0, ?)",
        )
        .bind(chrono::Utc::now().timestamp() + 1000)
        .execute(&ctx.state.write_db_pools[0])
        .await
        .unwrap();

        // Hold the shard's write lock so the EXPIRE stays uncommitted for a while.
        let db = format!("sqlite:{}/shard_0.db", ctx.state.cfg.data_dir);
        let mut blocker =
            SqliteConnection::connect_with(&SqliteConnectOptions::from_str(&db).unwrap())
                .await
                .unwrap();
        sqlx::query("BEGIN IMMEDIATE")
            .execute(&mut blocker)
            .await
            .unwrap();

        let expire = run_request(&ctx, &["EXPIRE", "k", "50"]);
        let keep = async {
            tokio::time::sleep(Duration::from_millis(100)).await;
            run_request(&ctx, &["SET", "k", "w", "KEEPTTL"]).await
        };
        let release = async {
            tokio::time::sleep(Duration::from_millis(300)).await;
            sqlx::query("ROLLBACK").execute(&mut blocker).await.unwrap();
        };
        let (expire, keep, ()) = tokio::join!(expire, keep, release);
        assert_integer_response(expire, 1);
        assert_simple_string(keep, "OK");

        let ttl = stored_expiry(&ctx, "k").await.unwrap() - chrono::Utc::now().timestamp();
        assert!((48..=51).contains(&ttl), "kept a TTL of {ttl}");
        assert_bulk_string(run_request(&ctx, &["GET", "k"]).await, b"w");
        ctx.shutdown().await;
    }

    /// A plain SET doesn't take the key lock, so it can race a KEEPTTL.
    /// Either order ends with the plain SET's expiry: it's either the last
    /// write, or the one KEEPTTL kept. Keeping the expiry it replaced would
    /// mean KEEPTTL missed it.
    #[tokio::test]
    async fn concurrent_set_and_keepttl_never_keep_a_replaced_expiry() {
        for async_write in [false, true] {
            let ctx = TestContext::new(async_write).await;
            for round in 0..ROUNDS {
                let key = format!("k{round}");
                let frame = run_request(&ctx, &["SET", &key, "old", "EX", "1000"]).await;
                assert_simple_string(frame, "OK");
                wait_for_commit(&ctx.state.inflight_cache, &key).await;

                let (plain, keep) = (
                    ["SET", &key, "plain", "EX", "500"],
                    ["SET", &key, "keep", "KEEPTTL"],
                );
                let (plain, keep) = (run_request(&ctx, &plain), run_request(&ctx, &keep));
                let (plain, keep) = if round % 2 == 0 {
                    tokio::join!(plain, keep)
                } else {
                    let (keep, plain) = tokio::join!(keep, plain);
                    (plain, keep)
                };
                assert_simple_string(plain, "OK");
                assert_simple_string(keep, "OK");

                let ttl = stored_expiry(&ctx, &key).await.unwrap() - chrono::Utc::now().timestamp();
                assert!(
                    (498..=501).contains(&ttl),
                    "async_write={async_write} round {round}: kept a TTL of {ttl}"
                );
            }
            ctx.shutdown().await;
        }
    }

    #[tokio::test]
    async fn hexpire_miss_does_not_create_namespace_table() {
        let ctx = TestContext::new(false).await;

        let namespace = "ghost_ns";
        let table_name = shard_manager::namespace_table(namespace);
        let shard_index = ctx.state.get_shard("field1");
        let pool = &ctx.state.db_pools[shard_index];

        let before = sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(1) FROM sqlite_master WHERE type = 'table' AND name = ?",
        )
        .bind(&table_name)
        .fetch_one(pool)
        .await
        .expect("failed to check table existence before HEXPIRE");
        assert_eq!(before, 0);

        let frame = respond_with(&ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_hexpire(
                    &mut stream,
                    &state,
                    namespace.to_string(),
                    60,
                    None,
                    vec!["field1".to_string()],
                )
                .await
            })
        })
        .await;
        match frame {
            BytesFrame::Array(items) => {
                assert_eq!(items.len(), 1);
                assert_eq!(items[0], BytesFrame::Integer(-2));
            }
            other => panic!("Expected array, got {:?}", other),
        }

        let after = sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(1) FROM sqlite_master WHERE type = 'table' AND name = ?",
        )
        .bind(&table_name)
        .fetch_one(pool)
        .await
        .expect("failed to check table existence after HEXPIRE");
        assert_eq!(after, 0);

        ctx.shutdown().await;
    }

    #[tokio::test]
    async fn hexpireat_sets_absolute_expiration() {
        let ctx = TestContext::new(false).await;

        // Seed a field
        respond_with(&ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_hset(
                    &mut stream,
                    &state,
                    "ns".to_string(),
                    "field1".to_string(),
                    Bytes::from_static(b"val1"),
                )
                .await
            })
        })
        .await;

        // Set absolute expiration far in the future
        let future_ts = chrono::Utc::now().timestamp() + 3600;
        let frame = respond_with(&ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_hexpireat(
                    &mut stream,
                    &state,
                    "ns".to_string(),
                    future_ts,
                    None,
                    vec!["field1".to_string(), "nonexistent".to_string()],
                )
                .await
            })
        })
        .await;

        match frame {
            BytesFrame::Array(items) => {
                assert_eq!(items.len(), 2);
                assert_eq!(items[0], BytesFrame::Integer(1)); // field1 set
                assert_eq!(items[1], BytesFrame::Integer(-2)); // nonexistent
            }
            other => panic!("Expected array, got {:?}", other),
        }

        ctx.shutdown().await;
    }

    #[tokio::test]
    async fn hexpireat_past_timestamp_deletes_field() {
        let ctx = TestContext::new(false).await;

        // Seed a field
        respond_with(&ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_hset(
                    &mut stream,
                    &state,
                    "ns".to_string(),
                    "field1".to_string(),
                    Bytes::from_static(b"val1"),
                )
                .await
            })
        })
        .await;

        // Set expiration to a past timestamp -> should delete
        let past_ts = chrono::Utc::now().timestamp() - 100;
        let frame = respond_with(&ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_hexpireat(
                    &mut stream,
                    &state,
                    "ns".to_string(),
                    past_ts,
                    None,
                    vec!["field1".to_string()],
                )
                .await
            })
        })
        .await;

        match frame {
            BytesFrame::Array(items) => {
                assert_eq!(items.len(), 1);
                assert_eq!(items[0], BytesFrame::Integer(2)); // deleted
            }
            other => panic!("Expected array, got {:?}", other),
        }

        // Confirm field is gone
        let frame = respond_with(&ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_hget(&mut stream, &state, "ns".to_string(), "field1".to_string()).await
            })
        })
        .await;
        assert_null(frame);

        ctx.shutdown().await;
    }

    #[tokio::test]
    async fn cluster_commands_error_when_disabled() {
        let ctx = TestContext::new(false).await;

        let frame = respond_with(&ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_cluster_nodes(&mut stream, &state).await
            })
        });
        assert_error_contains(frame.await, "cluster support disabled");

        let frame = respond_with(&ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_cluster_info(&mut stream, &state).await
            })
        });
        assert_error_contains(frame.await, "cluster support disabled");

        let frame = respond_with(&ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_cluster_addslots(&mut stream, &state, vec![1, 2, 3]).await
            })
        });
        assert_error_contains(frame.await, "cluster support disabled");

        let frame = respond_with(&ctx, |state, stream| {
            Box::pin(async move {
                let mut stream = stream;
                handle_cluster_delslots(&mut stream, &state, vec![1, 2, 3]).await
            })
        });
        assert_error_contains(frame.await, "cluster support disabled");

        ctx.shutdown().await;
    }

    #[tokio::test]
    async fn async_inflight_cache_does_not_evict_when_batch_exceeds_queue_capacity() {
        use sqlx::{Connection, SqliteConnection, sqlite::SqliteConnectOptions};
        use std::str::FromStr;

        const BATCH_SIZE: usize = 64;
        const QUEUE_CAPACITY: usize = 1;
        const TOTAL_OPS: usize = BATCH_SIZE + QUEUE_CAPACITY;

        async fn new_ctx_with_lock() -> (TestContext, SqliteConnection) {
            let temp_dir = TempDir::new().expect("temp dir");
            let data_dir = temp_dir.path().to_string_lossy().into_owned();
            let cfg = Cfg {
                data_dir: data_dir.clone(),
                num_shards: 1,
                storage_compression: None,
                async_write: Some(true),
                batch_size: Some(BATCH_SIZE),
                batch_timeout_ms: Some(10_000),
                write_queue_capacity: Some(QUEUE_CAPACITY),
                addr: None,
                cluster: None,
                metrics: None,
                shutdown_timeout_secs: None,
                max_request_size_mb: None,
                cleanup_chunk_size: None,
                cleanup_interval_secs: None,
                sqlite: Some(SqliteConfig {
                    cache_size_mb: None,
                    busy_timeout_ms: Some(10_000),
                    synchronous: None,
                    mmap_size: None,
                    max_connections: Some(2),
                    auto_upgrade_legacy_auto_vacuum: None,
                    auto_upgrade_legacy_auto_vacuum_concurrency: None,
                }),
            };
            let ctx = TestContext::from_cfg(temp_dir, cfg).await;

            // Hold the shard's SQLite write lock so the writer's batch stays uncommitted.
            let opts = SqliteConnectOptions::from_str(&format!("sqlite:{data_dir}/shard_0.db"))
                .expect("sqlite connect options");
            let mut blocker = SqliteConnection::connect_with(&opts)
                .await
                .expect("connect blocker");
            sqlx::query("BEGIN IMMEDIATE")
                .execute(&mut blocker)
                .await
                .expect("acquire SQLite write lock");

            (ctx, blocker)
        }

        // Plain SET/GET (inflight_cache)
        {
            let (ctx, mut blocker) = new_ctx_with_lock().await;

            for i in 0..TOTAL_OPS {
                let key = format!("k:{i}");
                let val = Bytes::from(format!("v:{i}"));
                let frame = respond_with(&ctx, |state, stream| {
                    Box::pin(async move {
                        let mut stream = stream;
                        handle_set(&mut stream, &state, key, val, None).await
                    })
                })
                .await;
                assert_simple_string(frame, "OK");
            }

            // Force Moka housekeeping so any capacity-based eviction would happen now.
            ctx.state.inflight_cache.run_pending_tasks().await;

            // Every acknowledged write must still be visible before the batch commits.
            for i in 0..TOTAL_OPS {
                let key = format!("k:{i}");
                let expected = format!("v:{i}");
                let frame = respond_with(&ctx, |state, stream| {
                    Box::pin(async move {
                        let mut stream = stream;
                        handle_get(&mut stream, &state, key).await
                    })
                })
                .await;
                assert_bulk_string(frame, expected.as_bytes());
            }

            sqlx::query("ROLLBACK")
                .execute(&mut blocker)
                .await
                .expect("release SQLite write lock");
            blocker.close().await.expect("close blocker");

            ctx.shutdown().await;
        }

        // Namespaced HSET/HGET (inflight_hcache)
        {
            let (ctx, mut blocker) = new_ctx_with_lock().await;

            for i in 0..TOTAL_OPS {
                let field = format!("f:{i}");
                let val = Bytes::from(format!("hv:{i}"));
                let frame = respond_with(&ctx, |state, stream| {
                    Box::pin(async move {
                        let mut stream = stream;
                        handle_hset(&mut stream, &state, "ns".to_string(), field, val).await
                    })
                })
                .await;
                assert_integer_response(frame, 1);
            }

            ctx.state.inflight_hcache.run_pending_tasks().await;

            for i in 0..TOTAL_OPS {
                let field = format!("f:{i}");
                let expected = format!("hv:{i}");
                let frame = respond_with(&ctx, |state, stream| {
                    Box::pin(async move {
                        let mut stream = stream;
                        handle_hget(&mut stream, &state, "ns".to_string(), field).await
                    })
                })
                .await;
                assert_bulk_string(frame, expected.as_bytes());
            }

            sqlx::query("ROLLBACK")
                .execute(&mut blocker)
                .await
                .expect("release SQLite write lock");
            blocker.close().await.expect("close blocker");

            ctx.shutdown().await;
        }
    }

    #[tokio::test]
    async fn async_reads_and_ttl_honor_expiry_of_queued_writes() {
        let mut ctx = TestContext::new_paused(true).await;
        let now = chrono::Utc::now().timestamp();

        // Pre-seed a committed key with a long TTL so we can verify a queued
        // SET without EX clears the reported TTL immediately.
        sqlx::query(
            "INSERT INTO blobs (key, data, created_at, updated_at, expires_at) VALUES ('old', 'v', 0, 0, ?)",
        )
        .bind(now + 1000)
        .execute(&ctx.state.write_db_pools[0])
        .await
        .unwrap();

        // Queued SET with EX 100 on a new key: GET, EXISTS, and TTL all see it.
        let frame = respond_with(&ctx, |state, mut stream| {
            Box::pin(async move {
                handle_set(
                    &mut stream,
                    &state,
                    "new".to_string(),
                    Bytes::from_static(b"v"),
                    Some(ExpireOption::Ex(100)),
                )
                .await
            })
        })
        .await;
        assert_simple_string(frame, "OK");

        let frame = respond_with(&ctx, |state, mut stream| {
            Box::pin(async move { handle_get(&mut stream, &state, "new".to_string()).await })
        })
        .await;
        assert_bulk_string(frame, b"v");
        let frame = respond_with(&ctx, |state, mut stream| {
            Box::pin(async move { handle_exists(&mut stream, &state, "new".to_string()).await })
        })
        .await;
        assert_integer_response(frame, 1);
        let frame = respond_with(&ctx, |state, mut stream| {
            Box::pin(async move { handle_ttl(&mut stream, &state, "new".to_string()).await })
        })
        .await;
        match frame {
            BytesFrame::Integer(ttl) => assert!((99..=100).contains(&ttl), "ttl {ttl}"),
            other => panic!("Expected integer TTL, got {other:?}"),
        }

        // Queued SET without EX over a key with a TTL reports -1 immediately.
        let frame = respond_with(&ctx, |state, mut stream| {
            Box::pin(async move {
                handle_set(
                    &mut stream,
                    &state,
                    "old".to_string(),
                    Bytes::from_static(b"v2"),
                    None,
                )
                .await
            })
        })
        .await;
        assert_simple_string(frame, "OK");
        let frame = respond_with(&ctx, |state, mut stream| {
            Box::pin(async move { handle_ttl(&mut stream, &state, "old".to_string()).await })
        })
        .await;
        assert_integer_response(frame, -1);

        // Queued writes whose expiry has already passed read as missing.
        ctx.state
            .inflight_cache
            .insert(
                "gone".to_string(),
                Pending::Value {
                    data: Bytes::from_static(b"v"),
                    expires_at: Some(now - 1),
                    token: shard_manager::next_pending_token(),
                },
            )
            .await;
        ctx.state
            .inflight_hcache
            .insert(
                ctx.state.namespaced_key("ns", "gone_f"),
                Pending::Value {
                    data: Bytes::from_static(b"v"),
                    expires_at: Some(now - 1),
                    token: shard_manager::next_pending_token(),
                },
            )
            .await;

        let frame = respond_with(&ctx, |state, mut stream| {
            Box::pin(async move { handle_get(&mut stream, &state, "gone".to_string()).await })
        })
        .await;
        assert_null(frame);
        let frame = respond_with(&ctx, |state, mut stream| {
            Box::pin(async move { handle_exists(&mut stream, &state, "gone".to_string()).await })
        })
        .await;
        assert_integer_response(frame, 0);
        let frame = respond_with(&ctx, |state, mut stream| {
            Box::pin(async move { handle_ttl(&mut stream, &state, "gone".to_string()).await })
        })
        .await;
        assert_integer_response(frame, -2);
        let frame = respond_with(&ctx, |state, mut stream| {
            Box::pin(async move {
                handle_del_multiple(&mut stream, &state, vec!["gone".to_string()]).await
            })
        })
        .await;
        assert_integer_response(frame, 0);

        let frame = respond_with(&ctx, |state, mut stream| {
            Box::pin(async move {
                handle_hget(&mut stream, &state, "ns".to_string(), "gone_f".to_string()).await
            })
        })
        .await;
        assert_null(frame);
        let frame = respond_with(&ctx, |state, mut stream| {
            Box::pin(async move {
                handle_hexists(&mut stream, &state, "ns".to_string(), "gone_f".to_string()).await
            })
        })
        .await;
        assert_integer_response(frame, 0);
        // HSETEX FXX must treat an expired queued field as absent.
        let frame = respond_with(&ctx, |state, mut stream| {
            Box::pin(async move {
                handle_hsetex(
                    &mut stream,
                    &state,
                    "ns".to_string(),
                    false,
                    true,
                    None,
                    vec![("gone_f".to_string(), Bytes::from_static(b"v2"))],
                )
                .await
            })
        })
        .await;
        assert_integer_response(frame, 0);

        // HSETEX KEEPTTL preserves the queued field's live expires_at in cache.
        let frame = respond_with(&ctx, |state, mut stream| {
            Box::pin(async move {
                handle_hsetex(
                    &mut stream,
                    &state,
                    "ns".to_string(),
                    false,
                    false,
                    Some(crate::redis::protocol::ExpireOption::Ex(100)),
                    vec![("keep_f".to_string(), Bytes::from_static(b"v1"))],
                )
                .await
            })
        })
        .await;
        assert_integer_response(frame, 1);
        let frame = respond_with(&ctx, |state, mut stream| {
            Box::pin(async move {
                handle_hsetex(
                    &mut stream,
                    &state,
                    "ns".to_string(),
                    false,
                    false,
                    Some(crate::redis::protocol::ExpireOption::KeepTtl),
                    vec![("keep_f".to_string(), Bytes::from_static(b"v2"))],
                )
                .await
            })
        })
        .await;
        assert_integer_response(frame, 1);
        assert!(
            matches!(
                ctx.state
                    .inflight_hcache
                    .get(&ctx.state.namespaced_key("ns", "keep_f"))
                    .await,
                Some(Pending::Value {
                    data,
                    expires_at: Some(exp),
                    ..
                }) if data == Bytes::from_static(b"v2") && exp > now
            ),
            "HSETEX KEEPTTL must keep the queued field's live expiry"
        );

        // Clear synthetic entries before resuming the writer, then verify DB matches.
        ctx.state.inflight_cache.invalidate("gone").await;
        ctx.state
            .inflight_hcache
            .invalidate(&ctx.state.namespaced_key("ns", "gone_f"))
            .await;

        ctx.resume();
        wait_for_commit(&ctx.state.inflight_cache, "new").await;
        wait_for_commit(&ctx.state.inflight_cache, "old").await;

        let frame = respond_with(&ctx, |state, mut stream| {
            Box::pin(async move { handle_ttl(&mut stream, &state, "new".to_string()).await })
        })
        .await;
        match frame {
            BytesFrame::Integer(ttl) => assert!((98..=100).contains(&ttl), "ttl {ttl}"),
            other => panic!("Expected integer TTL, got {other:?}"),
        }
        let frame = respond_with(&ctx, |state, mut stream| {
            Box::pin(async move { handle_ttl(&mut stream, &state, "old".to_string()).await })
        })
        .await;
        assert_integer_response(frame, -1);

        ctx.shutdown().await;
    }

    #[tokio::test]
    async fn async_set_then_expire_zero_never_exposes_resurrected_value() {
        let temp_dir = TempDir::new().expect("temp dir");
        let mut cfg = single_read_connection_cfg(&temp_dir, true);
        cfg.sqlite = None;
        cfg.batch_size = Some(16);
        let ctx = TestContext::from_cfg(temp_dir, cfg).await;

        // Pre-seed committed key and hash field.
        let frame = respond_with(&ctx, |state, mut stream| {
            Box::pin(async move {
                handle_set(
                    &mut stream,
                    &state,
                    "k".to_string(),
                    Bytes::from_static(b"old"),
                    None,
                )
                .await
            })
        })
        .await;
        assert_simple_string(frame, "OK");
        wait_for_commit(&ctx.state.inflight_cache, "k").await;

        let frame = respond_with(&ctx, |state, mut stream| {
            Box::pin(async move {
                handle_hset(
                    &mut stream,
                    &state,
                    "ns".to_string(),
                    "f".to_string(),
                    Bytes::from_static(b"old"),
                )
                .await
            })
        })
        .await;
        assert_integer_response(frame, 1);
        wait_for_commit(
            &ctx.state.inflight_hcache,
            &ctx.state.namespaced_key("ns", "f"),
        )
        .await;

        // Async SET + sync EXPIRE 0: prior SET commits and clears inflight_cache
        // before EXPIRE 0 executes.
        let frame = respond_with(&ctx, |state, mut stream| {
            Box::pin(async move {
                handle_set(
                    &mut stream,
                    &state,
                    "k".to_string(),
                    Bytes::from_static(b"v"),
                    None,
                )
                .await
            })
        })
        .await;
        assert_simple_string(frame, "OK");
        let frame = respond_with(&ctx, |state, mut stream| {
            Box::pin(async move { handle_expire(&mut stream, &state, "k".to_string(), 0).await })
        })
        .await;
        assert_integer_response(frame, 1);
        assert!(ctx.state.inflight_cache.get("k").await.is_none());

        let frame = respond_with(&ctx, |state, mut stream| {
            Box::pin(async move { handle_get(&mut stream, &state, "k".to_string()).await })
        })
        .await;
        assert_null(frame);
        let frame = respond_with(&ctx, |state, mut stream| {
            Box::pin(async move { handle_exists(&mut stream, &state, "k".to_string()).await })
        })
        .await;
        assert_integer_response(frame, 0);
        let frame = respond_with(&ctx, |state, mut stream| {
            Box::pin(async move { handle_ttl(&mut stream, &state, "k".to_string()).await })
        })
        .await;
        assert_integer_response(frame, -2);

        // Async HSET + sync HEXPIRE 0: same guarantee on inflight_hcache.
        let frame = respond_with(&ctx, |state, mut stream| {
            Box::pin(async move {
                handle_hset(
                    &mut stream,
                    &state,
                    "ns".to_string(),
                    "f".to_string(),
                    Bytes::from_static(b"v"),
                )
                .await
            })
        })
        .await;
        assert_integer_response(frame, 0);
        let frame = respond_with(&ctx, |state, mut stream| {
            Box::pin(async move {
                handle_hexpire(
                    &mut stream,
                    &state,
                    "ns".to_string(),
                    0,
                    None,
                    vec!["f".to_string()],
                )
                .await
            })
        })
        .await;
        assert_eq!(frame, BytesFrame::Array(vec![BytesFrame::Integer(2)]));
        assert!(
            ctx.state
                .inflight_hcache
                .get(&ctx.state.namespaced_key("ns", "f"))
                .await
                .is_none()
        );
        let frame = respond_with(&ctx, |state, mut stream| {
            Box::pin(async move {
                handle_hget(&mut stream, &state, "ns".to_string(), "f".to_string()).await
            })
        })
        .await;
        assert_null(frame);

        // Async SET (no TTL) + sync EXPIRE 100: TTL sees 100 and never flips back to -1.
        let frame = respond_with(&ctx, |state, mut stream| {
            Box::pin(async move {
                handle_set(
                    &mut stream,
                    &state,
                    "k_ttl".to_string(),
                    Bytes::from_static(b"v"),
                    None,
                )
                .await
            })
        })
        .await;
        assert_simple_string(frame, "OK");
        let frame = respond_with(&ctx, |state, mut stream| {
            Box::pin(
                async move { handle_expire(&mut stream, &state, "k_ttl".to_string(), 100).await },
            )
        })
        .await;
        assert_integer_response(frame, 1);
        let frame = respond_with(&ctx, |state, mut stream| {
            Box::pin(async move { handle_ttl(&mut stream, &state, "k_ttl".to_string()).await })
        })
        .await;
        match frame {
            BytesFrame::Integer(ttl) => assert!((99..=100).contains(&ttl), "ttl {ttl}"),
            other => panic!("Expected integer TTL, got {other:?}"),
        }

        ctx.shutdown().await;
    }

    #[tokio::test]
    async fn get_uses_read_timestamp_captured_before_cache_miss() {
        let temp_dir = TempDir::new().expect("temp dir");
        let mut cfg = single_read_connection_cfg(&temp_dir, true);
        cfg.sqlite.as_mut().unwrap().busy_timeout_ms = Some(2_000);
        let ctx = TestContext::from_cfg(temp_dir, cfg).await;

        // Seed an intermediate committed row whose expiry is 1 second ahead.
        let exp = chrono::Utc::now().timestamp() + 1;
        sqlx::query(
            "INSERT INTO blobs (key, data, created_at, updated_at, expires_at) VALUES ('k', ?, 0, 0, ?)",
        )
        .bind(b"v1".as_slice())
        .bind(exp)
        .execute(&ctx.state.write_db_pools[0])
        .await
        .unwrap();

        // Hold the sole read-pool connection so handle_get checks inflight_cache
        // (miss) and then waits before running its SQLite query.
        let held_read_conn = ctx.state.db_pools[0].acquire().await.unwrap();

        let (mut server_stream, client_stream) = tcp_pair().await;
        let state = ctx.state.clone();
        let get_task = tokio::spawn(async move {
            handle_get(&mut server_stream, &state, "k".to_string())
                .await
                .unwrap();
        });

        // Give handle_get time to capture read_ts, miss inflight_cache, and block on pool.
        tokio::time::sleep(Duration::from_millis(50)).await;

        // Simulate a newer persistent SET overwriting the key in inflight_cache
        // while the clock advances past the committed intermediate row's expiry.
        ctx.state
            .inflight_cache
            .insert(
                "k".to_string(),
                Pending::Value {
                    data: Bytes::from_static(b"v2"),
                    expires_at: None,
                    token: shard_manager::next_pending_token(),
                },
            )
            .await;

        while chrono::Utc::now().timestamp() <= exp {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        drop(held_read_conn);
        get_task.await.unwrap();
        let frame = read_response(client_stream).await;
        assert_bulk_string(frame, b"v1");

        ctx.state.inflight_cache.invalidate("k").await;
        ctx.shutdown().await;
    }

    #[tokio::test]
    async fn async_hsetex_keepttl_does_not_resurrect_after_expiry_before_commit() {
        let mut ctx = TestContext::new_paused(true).await;

        // Queue HSETEX with a 1-second TTL, then overwrite with HSETEX KEEPTTL
        // while still queued (before commit).
        let frame = respond_with(&ctx, |state, mut stream| {
            Box::pin(async move {
                handle_hsetex(
                    &mut stream,
                    &state,
                    "ns".to_string(),
                    false,
                    false,
                    Some(crate::redis::protocol::ExpireOption::Ex(1)),
                    vec![("f".to_string(), Bytes::from_static(b"v1"))],
                )
                .await
            })
        })
        .await;
        assert_integer_response(frame, 1);

        let frame = respond_with(&ctx, |state, mut stream| {
            Box::pin(async move {
                handle_hsetex(
                    &mut stream,
                    &state,
                    "ns".to_string(),
                    false,
                    false,
                    Some(crate::redis::protocol::ExpireOption::KeepTtl),
                    vec![("f".to_string(), Bytes::from_static(b"v2"))],
                )
                .await
            })
        })
        .await;
        assert_integer_response(frame, 1);

        let exp = match ctx
            .state
            .inflight_hcache
            .get(&ctx.state.namespaced_key("ns", "f"))
            .await
        {
            Some(Pending::Value {
                expires_at: Some(exp),
                ..
            }) => exp,
            other => panic!("expected Pending::Value with expires_at, got {other:?}"),
        };

        // Wait until the deadline has passed before the writer commits.
        while chrono::Utc::now().timestamp() < exp {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        // Before commit, HGET already observes the field as expired (nil).
        let frame = respond_with(&ctx, |state, mut stream| {
            Box::pin(async move {
                handle_hget(&mut stream, &state, "ns".to_string(), "f".to_string()).await
            })
        })
        .await;
        assert_null(frame);

        // Once the writer commits, the field must stay expired — not turn into
        // a persistent row with expires_at = NULL.
        ctx.resume();
        wait_for_commit(
            &ctx.state.inflight_hcache,
            &ctx.state.namespaced_key("ns", "f"),
        )
        .await;

        let frame = respond_with(&ctx, |state, mut stream| {
            Box::pin(async move {
                handle_hget(&mut stream, &state, "ns".to_string(), "f".to_string()).await
            })
        })
        .await;
        assert_null(frame);

        ctx.shutdown().await;
    }

    #[tokio::test]
    async fn sync_hsetex_error_waits_for_every_sent_write() {
        // 17 fields with batch_size 16: f16 lands in a second batch, which
        // waits out batch_timeout_ms. Replying ERR as soon as f0 fails used to
        // release the locks first, so f16 appeared after the client's error.
        let temp_dir = TempDir::new().expect("temp dir");
        let mut cfg = single_read_connection_cfg(&temp_dir, false);
        cfg.batch_size = Some(16);
        cfg.batch_timeout_ms = Some(200);
        let ctx = TestContext::from_cfg(temp_dir, cfg).await;
        let state = &ctx.state;

        // Create the namespace table, then make inserting f0 fail.
        let seed = vec![("seed".to_string(), Bytes::from("v"))];
        let reply = hsetex_reply(state, "h".to_string(), false, false, None, seed)
            .await
            .unwrap();
        assert!(matches!(reply, BytesFrame::Integer(1)), "{reply:?}");
        let table = shard_manager::namespace_table("h");
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "CREATE TRIGGER fail_f0 BEFORE INSERT ON \"{table}\" WHEN NEW.key = 'f0' \
             BEGIN SELECT RAISE(ABORT, 'forced failure'); END"
        )))
        .execute(&state.write_db_pools[0])
        .await
        .unwrap();

        let fields: Vec<(String, Bytes)> = (0..17)
            .map(|i| (format!("f{i}"), Bytes::from("v")))
            .collect();
        let reply = hsetex_reply(state, "h".to_string(), false, false, None, fields)
            .await
            .unwrap();
        assert!(
            matches!(&reply, BytesFrame::Error(e) if e.starts_with("ERR")),
            "{reply:?}"
        );

        // Every write the command sent has settled by the time it replied.
        let (stored,): (i64,) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT COUNT(*) FROM \"{table}\" WHERE key LIKE 'f%'"
        )))
        .fetch_one(&state.write_db_pools[0])
        .await
        .unwrap();
        assert_eq!(stored, 16, "f1..=f16 commit before the reply, f0 never");

        ctx.shutdown().await;
    }

    #[tokio::test]
    async fn sync_multi_key_writes_share_one_batch() {
        // Each lone sync op waits out batch_timeout_ms before it commits, so
        // awaiting each write before sending the next took FIELDS x timeout.
        const TIMEOUT_MS: u64 = 200;
        const FIELDS: usize = 5;
        let temp_dir = TempDir::new().expect("temp dir");
        let mut cfg = single_read_connection_cfg(&temp_dir, false);
        cfg.batch_size = Some(16);
        cfg.batch_timeout_ms = Some(TIMEOUT_MS);
        let ctx = TestContext::from_cfg(temp_dir, cfg).await;
        let state = &ctx.state;
        let limit = Duration::from_millis(TIMEOUT_MS * 3);

        let fields: Vec<String> = (0..FIELDS).map(|i| format!("f{i}")).collect();
        let started = std::time::Instant::now();
        let reply = hsetex_reply(
            state,
            "h".to_string(),
            false,
            false,
            None,
            fields
                .iter()
                .map(|f| (f.clone(), Bytes::from("v")))
                .collect(),
        )
        .await
        .unwrap();
        assert!(matches!(reply, BytesFrame::Integer(1)), "{reply:?}");
        assert!(
            started.elapsed() < limit,
            "HSETEX took {:?}",
            started.elapsed()
        );

        let started = std::time::Instant::now();
        let reply = hexpire_reply(state, "h".to_string(), Deadline::In(100), None, fields).await;
        let BytesFrame::Array(codes) = reply else {
            panic!("{reply:?}")
        };
        assert_eq!(codes.len(), FIELDS);
        assert!(
            started.elapsed() < limit,
            "HEXPIRE took {:?}",
            started.elapsed()
        );

        let keys: Vec<String> = (0..FIELDS).map(|i| format!("k{i}")).collect();
        for key in &keys {
            sqlx::query(
                "INSERT INTO blobs (key, data, created_at, updated_at) VALUES (?, x'00', 0, 0)",
            )
            .bind(key)
            .execute(&state.write_db_pools[0])
            .await
            .unwrap();
        }
        let started = std::time::Instant::now();
        let reply = del_reply(state, keys).await;
        assert!(matches!(reply, BytesFrame::Integer(5)), "{reply:?}");
        assert!(
            started.elapsed() < limit,
            "DEL took {:?}",
            started.elapsed()
        );

        ctx.shutdown().await;
    }
}
