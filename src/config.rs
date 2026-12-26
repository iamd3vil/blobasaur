use config::Config;
use miette::{IntoDiagnostic, Result};

use crate::cluster::REDIS_CLUSTER_SLOTS;
use crate::compression;

#[derive(Debug, Clone, serde::Deserialize)]
pub struct Cfg {
    pub data_dir: String,
    pub num_shards: usize,
    pub storage_compression: Option<CompressionConfig>,
    pub async_write: Option<bool>,
    pub batch_size: Option<usize>,
    pub batch_timeout_ms: Option<u64>,
    /// Write ops each shard can queue before writes wait for room. Default: 1024
    pub write_queue_capacity: Option<usize>,
    pub addr: Option<String>,
    pub cluster: Option<ClusterConfig>,
    pub metrics: Option<MetricsConfig>,
    pub sqlite: Option<SqliteConfig>,
    /// Max seconds to drain in-flight commands and queued writes on SIGINT/SIGTERM.
    /// Default: 30
    pub shutdown_timeout_secs: Option<u64>,
    /// Max size of a single client request (command plus all arguments) in MB.
    /// Larger requests get an error and the connection is closed. Default: 100
    pub max_request_size_mb: Option<u64>,
    /// Max expired rows the background cleanup deletes per statement. Each chunk
    /// holds the shard's writer connection only briefly, so writes run between
    /// chunks. Default: 1000
    pub cleanup_chunk_size: Option<u32>,
    /// Seconds between background expiry cleanup sweeps of each shard.
    /// Default: 60
    pub cleanup_interval_secs: Option<u64>,
}

#[derive(Debug, Clone, serde::Deserialize)]
pub struct SqliteConfig {
    /// SQLite cache size in MB for the whole process
    /// Default: 100 MB per shard (derived from shard count)
    /// Higher values improve read performance but consume more RAM
    pub cache_size_mb: Option<i32>,

    /// SQLite busy timeout in milliseconds
    /// Default: 5000 ms (5 seconds)
    /// Increase for high-contention workloads
    pub busy_timeout_ms: Option<u64>,

    /// SQLite synchronous mode: OFF, NORMAL, FULL
    /// Default: NORMAL (recommended for WAL mode)
    /// OFF = fastest but risk of corruption on power loss
    /// NORMAL = good performance with corruption safety in WAL mode
    /// FULL = safest but slower
    pub synchronous: Option<SqliteSynchronous>,

    /// Memory-mapped I/O size in MB for the whole process
    /// Default: 0 (disabled)
    /// Only useful for large databases that don't fit in cache
    /// Example: 3000 (≈3 GB total)
    pub mmap_size: Option<u64>,

    /// Maximum number of SQLite connections per shard (pool size)
    /// Default: 10 (sqlx default)
    /// Increase for higher concurrency at the cost of RAM
    pub max_connections: Option<u32>,

    /// Automatically upgrade legacy shard DBs where PRAGMA auto_vacuum is not INCREMENTAL.
    /// Default: true
    /// If enabled, startup runs:
    ///   1) PRAGMA wal_checkpoint(TRUNCATE)
    ///   2) PRAGMA auto_vacuum = INCREMENTAL
    ///   3) VACUUM
    ///
    /// and fails fast if conversion cannot be completed.
    pub auto_upgrade_legacy_auto_vacuum: Option<bool>,

    /// Max concurrent shard upgrades during startup legacy auto_vacuum conversion.
    /// Default: 2 (NVMe-friendly baseline)
    /// Set to 1 for HDD or conservative rollout.
    pub auto_upgrade_legacy_auto_vacuum_concurrency: Option<usize>,
}

#[derive(Debug, Clone, serde::Deserialize)]
pub struct SlotRange {
    pub start: u16,
    pub end: u16,
}

#[derive(Debug, Clone, serde::Deserialize)]
pub struct ClusterConfig {
    pub enabled: bool,
    pub node_id: String,
    #[allow(dead_code)]
    pub seeds: Vec<String>,
    pub port: u16,
    pub slots: Option<Vec<u16>>,
    pub slot_ranges: Option<Vec<SlotRange>>,
    #[allow(dead_code)]
    pub gossip_interval_ms: Option<u64>,
    pub advertise_addr: Option<String>,
}

impl ClusterConfig {
    /// Rejects values that would otherwise panic a task at startup (a zero
    /// gossip interval, an inverted slot range) or advertise slots no client
    /// can address.
    pub fn validate(&self) -> Result<()> {
        if self.gossip_interval_ms == Some(0) {
            return Err(miette::miette!(
                "cluster.gossip_interval_ms must be greater than 0"
            ));
        }

        for &slot in self.slots.iter().flatten() {
            if slot >= REDIS_CLUSTER_SLOTS {
                return Err(miette::miette!(
                    "cluster.slots: slot {} is out of range (0-{})",
                    slot,
                    REDIS_CLUSTER_SLOTS - 1
                ));
            }
        }

        for range in self.slot_ranges.iter().flatten() {
            if range.start > range.end || range.end >= REDIS_CLUSTER_SLOTS {
                return Err(miette::miette!(
                    "cluster.slot_ranges: invalid range {}-{}, need start <= end <= {}",
                    range.start,
                    range.end,
                    REDIS_CLUSTER_SLOTS - 1
                ));
            }
        }

        Ok(())
    }
}

#[derive(Debug, Clone, Copy, serde::Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum CompressionType {
    None,
    Gzip,
    Zstd,
    Lz4,
    Brotli,
}

#[derive(Debug, Clone, Copy, serde::Deserialize, PartialEq)]
#[serde(rename_all = "UPPERCASE")]
pub enum SqliteSynchronous {
    Off,
    Normal,
    Full,
}

impl SqliteSynchronous {
    pub fn as_str(&self) -> &'static str {
        match self {
            SqliteSynchronous::Off => "OFF",
            SqliteSynchronous::Normal => "NORMAL",
            SqliteSynchronous::Full => "FULL",
        }
    }
}

#[derive(Debug, Clone, serde::Deserialize)]
pub struct CompressionConfig {
    pub enabled: bool,
    pub algorithm: CompressionType,
    pub level: Option<u32>,
}

#[derive(Debug, Clone, serde::Deserialize)]
pub struct MetricsConfig {
    pub enabled: bool,
    pub addr: Option<String>,
}

impl Cfg {
    pub fn load(cfg_path: &str) -> Result<Self> {
        let settings = Config::builder()
            .add_source(config::File::with_name(cfg_path))
            .build()
            .into_diagnostic()?;

        let cfg: Cfg = settings.try_deserialize().into_diagnostic()?;

        if cfg.num_shards == 0 {
            return Err(miette::miette!("num_shards must be greater than 0"));
        }

        if cfg.data_dir.is_empty() {
            return Err(miette::miette!("data_dir cannot be empty"));
        }

        // A disabled section is never used, so its level isn't checked.
        if let Some(ref comp) = cfg.storage_compression
            && comp.enabled
        {
            compression::validate_config(comp)?;
        }

        if cfg.async_write.is_some_and(|v| v) {
            println!("Async write is enabled");
        }

        let batch_size = cfg.batch_size.unwrap_or(1);
        let batch_timeout = cfg.batch_timeout_ms.unwrap_or(0);

        if batch_size > 1 {
            println!(
                "Batching enabled: size={}, timeout={}ms",
                batch_size, batch_timeout
            );
        }

        if batch_size == 0 {
            return Err(miette::miette!("batch_size must be greater than 0"));
        }

        if cfg.write_queue_capacity == Some(0) {
            return Err(miette::miette!(
                "write_queue_capacity must be greater than 0"
            ));
        }

        if cfg.max_request_size_mb == Some(0) {
            return Err(miette::miette!(
                "max_request_size_mb must be greater than 0"
            ));
        }

        if cfg.cleanup_chunk_size == Some(0) {
            return Err(miette::miette!("cleanup_chunk_size must be greater than 0"));
        }

        if cfg.cleanup_interval_secs == Some(0) {
            return Err(miette::miette!(
                "cleanup_interval_secs must be greater than 0"
            ));
        }

        if let Some(ref cluster) = cfg.cluster
            && cluster.enabled
        {
            cluster.validate()?;
        }

        println!("Data directory: {}", cfg.data_dir);
        println!("Number of shards: {}", cfg.num_shards);
        println!(
            "Write queue capacity: {} per shard",
            cfg.write_queue_capacity()
        );

        if let Some(ref metrics) = cfg.metrics
            && metrics.enabled
        {
            println!(
                "Metrics enabled on: {}",
                metrics.addr.as_deref().unwrap_or("0.0.0.0:9090")
            );
        }

        // Print SQLite configuration
        let cache_total_mb = cfg.sqlite_cache_total_mb();
        let cache_per_shard_mb = cfg.sqlite_cache_size_per_shard_mb();
        let cache_per_connection_kb = cfg.sqlite_cache_size_per_connection_kb();
        let busy_timeout = cfg.sqlite_busy_timeout_ms();
        let synchronous = cfg.sqlite_synchronous();
        let mmap_total_mb = cfg.sqlite_mmap_total_mb();
        let mmap_per_shard_mb = cfg.sqlite_mmap_per_shard_mb();
        let mmap_per_connection_mb = cfg.sqlite_mmap_per_connection_mb();
        let pool_max_connections = cfg.sqlite_pool_max_connections();
        let write_pool_max_connections = cfg.sqlite_write_pool_max_connections();
        let check_pool_max_connections = cfg.sqlite_check_pool_max_connections();
        let auto_upgrade_legacy_auto_vacuum = cfg.sqlite_auto_upgrade_legacy_auto_vacuum();
        let auto_upgrade_legacy_auto_vacuum_concurrency =
            cfg.sqlite_auto_upgrade_legacy_auto_vacuum_concurrency();

        println!("SQLite configuration:");
        println!(
            "  cache_size: {} MB total ({} MB per shard, {} KB per connection; floor)",
            cache_total_mb, cache_per_shard_mb, cache_per_connection_kb
        );
        println!("  busy_timeout: {} ms", busy_timeout);
        println!("  synchronous: {}", synchronous.as_str());
        if mmap_total_mb > 0 {
            println!(
                "  mmap_size: {} MB total ({} MB per shard, {} MB per connection; floor)",
                mmap_total_mb, mmap_per_shard_mb, mmap_per_connection_mb
            );
        } else {
            println!("  mmap_size: disabled");
        }
        println!(
            "  pool_max_connections: {} read + {} dedicated writer + {} write check",
            pool_max_connections, write_pool_max_connections, check_pool_max_connections
        );
        println!(
            "  auto_upgrade_legacy_auto_vacuum: {}",
            auto_upgrade_legacy_auto_vacuum
        );
        println!(
            "  auto_upgrade_legacy_auto_vacuum_concurrency: {}",
            auto_upgrade_legacy_auto_vacuum_concurrency
        );

        Ok(cfg)
    }

    pub fn shutdown_timeout(&self) -> std::time::Duration {
        std::time::Duration::from_secs(self.shutdown_timeout_secs.unwrap_or(30))
    }

    /// Max request size in bytes; see `max_request_size_mb`.
    pub fn max_request_size(&self) -> usize {
        let mb = self.max_request_size_mb.unwrap_or(100);
        usize::try_from(mb.saturating_mul(1024 * 1024)).unwrap_or(usize::MAX)
    }

    /// Max expired rows deleted per cleanup statement; see `cleanup_chunk_size`.
    pub fn cleanup_chunk_size(&self) -> u32 {
        self.cleanup_chunk_size.unwrap_or(1000)
    }

    /// Seconds between expiry cleanup sweeps; see `cleanup_interval_secs`.
    pub fn cleanup_interval_secs(&self) -> u64 {
        self.cleanup_interval_secs.unwrap_or(60)
    }

    pub fn is_compression(&self) -> bool {
        self.storage_compression.as_ref().is_some_and(|c| c.enabled)
    }

    /// Get configured SQLite cache size in MB for the whole process.
    /// Default scales with shard count to preserve the 100 MB per-shard baseline.
    pub fn sqlite_cache_total_mb(&self) -> i32 {
        let default_per_shard = 100usize;
        let default_total = self
            .num_shards
            .saturating_mul(default_per_shard)
            .min(i32::MAX as usize) as i32;

        self.sqlite
            .as_ref()
            .and_then(|s| s.cache_size_mb)
            .unwrap_or(default_total)
    }

    /// Derived SQLite cache size in MB per shard (floor division).
    pub fn sqlite_cache_size_per_shard_mb(&self) -> i32 {
        let total = self.sqlite_cache_total_mb();
        if total <= 0 {
            return 0;
        }

        let shards = self.num_shards.max(1) as i64;
        let per_shard = (total as i64) / shards;
        per_shard.clamp(i32::MIN as i64, i32::MAX as i64).max(0) as i32
    }

    /// Derived SQLite cache size in KB per connection (at least 1 KB when a
    /// positive total budget is configured).
    pub fn sqlite_cache_size_per_connection_kb(&self) -> i32 {
        let total_mb = self.sqlite_cache_total_mb();
        if total_mb <= 0 {
            return 0;
        }

        let shards = self.num_shards.max(1) as u128;
        let connections = self.sqlite_total_pool_connections_per_shard().max(1) as u128;
        let divisor = shards.saturating_mul(connections);
        let total_kb = (total_mb as u128) * 1024;

        let per_connection_kb = (total_kb / divisor).max(1);
        per_connection_kb.min(i32::MAX as u128) as i32
    }

    /// Write ops each shard can queue (default: 1024)
    pub fn write_queue_capacity(&self) -> usize {
        self.write_queue_capacity.unwrap_or(1024)
    }

    /// Get SQLite busy timeout in milliseconds (default: 5000 ms = 5 seconds)
    pub fn sqlite_busy_timeout_ms(&self) -> u64 {
        self.sqlite
            .as_ref()
            .and_then(|s| s.busy_timeout_ms)
            .unwrap_or(5000)
    }

    /// Get SQLite synchronous mode (default: NORMAL)
    pub fn sqlite_synchronous(&self) -> SqliteSynchronous {
        self.sqlite
            .as_ref()
            .and_then(|s| s.synchronous)
            .unwrap_or(SqliteSynchronous::Normal)
    }

    /// Get SQLite mmap size in MB (default: 0 = disabled)
    pub fn sqlite_mmap_total_mb(&self) -> u64 {
        self.sqlite.as_ref().and_then(|s| s.mmap_size).unwrap_or(0)
    }

    /// Derived SQLite mmap size in MB per shard (floor division).
    pub fn sqlite_mmap_per_shard_mb(&self) -> u64 {
        let total = self.sqlite_mmap_total_mb();
        if total == 0 {
            return 0;
        }

        let shards = self.num_shards.max(1) as u64;
        total / shards
    }

    /// Derived SQLite mmap size in MB per connection (floor division).
    pub fn sqlite_mmap_per_connection_mb(&self) -> u64 {
        let total = self.sqlite_mmap_total_mb();
        if total == 0 {
            return 0;
        }

        let shards = self.num_shards.max(1) as u64;
        let connections = self.sqlite_total_pool_connections_per_shard().max(1) as u64;
        let divisor = shards.saturating_mul(connections);

        if divisor == 0 {
            return 0;
        }

        total / divisor
    }

    /// Derived SQLite mmap size in bytes per connection (floor division).
    pub fn sqlite_mmap_per_connection_bytes(&self) -> u64 {
        let per_connection_mb = self.sqlite_mmap_per_connection_mb();
        if per_connection_mb == 0 {
            return 0;
        }

        per_connection_mb.saturating_mul(1024).saturating_mul(1024)
    }

    /// Maximum number of SQLite connections per shard (pool size).
    pub fn sqlite_pool_max_connections(&self) -> u32 {
        let default = 10;
        let configured = self
            .sqlite
            .as_ref()
            .and_then(|s| s.max_connections)
            .unwrap_or(default);

        match configured {
            0 => 1,
            value => value,
        }
    }

    /// Dedicated writer pool size per shard.
    pub fn sqlite_write_pool_max_connections(&self) -> u32 {
        1
    }

    /// Pool size per shard for the existence checks HSET, HDEL and DEL make
    /// before queueing a write. Point lookups, so one connection keeps up.
    pub fn sqlite_check_pool_max_connections(&self) -> u32 {
        1
    }

    /// Total SQLite connections per shard across read, writer and check pools.
    pub fn sqlite_total_pool_connections_per_shard(&self) -> u32 {
        self.sqlite_pool_max_connections()
            .saturating_add(self.sqlite_write_pool_max_connections())
            .saturating_add(self.sqlite_check_pool_max_connections())
            .max(1)
    }

    /// Whether startup auto-upgrades legacy shard DBs to INCREMENTAL auto_vacuum.
    /// Default: true.
    pub fn sqlite_auto_upgrade_legacy_auto_vacuum(&self) -> bool {
        self.sqlite
            .as_ref()
            .and_then(|s| s.auto_upgrade_legacy_auto_vacuum)
            .unwrap_or(true)
    }

    /// Startup legacy auto_vacuum upgrade task concurrency.
    /// Default: 2 (NVMe-friendly baseline).
    pub fn sqlite_auto_upgrade_legacy_auto_vacuum_concurrency(&self) -> usize {
        let configured = self
            .sqlite
            .as_ref()
            .and_then(|s| s.auto_upgrade_legacy_auto_vacuum_concurrency)
            .unwrap_or(2);

        configured.max(1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cluster_config() -> ClusterConfig {
        ClusterConfig {
            enabled: true,
            node_id: "node1".to_string(),
            seeds: vec![],
            port: 7000,
            slots: Some(vec![0, 16383]),
            slot_ranges: Some(vec![SlotRange { start: 1, end: 100 }]),
            gossip_interval_ms: Some(1000),
            advertise_addr: None,
        }
    }

    fn load_with_cluster(cluster: &str) -> Result<Cfg> {
        let dir = tempfile::tempdir().unwrap();
        let cfg_path = dir.path().join("config.toml");
        std::fs::write(
            &cfg_path,
            format!("data_dir = \"data\"\nnum_shards = 1\n\n[cluster]\n{cluster}"),
        )
        .unwrap();
        Cfg::load(cfg_path.to_str().unwrap())
    }

    #[test]
    fn cluster_validate_accepts_valid_config() {
        assert!(cluster_config().validate().is_ok());
    }

    #[test]
    fn cluster_validate_rejects_zero_gossip_interval() {
        let mut cfg = cluster_config();
        cfg.gossip_interval_ms = Some(0);
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn cluster_validate_rejects_out_of_range_slot() {
        let mut cfg = cluster_config();
        cfg.slots = Some(vec![16384]);
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn cluster_validate_rejects_bad_slot_ranges() {
        let mut cfg = cluster_config();
        cfg.slot_ranges = Some(vec![SlotRange {
            start: 100,
            end: 50,
        }]);
        assert!(cfg.validate().is_err());

        cfg.slot_ranges = Some(vec![SlotRange {
            start: 0,
            end: 16384,
        }]);
        assert!(cfg.validate().is_err());

        cfg.slot_ranges = Some(vec![SlotRange { start: 5, end: 5 }]);
        assert!(cfg.validate().is_ok());
    }

    #[test]
    fn load_validates_enabled_cluster_only() {
        let bad = "node_id = \"node1\"\nseeds = []\nport = 7000\ngossip_interval_ms = 0\n";
        assert!(load_with_cluster(&format!("enabled = true\n{bad}")).is_err());
        assert!(load_with_cluster(&format!("enabled = false\n{bad}")).is_ok());
    }

    fn load_with_compression(compression: &str) -> Result<Cfg> {
        let dir = tempfile::tempdir().unwrap();
        let cfg_path = dir.path().join("config.toml");
        std::fs::write(
            &cfg_path,
            format!("data_dir = \"data\"\nnum_shards = 1\n\n[storage_compression]\n{compression}"),
        )
        .unwrap();
        Cfg::load(cfg_path.to_str().unwrap())
    }

    #[test]
    fn load_accepts_compression_without_a_level() {
        for algorithm in ["gzip", "zstd", "lz4", "brotli", "none"] {
            let cfg =
                load_with_compression(&format!("enabled = true\nalgorithm = \"{algorithm}\"\n"))
                    .unwrap_or_else(|e| panic!("{algorithm} without a level was rejected: {e}"));
            assert_eq!(cfg.storage_compression.unwrap().level, None);
        }
    }

    #[test]
    fn load_validates_enabled_compression_only() {
        let bad = "algorithm = \"zstd\"\nlevel = 99\n";
        assert!(load_with_compression(&format!("enabled = true\n{bad}")).is_err());
        assert!(load_with_compression(&format!("enabled = false\n{bad}")).is_ok());
    }

    fn cfg_for_cache(num_shards: usize, cache_size_mb: Option<i32>, max_connections: u32) -> Cfg {
        Cfg {
            data_dir: "data".to_string(),
            num_shards,
            storage_compression: None,
            async_write: None,
            batch_size: None,
            batch_timeout_ms: None,
            write_queue_capacity: None,
            addr: None,
            cluster: None,
            metrics: None,
            shutdown_timeout_secs: None,
            max_request_size_mb: None,
            cleanup_chunk_size: None,
            cleanup_interval_secs: None,
            sqlite: Some(SqliteConfig {
                cache_size_mb,
                busy_timeout_ms: None,
                synchronous: None,
                mmap_size: None,
                max_connections: Some(max_connections),
                auto_upgrade_legacy_auto_vacuum: None,
                auto_upgrade_legacy_auto_vacuum_concurrency: None,
            }),
        }
    }

    #[test]
    fn sqlite_cache_size_per_connection_kb_preserves_sub_mb_budgets() {
        // 8 shards * (20 read + 1 writer + 1 check) = 176 connections;
        // 100 MB * 1024 / 176 = 581 KB (used to floor to 0 MB).
        let cfg = cfg_for_cache(8, Some(100), 20);
        assert_eq!(cfg.sqlite_cache_size_per_connection_kb(), 581);

        // 4 shards * 12 connections = 48; 400 MB * 1024 / 48 = 8533 KB.
        let cfg = cfg_for_cache(4, Some(400), 10);
        assert_eq!(cfg.sqlite_cache_size_per_connection_kb(), 8533);

        // Positive budget smaller than 1 KB per connection still keeps a 1 KB floor.
        let cfg = cfg_for_cache(100, Some(1), 20);
        assert_eq!(cfg.sqlite_cache_size_per_connection_kb(), 1);
    }

    #[test]
    fn sqlite_cache_size_per_connection_kb_handles_zero_negative_and_overflow() {
        assert_eq!(
            cfg_for_cache(4, Some(0), 10).sqlite_cache_size_per_connection_kb(),
            0
        );
        assert_eq!(
            cfg_for_cache(4, Some(-50), 10).sqlite_cache_size_per_connection_kb(),
            0
        );

        // 1 shard * 3 connections with i32::MAX MB would overflow i32 when converted to KB.
        assert_eq!(
            cfg_for_cache(1, Some(i32::MAX), 1).sqlite_cache_size_per_connection_kb(),
            i32::MAX
        );
    }
}
