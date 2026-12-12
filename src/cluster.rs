use std::collections::{HashMap, HashSet};
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use chitchat::{ChitchatConfig, ChitchatHandle, ChitchatId, FailureDetectorConfig, spawn_chitchat};
use serde::{Deserialize, Serialize};
use tokio::sync::RwLock;
use tokio::time::interval;
use tracing::{debug, error, info, warn};

/// Strategy for distributing namespace operations across cluster nodes
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum NamespaceDistributionStrategy {
    /// Use namespace for slot calculation (legacy behavior - confines namespace to one node)
    #[allow(dead_code)]
    NamespaceBased,
    /// Use key for slot calculation (distributes namespace across nodes)
    #[default]
    KeyBased,
    /// Use hash tags when present, fallback to key-based
    HashTagAware,
}

use crate::config::ClusterConfig;

/// Redis cluster has 16384 hash slots
pub const REDIS_CLUSTER_SLOTS: u16 = 16384;

/// Redis Cluster error reply for a hash slot with no known owner.
pub const CLUSTERDOWN_HASH_SLOT_NOT_SERVED: &str = "CLUSTERDOWN Hash slot not served";

/// Routing decision for a hash slot on this cluster node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SlotRoute {
    /// This node owns the slot and should execute the command locally.
    Local,
    /// Another known node owns the slot (`MOVED <slot> <addr>`).
    Moved(String),
    /// Neither this node nor any known peer owns the slot.
    Unserved,
}

impl SlotRoute {
    /// Returns the Redis error reply when the command must not execute locally.
    pub fn into_error(self) -> Option<String> {
        match self {
            SlotRoute::Local => None,
            SlotRoute::Moved(redirect) => Some(redirect),
            SlotRoute::Unserved => Some(CLUSTERDOWN_HASH_SLOT_NOT_SERVED.to_string()),
        }
    }
}

/// Represents the state of a cluster node
#[derive(Debug, Clone)]
pub struct ClusterNode {
    pub id: String,
    pub addr: SocketAddr,
    pub slots: HashSet<u16>,
    pub _state: String,
}

/// A contiguous run of slots and the node that serves it, as CLUSTER SLOTS reports it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlotRange {
    pub start: u16,
    pub end: u16,
    pub node_id: String,
    pub ip: String,
    pub port: u16,
}

/// Gossip data structure for sharing node information
#[derive(Debug, Clone, Serialize, Deserialize)]
struct NodeGossipData {
    pub addr: String,
    pub slots: Vec<u16>,
    pub state: String,
}

/// Manages cluster state and gossip protocol
#[derive(Clone)]
pub struct ClusterManager {
    node_id: String,
    nodes: Arc<RwLock<HashMap<String, ClusterNode>>>,
    local_slots: Arc<RwLock<HashSet<u16>>>,
    gossip_interval: Duration,
    chitchat_handle: Arc<Option<ChitchatHandle>>,
    advertised_redis_addr: SocketAddr,
    namespace_strategy: NamespaceDistributionStrategy,
}

impl ClusterManager {
    /// Create a new cluster manager
    pub async fn new(
        config: &ClusterConfig,
        gossip_bind_addr: SocketAddr,
        redis_addr: SocketAddr,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        // Initialize local slots from either slots array or slot ranges
        let mut slot_set = HashSet::new();

        // Add slots from slots array if present
        if let Some(ref slots) = config.slots {
            slot_set.extend(slots.iter().copied());
        }

        // Add slots from slot ranges if present
        if let Some(ref slot_ranges) = config.slot_ranges {
            for range in slot_ranges {
                for slot in range.start..=range.end {
                    slot_set.insert(slot);
                }
            }
        }

        let local_slots = Arc::new(RwLock::new(slot_set));

        let nodes = Arc::new(RwLock::new(HashMap::new()));

        // Set up chitchat for gossip protocol
        let gossip_addr = SocketAddr::new(gossip_bind_addr.ip(), config.port);

        let (advertised_redis_addr, advertised_gossip_addr) =
            advertised_endpoints(config.advertise_addr.as_deref(), redis_addr, gossip_addr).await?;
        let gossip_interval = Duration::from_millis(config.gossip_interval_ms.unwrap_or(1000));

        let chitchat_id = ChitchatId {
            node_id: config.node_id.clone(),
            generation_id: 0,
            gossip_advertise_addr: advertised_gossip_addr,
        };

        let failure_detector_config = FailureDetectorConfig {
            phi_threshold: 8.0,
            initial_interval: Duration::from_millis(1000),
            max_interval: Duration::from_secs(10),
            dead_node_grace_period: Duration::from_secs(60),
            sampling_window_size: 100,
        };

        let chitchat_config = ChitchatConfig {
            chitchat_id: chitchat_id.clone(),
            cluster_id: "blobasaur-cluster".to_string(),
            gossip_interval,
            listen_addr: gossip_addr,
            seed_nodes: config.seeds.clone(),
            failure_detector_config,
            marked_for_deletion_grace_period: Duration::from_secs(3600),
            catchup_callback: None,
            extra_liveness_predicate: None,
        };

        // Create initial gossip data for this node
        let initial_gossip_data = NodeGossipData {
            addr: advertised_redis_addr.to_string(),
            slots: {
                let mut slots = Vec::new();
                // Add slots from slots array if present
                if let Some(ref slot_list) = config.slots {
                    slots.extend(slot_list.iter().copied());
                }
                // Add slots from slot ranges if present
                if let Some(ref slot_ranges) = config.slot_ranges {
                    for range in slot_ranges {
                        for slot in range.start..=range.end {
                            slots.push(slot);
                        }
                    }
                }
                slots
            },
            state: "master".to_string(),
        };

        let gossip_data_json = serde_json::to_string(&initial_gossip_data)
            .map_err(|e| format!("Failed to serialize gossip data: {}", e))?;

        let initial_key_values = vec![("node_info".to_string(), gossip_data_json)];

        // Create UDP transport for chitchat
        info!(
            "Starting chitchat gossip protocol on {}:{}",
            gossip_bind_addr.ip(),
            config.port
        );
        info!("Seed nodes: {:?}", config.seeds);
        info!(
            "Advertising Redis at {advertised_redis_addr} and gossip at {advertised_gossip_addr}"
        );

        let chitchat_handle = spawn_chitchat(
            chitchat_config,
            initial_key_values,
            &chitchat::transport::UdpTransport,
        )
        .await
        .map_err(|e| {
            error!("Failed to spawn chitchat: {}", e);
            format!("Failed to spawn chitchat: {}", e)
        })?;

        let cluster_manager = Self {
            node_id: config.node_id.clone(),
            nodes,
            local_slots,
            gossip_interval,
            chitchat_handle: Arc::new(Some(chitchat_handle)),
            advertised_redis_addr,
            namespace_strategy: NamespaceDistributionStrategy::default(),
        };

        // Start gossip processing task
        let gossip_manager = cluster_manager.clone();
        tokio::spawn(async move {
            gossip_manager.gossip_task().await;
        });

        let total_slots = {
            let slots_count = config.slots.as_ref().map(|s| s.len()).unwrap_or(0);
            let ranges_count: usize = config
                .slot_ranges
                .as_ref()
                .map(|ranges| ranges.iter().map(|r| (r.end - r.start + 1) as usize).sum())
                .unwrap_or(0);
            slots_count + ranges_count
        };

        info!(
            "Cluster manager initialized for node: {} with {} local slots",
            config.node_id, total_slots
        );

        Ok(cluster_manager)
    }

    /// Background task to process gossip updates
    async fn gossip_task(&self) {
        let mut interval = interval(self.gossip_interval);

        info!("Gossip task started for node: {}", self.node_id);

        loop {
            interval.tick().await;
            debug!("Gossip task tick for node: {}", self.node_id);

            if let Some(handle) = self.chitchat_handle.as_ref() {
                // Get current cluster state from chitchat
                let chitchat_arc = handle.chitchat();
                let chitchat_guard = chitchat_arc.lock().await;
                let mut nodes_map = HashMap::new();

                // Log cluster state for debugging
                let total_nodes = chitchat_guard.node_states().len();
                let live_nodes: Vec<_> =
                    chitchat_guard.live_nodes().map(|id| &id.node_id).collect();
                let dead_nodes: Vec<_> =
                    chitchat_guard.dead_nodes().map(|id| &id.node_id).collect();

                debug!(
                    "Gossip update: {} total nodes, {} live nodes: {:?}, {} dead nodes: {:?}",
                    total_nodes,
                    live_nodes.len(),
                    live_nodes,
                    dead_nodes.len(),
                    dead_nodes
                );

                // Iterate through all nodes in the cluster
                for (chitchat_id, node_state) in chitchat_guard.node_states() {
                    if chitchat_id.node_id == self.node_id {
                        continue; // Skip self
                    }

                    debug!("Processing node: {}", chitchat_id.node_id);

                    if let Some(node_info_value) = node_state.get("node_info") {
                        debug!("Node {} has gossip data", chitchat_id.node_id);
                        match serde_json::from_str::<NodeGossipData>(node_info_value) {
                            Ok(gossip_data) => {
                                if let Ok(addr) = gossip_data.addr.parse::<SocketAddr>() {
                                    let cluster_node = ClusterNode {
                                        id: chitchat_id.node_id.clone(),
                                        addr,
                                        slots: gossip_data.slots.into_iter().collect(),
                                        _state: gossip_data.state,
                                    };
                                    nodes_map.insert(chitchat_id.node_id.clone(), cluster_node);
                                } else {
                                    warn!(
                                        "Invalid address format from {}: {}",
                                        chitchat_id.node_id, gossip_data.addr
                                    );
                                }
                            }
                            Err(e) => {
                                warn!(
                                    "Failed to deserialize gossip data from {}: {} (data: {})",
                                    chitchat_id.node_id, e, node_info_value
                                );
                            }
                        }
                    } else {
                        debug!("No node_info found for node: {}", chitchat_id.node_id);
                    }
                }

                drop(chitchat_guard);

                // Update the nodes map and log topology changes
                let mut nodes = self.nodes.write().await;

                // Diff the new node set against the current one to detect
                // added, removed, and updated (addr/slots changed) nodes
                let mut added = Vec::new();
                let mut updated = Vec::new();
                let mut removed = Vec::new();

                for (id, node) in &nodes_map {
                    match nodes.get(id) {
                        None => added.push((node.id.clone(), node.addr, node.slots.len())),
                        Some(old) if old.addr != node.addr || old.slots != node.slots => {
                            updated.push((
                                node.id.clone(),
                                old.addr,
                                node.addr,
                                old.slots.len(),
                                node.slots.len(),
                            ));
                        }
                        _ => {}
                    }
                }
                for id in nodes.keys() {
                    if !nodes_map.contains_key(id) {
                        removed.push(id.clone());
                    }
                }

                let topology_stable = added.is_empty()
                    && updated.is_empty()
                    && removed.is_empty()
                    && !nodes_map.is_empty();
                let node_count = nodes_map.len();
                *nodes = nodes_map;
                drop(nodes);

                for (id, addr, slot_count) in added {
                    info!(
                        "Discovered cluster node: {} at {} with {} slots",
                        id, addr, slot_count
                    );
                }
                for (id, old_addr, new_addr, old_slot_count, new_slot_count) in updated {
                    info!(
                        "Cluster node updated: {} (addr {} -> {}, slots {} -> {})",
                        id, old_addr, new_addr, old_slot_count, new_slot_count
                    );
                }
                for id in removed {
                    info!("Cluster node left the cluster: {}", id);
                }

                if topology_stable {
                    debug!(
                        "Cluster topology stable for {}: {} nodes",
                        self.node_id, node_count
                    );
                }
            } else {
                warn!(
                    "Gossip task running but chitchat_handle is None for node: {}",
                    self.node_id
                );
            }
        }
    }

    /// Determine how this node should route a command for `slot`.
    pub async fn route_slot(&self, slot: u16) -> SlotRoute {
        if self.local_slots.read().await.contains(&slot) {
            return SlotRoute::Local;
        }

        let nodes = self.nodes.read().await;
        for node in nodes.values() {
            if node.slots.contains(&slot) {
                return SlotRoute::Moved(format!("MOVED {} {}", slot, node.addr));
            }
        }

        SlotRoute::Unserved
    }

    /// Determine how this node should route a key command.
    pub async fn route_key(&self, key: &str) -> SlotRoute {
        self.route_slot(Self::calculate_slot(key)).await
    }

    /// Determine how this node should route a hash operation.
    pub async fn route_hash(&self, namespace: &str, key: &str) -> SlotRoute {
        self.route_slot(self.calculate_slot_for_hash(namespace, key))
            .await
    }

    /// Calculate Redis hash slot for a key
    pub fn calculate_slot(key: &str) -> u16 {
        Self::calculate_slot_with_strategy(key, NamespaceDistributionStrategy::HashTagAware)
    }

    /// Calculate slot with specific distribution strategy
    pub fn calculate_slot_with_strategy(key: &str, strategy: NamespaceDistributionStrategy) -> u16 {
        let hash_key = match strategy {
            NamespaceDistributionStrategy::NamespaceBased => {
                // Legacy behavior - use full key
                key
            }
            NamespaceDistributionStrategy::KeyBased => {
                // Use full key (same as legacy for non-namespace operations)
                key
            }
            NamespaceDistributionStrategy::HashTagAware => {
                // Extract hash tag if present (e.g., "user:{123}:profile" -> "123")
                if let Some(start) = key.find('{') {
                    if let Some(end) = key[start + 1..].find('}') {
                        let tag = &key[start + 1..start + 1 + end];
                        if !tag.is_empty() { tag } else { key }
                    } else {
                        key
                    }
                } else {
                    key
                }
            }
        };

        crc16::State::<crc16::XMODEM>::calculate(hash_key.as_bytes()) % REDIS_CLUSTER_SLOTS
    }

    pub(crate) fn routes_by_field(&self) -> bool {
        self.namespace_strategy != NamespaceDistributionStrategy::NamespaceBased
    }

    /// Calculate slot for hash operations (HGET, HSET, etc.)
    pub fn calculate_slot_for_hash(&self, namespace: &str, key: &str) -> u16 {
        let routing_key = if self.routes_by_field() {
            key
        } else {
            namespace
        };
        Self::calculate_slot_with_strategy(routing_key, self.namespace_strategy)
    }

    /// Get cluster nodes information for CLUSTER NODES command
    pub async fn get_cluster_nodes(&self) -> String {
        let mut result = Vec::new();
        let nodes = self.nodes.read().await;
        let local_slots = self.local_slots.read().await;

        // A trailing space would be parsed as an empty slot by redis-py.
        let mut add_node = |id: &str, addr: SocketAddr, flags: &str, slots: &HashSet<u16>| {
            let mut line = format!("{id} {addr} {flags} - 0 0 0 connected");
            if !slots.is_empty() {
                line.push(' ');
                line.push_str(&Self::slots_to_ranges(slots));
            }
            result.push(line);
        };
        add_node(
            &self.node_id,
            self.advertised_redis_addr,
            "myself,master",
            &local_slots,
        );
        for node in nodes.values() {
            add_node(&node.id, node.addr, "master", &node.slots);
        }

        format!("{}\n", result.join("\n"))
    }

    /// Every slot owner known to this node (itself and its gossip peers), as
    /// contiguous ranges sorted by start slot, for CLUSTER SLOTS.
    pub async fn get_cluster_slots(&self) -> Vec<SlotRange> {
        let local_ip = self.advertised_redis_addr.ip().to_string();
        // Lock `nodes` before `local_slots`, the same order as
        // `get_cluster_nodes` and `get_cluster_info`, so the two can't deadlock.
        let nodes = self.nodes.read().await;
        let local_slots = self.local_slots.read().await;

        let mut ranges: Vec<SlotRange> = contiguous_runs(&local_slots)
            .into_iter()
            .map(|(start, end)| SlotRange {
                start,
                end,
                node_id: self.node_id.clone(),
                ip: local_ip.clone(),
                port: self.advertised_redis_addr.port(),
            })
            .collect();
        for node in nodes.values() {
            ranges.extend(
                contiguous_runs(&node.slots)
                    .into_iter()
                    .map(|(start, end)| SlotRange {
                        start,
                        end,
                        node_id: node.id.clone(),
                        ip: node.addr.ip().to_string(),
                        port: node.addr.port(),
                    }),
            );
        }
        // Break ties on node ID so the order doesn't depend on HashMap
        // iteration if two nodes briefly claim the same range.
        ranges.sort_by(|a, b| (a.start, a.end, &a.node_id).cmp(&(b.start, b.end, &b.node_id)));
        ranges
    }

    /// Convert slots set to Redis slot ranges format
    fn slots_to_ranges(slots: &HashSet<u16>) -> String {
        contiguous_runs(slots)
            .into_iter()
            .map(|(start, end)| {
                if start == end {
                    start.to_string()
                } else {
                    format!("{}-{}", start, end)
                }
            })
            .collect::<Vec<_>>()
            .join(" ")
    }

    /// Get cluster info for CLUSTER INFO command
    pub async fn get_cluster_info(&self) -> String {
        let nodes = self.nodes.read().await;
        let total_nodes = nodes.len() + 1; // +1 for local node
        let local_slots = self.local_slots.read().await;

        // Gossip can temporarily contain overlapping claims. Counting claims
        // instead of distinct slots can hide a gap in the slot map.
        let mut assigned = vec![false; REDIS_CLUSTER_SLOTS as usize];
        let mut cluster_size = 0;
        let mut conflict = false;
        for slots in std::iter::once(&*local_slots).chain(nodes.values().map(|node| &node.slots)) {
            if !slots.is_empty() {
                cluster_size += 1;
            }
            for &slot in slots {
                if let Some(seen) = assigned.get_mut(slot as usize) {
                    conflict |= *seen;
                    *seen = true;
                }
            }
        }
        let total_assigned_slots = assigned.iter().filter(|&&seen| seen).count();
        let cluster_state = if !conflict && total_assigned_slots == REDIS_CLUSTER_SLOTS as usize {
            "ok"
        } else {
            "fail"
        };

        format!(
            "cluster_state:{}\n\
             cluster_slots_assigned:{}\n\
             cluster_slots_ok:{}\n\
             cluster_slots_pfail:0\n\
             cluster_slots_fail:0\n\
             cluster_known_nodes:{}\n\
             cluster_size:{}\n\
             cluster_current_epoch:1\n\
             cluster_my_epoch:1\n\
             cluster_stats_messages_sent:0\n\
             cluster_stats_messages_received:0\n",
            cluster_state, total_assigned_slots, total_assigned_slots, total_nodes, cluster_size
        )
    }

    /// Add slots to this node
    pub async fn add_slots(
        &self,
        slots: Vec<u16>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        // Hold the write lock across gossip publication so concurrent
        // ADDSLOTS/DELSLOTS calls cannot publish stale snapshots out of order.
        let mut local_slots = self.local_slots.write().await;
        for slot in &slots {
            local_slots.insert(*slot);
        }
        self.update_gossip_data(&local_slots).await;
        drop(local_slots);

        info!("Added slots {:?} to local node", slots);
        Ok(())
    }

    /// Remove slots from this node
    pub async fn remove_slots(
        &self,
        slots: Vec<u16>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        // Hold the write lock across gossip publication so concurrent
        // ADDSLOTS/DELSLOTS calls cannot publish stale snapshots out of order.
        let mut local_slots = self.local_slots.write().await;
        for slot in &slots {
            local_slots.remove(slot);
        }
        self.update_gossip_data(&local_slots).await;
        drop(local_slots);

        info!("Removed slots {:?} from local node", slots);
        Ok(())
    }

    /// Update gossip data with current slot assignments. Caller must hold
    /// `local_slots`'s write lock so `node_info` updates stay ordered with
    /// slot mutations.
    async fn update_gossip_data(&self, local_slots: &HashSet<u16>) {
        if let Some(handle) = self.chitchat_handle.as_ref() {
            let updated_slots: Vec<u16> = local_slots.iter().copied().collect();
            let gossip_data = NodeGossipData {
                addr: self.advertised_redis_addr.to_string(),
                slots: updated_slots,
                state: "master".to_string(),
            };

            if let Ok(gossip_data_json) = serde_json::to_string(&gossip_data) {
                debug!("Updating gossip data: {}", gossip_data_json);
                let chitchat_arc = handle.chitchat();
                let mut chitchat_guard = chitchat_arc.lock().await;
                chitchat_guard
                    .self_node_state()
                    .set("node_info", &gossip_data_json);
                info!("Updated gossip data with {} slots", gossip_data.slots.len());
            } else {
                error!("Failed to serialize gossip data");
            }
        }
    }

    /// Get slots owned by this node
    #[cfg(test)]
    pub async fn get_local_slots(&self) -> HashSet<u16> {
        self.local_slots.read().await.clone()
    }

    /// Shutdown the cluster manager
    pub async fn shutdown(&self) {
        if let Some(handle) = self.chitchat_handle.as_ref() {
            let chitchat_arc = handle.chitchat();
            let mut chitchat_guard = chitchat_arc.lock().await;
            chitchat_guard
                .self_node_state()
                .set("node_status", "shutting_down");
            drop(chitchat_guard);
            // Note: We don't call handle.shutdown() as it would consume the handle
        }
        info!("Shutting down cluster manager");
    }
}

/// Resolve once at startup: the gossip address is part of the Chitchat ID.
/// Clients and peers need the same IP, but use different ports.
async fn advertised_endpoints(
    advertise_addr: Option<&str>,
    mut redis_addr: SocketAddr,
    gossip_addr: SocketAddr,
) -> Result<(SocketAddr, SocketAddr), String> {
    let Some(value) = advertise_addr else {
        if redis_addr.ip().is_unspecified() {
            redis_addr.set_ip(std::net::Ipv4Addr::LOCALHOST.into());
        }
        return Ok((redis_addr, gossip_addr));
    };

    let redis = if let Ok(addr) = value.parse::<SocketAddr>() {
        addr
    } else if let Ok(ip) = value.parse::<IpAddr>() {
        SocketAddr::new(ip, redis_addr.port())
    } else {
        let (host, port) = match value.rsplit_once(':') {
            Some((host, port)) => (
                host,
                port.parse::<u16>()
                    .map_err(|_| format!("Invalid port in cluster.advertise_addr '{value}'"))?,
            ),
            None => (value, redis_addr.port()),
        };
        // Dual-stack names can return IPv6 first even when gossip binds IPv4.
        tokio::net::lookup_host((host, port))
            .await
            .map_err(|e| format!("Failed to resolve cluster.advertise_addr '{value}': {e}"))?
            .find(|addr| addr.is_ipv4() == gossip_addr.is_ipv4())
            .ok_or_else(|| {
                let family = if gossip_addr.is_ipv4() {
                    "IPv4"
                } else {
                    "IPv6"
                };
                format!("No {family} address found for cluster.advertise_addr '{value}'")
            })?
    };
    Ok((redis, SocketAddr::new(redis.ip(), gossip_addr.port())))
}

/// Group slots into sorted, inclusive `(start, end)` runs of consecutive slots.
fn contiguous_runs(slots: &HashSet<u16>) -> Vec<(u16, u16)> {
    let mut sorted: Vec<u16> = slots.iter().copied().collect();
    sorted.sort_unstable();

    let mut runs: Vec<(u16, u16)> = Vec::new();
    for slot in sorted {
        match runs.last_mut() {
            Some((_, end)) if *end + 1 == slot => *end = slot,
            _ => runs.push((slot, slot)),
        }
    }
    runs
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::ClusterConfig;
    use std::net::SocketAddr;

    #[tokio::test]
    async fn advertised_endpoints_share_an_ip_but_use_separate_ports() {
        let bound: SocketAddr = "0.0.0.0:6379".parse().unwrap();
        let gossip: SocketAddr = "0.0.0.0:7001".parse().unwrap();
        for (value, redis, udp) in [
            ("10.0.0.5:6381", "10.0.0.5:6381", "10.0.0.5:7001"),
            ("10.0.0.5", "10.0.0.5:6379", "10.0.0.5:7001"),
            ("[::1]:6381", "[::1]:6381", "[::1]:7001"),
            ("::1", "[::1]:6379", "[::1]:7001"),
            ("localhost:6381", "127.0.0.1:6381", "127.0.0.1:7001"),
            ("localhost", "127.0.0.1:6379", "127.0.0.1:7001"),
        ] {
            assert_eq!(
                advertised_endpoints(Some(value), bound, gossip)
                    .await
                    .unwrap(),
                (redis.parse().unwrap(), udp.parse().unwrap()),
                "{value}"
            );
        }
        assert!(
            advertised_endpoints(Some("localhost:bad"), bound, gossip)
                .await
                .is_err()
        );

        // Unset: the bound address, with an unspecified IP shown as loopback.
        assert_eq!(
            advertised_endpoints(None, bound, gossip).await.unwrap(),
            ("127.0.0.1:6379".parse().unwrap(), gossip)
        );
        let bound = "10.0.0.7:6390".parse().unwrap();
        assert_eq!(
            advertised_endpoints(None, bound, gossip).await.unwrap(),
            (bound, gossip)
        );
    }

    #[test]
    fn test_calculate_slot_basic_keys() {
        // Test basic key hashing
        let slot1 = ClusterManager::calculate_slot("mykey");
        let slot2 = ClusterManager::calculate_slot("anotherkey");

        // Slots should be within valid range
        assert!(slot1 < REDIS_CLUSTER_SLOTS);
        assert!(slot2 < REDIS_CLUSTER_SLOTS);

        // Same key should always produce same slot
        assert_eq!(slot1, ClusterManager::calculate_slot("mykey"));
    }

    #[test]
    fn test_calculate_slot_with_hash_tags() {
        // Keys with same hash tag should go to same slot
        let slot1 = ClusterManager::calculate_slot("user:{1000}:profile");
        let slot2 = ClusterManager::calculate_slot("user:{1000}:settings");
        let slot3 = ClusterManager::calculate_slot("user:{1000}:data");

        assert_eq!(slot1, slot2);
        assert_eq!(slot2, slot3);

        // Different hash tags should likely go to different slots
        let slot4 = ClusterManager::calculate_slot("user:{2000}:profile");
        // Note: Different hash tags *might* collide, but it's very unlikely
        assert!(slot4 < REDIS_CLUSTER_SLOTS);
    }

    #[test]
    fn test_calculate_slot_empty_hash_tag() {
        // Empty hash tag should use whole key
        let slot1 = ClusterManager::calculate_slot("user:{}:profile");
        let slot2 = ClusterManager::calculate_slot("user:{}:profile");

        assert_eq!(slot1, slot2);
        assert!(slot1 < REDIS_CLUSTER_SLOTS);
    }

    #[test]
    fn test_calculate_slot_no_hash_tag() {
        // Keys without hash tags should use full key
        let slot1 = ClusterManager::calculate_slot("simple_key");
        let slot2 = ClusterManager::calculate_slot("another_simple_key");

        assert!(slot1 < REDIS_CLUSTER_SLOTS);
        assert!(slot2 < REDIS_CLUSTER_SLOTS);

        // Same key should produce same slot
        assert_eq!(slot1, ClusterManager::calculate_slot("simple_key"));
    }

    #[test]
    fn test_calculate_slot_redis_compatibility() {
        // Test some known Redis slot calculations for compatibility
        // These values are based on Redis cluster slot calculation

        // "key" should map to slot 12539 in Redis
        assert_eq!(ClusterManager::calculate_slot("key"), 12539);

        // "foo" should map to slot 12182 in Redis
        assert_eq!(ClusterManager::calculate_slot("foo"), 12182);

        // "bar" should map to slot 5061 in Redis
        assert_eq!(ClusterManager::calculate_slot("bar"), 5061);
    }

    #[test]
    fn test_slots_to_ranges() {
        // Test slot range formatting
        let mut slots = HashSet::new();

        // Single slot
        slots.insert(1);
        assert_eq!(ClusterManager::slots_to_ranges(&slots), "1");

        // Continuous range
        slots.clear();
        slots.extend([1, 2, 3, 4, 5]);
        assert_eq!(ClusterManager::slots_to_ranges(&slots), "1-5");

        // Multiple ranges
        slots.clear();
        slots.extend([1, 2, 3, 10, 11, 20]);
        let result = ClusterManager::slots_to_ranges(&slots);
        assert!(result.contains("1-3"));
        assert!(result.contains("10-11"));
        assert!(result.contains("20"));

        // Empty set
        slots.clear();
        assert_eq!(ClusterManager::slots_to_ranges(&slots), "");
    }

    #[tokio::test]
    async fn test_cluster_manager_creation() {
        let config = ClusterConfig {
            enabled: true,
            node_id: "test-node".to_string(),
            seeds: vec!["127.0.0.1:7000".to_string()],
            port: 7000,
            slots: Some(vec![0, 1, 2, 3, 4]),
            slot_ranges: None,
            gossip_interval_ms: Some(1000),
            advertise_addr: Some("127.0.0.1:7000".to_string()),
        };

        let gossip_bind_addr: SocketAddr = "127.0.0.1:7000".parse().unwrap();
        let redis_addr: SocketAddr = "127.0.0.1:6379".parse().unwrap();
        let cluster_manager = ClusterManager::new(&config, gossip_bind_addr, redis_addr).await;

        // Note: This test might fail in CI due to UDP binding issues
        if let Ok(manager) = cluster_manager {
            assert_eq!(manager.node_id, "test-node");

            // Check local slots were set
            let local_slots = manager.get_local_slots().await;
            assert_eq!(local_slots.len(), 5);
            assert!(local_slots.contains(&0));
            assert!(local_slots.contains(&4));
        }

        // Note: Additional namespace distribution tests are in tests/namespace_distribution_test.rs
    }

    #[tokio::test]
    async fn test_should_handle_locally() {
        let config = ClusterConfig {
            enabled: true,
            node_id: "test-node".to_string(),
            seeds: vec![],
            port: 7000,
            slots: Some(vec![0, 1, 2]),
            slot_ranges: None,
            gossip_interval_ms: Some(1000),
            advertise_addr: Some("127.0.0.1:7000".to_string()),
        };

        let gossip_bind_addr: SocketAddr = "127.0.0.1:7000".parse().unwrap();
        let redis_addr: SocketAddr = "127.0.0.1:6379".parse().unwrap();

        // This test might fail in CI due to UDP binding, so we'll handle the error gracefully
        if let Ok(manager) = ClusterManager::new(&config, gossip_bind_addr, redis_addr).await {
            // Test keys that should be handled locally
            for slot in [0, 1, 2] {
                // Find a key that maps to this slot
                for i in 0..1000 {
                    let test_key = format!("testkey{}", i);
                    if ClusterManager::calculate_slot(&test_key) == slot {
                        assert_eq!(manager.route_key(&test_key).await, SlotRoute::Local);
                        break;
                    }
                }
            }

            // Test a key that definitely won't be in slots 0, 1, 2
            // We'll use a key that we know maps to a different slot
            let remote_key = "key"; // This maps to slot 12539
            assert_eq!(manager.route_key(remote_key).await, SlotRoute::Unserved);
        }
    }

    #[tokio::test]
    async fn test_add_remove_slots() {
        let config = ClusterConfig {
            enabled: true,
            node_id: "test-node".to_string(),
            seeds: vec![],
            port: 7000,
            slots: Some(vec![0, 1, 2]),
            slot_ranges: None,
            gossip_interval_ms: Some(1000),
            advertise_addr: Some("127.0.0.1:7000".to_string()),
        };

        let gossip_bind_addr: SocketAddr = "127.0.0.1:7000".parse().unwrap();
        let redis_addr: SocketAddr = "127.0.0.1:6379".parse().unwrap();

        // This test might fail in CI due to UDP binding, so we'll handle the error gracefully
        if let Ok(manager) = ClusterManager::new(&config, gossip_bind_addr, redis_addr).await {
            // Initial slots
            let initial_slots = manager.get_local_slots().await;
            assert_eq!(initial_slots.len(), 3);

            // Add slots
            manager.add_slots(vec![10, 11, 12]).await.unwrap();
            let after_add = manager.get_local_slots().await;
            assert_eq!(after_add.len(), 6);
            assert!(after_add.contains(&10));
            assert!(after_add.contains(&11));
            assert!(after_add.contains(&12));

            // Remove slots
            manager.remove_slots(vec![1, 11]).await.unwrap();
            let after_remove = manager.get_local_slots().await;
            assert_eq!(after_remove.len(), 4);
            assert!(!after_remove.contains(&1));
            assert!(!after_remove.contains(&11));
            assert!(after_remove.contains(&0));
            assert!(after_remove.contains(&2));
            assert!(after_remove.contains(&10));
            assert!(after_remove.contains(&12));
        }
    }

    fn make_test_manager(local_slots: impl IntoIterator<Item = u16>) -> ClusterManager {
        ClusterManager {
            node_id: "node-a".to_string(),
            nodes: Arc::new(RwLock::new(HashMap::new())),
            local_slots: Arc::new(RwLock::new(local_slots.into_iter().collect())),
            gossip_interval: Duration::from_secs(1),
            chitchat_handle: Arc::new(None),
            advertised_redis_addr: "127.0.0.1:6401".parse().unwrap(),
            namespace_strategy: NamespaceDistributionStrategy::default(),
        }
    }

    #[tokio::test]
    async fn cluster_metadata_counts_distinct_slots_and_only_primaries_with_slots() {
        let manager = make_test_manager(0..16383);
        manager.nodes.write().await.insert(
            "node-b".to_string(),
            ClusterNode {
                id: "node-b".to_string(),
                addr: "10.0.0.2:6379".parse().unwrap(),
                slots: HashSet::from([0]),
                _state: "master".to_string(),
            },
        );
        let info = manager.get_cluster_info().await;
        assert!(info.contains("cluster_state:fail\n"));
        assert!(info.contains("cluster_slots_assigned:16383\n"));
        manager
            .nodes
            .write()
            .await
            .get_mut("node-b")
            .unwrap()
            .slots
            .clear();
        manager.local_slots.write().await.insert(16383);
        let info = manager.get_cluster_info().await;
        assert!(info.contains("cluster_state:ok\n"));
        assert!(info.contains("cluster_known_nodes:2\n"));
        assert!(info.contains("cluster_size:1\n"));
        assert!(
            manager
                .get_cluster_nodes()
                .await
                .contains("node-b 10.0.0.2:6379 master - 0 0 0 connected\n")
        );
    }

    #[tokio::test]
    async fn cluster_slots_lists_every_known_owner() {
        let manager = make_test_manager((0..=99).chain(200..=299));
        manager.nodes.write().await.insert(
            "node-b".to_string(),
            ClusterNode {
                id: "node-b".to_string(),
                addr: "10.0.0.2:6379".parse().unwrap(),
                slots: (100..=199).chain([16383]).collect(),
                _state: "master".to_string(),
            },
        );

        let range = |start, end, node_id: &str, ip: &str, port| SlotRange {
            start,
            end,
            node_id: node_id.to_string(),
            ip: ip.to_string(),
            port,
        };
        assert_eq!(
            manager.get_cluster_slots().await,
            vec![
                range(0, 99, "node-a", "127.0.0.1", 6401),
                range(100, 199, "node-b", "10.0.0.2", 6379),
                range(200, 299, "node-a", "127.0.0.1", 6401),
                range(16383, 16383, "node-b", "10.0.0.2", 6379),
            ]
        );

        // Two nodes briefly claiming the same range are ordered by node ID,
        // not by HashMap iteration order.
        for id in ["node-d", "node-c"] {
            manager.nodes.write().await.insert(
                id.to_string(),
                ClusterNode {
                    id: id.to_string(),
                    addr: "10.0.0.3:6379".parse().unwrap(),
                    slots: (300..=399).collect(),
                    _state: "master".to_string(),
                },
            );
        }
        let ids: Vec<String> = manager
            .get_cluster_slots()
            .await
            .into_iter()
            .filter(|r| r.start == 300)
            .map(|r| r.node_id)
            .collect();
        assert_eq!(ids, ["node-c", "node-d"]);

        // Without peers, only the local ranges are listed.
        manager.nodes.write().await.clear();
        assert_eq!(
            manager.get_cluster_slots().await,
            vec![
                range(0, 99, "node-a", "127.0.0.1", 6401),
                range(200, 299, "node-a", "127.0.0.1", 6401),
            ]
        );
    }

    #[tokio::test]
    async fn route_slot_distinguishes_local_moved_and_unserved() {
        let manager = make_test_manager(0..=8191);
        let peer_addr: SocketAddr = "127.0.0.1:6402".parse().unwrap();

        // Before gossip converges: non-local slots have no known owner.
        assert_eq!(manager.route_slot(5061).await, SlotRoute::Local);
        assert_eq!(manager.route_slot(9706).await, SlotRoute::Unserved);
        assert_eq!(
            manager.route_slot(9706).await.into_error().as_deref(),
            Some(CLUSTERDOWN_HASH_SLOT_NOT_SERVED)
        );

        // Once the peer is discovered, its slots route as MOVED.
        manager.nodes.write().await.insert(
            "node-b".to_string(),
            ClusterNode {
                id: "node-b".to_string(),
                addr: peer_addr,
                slots: (8192..=16383).collect(),
                _state: "master".to_string(),
            },
        );
        assert_eq!(
            manager.route_slot(9706).await,
            SlotRoute::Moved(format!("MOVED 9706 {}", peer_addr))
        );
        assert_eq!(
            manager.route_slot(9706).await.into_error().as_deref(),
            Some("MOVED 9706 127.0.0.1:6402")
        );

        // When the peer leaves gossip (e.g. after dead_node_grace_period),
        // its slots must become Unserved rather than falling through locally.
        manager.nodes.write().await.remove("node-b");
        assert_eq!(manager.route_slot(9706).await, SlotRoute::Unserved);
        assert_eq!(
            manager.route_slot(9706).await.into_error().as_deref(),
            Some(CLUSTERDOWN_HASH_SLOT_NOT_SERVED)
        );
        assert_eq!(manager.route_slot(5061).await, SlotRoute::Local);
    }

    #[tokio::test]
    async fn route_key_and_route_hash_return_unserved_for_unowned_slots() {
        let manager = make_test_manager(0..=8191);

        // "bar" -> slot 5061 (local), "layout:user42" -> slot 9706 (unserved)
        assert_eq!(ClusterManager::calculate_slot("bar"), 5061);
        assert_eq!(ClusterManager::calculate_slot("layout:user42"), 9706);

        assert_eq!(manager.route_key("bar").await, SlotRoute::Local);
        assert_eq!(
            manager.route_key("layout:user42").await,
            SlotRoute::Unserved
        );
        assert_eq!(manager.route_hash("ns", "bar").await, SlotRoute::Local);
        assert_eq!(
            manager.route_hash("ns", "layout:user42").await,
            SlotRoute::Unserved
        );
    }

    #[tokio::test]
    async fn concurrent_add_and_remove_slots_keep_gossip_in_sync_with_local_slots() {
        let sock = std::net::UdpSocket::bind("127.0.0.1:0").expect("ephemeral udp port");
        let gossip_port = sock.local_addr().unwrap().port();
        drop(sock);

        let config = ClusterConfig {
            enabled: true,
            node_id: "node-race".to_string(),
            seeds: vec![],
            port: gossip_port,
            slots: Some(vec![1]),
            slot_ranges: None,
            gossip_interval_ms: Some(1000),
            advertise_addr: Some("127.0.0.1:6499".to_string()),
        };
        let gossip_bind_addr: SocketAddr = format!("127.0.0.1:{gossip_port}").parse().unwrap();
        let redis_addr: SocketAddr = "127.0.0.1:6499".parse().unwrap();
        let manager = ClusterManager::new(&config, gossip_bind_addr, redis_addr)
            .await
            .expect("cluster manager");

        // Interleave concurrent add_slots/remove_slots on the same slot while
        // briefly contending on the chitchat lock, which previously let an
        // older snapshot overwrite a newer one in gossip.
        for round in 0..30 {
            let m1 = manager.clone();
            let m2 = manager.clone();
            let m3 = manager.clone();
            let slot = (round % 3) as u16;
            let t1 = tokio::spawn(async move { m1.remove_slots(vec![slot]).await.unwrap() });
            let t2 = tokio::spawn(async move { m2.add_slots(vec![slot]).await.unwrap() });
            let t3 = tokio::spawn(async move {
                if let Some(handle) = m3.chitchat_handle.as_ref() {
                    let chitchat_arc = handle.chitchat();
                    let _guard = chitchat_arc.lock().await;
                    tokio::task::yield_now().await;
                }
            });
            let (r1, r2, r3) = tokio::join!(t1, t2, t3);
            r1.unwrap();
            r2.unwrap();
            r3.unwrap();
        }

        let local_slots = manager.get_local_slots().await;
        let published: HashSet<u16> = {
            let handle = manager
                .chitchat_handle
                .as_ref()
                .as_ref()
                .expect("chitchat handle");
            let chitchat_arc = handle.chitchat();
            let mut guard = chitchat_arc.lock().await;
            let raw = guard
                .self_node_state()
                .get("node_info")
                .expect("published node_info");
            let data: NodeGossipData = serde_json::from_str(raw).expect("valid gossip json");
            data.slots.into_iter().collect()
        };
        assert_eq!(
            published, local_slots,
            "published gossip slots diverged from local_slots"
        );
        manager.shutdown().await;
    }
}
