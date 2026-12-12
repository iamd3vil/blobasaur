//! End-to-end tests for cluster slot routing (local, MOVED, and CLUSTERDOWN).

use std::future::Future;
use std::net::{SocketAddr, UdpSocket};
use std::pin::Pin;
use std::time::Duration;

use blobasaur::cluster::{CLUSTERDOWN_HASH_SLOT_NOT_SERVED, ClusterManager};
use blobasaur::config::{Cfg, ClusterConfig, SlotRange};
use blobasaur::server;
use tempfile::TempDir;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio_util::sync::CancellationToken;

struct ClusterServer {
    addr: SocketAddr,
    gossip_port: u16,
    shutdown: CancellationToken,
    _dir: TempDir,
}

impl Drop for ClusterServer {
    fn drop(&mut self) {
        self.shutdown.cancel();
    }
}

fn free_udp_port() -> u16 {
    UdpSocket::bind("127.0.0.1:0")
        .expect("bind ephemeral UDP socket")
        .local_addr()
        .expect("read UDP local addr")
        .port()
}

async fn start_cluster_node(
    node_id: &str,
    advertise_host: &str,
    slot_range: SlotRange,
    gossip_port: u16,
    seeds: Vec<String>,
) -> ClusterServer {
    let dir = TempDir::new().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let cfg = Cfg {
        data_dir: dir.path().to_string_lossy().into_owned(),
        num_shards: 1,
        storage_compression: None,
        async_write: Some(false),
        batch_size: None,
        batch_timeout_ms: None,
        write_queue_capacity: None,
        addr: Some(addr.to_string()),
        cluster: Some(ClusterConfig {
            enabled: true,
            node_id: node_id.to_string(),
            seeds,
            port: gossip_port,
            slots: None,
            slot_ranges: Some(vec![slot_range]),
            gossip_interval_ms: Some(100),
            advertise_addr: Some(format!("{advertise_host}:{}", addr.port())),
        }),
        metrics: None,
        sqlite: None,
        shutdown_timeout_secs: None,
        max_request_size_mb: None,
        cleanup_chunk_size: None,
        cleanup_interval_secs: None,
    };

    let shutdown = CancellationToken::new();
    tokio::spawn(server::run(cfg, listener, shutdown.clone()));

    let server = ClusterServer {
        addr,
        gossip_port,
        shutdown,
        _dir: dir,
    };
    let mut client = server.connect().await;
    client.send(&request(&[b"PING"])).await;
    assert_eq!(client.line().await.as_deref(), Some("+PONG"));
    server
}

impl ClusterServer {
    async fn connect(&self) -> Client {
        Client(BufReader::new(TcpStream::connect(self.addr).await.unwrap()))
    }

    async fn call_line(&self, parts: &[&[u8]]) -> Option<String> {
        let mut client = self.connect().await;
        client.send(&request(parts)).await;
        client.line().await
    }

    async fn call_bulk(&self, parts: &[&[u8]]) -> Option<Vec<u8>> {
        let mut client = self.connect().await;
        client.send(&request(parts)).await;
        client.bulk_opt().await
    }

    async fn call_value(&self, parts: &[&[u8]]) -> String {
        let mut client = self.connect().await;
        client.send(&request(parts)).await;
        client.value().await
    }
}

fn request(parts: &[&[u8]]) -> Vec<u8> {
    let mut out = format!("*{}\r\n", parts.len()).into_bytes();
    for part in parts {
        out.extend_from_slice(format!("${}\r\n", part.len()).as_bytes());
        out.extend_from_slice(part);
        out.extend_from_slice(b"\r\n");
    }
    out
}

struct Client(BufReader<TcpStream>);

impl Client {
    async fn send(&mut self, bytes: &[u8]) {
        self.0.get_mut().write_all(bytes).await.unwrap();
    }

    async fn line(&mut self) -> Option<String> {
        let mut line = String::new();
        match self.0.read_line(&mut line).await {
            Ok(n) if n > 0 => Some(line.trim_end().to_string()),
            _ => None,
        }
    }

    async fn bulk_opt(&mut self) -> Option<Vec<u8>> {
        let header = self.line().await.expect("bulk header");
        if header == "$-1" {
            return None;
        }
        let len: usize = header.strip_prefix('$').unwrap().parse().unwrap();
        let mut data = vec![0; len + 2];
        self.0.read_exact(&mut data).await.unwrap();
        data.truncate(len);
        Some(data)
    }

    /// Read one RESP reply of any type, rendered compactly
    /// (e.g. `[[0,8191,[127.0.0.1,6401,node-a]]]`) for easy comparison.
    fn value(&mut self) -> Pin<Box<dyn Future<Output = String> + Send + '_>> {
        Box::pin(async move {
            let header = self.line().await.expect("RESP header");
            let (kind, rest) = header.split_at(1);
            match kind {
                "*" => {
                    let len: usize = rest.parse().unwrap();
                    let mut items = Vec::with_capacity(len);
                    for _ in 0..len {
                        items.push(self.value().await);
                    }
                    format!("[{}]", items.join(","))
                }
                "$" => {
                    let len: usize = rest.parse().unwrap();
                    let mut data = vec![0; len + 2];
                    self.0.read_exact(&mut data).await.unwrap();
                    data.truncate(len);
                    String::from_utf8(data).unwrap()
                }
                _ => rest.to_string(),
            }
        })
    }
}

#[tokio::test]
async fn unserved_slots_return_clusterdown_for_all_key_and_hash_commands() {
    let expected_err = format!("-{CLUSTERDOWN_HASH_SLOT_NOT_SERVED}");
    let node = start_cluster_node(
        "node-a",
        "127.0.0.1",
        SlotRange {
            start: 0,
            end: 8191,
        },
        free_udp_port(),
        vec![],
    )
    .await;

    // "bar" -> slot 5061 (local); "layout:user42" -> slot 9706 (unserved)
    assert_eq!(ClusterManager::calculate_slot("bar"), 5061);
    assert_eq!(ClusterManager::calculate_slot("layout:user42"), 9706);

    // Local slot works normally.
    assert_eq!(
        node.call_line(&[b"SET", b"bar", b"v1"]).await.as_deref(),
        Some("+OK")
    );
    assert_eq!(
        node.call_bulk(&[b"GET", b"bar"]).await.as_deref(),
        Some(&b"v1"[..])
    );

    // Every keyed and hash command targeting an unserved slot must fail with CLUSTERDOWN.
    let commands: Vec<Vec<&[u8]>> = vec![
        vec![b"SET", b"layout:user42", b"v2"],
        vec![b"GET", b"layout:user42"],
        vec![b"EXISTS", b"layout:user42"],
        vec![b"DEL", b"layout:user42"],
        vec![b"TTL", b"layout:user42"],
        vec![b"EXPIRE", b"layout:user42", b"60"],
        vec![b"HSET", b"ns", b"layout:user42", b"v2"],
        vec![b"HGET", b"ns", b"layout:user42"],
        vec![b"HEXISTS", b"ns", b"layout:user42"],
        vec![b"HDEL", b"ns", b"layout:user42"],
        vec![b"HSETEX", b"ns", b"FIELDS", b"1", b"layout:user42", b"v2"],
        vec![b"HEXPIRE", b"ns", b"60", b"FIELDS", b"1", b"layout:user42"],
        vec![
            b"HEXPIREAT",
            b"ns",
            b"2000000000",
            b"FIELDS",
            b"1",
            b"layout:user42",
        ],
    ];

    for cmd in &commands {
        let reply = node.call_line(cmd).await;
        assert_eq!(
            reply.as_deref(),
            Some(expected_err.as_str()),
            "command {:?} should fail with CLUSTERDOWN",
            cmd.iter()
                .map(|p| String::from_utf8_lossy(p))
                .collect::<Vec<_>>()
        );
    }

    // Even if slot 9706 is later added locally, none of the rejected writes
    // should have been persisted.
    assert_eq!(
        node.call_line(&[b"CLUSTER", b"ADDSLOTS", b"9706"])
            .await
            .as_deref(),
        Some("+OK")
    );
    assert_eq!(node.call_bulk(&[b"GET", b"layout:user42"]).await, None);
    assert_eq!(
        node.call_bulk(&[b"HGET", b"ns", b"layout:user42"]).await,
        None
    );

    // Removing the slot again turns it back into CLUSTERDOWN.
    assert_eq!(
        node.call_line(&[b"CLUSTER", b"DELSLOTS", b"9706"])
            .await
            .as_deref(),
        Some("+OK")
    );
    assert_eq!(
        node.call_line(&[b"SET", b"layout:user42", b"v3"])
            .await
            .as_deref(),
        Some(expected_err.as_str())
    );
}

#[tokio::test]
async fn multi_key_and_multi_field_commands_abort_before_touching_local_data() {
    let expected_err = format!("-{CLUSTERDOWN_HASH_SLOT_NOT_SERVED}");
    let node = start_cluster_node(
        "node-a",
        "127.0.0.1",
        SlotRange {
            start: 0,
            end: 8191,
        },
        free_udp_port(),
        vec![],
    )
    .await;

    assert_eq!(
        node.call_line(&[b"SET", b"bar", b"keep"]).await.as_deref(),
        Some("+OK")
    );
    assert_eq!(
        node.call_line(&[b"HSET", b"ns", b"bar", b"hkeep"])
            .await
            .as_deref(),
        Some(":1")
    );

    // DEL with a local key and an unserved key must not delete the local key.
    assert_eq!(
        node.call_line(&[b"DEL", b"bar", b"layout:user42"])
            .await
            .as_deref(),
        Some(expected_err.as_str())
    );
    assert_eq!(
        node.call_bulk(&[b"GET", b"bar"]).await.as_deref(),
        Some(&b"keep"[..])
    );

    // HSETEX FNX where the first field already exists locally and the second is
    // unserved must report CLUSTERDOWN (not :0) and leave the local field untouched.
    assert_eq!(
        node.call_line(&[
            b"HSETEX",
            b"ns",
            b"FNX",
            b"FIELDS",
            b"2",
            b"bar",
            b"overwrite",
            b"layout:user42",
            b"v2",
        ])
        .await
        .as_deref(),
        Some(expected_err.as_str())
    );
    assert_eq!(
        node.call_line(&[
            b"HSETEX",
            b"ns",
            b"FIELDS",
            b"2",
            b"bar",
            b"overwrite",
            b"layout:user42",
            b"v2",
        ])
        .await
        .as_deref(),
        Some(expected_err.as_str())
    );
    assert_eq!(
        node.call_bulk(&[b"HGET", b"ns", b"bar"]).await.as_deref(),
        Some(&b"hkeep"[..])
    );

    // An immediate expiry must route both fields before deleting the local one.
    assert_eq!(
        node.call_line(&[
            b"HEXPIRE",
            b"ns",
            b"0",
            b"FIELDS",
            b"2",
            b"bar",
            b"layout:user42",
        ])
        .await
        .as_deref(),
        Some(expected_err.as_str())
    );
    assert_eq!(
        node.call_bulk(&[b"HGET", b"ns", b"bar"]).await.as_deref(),
        Some(&b"hkeep"[..])
    );
}

#[tokio::test]
async fn known_peer_slot_still_returns_moved() {
    let port_a = free_udp_port();
    let port_b = free_udp_port();

    let node_a = start_cluster_node(
        "node-a",
        "127.0.0.1",
        SlotRange {
            start: 0,
            end: 8191,
        },
        port_a,
        vec![format!("127.0.0.1:{port_b}")],
    )
    .await;
    let node_b = start_cluster_node(
        "node-b",
        "127.0.0.1",
        SlotRange {
            start: 8192,
            end: 16383,
        },
        port_b,
        vec![format!("127.0.0.1:{port_a}")],
    )
    .await;

    // Wait for gossip convergence so node A discovers node B.
    let mut discovered = false;
    for _ in 0..50 {
        if let Some(nodes) = node_a.call_bulk(&[b"CLUSTER", b"NODES"]).await {
            let text = String::from_utf8_lossy(&nodes);
            if text.contains("node-b") {
                discovered = true;
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        discovered,
        "node-a (gossip {}) did not discover node-b (gossip {})",
        node_a.gossip_port, node_b.gossip_port
    );

    // Once both nodes know each other, each reports the full slot map.
    let expected_slots = format!(
        "[[0,8191,[127.0.0.1,{},node-a]],[8192,16383,[127.0.0.1,{},node-b]]]",
        node_a.addr.port(),
        node_b.addr.port()
    );
    let mut slots = (String::new(), String::new());
    for _ in 0..50 {
        slots = (
            node_a.call_value(&[b"CLUSTER", b"SLOTS"]).await,
            node_b.call_value(&[b"CLUSTER", b"SLOTS"]).await,
        );
        if slots.0 == expected_slots && slots.1 == expected_slots {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(slots.0, expected_slots, "CLUSTER SLOTS on node-a");
    assert_eq!(slots.1, expected_slots, "CLUSTER SLOTS on node-b");

    let expected_moved = format!("-MOVED 9706 {}", node_b.addr);
    assert_eq!(
        node_a
            .call_line(&[b"SET", b"layout:user42", b"v1"])
            .await
            .as_deref(),
        Some(expected_moved.as_str())
    );
    assert_eq!(
        node_a
            .call_line(&[b"HSET", b"ns", b"layout:user42", b"v1"])
            .await
            .as_deref(),
        Some(expected_moved.as_str())
    );
}

async fn start_three_nodes() -> Vec<ClusterServer> {
    let mut nodes = Vec::new();
    let mut seeds = Vec::new();
    for (id, host, start, end) in [
        ("node-a", "localhost", 0, 5460),
        ("node-b", "127.0.0.1", 5461, 10922),
        ("node-c", "localhost", 10923, 16383),
    ] {
        let node = start_cluster_node(
            id,
            host,
            SlotRange { start, end },
            free_udp_port(),
            seeds.clone(),
        )
        .await;
        if seeds.is_empty() {
            seeds.push(format!("127.0.0.1:{}", node.gossip_port));
        }
        nodes.push(node);
    }

    nodes
}

async fn assert_routes(nodes: &[ClusterServer], last_slot: u16) {
    let expected = format!(
        "[[0,5460,[127.0.0.1,{},node-a]],[5461,10922,[127.0.0.1,{},node-b]],[10923,{last_slot},[127.0.0.1,{},node-c]]]",
        nodes[0].addr.port(),
        nodes[1].addr.port(),
        nodes[2].addr.port()
    );
    for node in nodes {
        let mut slots = String::new();
        for _ in 0..50 {
            slots = node.call_value(&[b"CLUSTER", b"SLOTS"]).await;
            if slots == expected {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert_eq!(slots, expected, "slot map at {}", node.addr);
    }
    assert_eq!(
        nodes[1].call_line(&[b"GET", b"foo"]).await,
        Some(format!("-MOVED 12182 {}", nodes[2].addr))
    );
}

#[tokio::test]
async fn hostname_and_ip_nodes_agree_on_routes_after_gossip_and_slot_updates() {
    let nodes = start_three_nodes().await;
    assert_routes(&nodes, 16383).await;
    // Republishing node_info must keep the resolved address.
    assert_eq!(
        nodes[2]
            .call_line(&[b"CLUSTER", b"DELSLOTS", b"16383"])
            .await
            .as_deref(),
        Some("+OK")
    );
    assert_routes(&nodes, 16382).await;
}

#[tokio::test]
async fn command_reports_routing_keys_for_cluster_clients() {
    let node = start_cluster_node(
        "node-a",
        "127.0.0.1",
        SlotRange {
            start: 0,
            end: 16383,
        },
        free_udp_port(),
        vec![],
    )
    .await;
    let mut client = node.connect().await;
    client.send(&request(&[b"CLIENT", b"ID"])).await;
    let id = client.value().await.parse::<i64>().unwrap();
    client
        .send(&request(&[b"HELLO", b"2", b"SETNAME", b"worker"]))
        .await;
    let hello = client.value().await;
    assert!(
        hello.contains(&format!(",id,{id},mode,cluster,")),
        "{hello}"
    );
    client.send(&request(&[b"CLIENT", b"GETNAME"])).await;
    assert_eq!(client.value().await, "worker");
    assert_eq!(
        node.call_bulk(&[b"INFO", b"cluster"]).await.unwrap(),
        b"# Cluster\r\ncluster_enabled:1\r\n"
    );

    let all = node.call_value(&[b"COMMAND"]).await;
    assert_eq!(node.call_value(&[b"COMMAND", b"INFO"]).await, all);
    let count = node.call_value(&[b"COMMAND", b"COUNT"]).await;
    assert_eq!(
        node.call_line(&[b"COMMAND"]).await,
        Some(format!("*{count}"))
    );
    let expected = [
        "[get,2,[readonly],1,1,1]",
        "[set,-3,[write],1,1,1]",
        "[del,-2,[write],1,-1,1]",
        "[hget,3,[readonly],2,2,1]",
        "[hsetex,-6,[write,movablekeys],0,0,0]",
    ];
    for descriptor in expected {
        assert!(all.contains(descriptor), "{descriptor} missing from {all}");
    }
    assert_eq!(
        node.call_value(&[
            b"command", b"InFo", b"GET", b"set", b"del", b"HGET", b"hsetex"
        ])
        .await,
        format!("[{}]", expected.join(","))
    );
    for (args, expected) in [
        (vec!["SET", "foo", "value", "EX", "60"], "[foo]"),
        (vec!["DEL", "a", "b", "a"], "[a,b,a]"),
        (vec!["HSET", "ns", "foo", "value"], "[foo]"),
        (
            vec!["HEXPIRE", "ns", "-5", "NX", "XX", "FIELDS", "1", "a"],
            "[a]",
        ),
        (
            vec!["HEXPIREAT", "ns", "-1", "fields", "1", "a", "GT"],
            "[a]",
        ),
        (
            vec![
                "HSETEX", "ns", "FNX", "FXX", "EX", "FIELDS", "FIELDS", "1", "a", "v",
            ],
            "[a]",
        ),
        (
            vec![
                "HSETEX", "ns", "EX", "60", "FIELDS", "2", "FIELDS", "v", "b", "w",
            ],
            "[FIELDS,b]",
        ),
        (
            vec!["HEXPIRE", "ns", "60", "NX", "FIELDS", "2", "a", "b"],
            "[a,b]",
        ),
        (
            vec!["HEXPIREAT", "ns", "2000000000", "FIELDS", "1", "a"],
            "[a]",
        ),
    ] {
        let mut request = vec![b"COMMAND".as_slice(), b"GETKEYS"];
        request.extend(args.iter().map(|arg| arg.as_bytes()));
        assert_eq!(node.call_value(&request).await, expected, "{args:?}");
    }
    let mut client = node.connect().await;
    client
        .send(&request(&[
            b"COMMAND", b"GETKEYS", b"HSETEX", b"\xff", b"FIELDS", b"2", b"\xfe", b"\xff",
            b"FIELDS", b"FIELDS", b"EX", b"-1",
        ]))
        .await;
    assert_eq!(client.line().await.as_deref(), Some("*2"));
    assert_eq!(client.bulk_opt().await.unwrap(), b"\xfe");
    assert_eq!(client.bulk_opt().await.unwrap(), b"FIELDS");

    for malformed in [
        "HSETEX ns FIELDS 2 field v",
        "HSETEX ns FIELDS 1 field v EX",
        "HSETEX ns FIELDS 1 field v FIELDS 1 other v",
        "HEXPIRE ns 60 FIELDS 0 a",
        "HEXPIRE ns 60 FIELDS 2147483647 a",
        "HEXPIREAT ns 60 FIELDS 2 a",
    ] {
        let mut parts = vec![b"COMMAND".as_slice(), b"GETKEYS"];
        parts.extend(malformed.split_whitespace().map(str::as_bytes));
        assert!(
            node.call_line(&parts)
                .await
                .unwrap()
                .starts_with("-ERR Invalid arguments"),
            "{malformed}"
        );
    }
    assert_eq!(node.call_bulk(&[b"GET", b"foo"]).await, None);
}

#[tokio::test]
#[ignore = "requires uv and redis-py (cargo test --test cluster_routing_test redis_py -- --ignored)"]
async fn redis_py_routes_commands_across_three_nodes() {
    let nodes = start_three_nodes().await;
    assert_routes(&nodes, 16383).await;
    let status = tokio::process::Command::new("uv")
        .args(["run", "--script", "tests/redis_cluster.py"])
        .arg(nodes[0].addr.port().to_string())
        .status()
        .await
        .expect("run redis-py with uv");
    assert!(status.success());
}
