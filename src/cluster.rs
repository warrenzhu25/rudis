use parking_lot::RwLock;
use std::collections::{HashMap, HashSet};
use std::io::{BufRead, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::Duration;

/// What this node believes about a peer's health (Redis's PFAIL/FAIL).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum FailState {
    #[default]
    Ok,
    /// This node got no PONG from the peer within the node timeout.
    PFail,
    /// A majority of masters agree the peer is unreachable: its replicas
    /// may take over.
    Fail,
}

/// How long a master pauses its writers for a replica's manual failover
/// (Redis's `cluster-manual-failover-timeout` default).
pub const MANUAL_FAILOVER_TIMEOUT_MS: u64 = 5000;

/// Default `cluster-node-timeout`: a peer silent this long is PFAIL.
pub const NODE_TIMEOUT_MS: u64 = 5000;

/// `cluster-preferred-endpoint-type`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Endpoint {
    /// The node's IP (the default).
    Ip = 0,
    /// Its announced hostname, `?` if it has none.
    Hostname = 1,
    /// None: clients reach the node at the address they used.
    Unknown = 2,
}

impl Endpoint {
    pub fn parse(v: &str) -> Option<Self> {
        match v.to_ascii_lowercase().as_str() {
            "ip" => Some(Self::Ip),
            "hostname" => Some(Self::Hostname),
            "unknown-endpoint" => Some(Self::Unknown),
            _ => None,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Ip => "ip",
            Self::Hostname => "hostname",
            Self::Unknown => "unknown-endpoint",
        }
    }

    fn from_u8(v: u8) -> Self {
        match v {
            1 => Self::Hostname,
            2 => Self::Unknown,
            _ => Self::Ip,
        }
    }
}

/// `,<hostname>` after a node's address in CLUSTER NODES (and nodes.conf),
/// as in Redis; nothing without one.
fn hostname_suffix(h: &str) -> String {
    if h.is_empty() {
        String::new()
    } else {
        format!(",{h}")
    }
}

/// Whether `h` may be announced as a hostname: as in Redis, letters,
/// digits, `-` and `.` only (it is gossiped and shown space-separated),
/// under 256 characters. Empty clears it.
/// Whether `n` may be a `cluster-announce-human-nodename`: printable ASCII
/// without the characters that would break a nodes.conf or log line
/// (space, `,`, `=`, quotes, backslash), as Redis checks.
pub fn valid_human_nodename(n: &str) -> bool {
    n.len() < 256
        && n.bytes()
            .all(|b| b.is_ascii_graphic() && !b",=\"'\\".contains(&b))
}

pub fn valid_hostname(h: &str) -> bool {
    h.len() < 256
        && h.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'.')
}

#[derive(Clone, Debug)]
pub struct ClusterNodeInfo {
    pub id: String,
    pub ip: String,
    pub port: u16,
    pub cport: u16,
    /// The peer's role, "master" or "slave". Health is kept apart in
    /// `fail`, so a failing node keeps its role (and its slots stay known).
    pub flags: String,
    pub fail: FailState,
    /// How many shards (and so consecutive client ports from `port`) the
    /// node runs, as it announces; 0 until known. MOVED and CLUSTER SLOTS
    /// point at the shard's own port, saving clients a second redirect.
    pub shards: u16,
    pub master_id: String,
    pub ping_sent: u64,
    pub pong_recv: u64,
    pub config_epoch: u64,
    pub link_state: String, // "connected", "disconnected"
    pub slots: Vec<(u16, u16)>,
    /// `cluster-announce-hostname` as the node announces it; empty if none.
    pub hostname: String,
    /// For a replica, the replication offset it last announced (0 while it
    /// holds none of its master's data): ranks its election, as in Redis.
    pub repl_offset: u64,
    /// `cluster-announce-human-nodename` as the node announces it: shown
    /// next to its id in log messages; empty if none.
    pub human_nodename: String,
}

impl ClusterNodeInfo {
    /// The client port serving `slot` on this node: its shard's own port
    /// when it announced several shards.
    pub fn port_for_slot(&self, slot: u16) -> u16 {
        if self.shards > 1 {
            self.port + crate::router::slot_to_shard(slot, self.shards as usize) as u16
        } else {
            self.port
        }
    }

    pub fn is_master(&self) -> bool {
        self.flags != "slave"
    }

    /// Flags as CLUSTER NODES shows them, e.g. `master,fail?`.
    pub fn flags_repr(&self) -> String {
        match self.fail {
            FailState::Ok => self.flags.clone(),
            FailState::PFail => format!("{},fail?", self.flags),
            FailState::Fail => format!("{},fail", self.flags),
        }
    }
}

/// Splits CLUSTER NODES style flags (`myself,slave,fail?`, or `|`
/// separated as gossip carries them) into the role and the health they
/// carry.
pub fn parse_flags(flags: &str) -> (String, FailState) {
    let mut role = "master";
    let mut fail = FailState::Ok;
    for f in flags.split([',', '|']) {
        match f {
            "slave" | "replica" => role = "slave",
            "fail" => fail = FailState::Fail,
            "fail?" if fail == FailState::Ok => fail = FailState::PFail,
            _ => {}
        }
    }
    (role.to_string(), fail)
}

#[derive(Clone, Debug)]
pub struct ActiveMigration {
    pub state: String,
    pub source_id: String,
    pub num_shards: usize,
    pub slots: Vec<(u16, u16)>,
    pub keys_migrated: u64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct SlotMigrationPlan {
    pub slot: u16,
    pub source_node_id: String,
    pub source_addr: String,
    pub target_node_id: String,
    pub target_addr: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RebalanceOptions {
    pub weights: HashMap<String, f64>,
    pub simulate: bool,
    pub threshold: f64,
    pub pipeline: usize,
    pub target_host_port: Option<(String, u16, Option<usize>)>,
}

impl Default for RebalanceOptions {
    fn default() -> Self {
        Self {
            weights: HashMap::new(),
            simulate: false,
            threshold: 1.25,
            pipeline: 16,
            target_host_port: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct ClusterCheckReport {
    pub ok: bool,
    pub masters: usize,
    pub replicas: usize,
    pub total_slots_assigned: usize,
    pub open_slots: Vec<u16>,
    pub duplicate_slots: Vec<u16>,
    pub migrating_slots: Vec<(u16, String)>,
    pub importing_slots: Vec<(u16, String)>,
}

impl ClusterCheckReport {
    pub fn format_report(&self) -> String {
        let mut out = String::new();
        if self.ok {
            out.push_str(&format!(
                "[OK] All 16384 slots covered by {} master nodes. 0 open slots, 0 duplicate slots.\r\n",
                self.masters
            ));
        } else {
            out.push_str(&format!(
                "[WARNING] Cluster check found issues: {} slots assigned, {} open/unassigned, {} duplicate.\r\n",
                self.total_slots_assigned,
                self.open_slots.len(),
                self.duplicate_slots.len()
            ));
            if !self.open_slots.is_empty() {
                out.push_str(&format!(
                    "Open slots: {:?}\r\n",
                    &self.open_slots[..self.open_slots.len().min(20)]
                ));
            }
            if !self.duplicate_slots.is_empty() {
                out.push_str(&format!(
                    "Duplicate slots: {:?}\r\n",
                    &self.duplicate_slots[..self.duplicate_slots.len().min(20)]
                ));
            }
        }
        if !self.migrating_slots.is_empty() {
            out.push_str(&format!("Migrating slots: {:?}\r\n", self.migrating_slots));
        }
        if !self.importing_slots.is_empty() {
            out.push_str(&format!("Importing slots: {:?}\r\n", self.importing_slots));
        }
        out
    }
}

pub struct ClusterHub {
    pub port: u16,
    pub cport: u16,
    pub my_id: RwLock<String>,
    pub current_epoch: AtomicU64,
    pub config_epoch: AtomicU64,
    pub last_vote_epoch: AtomicU64,
    pub election_in_progress: AtomicBool,
    pub role: RwLock<String>,      // "master" or "slave"
    pub master_id: RwLock<String>, // "-" or ID
    pub has_nodes: AtomicBool,
    pub nodes: RwLock<HashMap<String, ClusterNodeInfo>>,
    pub my_slots: RwLock<Vec<(u16, u16)>>,
    /// `my_slots` still holds the slots a node starts with: all 16384, so
    /// that a lone cluster-mode node serves every key without any setup.
    /// Nobody assigned them: they are never announced to peers, and the
    /// node gives them up when it first hears from another node (see
    /// [`ClusterHub::leave_default_slots`]), as a fresh Redis node owns no
    /// slots. Any explicit slot assignment ends this state.
    pub slots_default: AtomicBool,
    pub pfail_reports: RwLock<HashMap<String, HashSet<String>>>,
    /// Nodes removed by CLUSTER FORGET (here or on a peer) and when the
    /// ban ends: gossip does not re-add them until then, as Redis's
    /// 60-second forget blacklist.
    forgotten: RwLock<HashMap<String, u64>>,
    pub bus_running: AtomicBool,
    pub cancel_bus: RwLock<Option<flume::Sender<()>>>,
    pub active_migration: RwLock<Option<ActiveMigration>>,
    pub slot_states: RwLock<HashMap<u16, (String, String)>>,
    pub cluster_enabled: AtomicBool,
    pub num_shards: std::sync::atomic::AtomicUsize,
    pub config_file: RwLock<Option<std::path::PathBuf>>,
    /// Master this node must start replicating, set when it lost all its
    /// slots to a newer claimant; the shards' runtime picks it up (see
    /// `take_follow`).
    pub follow: parking_lot::Mutex<Option<(String, u16)>>,
    /// `cluster-node-timeout` (ms): a peer silent this long is PFAIL, and
    /// failover starts about this long after a master dies.
    pub node_timeout_ms: AtomicU64,
    /// The cluster is down from this node's view (Redis's CLUSTER_FAIL for
    /// a master in a minority partition): it can't reach a majority of the
    /// masters serving slots, so the majority side may be promoting its
    /// replicas, and writes taken here would be lost. Keyed commands get
    /// `-CLUSTERDOWN` (see `update_cluster_state`).
    pub cluster_down: AtomicBool,
    /// When this master last found itself in a minority (ms), for the
    /// rejoin delay before it serves again.
    pub minority_since: AtomicU64,
    /// `cluster-allow-reads-when-down`: serve reads while down.
    pub allow_reads_when_down: AtomicBool,
    /// `cluster-require-full-coverage` (default yes, as in Redis): the
    /// cluster is down while some slot is served by no reachable master.
    pub require_full_coverage: AtomicBool,
    /// `cluster-allow-replica-migration`: a master that gives away its last
    /// slot (CLUSTER SETSLOT NODE) becomes a replica of the new owner.
    pub allow_replica_migration: AtomicBool,
    /// `cluster-replica-validity-factor`: a replica whose data is older
    /// than node timeout x this (plus the replication ping period) doesn't
    /// run for election, as in Redis; 0 lets any replica run.
    pub replica_validity_factor: AtomicU64,
    /// `cluster-replica-votes` (default no, as in Redis): while fewer than
    /// 3 masters serve slots, every node votes, reports failures and counts
    /// toward the majority a master needs to keep serving (see
    /// `replicas_vote`), so a single shard of a master and its replicas
    /// fails over by itself, with no Sentinel.
    pub replica_votes: AtomicBool,
    /// When we last logged why we can't fail over (ms), so a reason that
    /// holds every cluster tick is logged every 10 s, as Redis does.
    cant_failover_logged_ms: AtomicU64,
    /// See `broadcast_config`.
    broadcast_state: std::sync::atomic::AtomicU8,
    /// Down for coverage: some slot has no owner, or only a failed one
    /// (see `update_cluster_state`; with `require_full_coverage`).
    pub coverage_down: AtomicBool,
    /// Slots this master lost to a newer claim while it may still hold keys
    /// in them, per shard: each shard deletes its keys there (propagated
    /// to replicas and the AOF), as Redis does with its "dirty slots".
    slot_purges: parking_lot::Mutex<Vec<Vec<u16>>>,
    /// This master paused its writers for a replica's manual failover
    /// (until it steps down, or the pause times out).
    pub mf_paused: AtomicBool,
    /// `cluster-announce-ip`: the address peers and clients are told to
    /// reach this node at (MEET, CLUSTER NODES/SLOTS/SHARDS, MOVED).
    pub announce_ip: RwLock<Option<String>>,
    /// `cluster-announce-hostname`: shown with this node's address in
    /// CLUSTER NODES/SHARDS/SLOTS (and given to clients instead of it with
    /// `cluster-preferred-endpoint-type hostname`); empty if none.
    pub announce_hostname: RwLock<String>,
    /// `cluster-announce-human-nodename`: a name for this node in logs;
    /// empty if none.
    pub human_nodename: RwLock<String>,
    /// `cluster-preferred-endpoint-type`: what CLUSTER SLOTS and MOVED/ASK
    /// give clients as a node's endpoint (see [`Endpoint`]).
    pub preferred_endpoint: std::sync::atomic::AtomicU8,
    /// `cluster-announce-port` (0: the port we listen on). Shard N is at
    /// this port + N, as with the real one.
    pub announce_port: std::sync::atomic::AtomicU16,
    /// `cluster-announce-bus-port` (0: the announced port + 10000).
    pub announce_bus_port: std::sync::atomic::AtomicU16,
    /// Our address as the cluster sees it, learned (without
    /// `cluster-announce-ip`) from the local end of the bus connections a
    /// MEET goes over, as Redis does: the address a peer reached us at, or
    /// that we reached a peer from.
    pub learned_ip: RwLock<Option<String>>,
    /// `tls-cluster`: the bus runs over TLS (see [`bus_dial`],
    /// [`bus_accept`]), with the server's certificates.
    pub tls: AtomicBool,
}

pub static HAS_ACTIVE_CLUSTER: AtomicBool = AtomicBool::new(false);

/// Bumped whenever a hub is added to `CLUSTER_HUBS` (hubs are never
/// removed or replaced), so per-thread copies know when to refresh.
static CLUSTER_HUBS_GEN: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

thread_local! {
    /// Per-thread copy of `CLUSTER_HUBS` and the generation it was taken at.
    /// `has_active_cluster` runs on every keyed command; the global read
    /// lock it used to take is an atomic RMW on a cache line shared by all
    /// shards.
    static CLUSTER_HUBS_TLS: std::cell::RefCell<(u64, Vec<(u16, Arc<ClusterHub>)>)> =
        const { std::cell::RefCell::new((u64::MAX, Vec::new())) };
}

#[inline]
pub fn has_active_cluster(port: u16) -> bool {
    CLUSTER_HUBS_TLS.with(|cache| {
        let gen_now = CLUSTER_HUBS_GEN.load(Ordering::Acquire);
        let mut c = cache.borrow_mut();
        if c.0 != gen_now {
            let hubs = CLUSTER_HUBS.read();
            c.1 = hubs.iter().map(|(p, h)| (*p, h.clone())).collect();
            c.0 = gen_now;
        }
        if let Some((_, hub)) = c.1.iter().find(|(p, _)| *p == port) {
            hub.has_nodes.load(Ordering::Relaxed) || hub.cluster_enabled.load(Ordering::Relaxed)
        } else {
            HAS_ACTIVE_CLUSTER.load(Ordering::Relaxed)
        }
    })
}

static CLUSTER_HUBS: LazyLock<RwLock<HashMap<u16, Arc<ClusterHub>>>> =
    LazyLock::new(|| RwLock::new(HashMap::new()));

/// Whether the node on `port` runs in cluster mode, without creating its
/// hub (as [`get_cluster_hub`] would) when it has none.
pub fn cluster_mode(port: u16) -> bool {
    CLUSTER_HUBS
        .read()
        .get(&port)
        .is_some_and(|h| h.cluster_enabled.load(Ordering::Relaxed))
}

pub fn get_cluster_hub(port: u16) -> Arc<ClusterHub> {
    {
        let hubs = CLUSTER_HUBS.read();
        if let Some(hub) = hubs.get(&port) {
            return hub.clone();
        }
    }
    let mut hubs = CLUSTER_HUBS.write();
    if let Some(hub) = hubs.get(&port) {
        return hub.clone();
    }
    let hub = Arc::new(ClusterHub::new(port));
    hubs.insert(port, hub.clone());
    CLUSTER_HUBS_GEN.fetch_add(1, Ordering::Release);
    hub
}

pub fn generate_node_id(port: u16) -> String {
    use fxhash::hash64;
    let t = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let h1 = hash64(&port.to_le_bytes());
    let h2 = hash64(&t.to_le_bytes());
    format!("{:016x}{:016x}{:08x}", h1, h2, port)
}

impl ClusterHub {
    pub fn new(port: u16) -> Self {
        let my_id = generate_node_id(port);
        let cport = port + 10000;

        Self {
            port,
            cport,
            my_id: RwLock::new(my_id),
            current_epoch: AtomicU64::new(1),
            config_epoch: AtomicU64::new(0),
            last_vote_epoch: AtomicU64::new(0),
            election_in_progress: AtomicBool::new(false),
            role: RwLock::new("master".to_string()),
            master_id: RwLock::new("-".to_string()),
            has_nodes: AtomicBool::new(false),
            nodes: RwLock::new(HashMap::new()),
            my_slots: RwLock::new(vec![(0, 16383)]),
            slots_default: AtomicBool::new(true),
            pfail_reports: RwLock::new(HashMap::new()),
            forgotten: RwLock::new(HashMap::new()),
            bus_running: AtomicBool::new(false),
            cancel_bus: RwLock::new(None),
            active_migration: RwLock::new(None),
            slot_states: RwLock::new(HashMap::new()),
            cluster_enabled: AtomicBool::new(false),
            num_shards: std::sync::atomic::AtomicUsize::new(1),
            config_file: RwLock::new(None),
            follow: parking_lot::Mutex::new(None),
            node_timeout_ms: AtomicU64::new(NODE_TIMEOUT_MS),
            cluster_down: AtomicBool::new(false),
            minority_since: AtomicU64::new(0),
            allow_reads_when_down: AtomicBool::new(false),
            require_full_coverage: AtomicBool::new(true),
            allow_replica_migration: AtomicBool::new(true),
            replica_validity_factor: AtomicU64::new(10),
            replica_votes: AtomicBool::new(false),
            cant_failover_logged_ms: AtomicU64::new(0),
            broadcast_state: std::sync::atomic::AtomicU8::new(0),
            coverage_down: AtomicBool::new(false),
            slot_purges: parking_lot::Mutex::new(Vec::new()),
            mf_paused: AtomicBool::new(false),
            announce_ip: RwLock::new(None),
            announce_hostname: RwLock::new(String::new()),
            human_nodename: RwLock::new(String::new()),
            preferred_endpoint: std::sync::atomic::AtomicU8::new(Endpoint::Ip as u8),
            announce_port: std::sync::atomic::AtomicU16::new(0),
            announce_bus_port: std::sync::atomic::AtomicU16::new(0),
            learned_ip: RwLock::new(None),
            tls: AtomicBool::new(false),
        }
    }

    /// The address this node announces: `cluster-announce-ip`, else the one
    /// learned from the bus (see `learned_ip`), else `127.0.0.1`.
    pub fn my_ip(&self) -> String {
        self.announce_ip
            .read()
            .clone()
            .or_else(|| self.learned_ip.read().clone())
            .unwrap_or_else(|| "127.0.0.1".to_string())
    }

    /// Records `local` (the local end of a bus connection a MEET went over)
    /// as our address, unless one is announced or `local` is a wildcard.
    pub fn learn_my_ip(&self, local: std::net::IpAddr) {
        if local.is_unspecified() || self.announce_ip.read().is_some() {
            return;
        }
        let local = canonical_ip(local);
        let mut learned = self.learned_ip.write();
        // A MEET over loopback (an operator on this host) does not replace
        // an address peers on other hosts reached us at.
        if local.is_loopback()
            && learned
                .as_deref()
                .and_then(|l| l.parse::<std::net::IpAddr>().ok())
                .is_some_and(|l| !l.is_loopback())
        {
            return;
        }
        let ip = local.to_string();
        if learned.as_deref() != Some(ip.as_str()) {
            *learned = Some(ip);
        }
    }

    /// The client port this node announces (shard 0's).
    pub fn my_port(&self) -> u16 {
        match self.announce_port.load(Ordering::Relaxed) {
            0 => self.port,
            p => p,
        }
    }

    /// The cluster-bus port this node announces.
    pub fn my_cport(&self) -> u16 {
        match self.announce_bus_port.load(Ordering::Relaxed) {
            0 if self.announce_port.load(Ordering::Relaxed) == 0 => self.cport,
            0 => self.my_port().saturating_add(10000),
            p => p,
        }
    }

    /// Whether `ip:port` is this node: its announced address and port, or its
    /// own port at an address it listens on (a wildcard bind covers the
    /// loopback addresses). Another host may well use the same port, so the
    /// port alone says nothing.
    pub fn is_my_addr(&self, ip: &str, port: u16) -> bool {
        if port == self.my_port() && self.my_ip() == ip && ip != "127.0.0.1" {
            return true;
        }
        if port != self.port {
            return false;
        }
        let Ok(ip) = ip
            .trim_start_matches('[')
            .trim_end_matches(']')
            .parse::<std::net::IpAddr>()
        else {
            return ip.eq_ignore_ascii_case("localhost");
        };
        crate::netsec::bind_addrs(self.port).iter().any(|b| {
            b.ip == ip || (b.ip.is_unspecified() && (ip.is_loopback() || ip.is_unspecified()))
        })
    }

    /// Whether this node serves `slot`.
    /// The endpoint clients are given for a node at `ip` announcing
    /// `hostname` (CLUSTER SLOTS, MOVED/ASK), per
    /// `cluster-preferred-endpoint-type`: its IP, its hostname (`?` if it
    /// has none), or nothing (clients reach it at the address they used).
    pub fn endpoint<'a>(&self, ip: &'a str, hostname: &'a str) -> &'a str {
        match Endpoint::from_u8(self.preferred_endpoint.load(Ordering::Relaxed)) {
            Endpoint::Ip => ip,
            Endpoint::Hostname if hostname.is_empty() => "?",
            Endpoint::Hostname => hostname,
            Endpoint::Unknown => "",
        }
    }

    pub fn preferred_endpoint(&self) -> Endpoint {
        Endpoint::from_u8(self.preferred_endpoint.load(Ordering::Relaxed))
    }

    /// This node's announced hostname (empty if none).
    pub fn my_hostname(&self) -> String {
        self.announce_hostname.read().clone()
    }

    /// Whether the cluster is down here: this master is cut off from the
    /// majority, or (with `cluster-require-full-coverage`) some slot is
    /// served by no reachable master. Keyed commands get -CLUSTERDOWN.
    pub fn is_down(&self) -> bool {
        self.cluster_down.load(Ordering::Relaxed) || self.coverage_down.load(Ordering::Relaxed)
    }

    /// Whether every slot is served, by this master or by a master not
    /// marked failed. A lone node still on its default slots serves all.
    pub fn all_slots_served(&self) -> bool {
        if self.has_default_slots() {
            return true;
        }
        let mut served = vec![false; crate::router::NUM_SLOTS];
        let mut mark = |ranges: &[(u16, u16)]| {
            for &(s, e) in ranges {
                served[s as usize..=e as usize].fill(true);
            }
        };
        // `my_slots` and `nodes` one at a time: never both held.
        if *self.role.read() == "master" {
            let mine = self.my_slots.read().clone();
            mark(&mine);
        }
        for n in self.nodes.read().values() {
            if n.is_master() && n.fail != FailState::Fail {
                mark(&n.slots);
            }
        }
        served.iter().all(|&s| s)
    }

    /// Whether this node or a known master serves `slot` (so the node
    /// table, not a recorded MOVED, says where it is served).
    pub fn slot_owner_known(&self, slot: u16) -> bool {
        // `my_slots` and `nodes` one at a time: never both held.
        self.owns_slot(slot)
            || self
                .nodes
                .read()
                .values()
                .any(|n| n.is_master() && n.slots.iter().any(|&(s, e)| slot >= s && slot <= e))
    }

    pub fn owns_slot(&self, slot: u16) -> bool {
        self.my_slots
            .read()
            .iter()
            .any(|&(s, e)| slot >= s && slot <= e)
    }

    /// The id of the master serving `slot` (ours if we do), if any.
    pub fn slot_owner_id(&self, slot: u16) -> Option<String> {
        if self.owns_slot(slot) {
            return Some(self.my_id());
        }
        self.nodes
            .read()
            .iter()
            .find(|(_, n)| n.is_master() && n.slots.iter().any(|&(s, e)| slot >= s && slot <= e))
            .map(|(id, _)| id.clone())
    }

    /// The first half of a manual failover (Redis's MFSTART): asks our
    /// master to pause its writers and returns its replication offset,
    /// which we must reach before taking over so no acknowledged write is
    /// lost.
    pub async fn manual_failover_start(&self) -> Result<u64, String> {
        let master_id = self.master_id.read().clone();
        let addr = match self.nodes.read().get(&master_id) {
            Some(m) => format!("{}:{}", m.ip, m.cport),
            None => return Err("my master is unknown".to_string()),
        };
        let addr: SocketAddr = addr.parse().map_err(|e| format!("{e}"))?;
        let frame = format!("MFSTART {}\r\n", self.my_id());
        match bus_exchange_async(self.port, addr, frame, Duration::from_secs(2)).await {
            Some(reply) => {
                // +MFOFFSET <offset> [<master's current epoch> [<its slots>]]
                let mut fields = reply
                    .strip_prefix("+MFOFFSET ")
                    .unwrap_or_default()
                    .split_whitespace();
                let offset = fields.next().and_then(|o| o.parse().ok()).ok_or_else(|| {
                    format!("master refused the manual failover: {}", reply.trim())
                })?;
                if let Some(e) = fields.next().and_then(|e| e.parse().ok()) {
                    self.current_epoch.fetch_max(e, Ordering::SeqCst);
                }
                // The slots we take over are the ones our master has now
                // (its writers are paused, so they stay put), not the ones
                // we last heard of: a slot it took just before (a reshard)
                // was left out, and stayed with it, two masters splitting
                // what was one master's.
                if let Some(slots) = fields.next()
                    && let Some(m) = self.nodes.write().get_mut(&master_id)
                {
                    m.slots = parse_slot_ranges(slots);
                }
                Ok(offset)
            }
            _ => Err("master did not answer the manual failover (use FORCE)".to_string()),
        }
    }

    /// Whether this node is a replica of the master serving `slot`.
    pub fn replicates_slot(&self, slot: u16) -> bool {
        if *self.role.read() != "slave" {
            return false;
        }
        let master_id = self.master_id.read().clone();
        self.nodes
            .read()
            .get(&master_id)
            .is_some_and(|m| m.slots.iter().any(|&(s, e)| slot >= s && slot <= e))
    }

    /// The master this node was demoted to replicate, once (see `follow`).
    pub fn take_follow(&self) -> Option<(String, u16)> {
        self.follow.lock().take()
    }

    /// Two masters with the same config epoch (Redis's
    /// `clusterHandleConfigEpochCollision`): the one with the smaller node
    /// id takes a new epoch, so every master's is unique again. Without
    /// it, a tie is never broken: each side keeps the slots it holds on a
    /// tie, so two masters that both claimed the same slots (a failover
    /// that picked an epoch the old master had reached meanwhile) both
    /// went on serving them.
    fn resolve_config_epoch_collision(&self, id: &str, epoch: Option<u64>) {
        let Some(epoch) = epoch.filter(|&e| e > 0) else {
            return;
        };
        if epoch != self.config_epoch.load(Ordering::SeqCst)
            || *self.role.read() != "master"
            || self.my_id().as_str() >= id
            || !self.nodes.read().get(id).is_some_and(|n| n.is_master())
        {
            return;
        }
        let new_epoch = self.bump_config_epoch();
        crate::log_warning!(
            "Cluster: config epoch {} collides with {}'s: taking {}",
            epoch,
            id,
            new_epoch
        );
    }

    /// Records that `id` serves `slots` at config `epoch`, as its PING or
    /// PONG says. Each slot belongs to the claimant with the highest config
    /// epoch (Redis's `clusterUpdateSlotsConfigWith`): older claims by
    /// other nodes give way, as do ours, and a claim older than a slot's
    /// current owner is ignored for that slot. A master that loses all its
    /// slots this way (it was failed over while down or cut off) becomes a
    /// replica of the claimant, so two nodes never serve the same slots.
    /// Turns this master into a replica of `id` (at client address
    /// `addr`), which the replication loop then syncs from.
    fn become_replica_of(&self, id: &str, addr: (String, u16)) {
        *self.role.write() = "slave".to_string();
        *self.master_id.write() = id.to_string();
        *self.follow.lock() = Some(addr);
        // A manual failover paused our writers: they resume now, and get
        // MOVED to the new master.
        if self.mf_paused.swap(false, Ordering::SeqCst) {
            crate::connection::unpause_clients();
        }
    }

    /// CLUSTER SETSLOT <slot> NODE `new_owner` gave away a slot of ours: if
    /// it was our last, we become the new owner's replica, as Redis does
    /// with `cluster-allow-replica-migration` (the default). Otherwise a
    /// reshard that empties a node (redis-cli does SETSLOT NODE on the old
    /// owner too, before the new owner's claim reaches it) left an empty
    /// master behind.
    pub fn follow_after_last_slot(&self, new_owner: &str) {
        if !self.allow_replica_migration.load(Ordering::Relaxed)
            || *self.role.read() != "master"
            || !self.my_slots.read().is_empty()
        {
            return;
        }
        let addr = match self.nodes.read().get(new_owner) {
            Some(n) if n.is_master() => (n.ip.clone(), n.port),
            _ => return,
        };
        crate::log_warning!(
            "Cluster: gave my last slot to {}: becoming its replica",
            new_owner
        );
        self.become_replica_of(new_owner, addr);
        let _ = self.save_config();
        self.broadcast_config();
    }

    pub fn claim_slots(&self, id: &str, epoch: Option<u64>, slots: Vec<(u16, u16)>) {
        self.resolve_config_epoch_collision(id, epoch);
        // Our own state first: never take `my_slots` under `nodes`. The
        // slots before the epoch: a node taking a slot bumps its epoch
        // first (see `take_slot`), so a slot read here as ours comes with
        // the epoch it was taken at. Read the other way round, a slot taken
        // in between came with the epoch from before, and a claim older
        // than the new one took it from us (the cluster soak lost a slot
        // that way mid-reshard: neither node had it after).
        let my_slots = self.my_slots.read().clone();
        let my_epoch = self.config_epoch.load(Ordering::SeqCst);
        let owns =
            |ranges: &[(u16, u16)], slot: u16| ranges.iter().any(|&(s, e)| slot >= s && slot <= e);
        let mut lost: Vec<u16> = Vec::new();
        let master_addr = {
            let mut nodes = self.nodes.write();
            let Some(node) = nodes.get(id) else {
                return;
            };
            // Like Redis's currentEpoch: the highest epoch seen anywhere, so
            // an epoch we pick next (failover, election) outranks every
            // claim. As in Redis, only from a node we know: a node that was
            // just reset (CLUSTER RESET, back to epoch 1) or forgot a peer
            // moved it on that peer's next PING.
            if let Some(e) = epoch {
                self.current_epoch.fetch_max(e, Ordering::SeqCst);
            }
            let epoch = match epoch {
                Some(e) if e < node.config_epoch => return,
                Some(e) => e,
                None => node.config_epoch,
            };
            // Slots someone else holds at this claim's epoch or newer: on
            // a tie the current holder keeps them, so a slot never has two
            // owners.
            let mut newer = vec![false; crate::router::NUM_SLOTS];
            let mut mark = |ranges: &[(u16, u16)]| {
                for &(s, e) in ranges {
                    newer[s as usize..=e as usize].fill(true);
                }
            };
            for (other, n) in nodes.iter() {
                if other != id && n.config_epoch >= epoch {
                    mark(&n.slots);
                }
            }
            if my_epoch >= epoch {
                mark(&my_slots);
            }
            let accepted: Vec<u16> = slots
                .iter()
                .flat_map(|&(s, e)| s..=e)
                .filter(|&slot| !newer[slot as usize])
                .collect();
            let my_master = self.master_id.read().clone();
            let master_had_slots = nodes.get(&my_master).is_some_and(|m| !m.slots.is_empty());
            for (other, n) in nodes.iter_mut() {
                if other != id && n.config_epoch < epoch {
                    remove_slots(&mut n.slots, &accepted);
                }
            }
            // Our master's slots all went to `id` (it was failed over, maybe
            // to another of its replicas): like Redis, follow the new owner.
            // Its slots migrated away while it lives on: only with
            // cluster-allow-replica-migration; otherwise we stay with it,
            // and follow its new master once it turns replica (a
            // sub-replica, see `follow_demoted_master`).
            let master_failed = nodes
                .get(&my_master)
                .is_some_and(|m| m.fail == FailState::Fail);
            if *self.role.read() == "slave"
                && my_master != id
                && master_had_slots
                && nodes.get(&my_master).is_some_and(|m| m.slots.is_empty())
                && !accepted.is_empty()
                && (master_failed || self.allow_replica_migration.load(Ordering::Relaxed))
            {
                let new_master = nodes.get(id).map(|n| (n.ip.clone(), n.port));
                if let Some(addr) = new_master {
                    crate::log_warning!(
                        "Cluster: my master {} was failed over to {}: following it",
                        my_master,
                        id
                    );
                    *self.master_id.write() = id.to_string();
                    *self.follow.lock() = Some(addr);
                }
            }
            if my_epoch < epoch {
                lost = accepted
                    .iter()
                    .copied()
                    .filter(|&s| owns(&my_slots, s))
                    .collect();
            }
            let node = nodes.get_mut(id).expect("checked above");
            node.config_epoch = epoch;
            let mut ranges: Vec<(u16, u16)> = accepted.iter().map(|&s| (s, s)).collect();
            compact_slots(&mut ranges);
            node.slots = ranges;
            (node.ip.clone(), node.port)
        };
        if lost.is_empty() {
            return;
        }
        let emptied = {
            let mut mine = self.my_slots.write();
            remove_slots(&mut mine, &lost);
            mine.is_empty()
        };
        self.unblock_lost_slots(&lost);
        crate::log_warning!(
            "Cluster: {} slots now belong to {} (config epoch {:?} > ours {})",
            lost.len(),
            id,
            epoch,
            my_epoch
        );
        // Slots a slot migration handed over leave an empty master behind
        // unless cluster-allow-replica-migration says to follow (as Redis
        // does for slots moved away; a master failed over while down,
        // whose slots were taken from it, follows either way).
        let handed_over = lost
            .iter()
            .all(|&s| crate::asm::slot_in_active_task(self.port, s));
        let follow = !handed_over || self.allow_replica_migration.load(Ordering::Relaxed);
        if emptied && follow && *self.role.read() == "master" {
            crate::log_warning!("Cluster: lost all my slots to {}: becoming its replica", id);
            self.become_replica_of(id, master_addr);
        } else if *self.role.read() == "master" {
            // Still a master: keys left in the lost slots are stale (their
            // new owner serves the slot now), so they go, here and on our
            // replicas. A master that lost all its slots becomes a replica
            // instead and resyncs from its new master.
            // Not those a running slot migration hands over: it trims
            // them itself.
            let purge: Vec<u16> = lost
                .iter()
                .copied()
                .filter(|&s| !crate::asm::slot_in_active_task(self.port, s))
                .collect();
            if !crate::asm::trim_disabled() && !purge.is_empty() {
                self.queue_slot_purge(&purge);
            }
        }
        let _ = self.save_config();
    }

    /// Has each shard delete its keys in `slots` (see `take_slot_purges`).
    pub(crate) fn queue_slot_purge(&self, slots: &[u16]) {
        let shards = self.num_shards.load(Ordering::Acquire).max(1);
        let mut q = self.slot_purges.lock();
        if q.len() < shards {
            q.resize_with(shards, Vec::new);
        }
        for per_shard in q.iter_mut() {
            per_shard.extend_from_slice(slots);
        }
    }

    /// The lost slots shard `shard` has yet to delete its keys in.
    pub fn take_slot_purges(&self, shard: usize) -> Vec<u16> {
        self.slot_purges
            .lock()
            .get_mut(shard)
            .map(std::mem::take)
            .unwrap_or_default()
    }

    pub fn set_config_file(&self, path: std::path::PathBuf) {
        *self.config_file.write() = Some(path);
    }

    pub fn config_file_name(&self) -> String {
        self.config_file
            .read()
            .as_ref()
            .and_then(|p| p.file_name())
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_else(|| "nodes.conf".to_string())
    }

    pub fn save_config(&self) -> Result<(), String> {
        let path_opt = self.config_file.read().clone();
        let Some(path) = path_opt else {
            return Ok(());
        };
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            let _ = std::fs::create_dir_all(parent);
        }
        let mut content = self.render_nodes(false);
        content.push_str(&format!(
            "vars currentEpoch {} lastVoteEpoch {}{}\n",
            self.current_epoch.load(Ordering::Relaxed),
            self.last_vote_epoch.load(Ordering::Relaxed),
            // Redis ignores vars it doesn't know.
            if self.has_default_slots() {
                " rudisDefaultSlots 1"
            } else {
                ""
            }
        ));
        let tmp_path = path.with_extension(format!("tmp.{}", self.port));
        std::fs::write(&tmp_path, content.as_bytes())
            .map_err(|e| format!("Failed writing cluster config file: {}", e))?;
        std::fs::rename(&tmp_path, &path)
            .map_err(|e| format!("Failed renaming cluster config file: {}", e))?;
        Ok(())
    }

    pub fn load_config(&self, path: &std::path::Path) -> Result<bool, String> {
        if !path.exists() {
            return Ok(false);
        }
        let content = std::fs::read_to_string(path)
            .map_err(|e| format!("Failed reading cluster config file: {}", e))?;
        let mut parsed_peers = HashMap::new();
        let mut parsed_my_slots = Vec::new();
        let mut parsed_slot_states = HashMap::new();
        let mut saw_myself = false;
        // Files without the var (older versions, or Redis) hold only
        // assigned slots.
        let mut default_slots = false;

        for raw_line in content.lines() {
            let line = raw_line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let parts: Vec<&str> = line.split_whitespace().collect();
            if parts.is_empty() {
                continue;
            }
            if parts[0] == "vars" {
                let mut i = 1;
                while i + 1 < parts.len() {
                    match parts[i] {
                        "currentEpoch" => {
                            if let Ok(v) = parts[i + 1].parse::<u64>() {
                                self.current_epoch.store(v, Ordering::SeqCst);
                            }
                            i += 2;
                        }
                        "lastVoteEpoch" => {
                            if let Ok(v) = parts[i + 1].parse::<u64>() {
                                self.last_vote_epoch.store(v, Ordering::SeqCst);
                            }
                            i += 2;
                        }
                        "rudisDefaultSlots" => {
                            default_slots = parts[i + 1] == "1";
                            i += 2;
                        }
                        _ => i += 1,
                    }
                }
                continue;
            }
            if parts.len() < 8 {
                continue;
            }
            let id = parts[0].to_string();
            // ip:port@cport[,hostname]
            let (addr_part, hostname) = match parts[1].split_once(',') {
                Some((a, h)) if valid_hostname(h) => (a, h.to_string()),
                Some((a, _)) => (a, String::new()),
                None => (parts[1], String::new()),
            };
            let (ip_port, cport_opt) = match addr_part.split_once('@') {
                Some((ip_p, cp)) => (ip_p, cp.parse::<u16>().ok()),
                None => (addr_part, None),
            };
            let (ip, port) = match ip_port.rsplit_once(':') {
                Some((h, p)) => (h.to_string(), p.parse::<u16>().unwrap_or(self.port)),
                None => ("127.0.0.1".to_string(), self.port),
            };
            let cport = cport_opt.unwrap_or_else(|| port.saturating_add(10000));
            let flags = parts[2].to_string();
            let master_id = parts[3].to_string();
            let ping_sent = parts[4].parse::<u64>().unwrap_or(0);
            let pong_recv = parts[5].parse::<u64>().unwrap_or(0);
            let config_epoch = parts[6].parse::<u64>().unwrap_or(0);
            let link_state = parts[7].to_string();

            let mut node_slots = Vec::new();
            for token in &parts[8..] {
                if token.starts_with('[') && token.ends_with(']') {
                    let inner = &token[1..token.len() - 1];
                    if let Some((slot_str, target_id)) = inner.split_once("->-") {
                        if let Ok(slot) = slot_str.parse::<u16>() {
                            parsed_slot_states
                                .insert(slot, ("migrating".to_string(), target_id.to_string()));
                        }
                    } else if let Some((slot_str, source_id)) = inner.split_once("-<-")
                        && let Ok(slot) = slot_str.parse::<u16>()
                    {
                        parsed_slot_states
                            .insert(slot, ("importing".to_string(), source_id.to_string()));
                    }
                } else if let Some((s_str, e_str)) = token.split_once('-') {
                    if let (Ok(s), Ok(e)) = (s_str.parse::<u16>(), e_str.parse::<u16>()) {
                        node_slots.push((s, e));
                    }
                } else if let Ok(s) = token.parse::<u16>() {
                    node_slots.push((s, s));
                }
            }
            compact_slots(&mut node_slots);

            if flags.split(',').any(|f| f == "myself") {
                saw_myself = true;
                *self.my_id.write() = id;
                let role = if flags.split(',').any(|f| f == "slave" || f == "replica") {
                    "slave"
                } else {
                    "master"
                };
                *self.role.write() = role.to_string();
                *self.master_id.write() = master_id;
                self.config_epoch.store(config_epoch, Ordering::SeqCst);
                self.current_epoch.fetch_max(config_epoch, Ordering::SeqCst);
                parsed_my_slots = node_slots;
                // Our own hostname comes from cluster-announce-hostname, as
                // in Redis, not from the file.
                let _ = hostname;
            } else if is_own_shard_pseudo_node(self.port, &id, port) {
                // Written by older versions (see `render_nodes`): one of our
                // own shards, not a peer.
                continue;
            } else {
                let clean_flags = flags
                    .split(',')
                    .filter(|&f| f != "myself")
                    .collect::<Vec<_>>()
                    .join(",");
                parsed_peers.insert(
                    id.clone(),
                    ClusterNodeInfo {
                        id,
                        ip,
                        port,
                        cport,
                        flags: parse_flags(&clean_flags).0,
                        fail: parse_flags(&clean_flags).1,
                        shards: 0,
                        master_id,
                        ping_sent,
                        pong_recv,
                        config_epoch,
                        link_state,
                        slots: node_slots,
                        hostname,
                        repl_offset: 0,
                        human_nodename: String::new(),
                    },
                );
            }
        }

        if saw_myself {
            *self.my_slots.write() = parsed_my_slots;
            *self.slot_states.write() = parsed_slot_states;
            self.slots_default
                .store(default_slots && parsed_peers.is_empty(), Ordering::Release);
        }
        if !parsed_peers.is_empty() {
            *self.nodes.write() = parsed_peers;
            self.has_nodes.store(true, Ordering::Release);
        }
        Ok(saw_myself)
    }

    pub fn my_id(&self) -> String {
        self.my_id.read().clone()
    }

    /// Gives this node a new config epoch after its own slot set changed.
    ///
    /// Peers only accept a node's slot list if it carries an epoch at least
    /// as new as the last one they applied, so the bump is what makes the
    /// change win over announcements built before it.
    pub fn bump_config_epoch(&self) -> u64 {
        let next = self
            .config_epoch
            .load(Ordering::SeqCst)
            .max(self.current_epoch.load(Ordering::SeqCst))
            + 1;
        self.config_epoch.store(next, Ordering::SeqCst);
        self.current_epoch.fetch_max(next, Ordering::SeqCst);
        let _ = self.save_config();
        next
    }

    /// Whether `my_slots` holds only the default slots (see
    /// [`ClusterHub::slots_default`]).
    pub fn has_default_slots(&self) -> bool {
        self.slots_default.load(Ordering::Acquire)
    }

    /// The slots this node announces to peers: none while it holds only
    /// its default slots, which nobody assigned.
    pub fn announced_slots(&self) -> Vec<(u16, u16)> {
        let my_slots = self.my_slots.read();
        if self.has_default_slots() {
            Vec::new()
        } else {
            my_slots.clone()
        }
    }

    /// An explicit slot assignment: drops the default slots, if still
    /// held, so the node's slots are then exactly the assigned ones.
    fn end_default_slots(&self, my_slots: &mut Vec<(u16, u16)>) {
        if self.slots_default.swap(false, Ordering::AcqRel) {
            my_slots.clear();
        }
    }

    /// The node heard from another node (a MEET either way, a PING): it
    /// gives up its default slots and serves only what it is assigned, as
    /// a fresh Redis node does. Before this, a new node that joined a
    /// cluster went on serving every slot itself (reads of keys it didn't
    /// own came back empty, writes to them landed on it). Takes neither
    /// lock if the slots were assigned already; callers hold no cluster
    /// lock.
    fn leave_default_slots(&self) {
        if !self.has_default_slots() {
            return;
        }
        {
            let mut my_slots = self.my_slots.write();
            self.end_default_slots(&mut my_slots);
        }
        crate::log_notice!("Cluster: met another node; serving only the slots assigned to me");
        let _ = self.save_config();
    }

    /// Sets the node configuration epoch if it is currently 0 and the node
    /// knows no other node.
    pub fn set_config_epoch(&self, epoch: u64) -> Result<(), String> {
        if epoch == 0 {
            return Err("ERR Invalid config epoch specified".to_string());
        }
        // As in Redis: only before the node joins a cluster, whatever its
        // slots (`redis-cli --cluster create` assigns the slots first).
        if !self.nodes.read().is_empty() {
            return Err("ERR The user can assign a config epoch only when the node does not know any other node.".to_string());
        }
        if self.config_epoch.load(Ordering::SeqCst) != 0 {
            return Err("ERR Node config epoch is already non-zero".to_string());
        }
        self.config_epoch.store(epoch, Ordering::SeqCst);
        self.current_epoch.fetch_max(epoch, Ordering::SeqCst);
        let _ = self.save_config();
        Ok(())
    }

    /// Records in the local view that `owner_id` (this node or a known peer)
    /// now serves `slot`, and that no other node does.
    /// Takes `slot` for this node (CLUSTER SETSLOT <slot> NODE myself, a
    /// rebalance step): a new config epoch, then the slot, in that order
    /// (see `claim_slots`).
    /// Takes `ranges` over in one step, under a new config epoch (an atomic
    /// slot migration's handover): no announcement goes out with only part
    /// of them, and the config is saved once.
    pub fn take_slots(&self, ranges: &[(u16, u16)]) -> u64 {
        let epoch = self.bump_config_epoch();
        let slots: Vec<u16> = ranges.iter().flat_map(|&(s, e)| s..=e).collect();
        {
            let mut my_slots = self.my_slots.write();
            if self.has_default_slots() {
                self.end_default_slots(&mut my_slots);
            }
            my_slots.extend_from_slice(ranges);
            compact_slots(&mut my_slots);
        }
        {
            let mut nodes = self.nodes.write();
            for node in nodes.values_mut() {
                remove_slots(&mut node.slots, &slots);
            }
        }
        let _ = self.save_config();
        epoch
    }

    pub fn take_slot(&self, slot: u16) {
        self.bump_config_epoch();
        self.assign_slot(slot, &self.my_id());
    }

    pub fn assign_slot(&self, slot: u16, owner_id: &str) {
        let me = owner_id == self.my_id();
        let lost = {
            let mut my_slots = self.my_slots.write();
            let had = my_slots.iter().any(|&(s, e)| slot >= s && slot <= e);
            if me {
                if !had {
                    my_slots.push((slot, slot));
                    compact_slots(&mut my_slots);
                }
            } else {
                remove_slots(&mut my_slots, &[slot]);
            }
            had && !me
        };
        {
            let mut nodes = self.nodes.write();
            for (id, node) in nodes.iter_mut() {
                if id == owner_id {
                    if !node.slots.iter().any(|&(s, e)| slot >= s && slot <= e) {
                        node.slots.push((slot, slot));
                        compact_slots(&mut node.slots);
                    }
                } else if node.slots.iter().any(|&(s, e)| slot >= s && slot <= e) {
                    remove_slots(&mut node.slots, &[slot]);
                }
            }
        }
        // After the new owner is recorded: the -MOVED names it.
        if lost {
            self.unblock_lost_slots(&[slot]);
        }
        let _ = self.save_config();
    }

    /// Clients blocked on keys of `lost` slots, which this node no longer
    /// serves, get -MOVED instead of waiting for pushes that now go to
    /// another node (see [`crate::block::unblock_lost_slots`]). Callers
    /// hold no cluster lock.
    /// The cluster just went down here: clients blocked on keys get
    /// -CLUSTERDOWN now (Redis's clusterRedirectBlockedClientIfNeeded)
    /// instead of waiting for pushes no client can make while it is down.
    /// With cluster-allow-reads-when-down they keep waiting.
    fn unblock_all_for_cluster_down(&self) {
        if self.allow_reads_when_down.load(Ordering::Relaxed) {
            return;
        }
        let all: Vec<u16> = (0..crate::router::NUM_SLOTS as u16).collect();
        self.unblock_lost_slots(&all);
    }

    fn unblock_lost_slots(&self, lost: &[u16]) {
        if lost.is_empty() || !crate::block::has_blocked_waiters(self.port) {
            return;
        }
        let mut set = vec![false; crate::router::NUM_SLOTS];
        for &s in lost {
            set[s as usize] = true;
        }
        let ports = if self.cluster_enabled.load(Ordering::Relaxed) {
            self.num_shards.load(Ordering::Relaxed).max(1)
        } else {
            1
        };
        let n = crate::block::unblock_lost_slots(self.port, ports, &|s| set[s as usize]);
        if n > 0 {
            crate::log_notice!(
                "Cluster: unblocked {} client(s) blocked on slots now served elsewhere",
                n
            );
        }
    }

    /// The `PING` this node sends on the cluster bus.
    fn ping_frame(&self, gossip: &str) -> String {
        // Each lock is taken and released on its own: the guards of
        // `format!` arguments live to the end of the statement, and
        // `announce_tokens` reads `role` again. A second read of a
        // parking_lot RwLock waits behind a queued writer (claim_slots
        // demoting this master), which waits for the first read: the bus
        // thread hung holding nothing, then every thread needing `nodes`
        // behind the PONG handler that held it, shards included (the node
        // stopped answering during a manual failover).
        //
        // The epoch is read before the slots. A node giving a slot away
        // removes it and then bumps its epoch (CLUSTER SETSLOT NODE): read
        // the other way round, a PING could carry the slot (read before the
        // removal) with the new epoch (read after the bump). That claim
        // outranked the target's, which had just taken the slot at a lower
        // epoch: the target dropped it, the source had dropped it too, and
        // the slot was left without an owner (seen in the cluster soak).
        // Epoch first, a racing PING at worst pairs the old epoch with the
        // new slot set, which peers reject or apply harmlessly.
        let epoch = self.config_epoch.load(Ordering::SeqCst);
        let role = self.role.read().clone();
        let slots = slots_repr(&self.announced_slots());
        let tokens = self.announce_tokens();
        format!(
            "PING {} {} {} {} {} GOSSIP {}\r\n",
            self.my_id(),
            epoch,
            role,
            slots,
            tokens,
            gossip
        )
    }

    /// What PINGs and PONGs announce besides role and slots: `shards=N`
    /// (client ports from ours, one per shard), our announced address
    /// (`ip=`, `port=`, `cport=`) so a changed `cluster-announce-*` reaches
    /// peers, and, for a replica, `of=<master id>`. Older peers ignore tokens
    /// they don't know.
    fn announce_tokens(&self) -> String {
        let shards = if self.cluster_enabled.load(Ordering::Relaxed) {
            self.num_shards.load(Ordering::Relaxed).max(1)
        } else {
            1
        };
        let mut t = format!("shards={shards}");
        if let Some(ip) = self.announce_ip.read().as_deref() {
            t.push_str(&format!(" ip={ip}"));
        }
        t.push_str(&format!(
            " port={} cport={}",
            self.my_port(),
            self.my_cport()
        ));
        // Always, so peers also learn when it is cleared.
        t.push_str(&format!(" hostname={}", self.announce_hostname.read()));
        t.push_str(&format!(" nodename={}", self.human_nodename.read()));
        // Our current epoch, as every Redis message carries it: an epoch
        // bump spreads through every node that heard of it, not only from
        // the node that bumped (which may freeze right after).
        t.push_str(&format!(
            " cepoch={}",
            self.current_epoch.load(Ordering::SeqCst)
        ));
        if *self.role.read() == "slave" {
            t.push_str(&format!(" of={}", self.master_id.read()));
            t.push_str(&format!(" offset={}", self.my_repl_offset()));
        }
        t
    }

    /// Raises our current epoch to the `cepoch=` a known peer announced
    /// (see `announce_tokens`), as Redis does with every message's header.
    fn learn_current_epoch(&self, parts: &[&str]) {
        if let Some(e) = parts
            .iter()
            .find_map(|p| p.strip_prefix("cepoch=")?.parse::<u64>().ok())
        {
            self.current_epoch.fetch_max(e, Ordering::SeqCst);
        }
    }

    /// The replication offset of our master's data we hold (0 if none),
    /// which ranks our election among its replicas.
    fn my_repl_offset(&self) -> u64 {
        crate::replication::get_replication_hub(self.port).reported_offset()
    }

    /// Our rank among the replicas of `master_id` for its election: how
    /// many of the ones still reachable hold more of its data than us.
    /// Redis delays each candidate by a second per rank, so the most up to
    /// date replica normally runs first and wins.
    fn election_rank(&self, master_id: &str, my_offset: u64) -> usize {
        let my_id = self.my_id();
        self.nodes
            .read()
            .values()
            .filter(|n| {
                n.id != my_id
                    && !n.is_master()
                    && n.master_id == master_id
                    && n.fail != FailState::Fail
                    && n.repl_offset > my_offset
            })
            .count()
    }

    /// Applies a `+PONG <id> <epoch> <role> <slots>` reply from `node_id`.
    /// Returns whether it was a PONG.
    pub fn apply_pong(&self, node_id: &str, resp: &str) -> bool {
        if !resp.starts_with("+PONG") {
            return false;
        }
        let parts: Vec<&str> = resp.split_whitespace().collect();
        let epoch = parts.get(2).and_then(|v| v.parse::<u64>().ok());
        let slots = parts.get(4).map_or_else(Vec::new, |r| parse_slot_ranges(r));
        let mut key = node_id;
        {
            let mut nodes = self.nodes.write();
            // A MEET whose handshake reply was lost leaves the peer under a
            // placeholder id; its PONG names it, so move the entry to the real id.
            if let Some(&real_id) = parts.get(1)
                && real_id != node_id
            {
                if let Some(mut node) = nodes.remove(node_id)
                    && !nodes.contains_key(real_id)
                {
                    node.id = real_id.to_string();
                    nodes.insert(real_id.to_string(), node);
                }
                key = real_id;
            }
            // From a node we no longer know (forgotten, or reset since the
            // exchange started): ignored, as Redis ignores unknown senders.
            let Some(node) = nodes.get_mut(key) else {
                return true;
            };
            if let Some(role) = parts.get(3) {
                node.flags = parse_flags(role).0;
                apply_announce(node, &parts);
            }
        }
        self.learn_current_epoch(&parts);
        self.claim_slots(key, epoch, slots);
        self.follow_demoted_master(key);
        true
    }

    /// Our master `peer` now announces itself a replica of another master
    /// (a manual failover promoted a sibling of ours): follow that master,
    /// as Redis does. We otherwise only switched on seeing the new master
    /// claim our master's slots; heard from the old master first, that
    /// claim no longer took slots from anyone we followed, and we stayed a
    /// replica of a replica.
    pub fn follow_demoted_master(&self, peer: &str) {
        if *self.role.read() != "slave" || *self.master_id.read() != peer {
            return;
        }
        let my_id = self.my_id();
        let target = {
            let nodes = self.nodes.read();
            let Some(old) = nodes.get(peer) else {
                return;
            };
            if old.is_master() || old.master_id == "-" || old.master_id == my_id {
                return;
            }
            match nodes.get(&old.master_id) {
                Some(new) if new.is_master() => (new.id.clone(), new.ip.clone(), new.port),
                _ => return,
            }
        };
        crate::log_warning!(
            "I'm a sub-replica! Reconfiguring myself as a replica of {} from {}",
            target.0,
            peer
        );
        *self.master_id.write() = target.0;
        *self.follow.lock() = Some((target.1, target.2));
        let _ = self.save_config();
    }

    /// Tells every peer our configuration now (a PING each, applying their
    /// PONGs), off the caller's thread, as Redis's clusterBroadcastPong
    /// after a change of slots or role: waiting for the next tick left
    /// peers on the old view for up to half a second, so a replica frozen
    /// or failing over in that window acted on stale slots (it took over
    /// its master's slots minus the one just moved to it).
    ///
    /// Coalesced: a reshard calls this per slot, so while one round runs,
    /// further calls only ask for one more round after it (which sends the
    /// configuration as of then).
    pub fn broadcast_config(&self) {
        // 0 idle, 1 a round running, 2 running and another one asked for.
        if self.broadcast_state.fetch_add(1, Ordering::AcqRel) > 0 {
            self.broadcast_state.store(2, Ordering::Release);
            return;
        }
        let hub = get_cluster_hub(self.port);
        std::thread::spawn(move || {
            loop {
                hub.broadcast_config_round();
                // Asked again meanwhile: one more round; else idle.
                if hub
                    .broadcast_state
                    .compare_exchange(1, 0, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
                {
                    break;
                }
                hub.broadcast_state.store(1, Ordering::Release);
            }
        });
    }

    fn broadcast_config_round(self: &Arc<Self>) {
        let hub = self;
        let peers: Vec<(String, SocketAddr)> = self
            .nodes
            .read()
            .values()
            .filter_map(|n| Some((n.id.clone(), format!("{}:{}", n.ip, n.cport).parse().ok()?)))
            .collect();
        {
            std::thread::scope(|scope| {
                for (id, addr) in &peers {
                    let hub = &hub;
                    scope.spawn(move || {
                        let Ok(mut stream) = bus_dial(hub.port, *addr, Duration::from_millis(300))
                        else {
                            return;
                        };
                        let _ = stream.set_read_timeout(Some(Duration::from_millis(500)));
                        let _ = stream.set_write_timeout(Some(Duration::from_millis(500)));
                        let mut buf = [0u8; 4096];
                        if stream.write_all(hub.ping_frame("").as_bytes()).is_ok()
                            && let Ok(n) = stream.read(&mut buf)
                        {
                            hub.apply_pong(id, &String::from_utf8_lossy(&buf[..n]));
                        }
                    });
                }
            });
        }
    }

    /// Exchanges a fresh PING/PONG with `node_id`, so both sides see each
    /// other's current slots and epoch right away instead of on the next tick.
    pub async fn refresh_peer(&self, node_id: &str) {
        let addr = match self.nodes.read().get(node_id) {
            Some(n) => peer_addr(&n.ip, n.cport),
            None => return,
        };
        let Some(addr) = addr else {
            return;
        };
        let frame = self.ping_frame("");
        if let Some(resp) =
            bus_exchange_async(self.port, addr, frame, Duration::from_millis(500)).await
        {
            self.apply_pong(node_id, &resp);
        }
    }

    /// CLUSTER REPLICAS <node-id>: the CLUSTER NODES lines of the master
    /// `id`'s replicas.
    pub fn cluster_replicas(&self, id: &str) -> Result<Vec<String>, String> {
        let my_id = self.my_id();
        let is_master = if id == my_id {
            *self.role.read() == "master"
        } else {
            match self.nodes.read().get(id) {
                Some(n) => n.is_master(),
                None => return Err(format!("Unknown node {id}")),
            }
        };
        if !is_master {
            return Err("The specified node is not a master".to_string());
        }
        Ok(self
            .render_nodes(false)
            .lines()
            .filter(|l| {
                let f: Vec<&str> = l.split_whitespace().collect();
                f.len() > 3 && f[2].split(',').any(|x| x == "slave") && f[3] == id
            })
            .map(str::to_string)
            .collect())
    }

    /// CLUSTER COUNT-FAILURE-REPORTS <node-id>: how many masters reported
    /// `id` unreachable (PFAIL), as this node has heard.
    pub fn count_failure_reports(&self, id: &str) -> Result<usize, String> {
        if id != self.my_id() && !self.nodes.read().contains_key(id) {
            return Err(format!("Unknown node {id}"));
        }
        Ok(self.pfail_reports.read().get(id).map_or(0, |r| r.len()))
    }

    pub fn cluster_nodes(&self) -> String {
        self.render_nodes(true)
    }

    /// CLUSTER NODES. With `single_node_view`, as clients see it: without
    /// the default slots (see [`ClusterHub::slots_default`]), which are
    /// saved to nodes.conf. (Neither shows a lone node's shards as nodes of
    /// their own any more: read back from nodes.conf, such pseudo nodes
    /// became peers that never answer, and their slot claims outlived any
    /// real owner's.)
    fn render_nodes(&self, single_node_view: bool) -> String {
        let mut out = String::new();

        // 1. Myself entry
        let my_id = self.my_id();
        let role = self.role.read().clone();
        let master_id = self.master_id.read().clone();
        let cfg_epoch = self.config_epoch.load(Ordering::Relaxed);
        let my_slots_snapshot = self.my_slots.read().clone();
        // Clients see only assigned slots, as with a fresh Redis node:
        // `redis-cli --cluster create` reads them back as the node's own
        // and would hand them out again. (CLUSTER SLOTS and SHARDS still
        // show a lone node's default slots, for cluster clients pointed at
        // it.)
        let my_slots_str = if single_node_view && self.has_default_slots() {
            String::new()
        } else {
            let mut s_str = String::new();
            for (s, e) in &my_slots_snapshot {
                if s == e {
                    s_str.push_str(&format!(" {}", s));
                } else {
                    s_str.push_str(&format!(" {}-{}", s, e));
                }
            }
            s_str
        };

        let migrating_str = {
            let states = self.slot_states.read();
            let mut s = String::new();
            let mut sorted_slots: Vec<_> = states.keys().copied().collect();
            sorted_slots.sort();
            for slot in sorted_slots {
                if let Some((state, node_id)) = states.get(&slot) {
                    if state == "migrating" {
                        s.push_str(&format!(" [{}->-{}]", slot, node_id));
                    } else if state == "importing" {
                        s.push_str(&format!(" [{}-<-{}]", slot, node_id));
                    }
                }
            }
            s
        };

        let my_flags = format!("myself,{}", role);
        let (my_ip, my_port, my_cport) = (self.my_ip(), self.my_port(), self.my_cport());
        out.push_str(&format!(
            "{} {}:{}@{}{} {} {} 0 0 {} connected{}{}\n",
            my_id,
            my_ip,
            my_port,
            my_cport,
            hostname_suffix(&self.announce_hostname.read()),
            my_flags,
            master_id,
            cfg_epoch,
            my_slots_str,
            migrating_str
        ));

        // 2. Peer entries
        let nodes = self.nodes.read();
        // Health is judged by the bus tick (`cluster_bus_tick`); this only
        // reports it.
        let mut keys: Vec<String> = nodes.keys().cloned().collect();
        keys.sort();

        for id in keys {
            if id == my_id {
                continue;
            }
            if let Some(node) = nodes.get(&id) {
                let mut peer_slots_str = String::new();
                for (s, e) in &node.slots {
                    if s == e {
                        peer_slots_str.push_str(&format!(" {}", s));
                    } else {
                        peer_slots_str.push_str(&format!(" {}-{}", s, e));
                    }
                }

                out.push_str(&format!(
                    "{} {}:{}@{}{} {} {} {} {} {} {}{}\n",
                    node.id,
                    node.ip,
                    node.port,
                    node.cport,
                    hostname_suffix(&node.hostname),
                    node.flags_repr(),
                    node.master_id,
                    node.ping_sent,
                    node.pong_recv,
                    node.config_epoch,
                    node.link_state,
                    peer_slots_str
                ));
            }
        }

        out
    }

    pub fn cluster_info(&self) -> String {
        // The slot list before the node table (lock order).
        let my_slots = if *self.role.read() == "master" {
            self.my_slots.read().clone()
        } else {
            Vec::new()
        };
        let nodes = self.nodes.read();
        let total_nodes = nodes.len() + 1; // peers + self
        // Slot counts as Redis reports them: assigned to some master, and
        // of those, held by a master in PFAIL or FAIL (the rest are ok).
        // Every slot used to be reported assigned and ok, unassigned ones
        // included.
        let mut slot_state = vec![0u8; crate::router::NUM_SLOTS]; // 0 none, 1 ok, 2 pfail, 3 fail
        let mut mark = |ranges: &[(u16, u16)], st: u8| {
            for &(s, e) in ranges {
                for v in &mut slot_state[s as usize..=e as usize] {
                    *v = (*v).max(st);
                }
            }
        };
        mark(&my_slots, 1);
        let mut size = usize::from(!my_slots.is_empty());
        for n in nodes
            .values()
            .filter(|n| n.is_master() && !n.slots.is_empty())
        {
            size += 1;
            let st = match n.fail {
                FailState::Ok => 1,
                FailState::PFail => 2,
                FailState::Fail => 3,
            };
            mark(&n.slots, st);
        }
        let count = |st: u8| slot_state.iter().filter(|&&v| v == st).count();
        let (slots_ok, slots_pfail, slots_fail) = (count(1), count(2), count(3));
        let slots_assigned = slots_ok + slots_pfail + slots_fail;
        // With cluster-require-full-coverage, down while some slot has no
        // owner or only a failed one (no replica took it over yet), as in
        // Redis; and down while this master is cut off from the majority.
        // The same state commands answer -CLUSTERDOWN by (refreshed here,
        // as the bus tick may not have yet): computed apart, INFO said ok
        // while reads still got CLUSTERDOWN.
        drop(nodes);
        update_coverage_state(self);
        let down = self.is_down();
        let state = if down { "fail" } else { "ok" };
        let cur_epoch = self.current_epoch.load(Ordering::Relaxed);
        let cfg_epoch = self.config_epoch.load(Ordering::Relaxed);
        format!(
            "cluster_state:{}\r\ncluster_slots_assigned:{}\r\ncluster_slots_ok:{}\r\ncluster_slots_pfail:{}\r\ncluster_slots_fail:{}\r\ncluster_known_nodes:{}\r\ncluster_size:{}\r\ncluster_current_epoch:{}\r\ncluster_my_epoch:{}\r\ncluster_stats_messages_sent:0\r\ncluster_stats_messages_received:0\r\ncluster_slot_migration_active_tasks:{}\r\n",
            state,
            slots_assigned,
            slots_ok,
            slots_pfail,
            slots_fail,
            total_nodes,
            size,
            cur_epoch,
            cfg_epoch,
            crate::asm::hub(self.port).active_count(),
        ) + &crate::asm::trim_info(
            self.port,
            usize::from(self.slot_purges.lock().iter().any(|s| !s.is_empty())),
        )
    }

    /// Records a peer being MEET under `temp_id` so it is known at once,
    /// unless a node at that address and port is known already (hosts
    /// commonly share a port, so the port alone is not a node). Returns
    /// whether it was added.
    fn add_meet_placeholder(
        &self,
        temp_id: &str,
        ip: &str,
        port: u16,
        cport: u16,
        now: u64,
    ) -> bool {
        let mut nodes = self.nodes.write();
        if nodes.values().any(|n| n.ip == ip && n.port == port) {
            return false;
        }
        nodes.insert(
            temp_id.to_string(),
            ClusterNodeInfo {
                id: temp_id.to_string(),
                ip: ip.to_string(),
                port,
                cport,
                flags: "master".to_string(),
                fail: FailState::Ok,
                shards: 0,
                master_id: "-".to_string(),
                ping_sent: now,
                pong_recv: now,
                // Unknown until the peer answers; any real epoch is newer.
                config_epoch: 0,
                link_state: "connected".to_string(),
                slots: Vec::new(),
                hostname: String::new(),
                repl_offset: 0,
                human_nodename: String::new(),
            },
        );
        true
    }

    pub fn cluster_meet(&self, ip: &str, port: u16) -> Result<(), String> {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;

        if self.is_my_addr(ip, port) {
            return Ok(());
        }

        let Some(cport) = bus_port(port) else {
            return Err(format!("Invalid node address specified: {ip}:{port}"));
        };
        let temp_id = generate_node_id(port);

        self.leave_default_slots();
        if self.add_meet_placeholder(&temp_id, ip, port, cport, now) {
            self.has_nodes.store(true, Ordering::Release);
            HAS_ACTIVE_CLUSTER.store(true, Ordering::Release);
        }

        // Connect to remote cluster bus (cport = port + 10000)
        let addr = format!("{}:{}", ip, cport);
        if let Ok(mut stream) = bus_dial(
            self.port,
            addr.parse().map_err(|e| format!("{}", e))?,
            Duration::from_millis(300),
        ) {
            // Where we reached the peer from: our address, unless announced.
            if let Ok(local) = stream.local_addr() {
                self.learn_my_ip(local.ip());
            }
            let _ = stream.set_read_timeout(Some(Duration::from_millis(300)));
            let _ = stream.set_write_timeout(Some(Duration::from_millis(300)));

            let my_epoch = self.config_epoch.load(Ordering::Relaxed);
            let my_slots = self.announced_slots();
            let mut slots_repr = String::new();
            for (s, e) in my_slots {
                slots_repr.push_str(&format!("{}-{},", s, e));
            }
            if slots_repr.ends_with(',') {
                slots_repr.pop();
            }
            let meet_frame = format!(
                "MEET {} {} {} {} {} cport={}\r\n",
                self.my_ip(),
                self.my_port(),
                self.my_id(),
                my_epoch,
                slots_repr,
                self.my_cport()
            );
            if stream.write_all(meet_frame.as_bytes()).is_ok() {
                let mut buf = [0u8; 512];
                if let Ok(n) = stream.read(&mut buf) {
                    let resp = String::from_utf8_lossy(&buf[..n]);
                    // Parse: "+PONG <id> <epoch> <role> <slots>"
                    if resp.starts_with("+PONG") {
                        let parts: Vec<&str> = resp.split_whitespace().collect();
                        if parts.len() >= 4 {
                            let remote_id = parts[1].to_string();
                            let remote_epoch: u64 = parts[2].parse().unwrap_or(1);
                            let remote_role = parts[3].to_string();
                            let remote_slots =
                                parts.get(4).map_or_else(Vec::new, |r| parse_slot_ranges(r));
                            // Met again after a FORGET: the ban the FORGET
                            // spread goes everywhere, so the node rejoins
                            // the whole cluster (see `cluster_forget`).
                            if remote_id != self.my_id()
                                && self.forgotten.write().remove(&remote_id).is_some()
                            {
                                let peers = self.peer_bus_addrs();
                                let msg = format!("UNFORGET {remote_id}\r\n");
                                let my_port = self.port;
                                std::thread::spawn(move || {
                                    for addr in peers {
                                        if let Ok(mut stream) =
                                            bus_dial(my_port, addr, Duration::from_millis(200))
                                        {
                                            let _ = stream.write_all(msg.as_bytes());
                                        }
                                    }
                                });
                            }
                            let mut nodes = self.nodes.write();
                            nodes.remove(&temp_id);
                            // An address of our own we didn't recognize
                            // (say, a wildcard bind reached by a host IP).
                            if remote_id == self.my_id() {
                                return Ok(());
                            }
                            nodes.insert(
                                remote_id.clone(),
                                ClusterNodeInfo {
                                    id: remote_id,
                                    ip: ip.to_string(),
                                    port,
                                    cport,
                                    flags: parse_flags(&remote_role).0,
                                    fail: FailState::Ok,
                                    shards: 0,
                                    master_id: "-".to_string(),
                                    ping_sent: now,
                                    pong_recv: now,
                                    config_epoch: remote_epoch,
                                    link_state: "connected".to_string(),
                                    slots: remote_slots,
                                    hostname: String::new(),
                                    repl_offset: 0,
                                    human_nodename: String::new(),
                                },
                            );
                        }
                    }
                }
            }
        }

        let _ = self.save_config();
        Ok(())
    }

    /// CLUSTER FORGET: drops `node_id`, bans it from gossip for
    /// [`FORGET_TTL_MS`], and tells every peer to do the same, so the node
    /// leaves the whole cluster instead of being gossiped straight back.
    pub fn cluster_forget(&self, node_id: &str) -> Result<(), String> {
        if node_id == self.my_id() {
            return Err("I tried hard but I can't forget myself...".to_string());
        }
        if !self.nodes.read().contains_key(node_id) {
            return Err(format!("Unknown node {node_id}"));
        }
        if *self.role.read() == "slave" && *self.master_id.read() == node_id {
            return Err("Can't forget my master!".to_string());
        }
        self.forget_node(node_id);
        // Off the caller's thread: dialing every peer blocks.
        let peers = self.peer_bus_addrs();
        let msg = format!("FORGET {node_id}\r\n");
        let port = self.port;
        std::thread::spawn(move || {
            for addr in peers {
                if let Ok(mut stream) = bus_dial(port, addr, Duration::from_millis(200)) {
                    let _ = stream.write_all(msg.as_bytes());
                }
            }
        });
        Ok(())
    }

    /// Whether gossip must not (re-)add `node_id`: it was forgotten less
    /// than [`FORGET_TTL_MS`] ago.
    fn is_forgotten(&self, node_id: &str) -> bool {
        self.forgotten
            .read()
            .get(node_id)
            .is_some_and(|&until| until > now_ms())
    }

    /// Removes `node_id` and bans it from gossip (CLUSTER FORGET here, or a
    /// peer's FORGET).
    fn forget_node(&self, node_id: &str) {
        {
            let now = now_ms();
            let mut f = self.forgotten.write();
            f.retain(|_, until| *until > now);
            f.insert(node_id.to_string(), now + FORGET_TTL_MS);
        }
        {
            let mut nodes = self.nodes.write();
            nodes.remove(node_id);
        }
        {
            let mut pfail = self.pfail_reports.write();
            pfail.remove(node_id);
            for reports in pfail.values_mut() {
                reports.remove(node_id);
            }
        }
        let _ = self.save_config();
    }

    /// Makes this node a replica of `master_id` and returns the master's
    /// client address, which the caller starts replicating from. Like
    /// Redis, a master that still serves slots refuses: its keys would be
    /// replaced by the master's dataset.
    pub fn cluster_replicate(&self, master_id: &str) -> Result<(String, u16), String> {
        if master_id == self.my_id() {
            return Err("Can't replicate myself".to_string());
        }
        let addr = {
            let nodes = self.nodes.read();
            let Some(master) = nodes.get(master_id) else {
                return Err(format!("Unknown node {}", master_id));
            };
            if !master.is_master() {
                return Err("I can only replicate a master, not a replica.".to_string());
            }
            (master.ip.clone(), master.port)
        };
        if *self.role.read() == "master"
            && !self.my_slots.read().is_empty()
            && !self.has_default_slots()
        {
            return Err(
                "To set a master the node must be empty and without assigned slots.".to_string(),
            );
        }
        *self.role.write() = "slave".to_string();
        *self.master_id.write() = master_id.to_string();
        {
            let mut my_slots = self.my_slots.write();
            self.end_default_slots(&mut my_slots);
            my_slots.clear();
        }
        let _ = self.save_config();
        Ok(addr)
    }

    /// Client address of the master this node replicates in the cluster
    /// (from `CLUSTER REPLICATE` or a `nodes.conf` loaded at startup).
    pub fn replication_master_addr(&self) -> Option<(String, u16)> {
        if *self.role.read() != "slave" {
            return None;
        }
        let master_id = self.master_id.read().clone();
        self.nodes
            .read()
            .get(&master_id)
            .map(|m| (m.ip.clone(), m.port))
    }

    /// Promotes this replica in place of its master. The caller stops the
    /// replication link first (see the CLUSTER FAILOVER handler).
    pub fn cluster_failover(&self, _force: bool) -> Result<(), String> {
        if *self.role.read() != "slave" {
            return Err("You should send CLUSTER FAILOVER to a replica".to_string());
        }
        // A replication master first (the caller ended the link), so whoever
        // sees us serving the slots also finds us a master.
        crate::replication::get_replication_hub(self.port).make_master();
        let new_epoch = self.current_epoch.fetch_add(1, Ordering::SeqCst) + 1;
        self.config_epoch.store(new_epoch, Ordering::SeqCst);
        let old_master_id = self.master_id.write().clone();
        let my_id = self.my_id();
        *self.role.write() = "master".to_string();
        *self.master_id.write() = "-".to_string();

        // Inherit slots from old master if known
        let mut inherited_slots = Vec::new();
        {
            let mut nodes = self.nodes.write();
            if let Some(m) = nodes.get_mut(&old_master_id) {
                inherited_slots = std::mem::take(&mut m.slots);
                m.flags = "slave".to_string();
                m.master_id = my_id.clone();
            }
        }
        if !inherited_slots.is_empty() {
            *self.my_slots.write() = inherited_slots.clone();
        }

        // Broadcast FAILOVER to all peers. broadcast_to_peers dials (up to
        // 200 ms each) with the node table unlocked: holding it, a writer
        // queued behind (gossip, CLUSTER MEET) stalled every reader of the
        // table, i.e. every CLUSTER command and redirect, for the whole
        // broadcast.
        let slots_repr = inherited_slots
            .iter()
            .map(|(s, e)| format!("{}-{}", s, e))
            .collect::<Vec<_>>()
            .join(",");
        self.broadcast_to_peers(&format!(
            "FAILOVER {} {} {}\r\n",
            my_id, new_epoch, slots_repr
        ));

        let _ = self.save_config();
        Ok(())
    }

    /// One node of a CLUSTER SLOTS entry: [endpoint, port, id], plus, as
    /// in Redis, a map of the networking details the endpoint doesn't give
    /// (`ip` when the endpoint isn't the IP, `hostname` when it isn't the
    /// hostname) if there are any.
    fn write_slots_node(&self, out: &mut Vec<u8>, ip: &str, hostname: &str, port: u16, id: &str) {
        let pref = self.preferred_endpoint();
        let endpoint = match self.endpoint(ip, hostname) {
            "" => "?",
            e => e,
        };
        let mut meta: Vec<(&str, &str)> = Vec::new();
        if pref != Endpoint::Ip {
            meta.push(("ip", ip));
        }
        if pref != Endpoint::Hostname && !hostname.is_empty() {
            meta.push(("hostname", hostname));
        }
        out.extend_from_slice(
            format!(
                "*{}\r\n${}\r\n{}\r\n:{}\r\n${}\r\n{}\r\n",
                if meta.is_empty() { 3 } else { 4 },
                endpoint.len(),
                endpoint,
                port,
                id.len(),
                id
            )
            .as_bytes(),
        );
        if !meta.is_empty() {
            crate::connection::write_resp_array_header(out, meta.len() * 2);
            for (k, v) in meta {
                out.extend_from_slice(
                    format!("${}\r\n{}\r\n${}\r\n{}\r\n", k.len(), k, v.len(), v).as_bytes(),
                );
            }
        }
    }

    pub fn cluster_slots(&self, out: &mut Vec<u8>, num_shards: usize) {
        let nodes = self.nodes.read();
        if nodes.is_empty() && self.has_default_slots() {
            // A lone node with its default slots: report them divided
            // across the local shards
            let my_ip = self.my_ip();
            crate::connection::write_resp_array_header(out, num_shards);
            for s in 0..num_shards {
                let start_slot = s * crate::router::NUM_SLOTS / num_shards;
                let end_slot = if s == num_shards - 1 {
                    16383
                } else {
                    (s + 1) * crate::router::NUM_SLOTS / num_shards - 1
                };
                let node_id = format!("{:040x}", s + 1);
                let shard_port = if self.cluster_enabled.load(Ordering::Relaxed) {
                    self.my_port() + s as u16
                } else {
                    self.my_port()
                };
                out.extend_from_slice(b"*3\r\n");
                out.extend_from_slice(format!(":{}\r\n:{}\r\n", start_slot, end_slot).as_bytes());
                self.write_slots_node(out, &my_ip, &self.my_hostname(), shard_port, &node_id);
            }
            return;
        }

        // Multi-node cluster: collect slot ranges for all master nodes
        let my_id = self.my_id();
        let my_role = self.role.read().clone();
        let my_slots = self.my_slots.read().clone();

        struct MasterSlotEntry {
            start: u16,
            end: u16,
            master_ip: String,
            master_port: u16,
            master_shards: u16,
            master_id: String,
            master_hostname: String,
            /// (ip, port, id, shards, hostname)
            replicas: Vec<(String, u16, String, u16, String)>,
        }

        let mut entries = Vec::new();

        // 1. Myself if master
        if my_role == "master" {
            // Like Redis, without failed replicas: no client should be sent
            // there, and nodes that do or don't know of a dead replica yet
            // answer the same.
            let my_replicas: Vec<(String, u16, String, u16, String)> = nodes
                .values()
                .filter(|n| n.master_id == my_id && n.fail != FailState::Fail)
                .map(|n| {
                    (
                        n.ip.clone(),
                        n.port,
                        n.id.clone(),
                        n.shards,
                        n.hostname.clone(),
                    )
                })
                .collect();
            let my_shards = if self.cluster_enabled.load(Ordering::Relaxed) {
                self.num_shards.load(Ordering::Relaxed).max(1) as u16
            } else {
                1
            };
            for &(s, e) in &my_slots {
                entries.push(MasterSlotEntry {
                    start: s,
                    end: e,
                    master_ip: self.my_ip(),
                    master_port: self.my_port(),
                    master_shards: my_shards,
                    master_id: my_id.clone(),
                    master_hostname: self.my_hostname(),
                    replicas: my_replicas.clone(),
                });
            }
        }

        // 2. Peer masters
        let my_master = self.master_id.read().clone();
        let my_shards = if self.cluster_enabled.load(Ordering::Relaxed) {
            self.num_shards.load(Ordering::Relaxed).max(1) as u16
        } else {
            1
        };
        for peer in nodes.values() {
            if peer.is_master() {
                let mut peer_replicas: Vec<(String, u16, String, u16, String)> = nodes
                    .values()
                    .filter(|n| n.master_id == peer.id && n.fail != FailState::Fail)
                    .map(|n| {
                        (
                            n.ip.clone(),
                            n.port,
                            n.id.clone(),
                            n.shards,
                            n.hostname.clone(),
                        )
                    })
                    .collect();
                // This node too, if it replicates `peer`: a replica left
                // itself out of its master's entry, so its CLUSTER SLOTS
                // differed from every other node's.
                if my_role == "slave" && my_master == peer.id {
                    peer_replicas.push((
                        self.my_ip(),
                        self.my_port(),
                        my_id.clone(),
                        my_shards,
                        self.my_hostname(),
                    ));
                }
                for &(s, e) in &peer.slots {
                    entries.push(MasterSlotEntry {
                        start: s,
                        end: e,
                        master_ip: peer.ip.clone(),
                        master_port: peer.port,
                        master_shards: peer.shards,
                        master_id: peer.id.clone(),
                        master_hostname: peer.hostname.clone(),
                        replicas: peer_replicas.clone(),
                    });
                }
            }
        }

        // A node with several shards serves each part of its slots on that
        // shard's own port: one entry per part, so clients reach the right
        // port without a second MOVED.
        let shard_port = |port: u16, shards: u16, slot: u16| {
            if shards > 1 {
                port + crate::router::slot_to_shard(slot, shards as usize) as u16
            } else {
                port
            }
        };
        let mut split = Vec::with_capacity(entries.len());
        for e in entries {
            let mut start = e.start;
            while start <= e.end {
                let mut end = e.end;
                if e.master_shards > 1 {
                    let shard = crate::router::slot_to_shard(start, e.master_shards as usize);
                    let shard_end = ((shard + 1) * crate::router::NUM_SLOTS)
                        .div_ceil(e.master_shards as usize)
                        - 1;
                    end = end.min(shard_end as u16);
                    // div_ceil may overshoot the shard's last slot by one.
                    while crate::router::slot_to_shard(end, e.master_shards as usize) != shard {
                        end -= 1;
                    }
                }
                split.push(MasterSlotEntry {
                    start,
                    end,
                    master_ip: e.master_ip.clone(),
                    master_port: shard_port(e.master_port, e.master_shards, start),
                    master_shards: 1,
                    master_id: e.master_id.clone(),
                    master_hostname: e.master_hostname.clone(),
                    replicas: e
                        .replicas
                        .iter()
                        .map(|(ip, p, id, sh, h)| {
                            (
                                ip.clone(),
                                shard_port(*p, *sh, start),
                                id.clone(),
                                1,
                                h.clone(),
                            )
                        })
                        .collect(),
                });
                if end == u16::MAX {
                    break;
                }
                start = end + 1;
            }
        }
        let mut entries = split;
        entries.sort_by_key(|e| e.start);

        crate::connection::write_resp_array_header(out, entries.len());
        for entry in entries {
            let total_nodes = 1 + entry.replicas.len();
            crate::connection::write_resp_array_header(out, 2 + total_nodes);
            out.extend_from_slice(format!(":{}\r\n:{}\r\n", entry.start, entry.end).as_bytes());
            // Master node tuple: [endpoint, port, id(, metadata)]
            self.write_slots_node(
                out,
                &entry.master_ip,
                &entry.master_hostname,
                entry.master_port,
                &entry.master_id,
            );
            // Replicas tuples
            for (rip, rport, rid, _, rhost) in entry.replicas {
                self.write_slots_node(out, &rip, &rhost, rport, &rid);
            }
        }
    }

    pub fn cluster_shards(&self, out: &mut Vec<u8>) {
        let nodes = self.nodes.read();
        let my_id = self.my_id();
        let my_role = self.role.read().clone();
        let my_slots = self.my_slots.read().clone();

        struct ShardItem {
            slots: Vec<(u16, u16)>,
            nodes: Vec<(String, u16, String, String, String, String)>, // id, port, ip, role, health, hostname
        }

        let mut shards = Vec::new();

        // 1. Shard for myself if master
        if my_role == "master" {
            let mut shard_nodes = Vec::new();
            shard_nodes.push((
                my_id.clone(),
                self.my_port(),
                self.my_ip(),
                "master".to_string(),
                "online".to_string(),
                self.my_hostname(),
            ));
            for n in nodes.values() {
                if n.master_id == my_id {
                    let health = if n.fail == FailState::Fail {
                        "fail"
                    } else {
                        "online"
                    };
                    shard_nodes.push((
                        n.id.clone(),
                        n.port,
                        n.ip.clone(),
                        "replica".to_string(),
                        health.to_string(),
                        n.hostname.clone(),
                    ));
                }
            }
            shards.push(ShardItem {
                slots: my_slots.clone(),
                nodes: shard_nodes,
            });
        }

        // 2. Shards for peer masters
        for peer in nodes.values() {
            if peer.is_master() {
                let mut shard_nodes = Vec::new();
                let master_health = if peer.fail == FailState::Fail {
                    "fail"
                } else {
                    "online"
                };
                shard_nodes.push((
                    peer.id.clone(),
                    peer.port,
                    peer.ip.clone(),
                    "master".to_string(),
                    master_health.to_string(),
                    peer.hostname.clone(),
                ));
                for n in nodes.values() {
                    if n.master_id == peer.id {
                        let health = if n.fail == FailState::Fail {
                            "fail"
                        } else {
                            "online"
                        };
                        shard_nodes.push((
                            n.id.clone(),
                            n.port,
                            n.ip.clone(),
                            "replica".to_string(),
                            health.to_string(),
                            n.hostname.clone(),
                        ));
                    }
                }
                // If myself is replica of this peer
                if *self.master_id.read() == peer.id {
                    shard_nodes.push((
                        my_id.clone(),
                        self.my_port(),
                        self.my_ip(),
                        "replica".to_string(),
                        "online".to_string(),
                        self.my_hostname(),
                    ));
                }
                shards.push(ShardItem {
                    slots: peer.slots.clone(),
                    nodes: shard_nodes,
                });
            }
        }

        if shards.is_empty() || (nodes.is_empty() && self.cluster_enabled.load(Ordering::Relaxed)) {
            if nodes.is_empty() && self.cluster_enabled.load(Ordering::Relaxed) {
                shards.clear();
                let num_shards = self.num_shards.load(Ordering::Relaxed).max(1);
                for s in 0..num_shards {
                    let start_slot = s * crate::router::NUM_SLOTS / num_shards;
                    let end_slot = if s == num_shards - 1 {
                        16383
                    } else {
                        (s + 1) * crate::router::NUM_SLOTS / num_shards - 1
                    };
                    let shard_port = self.my_port() + s as u16;
                    let node_id = if s == 0 {
                        my_id.clone()
                    } else {
                        format!("{:040x}", s + 1)
                    };
                    let shard_nodes = vec![(
                        node_id,
                        shard_port,
                        self.my_ip(),
                        "master".to_string(),
                        "online".to_string(),
                        self.my_hostname(),
                    )];
                    shards.push(ShardItem {
                        slots: vec![(start_slot as u16, end_slot as u16)],
                        nodes: shard_nodes,
                    });
                }
            } else if shards.is_empty() {
                // Fallback for single node
                let shard_nodes = vec![(
                    my_id,
                    self.my_port(),
                    self.my_ip(),
                    my_role,
                    "online".to_string(),
                    self.my_hostname(),
                )];
                shards.push(ShardItem {
                    slots: my_slots,
                    nodes: shard_nodes,
                });
            }
        }

        crate::connection::write_resp_array_header(out, shards.len());
        for shard in shards {
            out.extend_from_slice(b"*4\r\n");
            // Field 1: slots
            out.extend_from_slice(b"$5\r\nslots\r\n");
            crate::connection::write_resp_array_header(out, shard.slots.len() * 2);
            for (s, e) in shard.slots {
                out.extend_from_slice(format!(":{}\r\n:{}\r\n", s, e).as_bytes());
            }
            // Field 2: nodes
            out.extend_from_slice(b"$5\r\nnodes\r\n");
            crate::connection::write_resp_array_header(out, shard.nodes.len());
            for (id, port, ip, role, health, hostname) in shard.nodes {
                // As in Redis: `endpoint` is the preferred endpoint, and
                // `hostname` is listed when the node announces one.
                let endpoint = match self.endpoint(&ip, &hostname) {
                    "" => "?",
                    e => e,
                };
                let fields = if hostname.is_empty() { 14 } else { 16 };
                out.extend_from_slice(format!("*{fields}\r\n").as_bytes());
                out.extend_from_slice(b"$2\r\nid\r\n");
                crate::connection::write_resp_bulk(out, id.as_bytes());
                out.extend_from_slice(b"$4\r\nport\r\n");
                out.extend_from_slice(format!(":{}\r\n", port).as_bytes());
                out.extend_from_slice(b"$2\r\nip\r\n");
                crate::connection::write_resp_bulk(out, ip.as_bytes());
                out.extend_from_slice(b"$8\r\nendpoint\r\n");
                crate::connection::write_resp_bulk(out, endpoint.as_bytes());
                if !hostname.is_empty() {
                    out.extend_from_slice(b"$8\r\nhostname\r\n");
                    crate::connection::write_resp_bulk(out, hostname.as_bytes());
                }
                out.extend_from_slice(b"$4\r\nrole\r\n");
                crate::connection::write_resp_bulk(out, role.as_bytes());
                out.extend_from_slice(b"$18\r\nreplication-offset\r\n:0\r\n");
                out.extend_from_slice(b"$6\r\nhealth\r\n");
                crate::connection::write_resp_bulk(out, health.as_bytes());
            }
        }
    }

    pub fn cluster_links(&self, out: &mut Vec<u8>) {
        let nodes = self.nodes.read();
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;

        crate::connection::write_resp_array_header(out, nodes.len());
        for node in nodes.values() {
            out.extend_from_slice(b"*12\r\n");
            out.extend_from_slice(b"$9\r\ndirection\r\n$2\r\nto\r\n");
            out.extend_from_slice(b"$4\r\nnode\r\n");
            crate::connection::write_resp_bulk(out, node.id.as_bytes());
            out.extend_from_slice(b"$11\r\ncreate-time\r\n");
            out.extend_from_slice(format!(":{}\r\n", now).as_bytes());
            out.extend_from_slice(b"$6\r\nevents\r\n$1\r\nr\r\n");
            out.extend_from_slice(b"$21\r\nsend-buffer-allocated\r\n:0\r\n");
            out.extend_from_slice(b"$16\r\nsend-buffer-used\r\n:0\r\n");
        }
    }

    /// Who holds each slot in this node's view: `Some(true)` this node
    /// (its default slots don't count), `Some(false)` a peer, None nobody.
    fn slot_holders(&self) -> Vec<Option<bool>> {
        let mut holders = vec![None; crate::router::NUM_SLOTS];
        // The slot list before the node table (lock order).
        if !self.has_default_slots() {
            for &(s, e) in self.my_slots.read().iter() {
                holders[s as usize..=e as usize].fill(Some(true));
            }
        }
        for n in self.nodes.read().values() {
            for &(s, e) in &n.slots {
                for h in &mut holders[s as usize..=e as usize] {
                    h.get_or_insert(false);
                }
            }
        }
        holders
    }

    /// Redis's checks for CLUSTER ADDSLOTS / DELSLOTS (and the ranges),
    /// all before any change: a slot named twice, a slot to add that some
    /// node holds already ("busy": two owners of one slot), a slot to
    /// delete that nobody holds.
    fn check_slot_args(&self, slots: &[u16], adding: bool) -> Result<(), String> {
        let mut seen = vec![false; crate::router::NUM_SLOTS];
        for &s in slots {
            if std::mem::replace(&mut seen[s as usize], true) {
                return Err(format!("ERR Slot {s} specified multiple times"));
            }
        }
        let holders = self.slot_holders();
        for &s in slots {
            match (adding, holders[s as usize]) {
                (true, Some(_)) => return Err(format!("ERR Slot {s} is already busy")),
                (false, None) if !self.has_default_slots() => {
                    return Err(format!("ERR Slot {s} is already unassigned"));
                }
                _ => {}
            }
        }
        Ok(())
    }

    pub fn cluster_addslots(&self, slots: &[u16]) -> Result<(), String> {
        if let Some(&s) = slots
            .iter()
            .find(|&&s| s >= crate::router::NUM_SLOTS as u16)
        {
            return Err(format!("ERR Slot {s} out of range"));
        }
        self.check_slot_args(slots, true)?;
        {
            let mut my_slots = self.my_slots.write();
            self.end_default_slots(&mut my_slots);
            for &s in slots {
                my_slots.push((s, s));
            }
            compact_slots(&mut my_slots);
        }
        let _ = self.save_config();
        Ok(())
    }

    pub fn cluster_delslots(&self, slots: &[u16]) -> Result<(), String> {
        self.check_slot_args(slots, false)?;
        {
            let mut my_slots = self.my_slots.write();
            // The rest of the default slots are now assigned to us.
            self.slots_default.store(false, Ordering::Release);
            remove_slots(&mut my_slots, slots);
        }
        self.unblock_lost_slots(slots);
        let _ = self.save_config();
        Ok(())
    }

    fn expand_ranges(ranges: &[(u16, u16)]) -> Result<Vec<u16>, String> {
        let mut slots = Vec::new();
        for &(start, end) in ranges {
            if start > end || end >= crate::router::NUM_SLOTS as u16 {
                return Err(format!("ERR Invalid slot range {start}-{end}"));
            }
            slots.extend(start..=end);
        }
        Ok(slots)
    }

    pub fn cluster_addslotsrange(&self, ranges: &[(u16, u16)]) -> Result<(), String> {
        self.cluster_addslots(&Self::expand_ranges(ranges)?)
    }

    pub fn cluster_delslotsrange(&self, ranges: &[(u16, u16)]) -> Result<(), String> {
        self.cluster_delslots(&Self::expand_ranges(ranges)?)
    }

    /// Bus addresses of every known peer.
    fn peer_bus_addrs(&self) -> Vec<SocketAddr> {
        let nodes = self.nodes.read();
        nodes
            .values()
            .filter_map(|n| format!("{}:{}", n.ip, n.cport).parse().ok())
            .collect()
    }

    pub fn broadcast_to_peers(&self, msg: &str) {
        for addr in self.peer_bus_addrs() {
            if let Ok(mut stream) = bus_dial(self.port, addr, Duration::from_millis(200)) {
                let _ = stream.write_all(msg.as_bytes());
            }
        }
    }

    pub fn cluster_check(&self) -> ClusterCheckReport {
        let is_cluster = self.cluster_enabled.load(Ordering::Relaxed);
        let num_shards = self.num_shards.load(Ordering::Relaxed).max(1);
        let mut slot_owners: HashMap<u16, Vec<String>> = HashMap::new();

        let my_id = self.my_id();
        let is_master = self.role.read().contains("master");
        if is_master {
            let my_slots = self.my_slots.read();
            for &(s, e) in my_slots.iter() {
                for slot in s..=e {
                    slot_owners.entry(slot).or_default().push(my_id.clone());
                }
            }
        }

        let nodes = self.nodes.read();
        let mut masters_count = usize::from(is_master);
        let mut replicas_count = usize::from(!is_master);

        if is_cluster && nodes.is_empty() && num_shards > 1 {
            masters_count = num_shards;
            for s in 1..num_shards {
                let peer_start = (s * crate::router::NUM_SLOTS / num_shards) as u16;
                let peer_end = if s == num_shards - 1 {
                    16383
                } else {
                    ((s + 1) * crate::router::NUM_SLOTS / num_shards - 1) as u16
                };
                let peer_id = format!("{:040x}", s + 1);
                for slot in peer_start..=peer_end {
                    slot_owners.entry(slot).or_default().push(peer_id.clone());
                }
            }
        } else {
            for node in nodes.values() {
                if node.is_master() {
                    masters_count += 1;
                    for &(s, e) in &node.slots {
                        for slot in s..=e {
                            slot_owners.entry(slot).or_default().push(node.id.clone());
                        }
                    }
                } else {
                    replicas_count += 1;
                }
            }
        }

        let mut open_slots = Vec::new();
        let mut duplicate_slots = Vec::new();
        let mut total_assigned = 0;

        for slot in 0..crate::router::NUM_SLOTS as u16 {
            match slot_owners.get(&slot) {
                None => open_slots.push(slot),
                Some(owners) => {
                    total_assigned += 1;
                    if owners.len() > 1 {
                        duplicate_slots.push(slot);
                    }
                }
            }
        }

        let mut migrating_slots = Vec::new();
        let mut importing_slots = Vec::new();
        {
            let states = self.slot_states.read();
            for (&slot, (state, target)) in states.iter() {
                if state == "migrating" {
                    migrating_slots.push((slot, target.clone()));
                } else if state == "importing" {
                    importing_slots.push((slot, target.clone()));
                }
            }
        }

        let ok = open_slots.is_empty() && duplicate_slots.is_empty();

        ClusterCheckReport {
            ok,
            masters: masters_count,
            replicas: replicas_count,
            total_slots_assigned: total_assigned,
            open_slots,
            duplicate_slots,
            migrating_slots,
            importing_slots,
        }
    }

    pub fn compute_rebalance_plan(
        &self,
        options: &RebalanceOptions,
    ) -> Result<Vec<SlotMigrationPlan>, String> {
        struct Master {
            id: String,
            addr: String,
            port: u16,
            slots: Vec<u16>,
        }

        let mut masters = Vec::new();
        let my_id = self.my_id();
        let my_addr = format!("{}:{}", self.my_ip(), self.my_port());
        let my_slots: Vec<u16> = {
            let ranges = self.my_slots.read();
            let mut s = Vec::new();
            for &(start, end) in ranges.iter() {
                for slot in start..=end {
                    s.push(slot);
                }
            }
            s
        };

        if self.role.read().contains("master") {
            masters.push(Master {
                id: my_id.clone(),
                addr: my_addr,
                port: self.my_port(),
                slots: my_slots,
            });
        }

        {
            let nodes = self.nodes.read();
            for n in nodes.values() {
                if n.is_master() && n.id != my_id {
                    let mut s = Vec::new();
                    for &(start, end) in &n.slots {
                        for slot in start..=end {
                            s.push(slot);
                        }
                    }
                    masters.push(Master {
                        id: n.id.clone(),
                        addr: format!("{}:{}", n.ip, n.port),
                        port: n.port,
                        slots: s,
                    });
                }
            }
        }

        if masters.is_empty() {
            return Err("No master nodes found in cluster".to_string());
        }

        // Targeted rebalance to a specific node:
        if let Some((ref target_host, target_port, opt_slots)) = options.target_host_port {
            // By address; by port alone only when no other master shares it
            // (nodes on different hosts commonly do).
            let target_addr_str = format!("{}:{}", target_host, target_port);
            let target_idx = masters
                .iter()
                .position(|m| m.addr == target_addr_str)
                .or_else(|| {
                    let mut same_port = masters
                        .iter()
                        .enumerate()
                        .filter(|(_, m)| m.port == target_port);
                    match (same_port.next(), same_port.next()) {
                        (Some((i, _)), None) => Some(i),
                        _ => None,
                    }
                });
            let (target_node_id, target_addr) = match target_idx {
                Some(idx) => (masters[idx].id.clone(), masters[idx].addr.clone()),
                None => (
                    generate_node_id(target_port),
                    format!("{}:{}", target_host, target_port),
                ),
            };

            let num_slots = opt_slots.unwrap_or(1);
            let mut plans = Vec::new();

            let donor_idx = if target_idx.is_some_and(|idx| masters[idx].id == my_id) {
                masters
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| Some(*i) != target_idx)
                    .max_by_key(|(_, m)| m.slots.len())
                    .map(|(i, _)| i)
            } else {
                masters.iter().position(|m| m.id == my_id).or(Some(0))
            };

            if let Some(d_idx) = donor_idx {
                let donor = &mut masters[d_idx];
                let to_take = num_slots.min(donor.slots.len());

                for _ in 0..to_take {
                    if let Some(slot) = donor.slots.pop() {
                        plans.push(SlotMigrationPlan {
                            slot,
                            source_node_id: donor.id.clone(),
                            source_addr: donor.addr.clone(),
                            target_node_id: target_node_id.clone(),
                            target_addr: target_addr.clone(),
                        });
                    }
                }
            }
            return Ok(plans);
        }

        if masters.len() <= 1 {
            return Ok(Vec::new());
        }

        // Auto / Weighted rebalance across all masters:
        let num_m = masters.len();
        let weights: Vec<f64> = masters
            .iter()
            .map(|m| options.weights.get(&m.id).copied().unwrap_or(1.0).max(0.01))
            .collect();
        let total_weight: f64 = weights.iter().sum();

        let mut target_slots: Vec<usize> = weights
            .iter()
            .map(|&w| ((w / total_weight) * crate::router::NUM_SLOTS as f64).floor() as usize)
            .collect();
        let allocated: usize = target_slots.iter().sum();
        let mut remainder = crate::router::NUM_SLOTS.saturating_sub(allocated);

        let mut remainders: Vec<(usize, f64)> = weights
            .iter()
            .enumerate()
            .map(|(i, &w)| {
                let exact = (w / total_weight) * crate::router::NUM_SLOTS as f64;
                (i, exact - exact.floor())
            })
            .collect();
        remainders.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));
        for &(i, _) in &remainders {
            if remainder == 0 {
                break;
            }
            target_slots[i] += 1;
            remainder -= 1;
        }

        let avg_slots = crate::router::NUM_SLOTS as f64 / num_m as f64;
        let threshold_slots = ((options.threshold / 100.0) * avg_slots).ceil() as isize;

        let mut deltas: Vec<isize> = masters
            .iter()
            .enumerate()
            .map(|(i, m)| (m.slots.len() as isize) - (target_slots[i] as isize))
            .collect();

        if deltas.iter().all(|&d| d.abs() <= threshold_slots) {
            return Ok(Vec::new());
        }

        let mut plans = Vec::new();

        loop {
            let donor_idx = deltas
                .iter()
                .enumerate()
                .filter(|(_, d)| **d > 0)
                .max_by_key(|(_, d)| **d)
                .map(|(i, _)| i);
            let receiver_idx = deltas
                .iter()
                .enumerate()
                .filter(|(_, d)| **d < 0)
                .min_by_key(|(_, d)| **d)
                .map(|(i, _)| i);

            match (donor_idx, receiver_idx) {
                (Some(d), Some(r)) => {
                    let to_move = (deltas[d] as usize).min((-deltas[r]) as usize);
                    if to_move == 0 {
                        break;
                    }
                    let target_id = masters[r].id.clone();
                    let target_addr = masters[r].addr.clone();
                    let source_id = masters[d].id.clone();
                    let source_addr = masters[d].addr.clone();

                    for _ in 0..to_move {
                        if let Some(slot) = masters[d].slots.pop() {
                            plans.push(SlotMigrationPlan {
                                slot,
                                source_node_id: source_id.clone(),
                                source_addr: source_addr.clone(),
                                target_node_id: target_id.clone(),
                                target_addr: target_addr.clone(),
                            });
                        }
                    }

                    deltas[d] -= to_move as isize;
                    deltas[r] += to_move as isize;
                }
                _ => break,
            }
        }

        Ok(plans)
    }

    pub fn compute_reshard_plan(
        &self,
        target_node_id: &str,
        source_node_id: &str,
        num_slots: usize,
    ) -> Result<Vec<SlotMigrationPlan>, String> {
        let my_id = self.my_id();
        let (source_addr, mut source_slots) = if source_node_id == my_id {
            let ranges = self.my_slots.read();
            let mut s = Vec::new();
            for &(start, end) in ranges.iter() {
                for slot in start..=end {
                    s.push(slot);
                }
            }
            (format!("{}:{}", self.my_ip(), self.my_port()), s)
        } else {
            let nodes = self.nodes.read();
            let node = nodes
                .get(source_node_id)
                .ok_or_else(|| format!("Source node {} not found", source_node_id))?;
            let mut s = Vec::new();
            for &(start, end) in &node.slots {
                for slot in start..=end {
                    s.push(slot);
                }
            }
            (format!("{}:{}", node.ip, node.port), s)
        };

        let target_addr = if target_node_id == my_id {
            format!("{}:{}", self.my_ip(), self.my_port())
        } else {
            let nodes = self.nodes.read();
            let node = nodes
                .get(target_node_id)
                .ok_or_else(|| format!("Target node {} not found", target_node_id))?;
            format!("{}:{}", node.ip, node.port)
        };

        let to_take = num_slots.min(source_slots.len());
        let mut plans = Vec::with_capacity(to_take);
        for _ in 0..to_take {
            if let Some(slot) = source_slots.pop() {
                plans.push(SlotMigrationPlan {
                    slot,
                    source_node_id: source_node_id.to_string(),
                    source_addr: source_addr.clone(),
                    target_node_id: target_node_id.to_string(),
                    target_addr: target_addr.clone(),
                });
            }
        }
        Ok(plans)
    }

    /// Logs why this replica can't fail over its failed master, at most
    /// every 10 s (the cluster tick retries all the time).
    fn log_cant_failover(&self, why: &str) {
        let now = now_ms();
        let last = self.cant_failover_logged_ms.load(Ordering::Relaxed);
        if now.saturating_sub(last) >= 10_000
            && self
                .cant_failover_logged_ms
                .compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
        {
            crate::log_warning!("Cluster: {}", why);
        }
    }

    pub fn start_election(&self) {
        let master_id = self.master_id.read().clone();
        if master_id == "-" || master_id.is_empty() {
            self.election_in_progress.store(false, Ordering::SeqCst);
            return;
        }

        let repl = crate::replication::get_replication_hub(self.port);
        // As Redis, not a replica whose data is too old (never heard from
        // this master counts as forever).
        let factor = self.replica_validity_factor.load(Ordering::Relaxed);
        if factor > 0 {
            let timeout = self.node_timeout_ms.load(Ordering::Relaxed);
            let mut age_ms = repl
                .master_data_age_secs()
                .map_or(u64::MAX, |s| s.saturating_mul(1000));
            if age_ms > timeout {
                age_ms -= timeout;
            }
            let ping_ms = crate::replication::REPL_PING_PERIOD
                .load(Ordering::Relaxed)
                .saturating_mul(1000);
            if age_ms > ping_ms.saturating_add(timeout.saturating_mul(factor)) {
                self.log_cant_failover(
                    "Currently unable to failover: Disconnected from master for longer than allowed. \
                     Please check the 'cluster-replica-validity-factor' configuration option.",
                );
                self.election_in_progress.store(false, Ordering::SeqCst);
                return;
            }
        }
        // A replica that never got its master's data must not take over:
        // it would serve the slots empty (or with another shard's keys).
        if !repl.holds_master_data() {
            self.log_cant_failover(&format!(
                "master {master_id} failed but I hold none of its data: not taking over"
            ));
            self.election_in_progress.store(false, Ordering::SeqCst);
            return;
        }
        // Like Redis, wait a little (500 ms plus up to 500 ms of jitter), so
        // the FAIL verdict spreads and replicas of the same master don't
        // split the votes of one epoch, plus a second per replica of it
        // holding more of its data than us, so the most up to date one
        // normally runs first and wins.
        let offset = self.my_repl_offset();
        let rank = self.election_rank(&master_id, offset);
        let delay = 500 + random_below(500) + rank as u64 * 1000;
        crate::log_notice!(
            "Start of election delayed for {} milliseconds (rank #{}, offset {}).",
            delay,
            rank,
            offset
        );
        std::thread::sleep(Duration::from_millis(delay));
        let still_failed = self
            .nodes
            .read()
            .get(&master_id)
            .is_some_and(|m| m.fail == FailState::Fail);
        if !still_failed || *self.master_id.read() != master_id {
            self.election_in_progress.store(false, Ordering::SeqCst);
            return;
        }

        // Above every epoch we know of, the failed master's config epoch
        // included: a claim at that epoch ties the master's, and on a tie
        // the master keeps its slots everywhere (the cluster stayed down
        // until it came back, then took them back from us).
        let master_epoch = self
            .nodes
            .read()
            .get(&master_id)
            .map_or(0, |m| m.config_epoch);
        let req_epoch = self.current_epoch.load(Ordering::SeqCst).max(master_epoch) + 1;
        self.current_epoch.fetch_max(req_epoch, Ordering::SeqCst);

        // The voters vote, the failed master included in the count:
        // winning takes a majority of them. As in Redis they are the
        // masters serving slots, and a replica gets no vote of its own (it
        // used to count itself, so with 3 masters one ACK was enough).
        // With `replicas_vote` every node is a voter, this one too: it
        // votes for itself (and so for no rival in this epoch).
        let (masters, total_masters, self_vote): (Vec<(String, u16)>, usize, bool) = {
            let nodes = self.nodes.read();
            let rv = self.replicas_vote(false, &nodes);
            let voters = || {
                nodes
                    .values()
                    .filter(|n| n.id == master_id || is_voter(n, rv))
            };
            let alive = voters()
                .filter(|n| n.fail != FailState::Fail && n.id != master_id)
                .map(|n| (n.ip.clone(), n.cport))
                .collect();
            (alive, voters().count() + usize::from(rv), rv)
        };

        let mut votes = 0;
        if self_vote && self.last_vote_epoch.load(Ordering::SeqCst) < req_epoch {
            self.last_vote_epoch.store(req_epoch, Ordering::SeqCst);
            votes += 1;
        }

        for (ip, cport) in &masters {
            if let Some(parsed) = peer_addr(ip, *cport)
                && let Ok(mut stream) = bus_dial(self.port, parsed, Duration::from_millis(500))
            {
                let _ = stream.set_read_timeout(Some(Duration::from_millis(1000)));
                let _ = stream.set_write_timeout(Some(Duration::from_millis(1000)));
                // Our offset of the master's data last: a replica voting
                // refuses a candidate that holds less of it than itself.
                let req = format!(
                    "FAILOVER_AUTH_REQUEST {} {} {} {}\r\n",
                    self.my_id(),
                    req_epoch,
                    master_id,
                    offset
                );
                if stream.write_all(req.as_bytes()).is_ok() {
                    let mut buf = [0u8; 128];
                    if let Ok(n) = stream.read(&mut buf) {
                        let resp = String::from_utf8_lossy(&buf[..n]);
                        if resp.starts_with("+FAILOVER_AUTH_ACK") {
                            votes += 1;
                        } else if let Some(e) = resp
                            .split_whitespace()
                            .find_map(|t| t.strip_prefix("epoch=")?.parse::<u64>().ok())
                        {
                            // Refused for a stale epoch: the next try asks
                            // for one above what the voter knows.
                            self.current_epoch.fetch_max(e, Ordering::SeqCst);
                        }
                    }
                }
            }
        }

        let majority = (total_masters / 2) + 1;
        // While the votes came in, another replica of the same master may
        // have won (its FAILOVER_ANNOUNCE took the master's slots, and we
        // now follow it). Promoting ourselves then would leave a master
        // with no slots that still replicates the winner.
        let superseded = *self.master_id.read() != master_id
            || self
                .nodes
                .read()
                .get(&master_id)
                .is_none_or(|m| m.slots.is_empty());
        if votes >= majority && superseded {
            crate::log_notice!(
                "Cluster: won the election for epoch {} but {} was failed over meanwhile: staying a replica",
                req_epoch,
                master_id
            );
        } else if votes >= majority {
            // Won the election! End the link to the dead master and become
            // a replication master first, so whoever sees us serving the
            // slots (CLUSTER NODES/SLOTS) also finds us a master.
            let repl = crate::replication::get_replication_hub(self.port);
            repl.stop_sync_and_wait_blocking(Duration::from_secs(5));
            repl.make_master();
            let my_id = self.my_id();
            *self.role.write() = "master".to_string();
            *self.master_id.write() = "-".to_string();
            self.config_epoch.store(req_epoch, Ordering::SeqCst);

            // Inherit old master's slots
            let mut inherited = Vec::new();
            {
                let mut nodes = self.nodes.write();
                if let Some(m) = nodes.get_mut(&master_id) {
                    inherited = std::mem::take(&mut m.slots);
                    // The old master is down; when it returns it is our replica.
                    m.flags = "slave".to_string();
                    m.master_id = my_id.clone();
                }
            }
            if !inherited.is_empty() {
                *self.my_slots.write() = inherited.clone();
            }

            // Announce failover to all peers
            let mut slots_repr = String::new();
            for (s, e) in &inherited {
                slots_repr.push_str(&format!("{}-{},", s, e));
            }
            if slots_repr.ends_with(',') {
                slots_repr.pop();
            }
            let announce = format!(
                "FAILOVER_ANNOUNCE {} {} {}\r\n",
                my_id, req_epoch, slots_repr
            );
            self.broadcast_to_peers(&announce);
            // Serving the slots now: the cluster is ok here at once, as in
            // Redis, not at the next tick (keys got CLUSTERDOWN meanwhile).
            update_cluster_state(self, now_ms());
        } else {
            // Lost (another replica of the same master got the votes of
            // this epoch): back off a random while before running again,
            // so two replicas don't keep splitting every epoch.
            std::thread::sleep(Duration::from_millis(1000 + random_below(1000)));
        }

        self.election_in_progress.store(false, Ordering::SeqCst);
    }

    pub fn cluster_reset(&self, hard: bool) -> Result<(), String> {
        self.nodes.write().clear();
        self.pfail_reports.write().clear();
        if hard {
            let new_id = generate_node_id(self.port);
            *self.my_id.write() = new_id;
            self.current_epoch.store(1, Ordering::SeqCst);
            self.config_epoch.store(0, Ordering::SeqCst);
            *self.role.write() = "master".to_string();
            *self.master_id.write() = "-".to_string();
            self.my_slots.write().clear();
        }
        let _ = self.save_config();
        Ok(())
    }

    pub fn dfly_cluster_config(&self, config_json: &str) -> Result<(), String> {
        let val: serde_json::Value = serde_json::from_str(config_json)
            .map_err(|e| format!("ERR Invalid JSON configuration: {}", e))?;

        let mut new_slots = Vec::new();
        let my_id = self.my_id();

        if let Some(arr) = val.as_array() {
            for item in arr {
                let node_id = item
                    .get("master_id")
                    .or_else(|| item.get("id"))
                    .and_then(|v| v.as_str())
                    .unwrap_or("");
                let is_me = node_id == my_id || node_id.is_empty();
                if let Some(ranges) = item.get("slot_ranges").and_then(|r| r.as_array()) {
                    for r in ranges {
                        if let Some(pair) = r.as_array() {
                            if pair.len() == 2
                                && let (Some(s), Some(e)) = (pair[0].as_u64(), pair[1].as_u64())
                                && is_me
                            {
                                new_slots.push((s as u16, e as u16));
                            }
                        } else if let Some(obj) = r.as_object()
                            && let (Some(s), Some(e)) = (
                                obj.get("start").and_then(|v| v.as_u64()),
                                obj.get("end").and_then(|v| v.as_u64()),
                            )
                            && is_me
                        {
                            new_slots.push((s as u16, e as u16));
                        }
                    }
                }
            }
        } else if let Some(obj) = val.as_object()
            && let Some(ranges) = obj.get("slot_ranges").and_then(|r| r.as_array())
        {
            for r in ranges {
                if let Some(pair) = r.as_array() {
                    if pair.len() == 2
                        && let (Some(s), Some(e)) = (pair[0].as_u64(), pair[1].as_u64())
                    {
                        new_slots.push((s as u16, e as u16));
                    }
                } else if let Some(obj) = r.as_object()
                    && let (Some(s), Some(e)) = (
                        obj.get("start").and_then(|v| v.as_u64()),
                        obj.get("end").and_then(|v| v.as_u64()),
                    )
                {
                    new_slots.push((s as u16, e as u16));
                }
            }
        }

        if !new_slots.is_empty() {
            compact_slots(&mut new_slots);
            *self.my_slots.write() = new_slots;
        }

        Ok(())
    }

    pub fn dfly_slot_migration_status(&self, out: &mut Vec<u8>) {
        let mig = self.active_migration.read();
        match &*mig {
            None => {
                out.extend_from_slice(
                    b"*4\r\n$5\r\nstate\r\n$4\r\nIDLE\r\n$10\r\nmigrations\r\n*0\r\n",
                );
            }
            Some(m) => {
                out.extend_from_slice(b"*6\r\n");
                out.extend_from_slice(b"$5\r\nstate\r\n");
                crate::connection::write_resp_bulk(out, m.state.as_bytes());
                out.extend_from_slice(b"$9\r\nsource_id\r\n");
                crate::connection::write_resp_bulk(out, m.source_id.as_bytes());
                out.extend_from_slice(b"$13\r\nkeys_migrated\r\n");
                out.extend_from_slice(format!(":{}\r\n", m.keys_migrated).as_bytes());
            }
        }
    }

    pub fn dfly_migrate_init(&self, source_id: &str, num_shards: usize, slots: &[(u16, u16)]) {
        *self.active_migration.write() = Some(ActiveMigration {
            state: "MIGRATING".to_string(),
            source_id: source_id.to_string(),
            num_shards,
            slots: slots.to_vec(),
            keys_migrated: 0,
        });
    }

    pub fn dfly_migrate_flow(&self, _source_id: &str, flow_id: u64) {
        if let Some(ref mut m) = *self.active_migration.write() {
            m.state = "SYNCING".to_string();
            m.keys_migrated += flow_id.max(1);
        }
    }

    pub fn dfly_migrate_ack(&self, _flow_id: u64) {
        *self.active_migration.write() = None;
    }
}

/// Encodes slot ranges as the bus does: `0-100,200-300`.
/// Whether a nodes.conf entry is the single-node view of one of our own
/// shards: `{:040x}` of the shard number + 1, at our port + shard.
fn is_own_shard_pseudo_node(my_port: u16, id: &str, port: u16) -> bool {
    port > my_port && port - my_port < 1024 && id == format!("{:040x}", port - my_port + 1)
}

fn slots_repr(slots: &[(u16, u16)]) -> String {
    slots
        .iter()
        .map(|(s, e)| format!("{}-{}", s, e))
        .collect::<Vec<_>>()
        .join(",")
}

pub fn compact_slots(slots: &mut Vec<(u16, u16)>) {
    if slots.is_empty() {
        return;
    }
    slots.sort_by_key(|&(s, _)| s);
    let mut merged = Vec::new();
    let mut curr = slots[0];
    for &(s, e) in &slots[1..] {
        if s <= curr.1.saturating_add(1) {
            curr.1 = curr.1.max(e);
        } else {
            merged.push(curr);
            curr = (s, e);
        }
    }
    merged.push(curr);
    *slots = merged;
}

pub fn remove_slots(slots: &mut Vec<(u16, u16)>, to_remove: &[u16]) {
    let remove_set: std::collections::HashSet<u16> = to_remove.iter().copied().collect();
    let mut new_individual = Vec::new();
    for &(s, e) in slots.iter() {
        for slot in s..=e {
            if !remove_set.contains(&slot) {
                new_individual.push(slot);
            }
        }
    }
    let mut new_ranges = Vec::new();
    for slot in new_individual {
        new_ranges.push((slot, slot));
    }
    compact_slots(&mut new_ranges);
    *slots = new_ranges;
}

pub fn start_cluster_bus(port: u16) {
    let hub = get_cluster_hub(port);
    if hub.bus_running.swap(true, Ordering::SeqCst) {
        return;
    }

    let cport = port + 10000;
    if hub.tls.load(Ordering::Relaxed) && crate::tls::active_tls_server_config(port).is_none() {
        crate::log_warning!(
            "[ClusterBus {}] tls-cluster is on but tls-cert-file/tls-key-file are not set: \
             the bus will refuse every peer",
            cport
        );
    }
    let (cancel_tx, cancel_rx) = flume::bounded(1);
    *hub.cancel_bus.write() = Some(cancel_tx);

    let hub_clone = hub.clone();
    std::thread::Builder::new()
        .name(format!("cluster-bus-{}", cport))
        .spawn(move || {
            // Same interfaces as the client port (`bind`), never a blanket 0.0.0.0.
            let listeners: Vec<TcpListener> =
                match crate::netsec::bind_all(&crate::netsec::bind_addrs(port), cport, 128) {
                    Ok(v) => v.into_iter().map(|(_, l)| l).collect(),
                    Err(e) => {
                        crate::log_warning!("[ClusterBus {}] {}", cport, e);
                        return;
                    }
                };

            // Heartbeats on a thread of their own: a tick waits on peers, and
            // accepting must never wait behind it. Queued PINGs used to be
            // read seconds late, so a dead node kept "talking" and live ones
            // looked silent.
            let tick_hub = hub_clone.clone();
            let tick_cancel = cancel_rx.clone();
            std::thread::Builder::new()
                .name(format!("cluster-tick-{}", cport))
                .spawn(move || {
                    while tick_cancel.is_empty() {
                        let started = std::time::Instant::now();
                        cluster_bus_tick(&tick_hub);
                        std::thread::sleep(
                            Duration::from_millis(500).saturating_sub(started.elapsed()),
                        );
                    }
                })
                .expect("Failed to spawn cluster tick thread");

            let open_conns = Arc::new(std::sync::atomic::AtomicUsize::new(0));

            while cancel_rx.is_empty() {
                // Accept every pending cluster bus connection.
                let mut accepted_any = false;
                for listener in &listeners {
                    while let Ok((stream, _)) = listener.accept() {
                        accepted_any = true;
                        if open_conns.fetch_add(1, Ordering::AcqRel) >= MAX_BUS_CONNS {
                            open_conns.fetch_sub(1, Ordering::AcqRel);
                            continue;
                        }
                        let _ = stream.set_nonblocking(false);
                        let hub_for_conn = hub_clone.clone();
                        let open_conns = open_conns.clone();
                        std::thread::spawn(move || {
                            let _ = stream.set_read_timeout(Some(Duration::from_millis(500)));
                            let _ = stream.set_write_timeout(Some(Duration::from_millis(500)));
                            handle_cluster_bus_conn(stream, &hub_for_conn);
                            open_conns.fetch_sub(1, Ordering::AcqRel);
                        });
                    }
                }
                if !accepted_any {
                    std::thread::sleep(Duration::from_millis(5));
                }
            }
        })
        .expect("Failed to spawn cluster bus thread");
}

/// Longest cluster-bus frame (one line) accepted. A gossip section listing
/// `MAX_CLUSTER_NODES` peers fits; a longer line drops the connection.
const MAX_BUS_LINE: usize = 1 << 20;

/// Peers learned through MEET or gossip beyond this many are ignored (Redis
/// Cluster is designed for up to 1000 nodes), so a peer cannot grow the node
/// table, or the per-tick PING fan-out over it, without bound.
pub const MAX_CLUSTER_NODES: usize = 1000;

/// How long a forgotten node stays out of gossip (Redis: 60 seconds).
const FORGET_TTL_MS: u64 = 60_000;

/// Concurrent inbound cluster-bus connections; each one holds a thread.
const MAX_BUS_CONNS: usize = 256;

/// Parses a peer's `start-end,start-end` slot list. Ranges that are reversed
/// or reach past slot 16383 are dropped and the rest are merged, so a node
/// never holds more than the 16384 real slots however long the list is.
pub fn parse_slot_ranges(repr: &str) -> Vec<(u16, u16)> {
    let mut ranges: Vec<(u16, u16)> = repr
        .split(',')
        .filter_map(|r| {
            let (s, e) = r.split_once('-')?;
            let (s, e) = (s.parse::<u16>().ok()?, e.parse::<u16>().ok()?);
            (s <= e && e < crate::router::NUM_SLOTS as u16).then_some((s, e))
        })
        .collect();
    compact_slots(&mut ranges);
    ranges
}

/// The cluster-bus port of a node whose client port is `port`, if it has one.
fn bus_port(port: u16) -> Option<u16> {
    port.checked_add(10000).filter(|_| port != 0)
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn pong_reply(hub: &ClusterHub) -> String {
    // Before the slots, as in `ClusterHub::ping_frame`.
    let my_epoch = hub.config_epoch.load(Ordering::SeqCst);
    let role = hub.role.read().clone();
    let my_slots = hub.announced_slots();
    let mut slots_repr = String::new();
    for (s, e) in my_slots {
        slots_repr.push_str(&format!("{}-{},", s, e));
    }
    if slots_repr.ends_with(',') {
        slots_repr.pop();
    }
    format!(
        "+PONG {} {} {} {} {}\r\n",
        hub.my_id(),
        my_epoch,
        role,
        slots_repr,
        hub.announce_tokens()
    )
}

/// `ip` with an IPv4-mapped IPv6 address (`::ffff:a.b.c.d`, as a dual-stack
/// socket reports IPv4 peers) turned back into IPv4.
pub fn canonical_ip(ip: std::net::IpAddr) -> std::net::IpAddr {
    match ip {
        std::net::IpAddr::V6(v6) => v6
            .to_ipv4_mapped()
            .map_or(std::net::IpAddr::V6(v6), std::net::IpAddr::V4),
        v4 => v4,
    }
}

/// The address to record for a peer whose MEET says `frame_ip`, arriving
/// from `from` (the TCP peer of the bus connection). The frame's address is
/// what the peer announces or learned; one that is missing, a wildcard or
/// the 127.0.0.1 default (a peer that knows no better) gives way to the
/// address the connection came from, as Redis takes a peer's IP from its
/// link when the header carries none.
fn meet_peer_ip(frame_ip: &str, from: Option<std::net::IpAddr>) -> String {
    let defaulted = frame_ip.parse::<std::net::IpAddr>().map_or(true, |ip| {
        ip.is_unspecified() || ip == std::net::Ipv4Addr::LOCALHOST
    });
    match from.map(canonical_ip) {
        Some(from) if defaulted && !from.is_unspecified() => from.to_string(),
        _ => frame_ip.to_string(),
    }
}

/// Opens a cluster-bus connection to `addr`, from this node's first
/// specific `bind` address of the same family if it has one (Redis does the
/// same), so the peer sees the address we listen on, not whatever the
/// kernel picks (another interface, or 127.0.0.1 for a node bound to
/// another loopback address).
fn bus_connect(
    port: u16,
    addr: std::net::SocketAddr,
    timeout: Duration,
) -> std::io::Result<TcpStream> {
    let source = crate::netsec::bind_addrs(port)
        .into_iter()
        .map(|b| b.ip)
        .find(|ip| !ip.is_unspecified() && ip.is_ipv4() == addr.is_ipv4());
    let Some(source) = source else {
        return TcpStream::connect_timeout(&addr, timeout);
    };
    let socket = socket2::Socket::new(
        socket2::Domain::for_address(addr),
        socket2::Type::STREAM,
        Some(socket2::Protocol::TCP),
    )?;
    socket.bind(&std::net::SocketAddr::new(source, 0).into())?;
    socket.connect_timeout(&addr.into(), timeout)?;
    Ok(socket.into())
}

/// A cluster-bus connection: plain TCP, or TLS (`tls-cluster yes`) as the
/// dialing side or the accepting side.
pub enum BusConn {
    Plain(TcpStream),
    Client(Box<rustls::StreamOwned<rustls::ClientConnection, TcpStream>>),
    Server(Box<rustls::StreamOwned<rustls::ServerConnection, TcpStream>>),
}

impl BusConn {
    fn tcp(&self) -> &TcpStream {
        match self {
            BusConn::Plain(s) => s,
            BusConn::Client(s) => &s.sock,
            BusConn::Server(s) => &s.sock,
        }
    }

    pub fn set_read_timeout(&self, d: Option<Duration>) -> std::io::Result<()> {
        self.tcp().set_read_timeout(d)
    }

    pub fn set_write_timeout(&self, d: Option<Duration>) -> std::io::Result<()> {
        self.tcp().set_write_timeout(d)
    }

    pub fn local_addr(&self) -> std::io::Result<SocketAddr> {
        self.tcp().local_addr()
    }

    pub fn peer_addr(&self) -> std::io::Result<SocketAddr> {
        self.tcp().peer_addr()
    }
}

impl Read for BusConn {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        match self {
            BusConn::Plain(s) => s.read(buf),
            BusConn::Client(s) => s.read(buf),
            BusConn::Server(s) => s.read(buf),
        }
    }
}

impl Write for BusConn {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        match self {
            BusConn::Plain(s) => s.write(buf),
            BusConn::Client(s) => s.write(buf),
            BusConn::Server(s) => s.write(buf),
        }
    }

    fn flush(&mut self) -> std::io::Result<()> {
        match self {
            BusConn::Plain(s) => s.flush(),
            BusConn::Client(s) => s.flush(),
            BusConn::Server(s) => s.flush(),
        }
    }
}

/// The TLS client config for this server's outbound bus connections when
/// `tls-cluster` is on (rebuilt from the configured files each call: bus
/// connections are short-lived and infrequent).
fn bus_tls_client(port: u16) -> std::io::Result<Option<Arc<rustls::ClientConfig>>> {
    if !get_cluster_hub(port).tls.load(Ordering::Relaxed) {
        return Ok(None);
    }
    crate::tls::get_tls_runtime(port)
        .read()
        .cluster_client_config()
        .map(Some)
        .map_err(std::io::Error::other)
}

/// Opens a cluster-bus connection to `addr` (see [`bus_connect`]), over TLS
/// when `tls-cluster` is on: the handshake completes within `timeout`.
pub fn bus_dial(port: u16, addr: SocketAddr, timeout: Duration) -> std::io::Result<BusConn> {
    let stream = bus_connect(port, addr, timeout)?;
    let Some(config) = bus_tls_client(port)? else {
        return Ok(BusConn::Plain(stream));
    };
    stream.set_read_timeout(Some(timeout))?;
    stream.set_write_timeout(Some(timeout))?;
    let name = rustls::pki_types::ServerName::IpAddress(canonical_ip(addr.ip()).into());
    let mut conn = rustls::ClientConnection::new(config, name).map_err(std::io::Error::other)?;
    let mut stream = stream;
    while conn.is_handshaking() {
        conn.complete_io(&mut stream)?;
    }
    Ok(BusConn::Client(Box::new(rustls::StreamOwned::new(
        conn, stream,
    ))))
}

/// Wraps an accepted bus connection in TLS when `tls-cluster` is on, using
/// the server's TLS config (so `tls-auth-clients yes` requires peers to
/// present a certificate the CA signed). A peer that fails the handshake
/// (plaintext frames included) is refused.
fn bus_accept(port: u16, stream: TcpStream) -> std::io::Result<BusConn> {
    if !get_cluster_hub(port).tls.load(Ordering::Relaxed) {
        return Ok(BusConn::Plain(stream));
    }
    let Some(config) = crate::tls::active_tls_server_config(port) else {
        return Err(std::io::Error::other(
            "tls-cluster is on but TLS is not configured",
        ));
    };
    let mut conn = rustls::ServerConnection::new(config).map_err(std::io::Error::other)?;
    let mut stream = stream;
    while conn.is_handshaking() {
        conn.complete_io(&mut stream)?;
    }
    Ok(BusConn::Server(Box::new(rustls::StreamOwned::new(
        conn, stream,
    ))))
}

/// Sends `frame` to the bus at `addr` and returns the first reply read,
/// off the shard thread when TLS is on (its handshake blocks); plain
/// connections stay on the async runtime.
async fn bus_exchange_async(
    port: u16,
    addr: SocketAddr,
    frame: String,
    timeout: Duration,
) -> Option<String> {
    use monoio::io::{AsyncReadRent, AsyncWriteRentExt};
    if !get_cluster_hub(port).tls.load(Ordering::Relaxed) {
        let exchange = async {
            let mut stream = monoio::net::TcpStream::connect(addr).await.ok()?;
            let (res, _) = stream.write_all(frame.into_bytes()).await;
            res.ok()?;
            let (res, buf) = stream.read(Vec::with_capacity(512)).await;
            res.ok()?;
            Some(String::from_utf8_lossy(&buf).into_owned())
        };
        return monoio::time::timeout(timeout, exchange)
            .await
            .ok()
            .flatten();
    }
    let (tx, rx) = flume::bounded(1);
    std::thread::spawn(move || {
        let reply = (|| {
            let mut conn = bus_dial(port, addr, timeout).ok()?;
            conn.set_read_timeout(Some(timeout)).ok()?;
            conn.write_all(frame.as_bytes()).ok()?;
            let mut buf = vec![0u8; 512];
            let n = conn.read(&mut buf).ok()?;
            Some(String::from_utf8_lossy(&buf[..n]).into_owned())
        })();
        let _ = tx.send(reply);
    });
    rx.recv_async().await.ok().flatten()
}

/// Whether `ip` may be announced or taken from a peer's announcement: an IP
/// address (as `cluster-announce-ip` requires in Redis).
pub fn valid_announced_ip(ip: &str) -> bool {
    match ip.parse::<std::net::IpAddr>() {
        Ok(ip) => !ip.is_unspecified(),
        // As in Redis 8, a hostname too (peers resolve it, see `peer_addr`).
        Err(_) => valid_hostname(ip),
    }
}

/// The cluster-bus address of a peer announced as `host` (an IP or, with
/// `cluster-announce-ip` set to one, a hostname) on `cport`. IPv6 needs
/// brackets in "host:port", which formatting the two together lacked, so
/// such a peer was never reached. A hostname resolves through the system
/// resolver, cached for a few seconds: the heartbeat dials every peer
/// each tick.
pub fn peer_addr(host: &str, cport: u16) -> Option<SocketAddr> {
    if let Ok(ip) = host.parse::<std::net::IpAddr>() {
        return Some(SocketAddr::new(ip, cport));
    }
    if !valid_hostname(host) || host.is_empty() {
        return None;
    }
    type Cache =
        parking_lot::Mutex<HashMap<(String, u16), (Option<SocketAddr>, std::time::Instant)>>;
    static CACHE: std::sync::LazyLock<Cache> = std::sync::LazyLock::new(Default::default);
    let key = (host.to_string(), cport);
    if let Some(&(addr, at)) = CACHE.lock().get(&key)
        && at.elapsed() < Duration::from_secs(5)
    {
        return addr;
    }
    use std::net::ToSocketAddrs;
    let addr = (host, cport)
        .to_socket_addrs()
        .ok()
        .and_then(|mut a| a.next());
    CACHE.lock().insert(key, (addr, std::time::Instant::now()));
    addr
}

/// Records what a peer's PING or PONG announced (see `announce_tokens`).
fn apply_announce(node: &mut ClusterNodeInfo, parts: &[&str]) {
    for p in parts {
        if let Some(n) = p.strip_prefix("shards=").and_then(|n| n.parse().ok()) {
            node.shards = n;
        } else if let Some(m) = p.strip_prefix("of=") {
            node.master_id = m.to_string();
        } else if let Some(ip) = p.strip_prefix("ip=").filter(|ip| valid_announced_ip(ip)) {
            node.ip = ip.to_string();
        } else if let Some(port) = p.strip_prefix("port=").and_then(|n| n.parse().ok())
            && port != 0
        {
            node.port = port;
        } else if let Some(cport) = p.strip_prefix("cport=").and_then(|n| n.parse().ok())
            && cport != 0
        {
            node.cport = cport;
        } else if let Some(h) = p.strip_prefix("hostname=").filter(|h| valid_hostname(h)) {
            node.hostname = h.to_string();
        } else if let Some(o) = p.strip_prefix("offset=").and_then(|o| o.parse().ok()) {
            node.repl_offset = o;
        } else if let Some(n) = p
            .strip_prefix("nodename=")
            .filter(|n| valid_human_nodename(n))
        {
            node.human_nodename = n.to_string();
        }
    }
    if node.is_master() {
        node.master_id = "-".to_string();
        node.repl_offset = 0;
    }
}

fn nodes_know(hub: &ClusterHub, id: &str) -> bool {
    hub.nodes.read().contains_key(id)
}

fn handle_cluster_bus_conn(stream: TcpStream, hub: &Arc<ClusterHub>) {
    let ends = stream.peer_addr().ok().zip(stream.local_addr().ok());
    let stream = match bus_accept(hub.port, stream) {
        Ok(s) => s,
        Err(e) => {
            crate::log_verbose!("[ClusterBus {}] refused a peer: {}", hub.cport, e);
            return;
        }
    };
    let mut reader = std::io::BufReader::new(stream);
    let mut line = Vec::new();
    loop {
        line.clear();
        match (&mut reader)
            .take(MAX_BUS_LINE as u64 + 1)
            .read_until(b'\n', &mut line)
        {
            Ok(0) | Err(_) => break,
            Ok(_) => {}
        }
        if line.len() > MAX_BUS_LINE {
            break;
        }
        if let Some(reply) =
            handle_cluster_bus_line_from(&String::from_utf8_lossy(&line), hub, ends)
            && reader.get_mut().write_all(reply.as_bytes()).is_err()
        {
            break;
        }
    }
}

/// Applies one cluster-bus frame from a peer and returns the reply to send, if any.
/// Public for the `cluster_bus` fuzz target: peers are unauthenticated, so
/// any bytes may arrive here.
#[doc(hidden)]
pub fn handle_cluster_bus_line(line: &str, hub: &ClusterHub) -> Option<String> {
    handle_cluster_bus_line_from(line, hub, None)
}

/// [`handle_cluster_bus_line`] for a frame that arrived over a connection
/// with these (peer, local) addresses: a MEET takes the peer's address from
/// it when the frame carries none (see `meet_peer_ip`), and teaches us our
/// own (see `ClusterHub::learn_my_ip`).
fn handle_cluster_bus_line_from(
    line: &str,
    hub: &ClusterHub,
    ends: Option<(SocketAddr, SocketAddr)>,
) -> Option<String> {
    let parts: Vec<&str> = line.split_whitespace().collect();
    let cmd = *parts.first()?;
    match cmd {
        "MEET" => {
            // MEET <ip> <port> <node_id> <epoch> <slots> [cport=<bus port>]
            if parts.len() < 4 {
                return None;
            }
            let peer_ip = meet_peer_ip(parts[1], ends.map(|(peer, _)| peer.ip()));
            let Some((peer_port, mut peer_cport)) = parts[2]
                .parse::<u16>()
                .ok()
                .and_then(|p| Some((p, bus_port(p)?)))
            else {
                return Some("-ERR invalid port\r\n".to_string());
            };
            // An announced bus port (`cluster-announce-bus-port`).
            if let Some(c) = parts
                .iter()
                .skip(5)
                .find_map(|p| p.strip_prefix("cport=")?.parse::<u16>().ok())
                .filter(|c| *c != 0)
            {
                peer_cport = c;
            }
            let peer_id = parts[3].to_string();
            if peer_id == hub.my_id() {
                // Our own MEET, sent to an address of ours.
                return Some(pong_reply(hub));
            }
            // Where the peer reached us: our address, unless announced.
            if let Some((_, local)) = ends {
                hub.learn_my_ip(local.ip());
            }
            let peer_epoch: u64 = if parts.len() >= 5 {
                parts[4].parse().unwrap_or(1)
            } else {
                1
            };
            let now = now_ms();
            let peer_slots = parts.get(5).map_or_else(Vec::new, |r| parse_slot_ranges(r));
            hub.leave_default_slots();

            {
                let mut nodes = hub.nodes.write();
                if !nodes.contains_key(&peer_id) && nodes.len() >= MAX_CLUSTER_NODES {
                    return Some("-ERR too many cluster nodes\r\n".to_string());
                }
                // What we knew of it stays until its claim is weighed below.
                let (known_epoch, known_slots) = nodes
                    .get(&peer_id)
                    .map_or((0, Vec::new()), |n| (n.config_epoch, n.slots.clone()));
                nodes.insert(
                    peer_id.clone(),
                    ClusterNodeInfo {
                        id: peer_id.clone(),
                        ip: peer_ip,
                        port: peer_port,
                        cport: peer_cport,
                        flags: "master".to_string(),
                        fail: FailState::Ok,
                        shards: 0,
                        master_id: "-".to_string(),
                        ping_sent: now,
                        pong_recv: now,
                        config_epoch: known_epoch,
                        link_state: "connected".to_string(),
                        slots: known_slots,
                        hostname: String::new(),
                        repl_offset: 0,
                        human_nodename: String::new(),
                    },
                );
            }
            hub.claim_slots(&peer_id, Some(peer_epoch), peer_slots);

            // Respond PONG
            Some(pong_reply(hub))
        }
        "PING" => {
            // PING <node_id> <epoch> <flags> <slots> [GOSSIP <peers...>]
            if parts.len() < 2 {
                return None;
            }
            let peer_id = parts[1].to_string();
            let now = now_ms();
            if peer_id != hub.my_id() {
                hub.leave_default_slots();
            }

            {
                let mut nodes = hub.nodes.write();
                if let Some(node) = nodes.get_mut(&peer_id) {
                    node.pong_recv = now;
                    node.link_state = "connected".to_string();
                    // It is talking to us: reachable, whatever we thought.
                    node.fail = FailState::Ok;
                    if parts.len() >= 4 {
                        node.flags = parse_flags(parts[3]).0;
                    }
                    let own = parts
                        .iter()
                        .position(|p| *p == "GOSSIP")
                        .map_or(&parts[..], |g| &parts[..g]);
                    apply_announce(node, own);
                }
            }
            if nodes_know(hub, &peer_id) {
                let own = parts
                    .iter()
                    .position(|p| *p == "GOSSIP")
                    .map_or(&parts[..], |g| &parts[..g]);
                hub.learn_current_epoch(own);
            }
            if parts.len() >= 4 {
                // No slot list (the next field is GOSSIP or nothing): none.
                let slots = parts
                    .get(4)
                    .filter(|f| **f != "GOSSIP" && !f.contains('='))
                    .map_or_else(Vec::new, |r| parse_slot_ranges(r));
                hub.claim_slots(&peer_id, parts[2].parse::<u64>().ok(), slots);
            }
            hub.follow_demoted_master(&peer_id);

            // Parse gossip section if present
            if let Some(gossip_pos) = parts.iter().position(|&p| p == "GOSSIP")
                && gossip_pos + 1 < parts.len()
            {
                let gossip_data = parts[gossip_pos + 1];
                for peer_repr in gossip_data.split(';') {
                    let fields: Vec<&str> = peer_repr.split(',').collect();
                    if fields.len() >= 5 {
                        let gid = fields[0].to_string();
                        let gip = fields[1].to_string();
                        let gport: u16 = fields[2].parse().unwrap_or(0);
                        let gcport: u16 = fields[3].parse().unwrap_or(0);
                        let (grole, gfail) = parse_flags(fields[4]);
                        let gepoch: u64 = fields.get(5).and_then(|e| e.parse().ok()).unwrap_or(0);
                        if gid != hub.my_id() {
                            let mut nodes = hub.nodes.write();
                            // Failure reports only count for nodes we know.
                            if nodes.contains_key(&gid) {
                                if gfail != FailState::Ok {
                                    let new = hub
                                        .pfail_reports
                                        .write()
                                        .entry(gid.clone())
                                        .or_default()
                                        .insert(peer_id.clone());
                                    if new {
                                        let name = |id: &str| {
                                            nodes.get(id).map_or("", |n| n.human_nodename.as_str())
                                        };
                                        crate::log_verbose!(
                                            "Node {} ({}) reported node {} ({}) as not reachable.",
                                            peer_id,
                                            name(&peer_id),
                                            gid,
                                            name(&gid)
                                        );
                                    }
                                } else if let Some(reports) =
                                    hub.pfail_reports.write().get_mut(&gid)
                                {
                                    reports.remove(&peer_id);
                                }
                            }

                            if let Some(n) = nodes.get_mut(&gid) {
                                if gfail == FailState::Fail {
                                    n.fail = FailState::Fail;
                                }
                            } else if gport > 0
                                && nodes.len() < MAX_CLUSTER_NODES
                                && !hub.is_forgotten(&gid)
                            {
                                nodes.insert(
                                    gid.clone(),
                                    ClusterNodeInfo {
                                        id: gid,
                                        ip: gip,
                                        port: gport,
                                        cport: gcport,
                                        flags: grole,
                                        fail: gfail,
                                        shards: 0,
                                        master_id: "-".to_string(),
                                        ping_sent: now,
                                        pong_recv: now,
                                        // As the sender knows it: a fresh node runs at epoch 0, and a
                                        // guess above that made its PONGs (and slots) look stale.
                                        config_epoch: gepoch,
                                        link_state: "connected".to_string(),
                                        slots: Vec::new(),
                                        hostname: String::new(),
                                        repl_offset: 0,
                                        human_nodename: String::new(),
                                    },
                                );
                            }
                        }
                    }
                }
            }

            Some(pong_reply(hub))
        }
        "UNFORGET" => {
            // UNFORGET <node_id>: a peer met a node the cluster forgot.
            let id = parts.get(1)?;
            hub.forgotten.write().remove(*id);
            Some("+OK\r\n".to_string())
        }
        "FORGET" => {
            // FORGET <node_id>: a peer ran CLUSTER FORGET.
            let id = parts.get(1)?;
            // Like Redis, never ourselves, nor the master we replicate.
            let my_master = *hub.role.read() == "slave" && *hub.master_id.read() == *id;
            if *id != hub.my_id() && !my_master {
                hub.forget_node(id);
            }
            Some("+OK\r\n".to_string())
        }
        "FAIL" => {
            // FAIL <failed_node_id>
            if parts.len() < 2 {
                return None;
            }
            let failed_id = parts[1];
            let mut nodes = hub.nodes.write();
            if let Some(node) = nodes.get_mut(failed_id) {
                node.fail = FailState::Fail;
                node.link_state = "disconnected".to_string();
            }
            Some("+OK\r\n".to_string())
        }
        "FAILOVER" => {
            // FAILOVER <new_master_id> <epoch> <slots>
            if parts.len() < 3 {
                return None;
            }
            let master_id = parts[1].to_string();
            let epoch: u64 = parts[2].parse().unwrap_or(1);
            let peer_slots = parts.get(3).map_or_else(Vec::new, |r| parse_slot_ranges(r));
            if let Some(node) = hub.nodes.write().get_mut(&master_id) {
                node.flags = "master".to_string();
                node.fail = FailState::Ok;
                node.master_id = "-".to_string();
            }
            hub.claim_slots(&master_id, Some(epoch), peer_slots);
            Some("+OK\r\n".to_string())
        }
        "MFSTART" => {
            // MFSTART <replica_id>: a replica of ours starts a manual
            // failover. Pause writers (they get MOVED once the replica took
            // our slots) and tell it the offset to reach.
            if *hub.role.read() != "master" {
                return Some("-ERR not a master\r\n".to_string());
            }
            crate::connection::set_client_pause(MANUAL_FAILOVER_TIMEOUT_MS, true);
            hub.mf_paused.store(true, Ordering::SeqCst);
            // Writes that passed the pause gate before it closed, and bytes
            // shards still hold, must be in the offset the replica reaches.
            if !crate::replication::wait_writes_streamed_blocking(
                hub.port,
                hub.num_shards.load(Ordering::Acquire).max(1),
                Duration::from_secs(1),
            ) {
                return Some("-ERR writes did not settle for the manual failover\r\n".to_string());
            }
            let offset = crate::replication::get_replication_hub(hub.port)
                .master_repl_offset
                .load(Ordering::SeqCst);
            // Our current epoch too: the replica's failover epoch must be
            // above every epoch we know, ours included.
            let epoch = hub.current_epoch.load(Ordering::SeqCst);
            // And our slots, the ones the replica takes over.
            let slots = slots_repr(&hub.announced_slots());
            Some(
                format!("+MFOFFSET {offset} {epoch} {slots}")
                    .trim_end()
                    .to_string()
                    + "\r\n",
            )
        }
        "FAILOVER_AUTH_REQUEST" => {
            // FAILOVER_AUTH_REQUEST <replica_id> <epoch> <master_id>
            if parts.len() < 4 {
                return None;
            }
            let req_epoch: u64 = parts[2].parse().unwrap_or(0);
            let claimed_master = parts[3];
            let is_master = *hub.role.read() == "master";
            let last_vote = hub.last_vote_epoch.load(Ordering::Relaxed);
            // Down, and not failed over yet: once another node took its
            // slots, a later election (another replica) must not take them.
            let (master_is_down, master_epoch) = {
                let nodes = hub.nodes.read();
                nodes.get(claimed_master).map_or((false, 0), |n| {
                    (
                        n.fail == FailState::Fail && !n.slots.is_empty(),
                        n.config_epoch,
                    )
                })
            };
            // As Redis: not for an epoch older than ours, nor one that
            // doesn't beat the failed master's config epoch (its claim would
            // tie the master's, which keeps the slots on a tie).
            let current = hub.current_epoch.load(Ordering::SeqCst);
            let epoch_ok = req_epoch >= current && req_epoch > master_epoch;
            // With `replicas_vote` a replica votes too, but not for a
            // candidate holding less of the master's data than itself (the
            // most up to date replica wins, losing the fewest writes).
            let may_vote = is_master || {
                let me_serves = false;
                let rv = hub.replicas_vote(me_serves, &hub.nodes.read());
                let candidate_offset = parts.get(4).and_then(|o| o.parse::<u64>().ok());
                rv && candidate_offset.is_some_and(|o| o >= hub.my_repl_offset())
            };

            if may_vote && req_epoch > last_vote && master_is_down && epoch_ok {
                hub.last_vote_epoch.store(req_epoch, Ordering::SeqCst);
                hub.current_epoch.fetch_max(req_epoch, Ordering::SeqCst);
                Some(format!(
                    "+FAILOVER_AUTH_ACK {} {}\r\n",
                    hub.my_id(),
                    req_epoch
                ))
            } else {
                // The epoch to beat, so the candidate retries above it.
                Some(format!(
                    "-ERR vote rejected epoch={}\r\n",
                    current.max(master_epoch)
                ))
            }
        }
        "FAILOVER_ANNOUNCE" => {
            // FAILOVER_ANNOUNCE <new_master_id> <epoch> <slots>
            if parts.len() < 3 {
                return None;
            }
            let new_master_id = parts[1].to_string();
            let epoch: u64 = parts[2].parse().unwrap_or(1);
            let peer_slots = parts.get(3).map_or_else(Vec::new, |r| parse_slot_ranges(r));
            if let Some(node) = hub.nodes.write().get_mut(&new_master_id) {
                node.flags = "master".to_string();
                node.fail = FailState::Ok;
                node.master_id = "-".to_string();
            }
            // Older claims (the failed master's, everywhere) give way.
            hub.claim_slots(&new_master_id, Some(epoch), peer_slots);
            Some("+OK\r\n".to_string())
        }
        _ => Some("-ERR unknown clusterbus command\r\n".to_string()),
    }
}

/// A random number below `n`, different in every process and call. (The
/// wall clock is no source: replicas reacting to the same FAIL broadcast
/// read nearly the same time, so their "random" delays matched.)
fn random_below(n: u64) -> u64 {
    use std::hash::{BuildHasher, Hasher};
    let mut h = std::collections::hash_map::RandomState::new().build_hasher();
    h.write_u128(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos(),
    );
    h.finish() % n.max(1)
}

/// Masters serving slots, `me` included when this node is one.
fn masters_serving(me_serves: bool, nodes: &HashMap<String, ClusterNodeInfo>) -> usize {
    nodes
        .values()
        .filter(|n| n.is_master() && !n.slots.is_empty())
        .count()
        + usize::from(me_serves)
}

impl ClusterHub {
    /// Whether every node is a voter here: `cluster-replica-votes` is on
    /// and fewer than 3 masters serve slots. Otherwise, as in Redis, only
    /// the masters serving slots vote, report failures and make up the
    /// majority a master needs to keep serving. (Not for 3 or more
    /// masters: with every node voting, a split between the masters and
    /// their replicas would leave neither side a majority.)
    fn replicas_vote(&self, me_serves: bool, nodes: &HashMap<String, ClusterNodeInfo>) -> bool {
        self.replica_votes.load(Ordering::Relaxed) && masters_serving(me_serves, nodes) < 3
    }
}

/// Whether `n` votes, reports failures and counts toward a majority (see
/// `ClusterHub::replicas_vote`).
fn is_voter(n: &ClusterNodeInfo, replicas_vote: bool) -> bool {
    replicas_vote || (n.is_master() && !n.slots.is_empty())
}

/// Voters that must agree before a node is FAIL: a majority of the voters,
/// this node included when it is one. (Read before taking `nodes`: never
/// take `my_slots` under it.)
fn failure_quorum(
    me_serves: bool,
    replicas_vote: bool,
    nodes: &HashMap<String, ClusterNodeInfo>,
) -> usize {
    let me = usize::from(me_serves || replicas_vote);
    let voters = nodes
        .values()
        .filter(|n| is_voter(n, replicas_vote))
        .count()
        + me;
    voters / 2 + 1
}

/// A PING to `id` got no PONG. Past the node timeout the peer is PFAIL;
/// once a quorum of masters reports it (our own view counts if we are a
/// master), it is FAIL and the verdict is broadcast.
fn note_unreachable(hub: &ClusterHub, id: &str, now: u64, quorum: usize, replicas_vote: bool) {
    let reports = {
        let nodes = hub.nodes.read();
        let reporters = hub.pfail_reports.read();
        reporters.get(id).map_or(0, |r| {
            r.iter()
                .filter(|from| {
                    nodes
                        .get(*from)
                        .is_some_and(|n| replicas_vote || n.is_master())
                })
                .count()
        })
    };
    let me = usize::from(replicas_vote || *hub.role.read() == "master");
    let mut broadcast = false;
    if let Some(node) = hub.nodes.write().get_mut(id) {
        let timeout = hub.node_timeout_ms.load(Ordering::Relaxed);
        if now.saturating_sub(node.pong_recv) <= timeout || node.fail == FailState::Fail {
            return;
        }
        if reports + me >= quorum {
            node.fail = FailState::Fail;
            node.link_state = "disconnected".to_string();
            broadcast = true;
        } else {
            node.fail = FailState::PFail;
        }
    }
    if broadcast {
        hub.broadcast_to_peers(&format!("FAIL {}\r\n", id));
    }
}

/// Redis's minority rule: a master serving slots that can reach fewer than
/// a majority of the masters serving slots (itself included; PFAIL and FAIL
/// peers are unreachable) marks the cluster down, so a partitioned master
/// stops taking writes the majority side will discard when it promotes the
/// master's replica. Once the majority is reachable again it stays down
/// for a rejoin delay (the node timeout, within 0.5-5 s), giving it time
/// to learn whether it was failed over meanwhile.
fn update_cluster_state(hub: &ClusterHub, now: u64) {
    update_coverage_state(hub);
    let me_serves = *hub.role.read() == "master" && !hub.my_slots.read().is_empty();
    let minority = me_serves && {
        let nodes = hub.nodes.read();
        let rv = hub.replicas_vote(me_serves, &nodes);
        let voters = nodes.values().filter(|n| is_voter(n, rv));
        let (size, reachable) = voters.fold((1usize, 1usize), |(size, reach), n| {
            (size + 1, reach + usize::from(n.fail == FailState::Ok))
        });
        reachable < size / 2 + 1
    };
    if minority {
        hub.minority_since.store(now, Ordering::Relaxed);
        if !hub.cluster_down.swap(true, Ordering::Relaxed) {
            crate::log_warning!(
                "Cluster state changed: fail (this master can't reach a majority of masters)"
            );
            hub.unblock_all_for_cluster_down();
        }
        return;
    }
    if hub.cluster_down.load(Ordering::Relaxed) {
        let rejoin_delay = hub.node_timeout_ms.load(Ordering::Relaxed).clamp(500, 5000);
        if !me_serves
            || now.saturating_sub(hub.minority_since.load(Ordering::Relaxed)) >= rejoin_delay
        {
            hub.cluster_down.store(false, Ordering::Relaxed);
            crate::log_notice!("Cluster state changed: ok");
        }
    }
}

/// `cluster-require-full-coverage`: down while some slot is served by no
/// reachable master (unassigned, or its master failed and no replica took
/// over), up again as soon as every slot is.
fn update_coverage_state(hub: &ClusterHub) {
    let uncovered = hub.require_full_coverage.load(Ordering::Relaxed) && !hub.all_slots_served();
    if hub.coverage_down.swap(uncovered, Ordering::Relaxed) != uncovered {
        if uncovered {
            crate::log_warning!("Cluster state changed: fail (not all slots are served)");
            hub.unblock_all_for_cluster_down();
        } else if !hub.cluster_down.load(Ordering::Relaxed) {
            crate::log_notice!("Cluster state changed: ok");
        }
    }
}

fn cluster_bus_tick(hub: &Arc<ClusterHub>) {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64;

    let me_serves = *hub.role.read() == "master" && !hub.my_slots.read().is_empty();
    let (peers, quorum, replicas_vote): (Vec<(String, String, u16, u16)>, usize, bool) = {
        let nodes = hub.nodes.read();
        let p = nodes
            .values()
            .map(|n| (n.id.clone(), n.ip.clone(), n.port, n.cport))
            .collect();
        let rv = hub.replicas_vote(me_serves, &nodes);
        (p, failure_quorum(me_serves, rv, &nodes), rv)
    };

    // Prepare gossip payload of all known nodes
    let mut gossip_payload = String::new();
    {
        let nodes = hub.nodes.read();
        for n in nodes.values() {
            gossip_payload.push_str(&format!(
                "{},{},{},{},{},{};",
                n.id,
                n.ip,
                n.port,
                n.cport,
                // Fields are comma-separated: flags travel as `master|fail?`.
                n.flags_repr().replace(',', "|"),
                n.config_epoch
            ));
        }
    }
    if gossip_payload.ends_with(';') {
        gossip_payload.pop();
    }

    // Every peer at once (a bounded batch at a time): one slow or dead
    // peer must not delay the others' heartbeats.
    let exchange = |id: &str, ip: &str, cport: u16| -> bool {
        let Some(addr) = peer_addr(ip, cport) else {
            return false;
        };
        let Ok(mut stream) = bus_dial(hub.port, addr, Duration::from_millis(500)) else {
            return false;
        };
        let _ = stream.set_read_timeout(Some(Duration::from_millis(1000)));
        let _ = stream.set_write_timeout(Some(Duration::from_millis(1000)));
        // Built per peer, so it carries this node's slots as of sending.
        let ping_msg = hub.ping_frame(&gossip_payload);
        let mut buf = [0u8; 4096];
        // apply_pong records the peer's slots and epoch, ignoring stale ones.
        stream.write_all(ping_msg.as_bytes()).is_ok()
            && stream
                .read(&mut buf)
                .is_ok_and(|n| hub.apply_pong(id, &String::from_utf8_lossy(&buf[..n])))
    };
    for batch in peers.chunks(64) {
        for (id, ..) in batch {
            if let Some(node) = hub.nodes.write().get_mut(id) {
                node.ping_sent = now;
            }
        }
        let results: Vec<bool> = std::thread::scope(|scope| {
            let handles: Vec<_> = batch
                .iter()
                .map(|(id, ip, _port, cport)| scope.spawn(|| exchange(id, ip, *cport)))
                .collect();
            handles
                .into_iter()
                .map(|h| h.join().unwrap_or(false))
                .collect()
        });
        for ((id, ..), success) in batch.iter().zip(results) {
            if success {
                if let Some(node) = hub.nodes.write().get_mut(id) {
                    node.pong_recv = now;
                    node.link_state = "connected".to_string();
                    node.fail = FailState::Ok;
                }
                if let Some(reports) = hub.pfail_reports.write().get_mut(id) {
                    reports.remove(&hub.my_id());
                }
            } else {
                note_unreachable(hub, id, now, quorum, replicas_vote);
            }
        }
    }

    update_cluster_state(hub, now);

    // Automated failover trigger for replicas
    let should_elect = {
        let is_slave = *hub.role.read() == "slave";
        let master_id = hub.master_id.read().clone();
        if is_slave && master_id != "-" && !master_id.is_empty() {
            let nodes = hub.nodes.read();
            nodes
                .get(&master_id)
                .is_some_and(|n| n.fail == FailState::Fail && !n.slots.is_empty())
        } else {
            false
        }
    };

    if should_elect && !hub.election_in_progress.swap(true, Ordering::SeqCst) {
        let hub_election = hub.clone();
        std::thread::spawn(move || {
            hub_election.start_election();
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_nodes_conf_holds_no_pseudo_shard_nodes() {
        // A fresh cluster-mode node with 2 shards shows itself, without
        // its default slots, and saves only itself, with them.
        let hub = ClusterHub::new(7400);
        hub.cluster_enabled.store(true, Ordering::Relaxed);
        hub.num_shards.store(2, Ordering::Relaxed);
        let pseudo = format!("{:040x}", 2);
        let nodes = hub.cluster_nodes();
        assert_eq!(nodes.lines().count(), 1, "{nodes}");
        assert!(nodes.ends_with(" connected\n"), "{nodes}");
        let path = std::env::temp_dir().join(format!("nodes-pseudo-{}.conf", std::process::id()));
        hub.set_config_file(path.clone());
        hub.save_config().unwrap();
        let saved = std::fs::read_to_string(&path).unwrap();
        assert!(!saved.contains(&pseudo), "{saved}");
        assert!(
            saved.contains("myself,master - 0 0 0 connected 0-16383"),
            "{saved}"
        );

        // A file an older version wrote with the pseudo node loads without it.
        std::fs::write(
            &path,
            format!("{saved}{pseudo} 127.0.0.1:7401@17401 master - 0 0 2 connected 8192-16383\n"),
        )
        .unwrap();
        let restarted = ClusterHub::new(7400);
        assert!(restarted.load_config(&path).unwrap());
        assert!(restarted.nodes.read().is_empty());
        assert_eq!(*restarted.my_slots.read(), vec![(0, 16383)]);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn test_a_slot_taken_while_its_old_owner_still_claims_it_stays_taken() {
        // Mid-reshard: we take a slot (CLUSTER SETSLOT NODE myself) while
        // its old owner, which hasn't heard yet, keeps announcing it at its
        // epoch. Taking it bumps our epoch above that, so the slot stays
        // ours however the two interleave. The claim used to read our epoch
        // before our slots: landing between "add the slot" and "bump the
        // epoch", it saw the slot as ours at the old epoch and took it.
        let peer = |id: &str| ClusterNodeInfo {
            id: id.to_string(),
            ip: "127.0.0.1".to_string(),
            port: 7321,
            cport: 17321,
            flags: "master".to_string(),
            fail: FailState::Ok,
            shards: 0,
            master_id: "-".to_string(),
            ping_sent: 0,
            pong_recv: 0,
            config_epoch: 1000,
            link_state: "connected".to_string(),
            slots: vec![(0, 99)],
            hostname: String::new(),
            repl_offset: 0,
            human_nodename: String::new(),
        };
        let old_owner = "p".repeat(40);
        let hub = std::sync::Arc::new(ClusterHub::new(7320));
        *hub.my_id.write() = "a".repeat(40);
        hub.my_slots.write().clear();
        hub.slots_default.store(false, Ordering::SeqCst);
        hub.config_epoch.store(1, Ordering::SeqCst);
        hub.nodes
            .write()
            .insert(old_owner.clone(), peer(&old_owner));
        // The epoch the old owner announces: above ours until we take.
        let claim_epoch = std::sync::Arc::new(AtomicU64::new(1000));
        let stop = std::sync::Arc::new(AtomicBool::new(false));
        let claimer = {
            let (hub, stop, id, claim_epoch) = (
                hub.clone(),
                stop.clone(),
                old_owner.clone(),
                claim_epoch.clone(),
            );
            std::thread::spawn(move || {
                while !stop.load(Ordering::SeqCst) {
                    let e = claim_epoch.load(Ordering::SeqCst);
                    hub.claim_slots(&id, Some(e), vec![(0, 99)]);
                }
            })
        };
        // Each round (epochs only grow, as in a cluster): the old owner
        // has the slot at an epoch above ours, which we know of; we take
        // the slot and must still have it.
        let mut lost = 0;
        for _ in 0..5_000 {
            hub.assign_slot(7, &old_owner);
            let e = hub.config_epoch.load(Ordering::SeqCst) + 1000;
            hub.current_epoch.fetch_max(e, Ordering::SeqCst);
            claim_epoch.store(e, Ordering::SeqCst);
            hub.take_slot(7);
            if !hub.owns_slot(7) {
                lost += 1;
            }
        }
        stop.store(true, Ordering::SeqCst);
        claimer.join().unwrap();
        assert_eq!(lost, 0, "taken slots went back to their old owner");
    }

    #[test]
    fn test_masters_with_the_same_config_epoch_break_the_tie() {
        let peer = |id: &str, epoch: u64| ClusterNodeInfo {
            id: id.to_string(),
            ip: "127.0.0.1".to_string(),
            port: 7311,
            cport: 17311,
            flags: "master".to_string(),
            fail: FailState::Ok,
            shards: 0,
            master_id: "-".to_string(),
            ping_sent: 0,
            pong_recv: 0,
            config_epoch: epoch,
            link_state: "connected".to_string(),
            slots: Vec::new(),
            hostname: String::new(),
            repl_offset: 0,
            human_nodename: String::new(),
        };
        let (low, high) = ("a".repeat(40), "z".repeat(40));
        // Two masters both claim 0-100 at epoch 5 (a failover that picked
        // an epoch the old master had already reached).
        let hub_for = |me: &str, other: &str, port: u16| {
            let hub = ClusterHub::new(port);
            *hub.my_id.write() = me.to_string();
            *hub.my_slots.write() = vec![(0, 100)];
            hub.slots_default.store(false, Ordering::SeqCst);
            hub.config_epoch.store(5, Ordering::SeqCst);
            hub.current_epoch.store(5, Ordering::SeqCst);
            hub.nodes.write().insert(other.to_string(), peer(other, 5));
            hub
        };
        // The smaller id takes a new epoch, and with it keeps the slots.
        let hub = hub_for(&low, &high, 7310);
        hub.claim_slots(&high, Some(5), vec![(0, 100)]);
        assert_eq!(hub.config_epoch.load(Ordering::SeqCst), 6);
        assert_eq!(*hub.my_slots.read(), vec![(0, 100)]);
        // The larger id keeps its epoch, and gives the slots up once it
        // hears the new one.
        let hub = hub_for(&high, &low, 7312);
        hub.claim_slots(&low, Some(5), vec![(0, 100)]);
        assert_eq!(hub.config_epoch.load(Ordering::SeqCst), 5);
        assert_eq!(*hub.my_slots.read(), vec![(0, 100)]);
        hub.claim_slots(&low, Some(6), vec![(0, 100)]);
        assert!(hub.my_slots.read().is_empty());
        assert_eq!(*hub.role.read(), "slave");
    }

    #[test]
    fn test_newer_claim_takes_slots_and_demotes_an_emptied_master() {
        let peer = |id: &str, port: u16, epoch: u64| ClusterNodeInfo {
            id: id.to_string(),
            ip: "127.0.0.1".to_string(),
            port,
            cport: port + 10000,
            flags: "master".to_string(),
            fail: FailState::Ok,
            shards: 0,
            master_id: "-".to_string(),
            ping_sent: 0,
            pong_recv: 0,
            config_epoch: epoch,
            link_state: "connected".to_string(),
            slots: Vec::new(),
            hostname: String::new(),
            repl_offset: 0,
            human_nodename: String::new(),
        };
        // We are the old master of 10923-16383 at epoch 0, back after a
        // failover promoted `new` at epoch 2.
        let hub = ClusterHub::new(7300);
        *hub.my_slots.write() = vec![(10923, 16383)];
        let new = "n".repeat(40);
        let other = "o".repeat(40);
        hub.nodes.write().insert(new.clone(), peer(&new, 7301, 0));
        hub.nodes
            .write()
            .insert(other.clone(), peer(&other, 7302, 0));

        // A claim no newer than ours takes nothing from us.
        hub.claim_slots(&other, Some(0), vec![(10923, 16383)]);
        assert_eq!(*hub.my_slots.read(), vec![(10923, 16383)]);
        assert!(hub.nodes.read()[&other].slots.is_empty());

        // The promoted replica's newer claim wins: we lose the slots and
        // follow it, so the slots are never served twice.
        hub.claim_slots(&new, Some(2), vec![(10923, 16383)]);
        assert!(hub.my_slots.read().is_empty());
        assert_eq!(hub.nodes.read()[&new].slots, vec![(10923, 16383)]);
        assert_eq!(*hub.role.read(), "slave");
        assert_eq!(*hub.master_id.read(), new);
        assert_eq!(hub.take_follow(), Some(("127.0.0.1".to_string(), 7301)));
        assert_eq!(hub.take_follow(), None);

        // A stale claim (another node still announcing the old epoch)
        // doesn't take the slots back from the newer owner.
        hub.claim_slots(&other, Some(1), vec![(10923, 16383)]);
        assert!(hub.nodes.read()[&other].slots.is_empty());
        assert_eq!(hub.nodes.read()[&new].slots, vec![(10923, 16383)]);
    }

    #[test]
    fn test_bus_tick_pings_peers_in_parallel() {
        // 16 peers that accept but never answer, and one that answers.
        // Pinged one after another, the tick took one timeout per silent
        // peer (3.2 s here), delaying everyone's heartbeats (and inbound
        // PINGs queued behind it); in parallel it takes about one timeout.
        let hub = Arc::new(ClusterHub::new(7500));
        let mut silent = Vec::new();
        let add = |hub: &ClusterHub, id: String, listener: &TcpListener| {
            let port = listener.local_addr().unwrap().port();
            hub.nodes.write().insert(
                id.clone(),
                ClusterNodeInfo {
                    id,
                    ip: "127.0.0.1".to_string(),
                    port: port - 10000,
                    cport: port,
                    flags: "master".to_string(),
                    fail: FailState::Ok,
                    shards: 0,
                    master_id: "-".to_string(),
                    ping_sent: 0,
                    pong_recv: 0,
                    config_epoch: 0,
                    link_state: "connected".to_string(),
                    slots: Vec::new(),
                    hostname: String::new(),
                    repl_offset: 0,
                    human_nodename: String::new(),
                },
            );
        };
        let bind = || {
            (0..200)
                .find_map(|i| TcpListener::bind(("127.0.0.1", 47600 + i)).ok())
                .unwrap()
        };
        for i in 0..16 {
            let l = bind();
            add(&hub, format!("{:0>40}", format!("s{i}")), &l);
            silent.push(l); // accepted by the kernel, never answered
        }
        let answering = bind();
        let fast_id = "f".repeat(40);
        add(&hub, fast_id.clone(), &answering);
        let reply = format!("+PONG {fast_id} 0 master\r\n");
        std::thread::spawn(move || {
            for mut c in answering.incoming().flatten() {
                let mut buf = [0u8; 4096];
                let _ = c.read(&mut buf);
                let _ = c.write_all(reply.as_bytes());
            }
        });

        let started = std::time::Instant::now();
        cluster_bus_tick(&hub);
        let took = started.elapsed();
        assert!(took < Duration::from_millis(2000), "tick took {took:?}");
        assert!(hub.nodes.read()[&fast_id].pong_recv > 0);
        drop(silent);
    }

    #[test]
    fn test_failover_epoch_outranks_every_epoch_seen() {
        // A replica of a master promoted at epoch 5 elsewhere: its manual
        // failover must pick an epoch above 5, or the tie leaves the slots
        // with the current owner and the replica a master of nothing.
        let hub = ClusterHub::new(7600);
        hub.my_slots.write().clear();
        let owner = "o".repeat(40);
        handle_cluster_bus_line(&format!("MEET 127.0.0.1 7601 {owner} 0"), &hub);
        handle_cluster_bus_line(&format!("PING {owner} 5 master 0-5460"), &hub);
        assert!(hub.current_epoch.load(Ordering::SeqCst) >= 5);
        hub.cluster_replicate(&owner).unwrap();
        hub.cluster_failover(false).unwrap();
        assert!(hub.config_epoch.load(Ordering::SeqCst) > 5);
        assert_eq!(*hub.my_slots.read(), vec![(0, 5460)]);
    }

    /// As in Redis, only a known node moves currentEpoch: a node just reset
    /// (back to epoch 1) kept getting it raised by its old peers' PINGs.
    #[test]
    fn test_only_known_nodes_move_the_current_epoch() {
        let hub = ClusterHub::new(7610);
        let stranger = "s".repeat(40);
        handle_cluster_bus_line(&format!("PING {stranger} 9 master 0-5460"), &hub);
        assert_eq!(hub.current_epoch.load(Ordering::SeqCst), 1);
        let peer = "p".repeat(40);
        handle_cluster_bus_line(&format!("MEET 127.0.0.1 7611 {peer} 0"), &hub);
        handle_cluster_bus_line(&format!("PING {peer} 9 master 0-5460"), &hub);
        assert_eq!(hub.current_epoch.load(Ordering::SeqCst), 9);
    }

    /// A master that can reach fewer than a majority of the masters
    /// serving slots marks the cluster down, and serves again only a
    /// rejoin delay after the majority is reachable again.
    #[test]
    fn test_hostnames_are_gossiped_and_kept_in_nodes_conf() {
        let dir =
            std::env::temp_dir().join(format!("rudis_cluster_hostname_cfg_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("nodes-7740.conf");
        let hub = ClusterHub::new(7740);
        hub.set_config_file(path.clone());
        *hub.announce_hostname.write() = "me.example".to_string();
        let peer = "p".repeat(40);
        // A peer's PING announces its hostname.
        handle_cluster_bus_line(&format!("MEET 127.0.0.1 7741 {peer} 0"), &hub);
        handle_cluster_bus_line(
            &format!(
                "PING {peer} 1 master 0-100 shards=1 port=7741 cport=17741 hostname=peer.example"
            ),
            &hub,
        );
        assert_eq!(hub.nodes.read()[&peer].hostname, "peer.example");
        // And our PINGs announce ours.
        assert!(hub.ping_frame("").contains(" hostname=me.example"));
        // An invalid one is ignored.
        handle_cluster_bus_line(
            &format!("PING {peer} 1 master 0-100 hostname=bad,name"),
            &hub,
        );
        assert_eq!(hub.nodes.read()[&peer].hostname, "peer.example");
        hub.save_config().unwrap();
        let text = std::fs::read_to_string(&path).unwrap();
        assert!(text.contains("@17741,peer.example "), "{text}");
        assert!(text.contains(",me.example "), "{text}");
        // Reloaded: the peer's hostname is back; ours comes from the
        // configuration only (none here), not from the file.
        let restarted = ClusterHub::new(7740);
        assert!(restarted.load_config(&path).unwrap());
        assert_eq!(restarted.nodes.read()[&peer].hostname, "peer.example");
        assert_eq!(restarted.my_hostname(), "");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_a_replica_follows_its_master_demoted_by_a_manual_failover() {
        // We replicate m; our sibling s gets promoted. We first hear m
        // announce itself a replica of s (before s's own slot claim
        // reaches us): we follow s.
        let hub = ClusterHub::new(7750);
        hub.my_slots.write().clear();
        hub.slots_default.store(false, Ordering::SeqCst);
        let (m, sib) = ("m".repeat(40), "s".repeat(40));
        handle_cluster_bus_line(&format!("MEET 127.0.0.1 7751 {m} 0"), &hub);
        handle_cluster_bus_line(&format!("MEET 127.0.0.1 7752 {sib} 0"), &hub);
        handle_cluster_bus_line(&format!("PING {m} 1 master 0-16383 port=7751"), &hub);
        handle_cluster_bus_line(&format!("PING {sib} 0 master port=7752"), &hub);
        hub.cluster_replicate(&m).unwrap();
        let _ = hub.take_follow();
        // s becomes a master in our view first (its PING without slots),
        // then m demotes itself to its replica.
        handle_cluster_bus_line(&format!("PING {m} 1 slave port=7751 of={sib}"), &hub);
        assert_eq!(*hub.master_id.read(), sib);
        assert_eq!(hub.take_follow(), Some(("127.0.0.1".to_string(), 7752)));
        // Already following it: nothing more.
        handle_cluster_bus_line(&format!("PING {m} 1 slave port=7751 of={sib}"), &hub);
        assert_eq!(hub.take_follow(), None);
    }

    /// Our live master's last slot migrates to another master: we follow
    /// the slot's new owner with cluster-allow-replica-migration, else we
    /// stay until our master turns replica, then follow its master (as a
    /// sub-replica), as Redis.
    #[test]
    fn test_replica_follows_migrated_slots_only_when_allowed() {
        for allowed in [true, false] {
            let hub = ClusterHub::new(7755);
            hub.my_slots.write().clear();
            hub.slots_default.store(false, Ordering::SeqCst);
            hub.allow_replica_migration.store(allowed, Ordering::SeqCst);
            let (m, other) = ("m".repeat(40), "o".repeat(40));
            handle_cluster_bus_line(&format!("MEET 127.0.0.1 7756 {m} 0"), &hub);
            handle_cluster_bus_line(&format!("MEET 127.0.0.1 7757 {other} 0"), &hub);
            handle_cluster_bus_line(&format!("PING {m} 1 master 0-0 port=7756"), &hub);
            handle_cluster_bus_line(&format!("PING {other} 2 master 1-16383 port=7757"), &hub);
            hub.cluster_replicate(&m).unwrap();
            let _ = hub.take_follow();
            // `other` takes m's only slot at a newer epoch; m lives on.
            handle_cluster_bus_line(&format!("PING {other} 3 master 0-16383 port=7757"), &hub);
            if allowed {
                assert_eq!(*hub.master_id.read(), other);
                assert_eq!(hub.take_follow(), Some(("127.0.0.1".to_string(), 7757)));
                continue;
            }
            assert_eq!(*hub.master_id.read(), m);
            assert_eq!(hub.take_follow(), None);
            // m becomes other's replica: we flatten onto other.
            handle_cluster_bus_line(&format!("PING {m} 1 slave port=7756 of={other}"), &hub);
            assert_eq!(*hub.master_id.read(), other);
            assert_eq!(hub.take_follow(), Some(("127.0.0.1".to_string(), 7757)));
        }
    }

    #[test]
    fn test_cluster_replicas_and_count_failure_reports() {
        let hub = ClusterHub::new(7760);
        hub.my_slots.write().clear();
        hub.slots_default.store(false, Ordering::SeqCst);
        let (m, r1, r2) = ("m".repeat(40), "a".repeat(40), "b".repeat(40));
        for (id, port) in [(&m, 7761), (&r1, 7762), (&r2, 7763)] {
            handle_cluster_bus_line(&format!("MEET 127.0.0.1 {port} {id} 0"), &hub);
        }
        handle_cluster_bus_line(&format!("PING {m} 1 master 0-16383 port=7761"), &hub);
        handle_cluster_bus_line(&format!("PING {r1} 0 slave port=7762 of={m}"), &hub);
        handle_cluster_bus_line(&format!("PING {r2} 0 slave port=7763 of={m}"), &hub);
        let replicas = hub.cluster_replicas(&m).unwrap();
        assert_eq!(replicas.len(), 2, "{replicas:?}");
        assert!(replicas.iter().all(|l| l.contains(&format!(" slave {m} "))));
        // We replicate m too: listed with the others.
        hub.cluster_replicate(&m).unwrap();
        assert_eq!(hub.cluster_replicas(&m).unwrap().len(), 3);
        assert_eq!(
            hub.cluster_replicas(&r1),
            Err("The specified node is not a master".to_string())
        );
        assert_eq!(
            hub.cluster_replicas(&"z".repeat(40)),
            Err(format!("Unknown node {}", "z".repeat(40)))
        );
        assert_eq!(hub.count_failure_reports(&m), Ok(0));
        hub.pfail_reports
            .write()
            .entry(m.clone())
            .or_default()
            .insert(r1.clone());
        assert_eq!(hub.count_failure_reports(&m), Ok(1));
        assert!(hub.count_failure_reports(&"z".repeat(40)).is_err());
    }

    #[test]
    fn test_require_full_coverage_downs_the_cluster_while_a_slot_is_unserved() {
        let peer = |id: &str, slots: Vec<(u16, u16)>| ClusterNodeInfo {
            id: id.to_string(),
            ip: "127.0.0.1".to_string(),
            port: 7731,
            cport: 17731,
            flags: "master".to_string(),
            fail: FailState::Ok,
            shards: 0,
            master_id: "-".to_string(),
            ping_sent: 0,
            pong_recv: 0,
            config_epoch: 1,
            link_state: "connected".to_string(),
            slots,
            hostname: String::new(),
            repl_offset: 0,
            human_nodename: String::new(),
        };
        let state = |hub: &ClusterHub| {
            let info = hub.cluster_info();
            info.lines()
                .find_map(|l| l.strip_prefix("cluster_state:"))
                .unwrap_or_default()
                .trim()
                .to_string()
        };
        let hub = ClusterHub::new(7730);
        // A lone node on its default slots serves them all.
        update_coverage_state(&hub);
        assert!(!hub.is_down());
        // Joined: we serve 0-8191, a peer 8192-16382; 16383 has no owner.
        hub.slots_default.store(false, Ordering::SeqCst);
        *hub.my_slots.write() = vec![(0, 8191)];
        let other = "o".repeat(40);
        hub.nodes
            .write()
            .insert(other.clone(), peer(&other, vec![(8192, 16382)]));
        update_coverage_state(&hub);
        assert!(hub.is_down(), "a slot without an owner");
        assert_eq!(state(&hub), "fail");
        // Every slot served: up again.
        hub.nodes.write().get_mut(&other).unwrap().slots = vec![(8192, 16383)];
        update_coverage_state(&hub);
        assert!(!hub.is_down());
        assert_eq!(state(&hub), "ok");
        // The peer's master failed (no replica took over): down.
        hub.nodes.write().get_mut(&other).unwrap().fail = FailState::Fail;
        update_coverage_state(&hub);
        assert!(hub.is_down(), "slots of a failed master");
        assert_eq!(state(&hub), "fail");
        // cluster-require-full-coverage no: only the unserved slots are.
        hub.require_full_coverage.store(false, Ordering::SeqCst);
        update_coverage_state(&hub);
        assert!(!hub.is_down());
        assert_eq!(state(&hub), "ok");
    }

    #[test]
    fn test_a_master_in_a_minority_marks_the_cluster_down() {
        let hub = ClusterHub::new(7710);
        *hub.role.write() = "master".to_string();
        *hub.my_slots.write() = vec![(0, 5460)];
        hub.node_timeout_ms.store(1000, Ordering::Relaxed);
        let node = |id: &str, slots: Vec<(u16, u16)>, fail: FailState| ClusterNodeInfo {
            id: id.to_string(),
            ip: "127.0.0.1".to_string(),
            port: 7711,
            cport: 17711,
            flags: "master".to_string(),
            fail,
            shards: 0,
            master_id: "-".to_string(),
            ping_sent: 0,
            pong_recv: 0,
            config_epoch: 0,
            link_state: "connected".to_string(),
            slots,
            hostname: String::new(),
            repl_offset: 0,
            human_nodename: String::new(),
        };
        let (a, b) = ("a".repeat(40), "b".repeat(40));
        hub.nodes
            .write()
            .insert(a.clone(), node(&a, vec![(5461, 10922)], FailState::Ok));
        hub.nodes
            .write()
            .insert(b.clone(), node(&b, vec![(10923, 16383)], FailState::PFail));
        // Two of three masters reachable (us and A): a majority.
        update_cluster_state(&hub, 10_000);
        assert!(!hub.cluster_down.load(Ordering::Relaxed));
        // Only us: a minority.
        hub.nodes.write().get_mut(&a).unwrap().fail = FailState::PFail;
        update_cluster_state(&hub, 11_000);
        assert!(hub.cluster_down.load(Ordering::Relaxed));
        assert!(hub.cluster_info().contains("cluster_state:fail"));
        // Majority back: still down for the rejoin delay (1 s), then up.
        hub.nodes.write().get_mut(&a).unwrap().fail = FailState::Ok;
        update_cluster_state(&hub, 11_500);
        assert!(hub.cluster_down.load(Ordering::Relaxed));
        update_cluster_state(&hub, 12_000);
        assert!(!hub.cluster_down.load(Ordering::Relaxed));
        // A replica, or a master without slots, is never in a minority.
        *hub.my_slots.write() = Vec::new();
        hub.nodes.write().get_mut(&a).unwrap().fail = FailState::PFail;
        update_cluster_state(&hub, 13_000);
        assert!(!hub.cluster_down.load(Ordering::Relaxed));
    }

    fn unix_now_secs() -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs()
    }

    #[test]
    fn test_election_needs_data_and_a_majority_of_masters() {
        // We replicate M (0-5460), which failed; A and B serve the other
        // slots and vote. A always grants; B grants only when told to.
        let hub = ClusterHub::new(7700);
        hub.my_slots.write().clear();
        let m = "m".repeat(40);
        let b_grants = Arc::new(AtomicBool::new(false));
        let voter = |grants: Option<Arc<AtomicBool>>| {
            let l = (0..200)
                .find_map(|i| TcpListener::bind(("127.0.0.1", 47900 + i)).ok())
                .unwrap();
            let cport = l.local_addr().unwrap().port();
            std::thread::spawn(move || {
                for mut c in l.incoming().flatten() {
                    let mut buf = [0u8; 512];
                    let _ = c.read(&mut buf);
                    let yes = grants.as_ref().is_none_or(|g| g.load(Ordering::SeqCst));
                    let reply: &[u8] = if yes {
                        b"+FAILOVER_AUTH_ACK x 1\r\n"
                    } else {
                        b"-ERR vote rejected\r\n"
                    };
                    let _ = c.write_all(reply);
                }
            });
            cport
        };
        let node =
            |id: &str, cport: u16, slots: Vec<(u16, u16)>, fail: FailState| ClusterNodeInfo {
                id: id.to_string(),
                ip: "127.0.0.1".to_string(),
                port: cport - 10000,
                cport,
                flags: "master".to_string(),
                fail,
                shards: 0,
                master_id: "-".to_string(),
                ping_sent: 0,
                pong_recv: 0,
                config_epoch: 0,
                link_state: "connected".to_string(),
                slots,
                hostname: String::new(),
                repl_offset: 0,
                human_nodename: String::new(),
            };
        let (a_port, b_port) = (voter(None), voter(Some(b_grants.clone())));
        hub.nodes
            .write()
            .insert(m.clone(), node(&m, 17701, vec![(0, 5460)], FailState::Fail));
        let (a, b) = ("a".repeat(40), "b".repeat(40));
        hub.nodes.write().insert(
            a.clone(),
            node(&a, a_port, vec![(5461, 10922)], FailState::Ok),
        );
        hub.nodes.write().insert(
            b.clone(),
            node(&b, b_port, vec![(10923, 16383)], FailState::Ok),
        );
        *hub.role.write() = "slave".to_string();
        *hub.master_id.write() = m.clone();
        let won = |hub: &ClusterHub| *hub.role.read() == "master";

        // 1. Without the master's data, no election even if all would vote.
        b_grants.store(true, Ordering::SeqCst);
        hub.start_election();
        assert!(!won(&hub), "an empty replica took over");

        // 2. With data, one vote of three masters is not a majority (the
        // replica used to count a vote of its own).
        crate::replication::get_replication_hub(7700).pretend_synced();
        b_grants.store(false, Ordering::SeqCst);
        hub.start_election();
        assert!(!won(&hub), "promoted on one vote of three");

        // 3. Two of three would vote, but our data is too old for
        // cluster-replica-validity-factor (node timeout 15 s x 10 + 10 s
        // ping period): no election. Factor 0 lifts the bound.
        b_grants.store(true, Ordering::SeqCst);
        let repl = crate::replication::get_replication_hub(7700);
        let ago = |secs: u64| {
            repl.last_master_io_secs
                .store(unix_now_secs() - secs, Ordering::Relaxed)
        };
        ago(15 + 150 + 10 + 5);
        hub.start_election();
        assert!(!won(&hub), "a replica with stale data took over");
        hub.replica_validity_factor.store(0, Ordering::Relaxed);
        hub.start_election();
        assert!(won(&hub), "factor 0 still bounded the data age");
        assert_eq!(*hub.my_slots.read(), vec![(0, 5460)]);

        // 4. Within the bound, with the default factor: promoted too.
        let hub = ClusterHub::new(7701);
        hub.my_slots.write().clear();
        for (id, info) in [
            (&m, node(&m, 17701, vec![(0, 5460)], FailState::Fail)),
            (&a, node(&a, a_port, vec![(5461, 10922)], FailState::Ok)),
            (&b, node(&b, b_port, vec![(10923, 16383)], FailState::Ok)),
        ] {
            hub.nodes.write().insert(id.clone(), info);
        }
        *hub.role.write() = "slave".to_string();
        *hub.master_id.write() = m.clone();
        let repl = crate::replication::get_replication_hub(7701);
        repl.pretend_synced();
        repl.last_master_io_secs
            .store(unix_now_secs() - 20, Ordering::Relaxed);
        hub.start_election();
        assert!(won(&hub));
        assert_eq!(*hub.my_slots.read(), vec![(0, 5460)]);
    }

    #[test]
    fn test_bus_tick_never_waits_on_my_slots_holding_nodes() {
        // Client commands check `my_slots`, then read `nodes` (MOVED). If
        // the tick held `nodes` while waiting for `my_slots`, a writer on
        // each (ADDSLOTS, a slot claim) could close a cycle and hang the
        // node. Hold `my_slots` for writing: a tick must block on it
        // without holding `nodes`.
        let hub = Arc::new(ClusterHub::new(7800));
        let guard = hub.my_slots.write();
        let ticking = hub.clone();
        let tick = std::thread::spawn(move || cluster_bus_tick(&ticking));
        std::thread::sleep(Duration::from_millis(100));
        let nodes_free = hub
            .nodes
            .try_write_for(Duration::from_millis(500))
            .is_some();
        drop(guard);
        tick.join().unwrap();
        assert!(
            nodes_free,
            "the tick held `nodes` while waiting for `my_slots`"
        );
    }

    #[test]
    fn test_replicates_slot_only_for_its_masters_slots() {
        let hub = ClusterHub::new(7900);
        hub.my_slots.write().clear();
        let m = "m".repeat(40);
        handle_cluster_bus_line(&format!("MEET 127.0.0.1 7901 {m} 0"), &hub);
        handle_cluster_bus_line(&format!("PING {m} 0 master 0-5460"), &hub);
        assert!(!hub.replicates_slot(100), "a master replicates nothing");
        hub.cluster_replicate(&m).unwrap();
        assert!(hub.replicates_slot(100));
        assert!(!hub.replicates_slot(5461));
    }

    #[test]
    fn test_pfail_follows_the_configured_node_timeout() {
        let hub = ClusterHub::new(7950);
        hub.node_timeout_ms.store(1000, Ordering::Relaxed);
        let now = now_ms();
        for (id, silent) in [("a", 1200u64), ("b", 800)] {
            let id = id.repeat(40);
            handle_cluster_bus_line(&format!("MEET 127.0.0.1 7951 {id} 0"), &hub);
            hub.nodes.write().get_mut(&id).unwrap().pong_recv = now - silent;
            note_unreachable(&hub, &id, now, 99, false);
        }
        assert_eq!(hub.nodes.read()[&"a".repeat(40)].fail, FailState::PFail);
        assert_eq!(hub.nodes.read()[&"b".repeat(40)].fail, FailState::Ok);
    }

    #[test]
    fn test_mfstart_pauses_a_masters_writers_until_it_steps_down() {
        let hub = ClusterHub::new(7960);
        hub.cluster_addslotsrange(&[(0, 16383)]).unwrap();
        hub.current_epoch.store(9, Ordering::SeqCst);
        let reply = handle_cluster_bus_line(&format!("MFSTART {}", "r".repeat(40)), &hub).unwrap();
        assert!(reply.starts_with("+MFOFFSET "), "{reply}");
        // With our current epoch, which the replica's failover epoch must
        // pass.
        assert_eq!(reply.split_whitespace().nth(2), Some("9"), "{reply}");
        // And our slots, which the replica takes over.
        assert_eq!(reply.split_whitespace().nth(3), Some("0-16383"), "{reply}");
        assert!(crate::connection::is_client_paused().is_some());
        // Stepping down (a newer claim takes all its slots) lifts the pause.
        let new = "n".repeat(40);
        handle_cluster_bus_line(&format!("MEET 127.0.0.1 7961 {new} 0"), &hub);
        hub.claim_slots(&new, Some(5), vec![(0, 16383)]);
        assert_eq!(*hub.role.read(), "slave");
        assert!(crate::connection::is_client_paused().is_none());
        // A replica can't be asked.
        let reply = handle_cluster_bus_line(&format!("MFSTART {}", "r".repeat(40)), &hub).unwrap();
        assert!(reply.starts_with("-ERR"), "{reply}");
        crate::connection::unpause_clients();
    }

    #[test]
    fn test_peer_shards_give_single_hop_redirects() {
        // A peer announcing 2 shards serves slots 0-8191 on its port and
        // 8192-16383 on the next: CLUSTER SLOTS and MOVED say so.
        let hub = ClusterHub::new(7970);
        hub.my_slots.write().clear();
        let peer = "p".repeat(40);
        handle_cluster_bus_line(&format!("MEET 127.0.0.1 7971 {peer} 0"), &hub);
        handle_cluster_bus_line(
            &format!("PING {peer} 0 master 0-16383 shards=2 GOSSIP "),
            &hub,
        );
        let node = hub.nodes.read()[&peer].clone();
        assert_eq!(node.shards, 2);
        assert_eq!(node.port_for_slot(100), 7971);
        assert_eq!(node.port_for_slot(9000), 7972);
        let mut out = Vec::new();
        hub.cluster_slots(&mut out, 1);
        let slots = String::from_utf8_lossy(&out);
        assert!(
            slots.contains(":0\r\n:8191\r\n*3\r\n$9\r\n127.0.0.1\r\n:7971\r\n"),
            "{slots}"
        );
        assert!(
            slots.contains(":8192\r\n:16383\r\n*3\r\n$9\r\n127.0.0.1\r\n:7972\r\n"),
            "{slots}"
        );
        // A replica announces its master, so it is listed under it.
        let rep = "q".repeat(40);
        handle_cluster_bus_line(&format!("MEET 127.0.0.1 7981 {rep} 0"), &hub);
        handle_cluster_bus_line(
            &format!("PING {rep} 0 slave shards=2 of={peer} GOSSIP "),
            &hub,
        );
        assert_eq!(hub.nodes.read()[&rep].master_id, peer);
        let mut out = Vec::new();
        hub.cluster_slots(&mut out, 1);
        assert!(
            String::from_utf8_lossy(&out).contains(":7982\r\n"),
            "replica's shard-1 port listed"
        );
    }

    #[test]
    fn test_pong_from_a_forgotten_node_changes_nothing() {
        // A gossip exchange started before CLUSTER RESET (or FORGET) can
        // answer after it: the reply is from a node we no longer know, and
        // Redis ignores messages from unknown senders. Its epoch raised our
        // current epoch (test_cluster_bus_gossip_failover_e2e saw a reset
        // node at epoch 2, not 1) and it claimed slots.
        let hub = ClusterHub::new(7203);
        hub.my_slots.write().clear();
        let peer = "p".repeat(40);
        handle_cluster_bus_line(&format!("MEET 127.0.0.1 7204 {peer} 1 0-5460"), &hub);
        hub.cluster_reset(true).unwrap();
        let epoch = hub.current_epoch.load(Ordering::SeqCst);
        assert!(hub.apply_pong(&peer, &format!("+PONG {peer} 7 master 0-5460 cepoch=7")));
        assert_eq!(hub.current_epoch.load(Ordering::SeqCst), epoch);
        assert!(hub.nodes.read().is_empty());
        assert!(!hub.owns_slot(0));
        let mut out = Vec::new();
        hub.cluster_slots(&mut out, 1);
        assert_eq!(out, b"*0\r\n", "the forgotten node's slots were claimed");
    }

    #[test]
    fn test_gossiped_node_takes_its_slots_from_its_pongs() {
        // A node first heard of through gossip must accept its own PONGs,
        // even at epoch 0 (a fresh node), or its slots stay unknown here.
        let hub = ClusterHub::new(7200);
        hub.my_slots.write().clear();
        let sender = "s".repeat(40);
        let fresh = "f".repeat(40);
        handle_cluster_bus_line(&format!("MEET 127.0.0.1 7201 {sender} 1 0-5460"), &hub);
        handle_cluster_bus_line(
            &format!("PING {sender} 1 master 0-5460 GOSSIP {fresh},127.0.0.1,7202,17202,master,0"),
            &hub,
        );
        assert_eq!(hub.nodes.read()[&fresh].config_epoch, 0);
        assert!(hub.apply_pong(&fresh, &format!("+PONG {fresh} 0 master 10923-16383")));
        assert_eq!(hub.nodes.read()[&fresh].slots, vec![(10923, 16383)]);
    }

    #[test]
    fn test_peers_on_other_hosts_may_share_our_port() {
        // Placeholders rather than `cluster_meet`, which flags a cluster as
        // active process-wide and so changes other tests' key routing.
        let port = 7130;
        crate::netsec::set_bind_addrs(port, crate::netsec::parse_bind_spec("127.0.0.1").unwrap());
        let hub = ClusterHub::new(port);
        assert!(hub.is_my_addr("127.0.0.1", port));
        assert!(hub.is_my_addr("localhost", port));
        assert!(!hub.is_my_addr("127.0.0.2", port));
        assert!(!hub.is_my_addr("127.0.0.1", port + 1));

        hub.add_meet_placeholder("p2", "127.0.0.2", port, port + 10000, 0);
        hub.add_meet_placeholder("p3", "127.0.0.3", port, port + 10000, 0);
        // Already known at that address: no second placeholder.
        assert!(!hub.add_meet_placeholder("p3b", "127.0.0.3", port, port + 10000, 0));
        let mut addrs: Vec<String> = hub
            .nodes
            .read()
            .values()
            .map(|n| format!("{}:{}", n.ip, n.port))
            .collect();
        addrs.sort();
        assert_eq!(
            addrs,
            [format!("127.0.0.2:{port}"), format!("127.0.0.3:{port}")]
        );

        // A wildcard bind is reached on any loopback address.
        let wild = 7131;
        crate::netsec::set_bind_addrs(wild, crate::netsec::parse_bind_spec("*").unwrap());
        let hub = ClusterHub::new(wild);
        assert!(hub.is_my_addr("127.0.0.2", wild));
        assert!(!hub.is_my_addr("10.1.2.3", wild));
    }

    #[test]
    fn test_our_own_meet_is_not_taken_for_a_peer() {
        let hub = ClusterHub::new(7132);
        let me = hub.my_id();
        let reply = handle_cluster_bus_line(&format!("MEET 10.0.0.9 7132 {me} 3 0-16383"), &hub);
        assert!(reply.unwrap().starts_with("+PONG"));
        assert!(hub.nodes.read().is_empty());
    }

    #[test]
    fn test_rebalance_target_is_found_by_address_not_port_alone() {
        let hub = ClusterHub::new(7133);
        for (id, ip) in [("a", "127.0.0.2"), ("b", "127.0.0.3")] {
            let id = id.repeat(40);
            hub.nodes.write().insert(
                id.clone(),
                ClusterNodeInfo {
                    id,
                    ip: ip.to_string(),
                    port: 7000,
                    cport: 17000,
                    flags: "master".to_string(),
                    fail: FailState::Ok,
                    shards: 1,
                    master_id: "-".to_string(),
                    ping_sent: 0,
                    pong_recv: 0,
                    config_epoch: 1,
                    link_state: "connected".to_string(),
                    slots: Vec::new(),
                    hostname: String::new(),
                    repl_offset: 0,
                    human_nodename: String::new(),
                },
            );
        }
        let plan = |host: &str, port: u16| {
            let opts = RebalanceOptions {
                target_host_port: Some((host.to_string(), port, Some(1))),
                ..RebalanceOptions::default()
            };
            hub.compute_rebalance_plan(&opts).unwrap()
        };
        let p = plan("127.0.0.3", 7000);
        assert_eq!(p.len(), 1);
        assert_eq!(p[0].target_node_id, "b".repeat(40));
        assert_eq!(p[0].target_addr, "127.0.0.3:7000");
        // Port 7000 alone is ambiguous: a new target, not either master.
        let p = plan("10.9.9.9", 7000);
        assert_eq!(p[0].target_addr, "10.9.9.9:7000");
        assert!(![&"a".repeat(40), &"b".repeat(40)].contains(&&p[0].target_node_id));
    }

    #[test]
    fn test_peer_addr_takes_ipv4_ipv6_and_hostnames() {
        assert_eq!(
            peer_addr("10.0.0.1", 17000),
            Some("10.0.0.1:17000".parse().unwrap())
        );
        // "2001:db8::1:17000" does not parse as a socket address.
        assert_eq!(
            peer_addr("2001:db8::1", 17000),
            Some("[2001:db8::1]:17000".parse().unwrap())
        );
        let local = peer_addr("localhost", 17000).expect("localhost resolves");
        assert!(local.ip().is_loopback() && local.port() == 17000, "{local}");
        assert_eq!(peer_addr("bad host\n", 17000), None);
        assert!(valid_announced_ip("redis-node-1.example.com"));
        assert!(valid_announced_ip("2001:db8::1"));
        assert!(!valid_announced_ip("redis-node\nnext"));
        assert!(!valid_announced_ip("0.0.0.0"));
    }

    #[test]
    fn test_announced_address_is_what_peers_and_clients_see() {
        let hub = ClusterHub::new(7140);
        hub.cluster_enabled.store(true, Ordering::Relaxed);
        hub.num_shards.store(2, Ordering::Relaxed);
        // Unset: the address and ports we listen on.
        assert_eq!(
            (hub.my_ip().as_str(), hub.my_port(), hub.my_cport()),
            ("127.0.0.1", 7140, 17140)
        );
        assert!(
            hub.cluster_nodes()
                .contains(" 127.0.0.1:7140@17140 myself,master")
        );

        *hub.announce_ip.write() = Some("10.1.1.1".to_string());
        hub.announce_port.store(27000, Ordering::Relaxed);
        assert_eq!(hub.my_cport(), 37000); // announced port + 10000
        let nodes = hub.cluster_nodes();
        assert!(
            nodes.contains(" 10.1.1.1:27000@37000 myself,master"),
            "{nodes}"
        );
        let mut slots = Vec::new();
        hub.cluster_slots(&mut slots, 2);
        let slots = String::from_utf8(slots).unwrap();
        assert!(slots.contains("$8\r\n10.1.1.1\r\n:27000\r\n"), "{slots}");
        assert!(slots.contains("$8\r\n10.1.1.1\r\n:27001\r\n"), "{slots}");
        let mut shards = Vec::new();
        hub.cluster_shards(&mut shards);
        let shards = String::from_utf8(shards).unwrap();
        assert!(
            shards.contains("10.1.1.1") && !shards.contains("127.0.0.1"),
            "{shards}"
        );
        assert!(hub.is_my_addr("10.1.1.1", 27000));
        assert!(
            hub.announce_tokens()
                .contains("ip=10.1.1.1 port=27000 cport=37000")
        );

        hub.announce_bus_port.store(27555, Ordering::Relaxed);
        assert_eq!(hub.my_cport(), 27555);
        assert!(hub.cluster_nodes().contains(" 10.1.1.1:27000@27555 myself"));
    }

    #[test]
    fn test_peers_take_announced_addresses_from_meet_and_ping() {
        let hub = ClusterHub::new(7141);
        let peer = "e".repeat(40);
        handle_cluster_bus_line(&format!("MEET 10.2.2.2 27100 {peer} 1  cport=27555"), &hub);
        let addr = |hub: &ClusterHub| {
            let nodes = hub.nodes.read();
            let n = &nodes[&peer];
            (n.ip.clone(), n.port, n.cport)
        };
        assert_eq!(addr(&hub), ("10.2.2.2".to_string(), 27100, 27555));
        // Without the token, the bus port is the port + 10000, as before.
        let old = "f".repeat(40);
        handle_cluster_bus_line(&format!("MEET 10.2.2.3 7000 {old} 1 0-5"), &hub);
        assert_eq!(hub.nodes.read()[&old].cport, 17000);

        // A changed announcement reaches peers with the next PING.
        handle_cluster_bus_line(
            &format!("PING {peer} 1 master shards=1 ip=10.3.3.3 port=27200 cport=27600 GOSSIP "),
            &hub,
        );
        assert_eq!(addr(&hub), ("10.3.3.3".to_string(), 27200, 27600));
        // Neither an IP address nor a hostname, or zero ports: ignored.
        handle_cluster_bus_line(
            &format!("PING {peer} 1 master shards=1 ip=not_a_host port=0 cport=0 GOSSIP "),
            &hub,
        );
        assert_eq!(addr(&hub), ("10.3.3.3".to_string(), 27200, 27600));
        // A hostname is an address too (cluster-announce-ip may be one).
        handle_cluster_bus_line(
            &format!(
                "PING {peer} 1 master shards=1 ip=node-7.example.com port=27200 cport=27600 GOSSIP "
            ),
            &hub,
        );
        assert_eq!(addr(&hub), ("node-7.example.com".to_string(), 27200, 27600));
        assert!(!valid_announced_ip("0.0.0.0"));
        assert!(valid_announced_ip("::1"));
        assert!(valid_human_nodename("my-redis-node-1"));
        assert!(valid_human_nodename(""));
        for bad in ["a\nb", "a\tb", "a b", "a,b", "a=b", "a\"b", "a'b", "a\\b"] {
            assert!(!valid_human_nodename(bad), "{bad:?}");
        }
    }

    #[test]
    fn test_meet_takes_the_peers_address_from_its_connection_when_unannounced() {
        let ip = |s: &str| s.parse::<std::net::IpAddr>().unwrap();
        // The frame's own address is kept unless it is the default/wildcard.
        assert_eq!(meet_peer_ip("10.0.0.9", Some(ip("10.0.0.5"))), "10.0.0.9");
        assert_eq!(meet_peer_ip("127.0.0.1", Some(ip("10.0.0.5"))), "10.0.0.5");
        assert_eq!(meet_peer_ip("0.0.0.0", Some(ip("10.0.0.5"))), "10.0.0.5");
        assert_eq!(meet_peer_ip("garbage", Some(ip("10.0.0.5"))), "10.0.0.5");
        assert_eq!(
            meet_peer_ip("127.0.0.1", Some(ip("::ffff:10.0.0.5"))),
            "10.0.0.5"
        );
        assert_eq!(meet_peer_ip("127.0.0.1", None), "127.0.0.1");

        let hub = ClusterHub::new(7150);
        let peer = "d".repeat(40);
        let ends = (
            "10.0.0.5:41000".parse().unwrap(),
            "10.0.0.7:17150".parse().unwrap(),
        );
        handle_cluster_bus_line_from(&format!("MEET 127.0.0.1 7150 {peer} 1"), &hub, Some(ends));
        assert_eq!(hub.nodes.read()[&peer].ip, "10.0.0.5");
        // And we learned the address it reached us at.
        assert_eq!(hub.my_ip(), "10.0.0.7");
        assert!(hub.cluster_nodes().contains(" 10.0.0.7:7150@17150 myself"));
    }

    #[test]
    fn test_learned_address_yields_to_announced_and_keeps_off_loopback() {
        let ip = |s: &str| s.parse::<std::net::IpAddr>().unwrap();
        let hub = ClusterHub::new(7151);
        assert_eq!(hub.my_ip(), "127.0.0.1");
        hub.learn_my_ip(ip("10.0.0.7"));
        assert_eq!(hub.my_ip(), "10.0.0.7");
        assert!(hub.is_my_addr("10.0.0.7", 7151));
        // A MEET over loopback does not replace a real address...
        hub.learn_my_ip(ip("127.0.0.1"));
        assert_eq!(hub.my_ip(), "10.0.0.7");
        // ...a wildcard is never learned, another real address is.
        hub.learn_my_ip(ip("0.0.0.0"));
        hub.learn_my_ip(ip("::ffff:10.0.0.8"));
        assert_eq!(hub.my_ip(), "10.0.0.8");
        // cluster-announce-ip wins, and stops learning.
        *hub.announce_ip.write() = Some("192.0.2.1".to_string());
        hub.learn_my_ip(ip("10.0.0.9"));
        assert_eq!(hub.my_ip(), "192.0.2.1");
        *hub.announce_ip.write() = None;
        assert_eq!(hub.my_ip(), "10.0.0.8");
    }

    #[test]
    fn test_announcements_never_pair_a_given_away_slot_with_a_newer_epoch() {
        // A node gives slots away one by one as CLUSTER SETSLOT NODE does
        // (drop the slot, then bump the epoch) while its PINGs and PONGs
        // are built: none may carry a slot together with an epoch from
        // after the slot was dropped. Slot i is dropped before the bump to
        // epoch i + 2, so a frame at epoch e must hold no slot below e - 1.
        let hub = std::sync::Arc::new(ClusterHub::new(7990));
        const N: u16 = 3000;
        *hub.my_slots.write() = vec![(0, N - 1)];
        hub.slots_default.store(false, Ordering::SeqCst);
        hub.config_epoch.store(1, Ordering::SeqCst);
        hub.current_epoch.store(1, Ordering::SeqCst);
        let giver_done = std::sync::Arc::new(AtomicBool::new(false));
        let giver = {
            let hub = hub.clone();
            std::thread::spawn(move || {
                for slot in 0..N {
                    remove_slots(&mut hub.my_slots.write(), &[slot]);
                    hub.bump_config_epoch();
                }
            })
        };
        fn check(frame: &str, epoch_field: usize, slots_field: usize) {
            let f: Vec<&str> = frame.trim_end().split(' ').collect();
            let epoch: u64 = f[epoch_field].parse().unwrap();
            let lowest = f[slots_field]
                .split(',')
                .filter_map(|r| r.split('-').next()?.parse::<u64>().ok())
                .min();
            if let Some(lowest) = lowest {
                assert!(
                    lowest + 2 > epoch,
                    "slot {lowest}, given away before epoch {}, announced at epoch {epoch}",
                    lowest + 2
                );
            }
        }
        let readers: Vec<_> = (0..4)
            .map(|_| {
                let hub = hub.clone();
                let giver_done = giver_done.clone();
                std::thread::spawn(move || {
                    while !giver_done.load(Ordering::SeqCst) {
                        check(&hub.ping_frame(""), 2, 4);
                        check(&pong_reply(&hub), 2, 4);
                    }
                })
            })
            .collect();
        giver.join().unwrap();
        giver_done.store(true, Ordering::SeqCst);
        for r in readers {
            r.join().unwrap();
        }
    }

    #[test]
    fn test_default_slots_are_never_announced_and_dropped_on_meeting_a_node() {
        // A fresh node serves every slot while alone, but announces none.
        let hub = ClusterHub::new(7980);
        assert!(hub.has_default_slots());
        assert!(hub.owns_slot(0) && hub.owns_slot(16383));
        assert!(
            !pong_reply(&hub).contains("0-16383"),
            "{}",
            pong_reply(&hub)
        );
        assert!(!hub.ping_frame("").contains("0-16383"));
        // Met by a node of a cluster: it serves only assigned slots.
        let peer = "p".repeat(40);
        handle_cluster_bus_line(&format!("MEET 127.0.0.1 7981 {peer} 1 0-8191"), &hub);
        assert!(!hub.has_default_slots());
        assert!(hub.my_slots.read().is_empty());
        assert!(!hub.owns_slot(0) && !hub.owns_slot(16383));
        assert!(hub.nodes.read()[&peer].slots == vec![(0, 8191)]);

        // A PING from a node it doesn't know does the same.
        let hub = ClusterHub::new(7982);
        handle_cluster_bus_line(&format!("PING {peer} 1 master 0-8191 GOSSIP "), &hub);
        assert!(hub.my_slots.read().is_empty());

        // Slots assigned to it, all of them included, stay when it meets nodes.
        let hub = ClusterHub::new(7984);
        hub.cluster_addslotsrange(&[(0, 16383)]).unwrap();
        assert!(!hub.has_default_slots());
        assert!(pong_reply(&hub).contains(" 0-16383 "));
        handle_cluster_bus_line(&format!("MEET 127.0.0.1 7985 {peer} 0"), &hub);
        assert_eq!(*hub.my_slots.read(), vec![(0, 16383)]);

        // ADDSLOTS replaces the default slots; DELSLOTS keeps the rest.
        let hub = ClusterHub::new(7986);
        hub.cluster_addslots(&[5]).unwrap();
        assert_eq!(*hub.my_slots.read(), vec![(5, 5)]);
        let hub = ClusterHub::new(7987);
        hub.cluster_delslotsrange(&[(0, 99)]).unwrap();
        assert_eq!(*hub.my_slots.read(), vec![(100, 16383)]);
        assert!(!hub.has_default_slots());
    }

    #[test]
    fn test_default_slots_survive_a_restart_but_assigned_ones_stay_assigned() {
        let path = std::env::temp_dir().join(format!("nodes-default-{}.conf", std::process::id()));
        let hub = ClusterHub::new(7990);
        hub.set_config_file(path.clone());
        hub.save_config().unwrap();
        let restarted = ClusterHub::new(7990);
        assert!(restarted.load_config(&path).unwrap());
        assert!(restarted.has_default_slots());
        assert_eq!(*restarted.my_slots.read(), vec![(0, 16383)]);

        hub.cluster_addslotsrange(&[(0, 16383)]).unwrap();
        let restarted = ClusterHub::new(7990);
        assert!(restarted.load_config(&path).unwrap());
        assert!(!restarted.has_default_slots());
        assert_eq!(*restarted.my_slots.read(), vec![(0, 16383)]);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn test_cluster_info_counts_slots_by_their_masters_health() {
        let hub = ClusterHub::new(7994);
        assert!(
            hub.cluster_info()
                .contains("cluster_slots_assigned:16384\r\n")
        );
        hub.cluster_addslotsrange(&[(0, 99)]).unwrap();
        let peer = |id: &str, slots: Vec<(u16, u16)>, flags: &str, fail| ClusterNodeInfo {
            id: id.to_string(),
            ip: "127.0.0.1".to_string(),
            port: 7995,
            cport: 17995,
            flags: flags.to_string(),
            fail,
            shards: 1,
            master_id: "-".to_string(),
            ping_sent: 0,
            pong_recv: 0,
            config_epoch: 1,
            link_state: "connected".to_string(),
            slots,
            hostname: String::new(),
            repl_offset: 0,
            human_nodename: String::new(),
        };
        {
            let mut nodes = hub.nodes.write();
            for n in [
                peer("a", vec![(100, 199)], "master", FailState::PFail),
                peer("b", vec![(200, 299), (300, 309)], "master", FailState::Fail),
                peer("c", vec![(400, 499)], "master", FailState::Ok),
                peer("d", Vec::new(), "slave", FailState::Ok),
                peer("e", Vec::new(), "master", FailState::Ok),
            ] {
                nodes.insert(n.id.clone(), n);
            }
        }
        let info = hub.cluster_info();
        for field in [
            "cluster_slots_assigned:410\r\n",
            "cluster_slots_ok:200\r\n",
            "cluster_slots_pfail:100\r\n",
            "cluster_slots_fail:110\r\n",
            "cluster_known_nodes:6\r\n",
            "cluster_size:4\r\n",
        ] {
            assert!(info.contains(field), "{field} in {info}");
        }
    }

    #[test]
    fn test_slot_assignment_is_checked_as_in_redis() {
        let hub = ClusterHub::new(7996);
        hub.cluster_addslotsrange(&[(0, 99)]).unwrap();
        hub.nodes.write().insert(
            "peer".to_string(),
            ClusterNodeInfo {
                id: "peer".to_string(),
                ip: "127.0.0.1".to_string(),
                port: 7997,
                cport: 17997,
                flags: "master".to_string(),
                fail: FailState::Ok,
                shards: 1,
                master_id: "-".to_string(),
                ping_sent: 0,
                pong_recv: 0,
                config_epoch: 1,
                link_state: "connected".to_string(),
                slots: vec![(200, 299)],
                hostname: String::new(),
                repl_offset: 0,
                human_nodename: String::new(),
            },
        );
        // A slot some node holds can't be added: it would have two owners.
        assert_eq!(
            hub.cluster_addslots(&[150, 50]).unwrap_err(),
            "ERR Slot 50 is already busy"
        );
        assert_eq!(
            hub.cluster_addslotsrange(&[(150, 250)]).unwrap_err(),
            "ERR Slot 200 is already busy"
        );
        assert_eq!(
            hub.cluster_addslots(&[150, 151, 150]).unwrap_err(),
            "ERR Slot 150 specified multiple times"
        );
        assert_eq!(
            hub.cluster_delslotsrange(&[(90, 99), (95, 96)])
                .unwrap_err(),
            "ERR Slot 95 specified multiple times"
        );
        assert_eq!(
            hub.cluster_delslots(&[50, 150]).unwrap_err(),
            "ERR Slot 150 is already unassigned"
        );
        // Nothing changed on an error.
        assert_eq!(*hub.my_slots.read(), vec![(0, 99)]);
        hub.cluster_addslotsrange(&[(150, 199)]).unwrap();
        hub.cluster_delslots(&[0]).unwrap();
        assert_eq!(*hub.my_slots.read(), vec![(1, 99), (150, 199)]);
    }

    #[test]
    fn test_cluster_replicate_returns_the_master_to_sync_from() {
        let peer = |id: &str, port: u16, flags: &str| ClusterNodeInfo {
            id: id.to_string(),
            ip: "127.0.0.1".to_string(),
            port,
            cport: port + 10000,
            flags: flags.to_string(),
            fail: FailState::Ok,
            shards: 0,
            master_id: "-".to_string(),
            ping_sent: 0,
            pong_recv: 0,
            config_epoch: 1,
            link_state: "connected".to_string(),
            slots: Vec::new(),
            hostname: String::new(),
            repl_offset: 0,
            human_nodename: String::new(),
        };
        let hub = ClusterHub::new(7100);
        let master = "m".repeat(40);
        let replica = "r".repeat(40);
        hub.nodes
            .write()
            .insert(master.clone(), peer(&master, 7101, "master"));
        hub.nodes
            .write()
            .insert(replica.clone(), peer(&replica, 7102, "slave"));

        // A fresh node gives up the default slots it starts with.
        assert!(hub.has_default_slots());
        // A master serving slots would lose its keys to the sync.
        hub.cluster_addslotsrange(&[(0, 100)]).unwrap();
        assert!(
            hub.cluster_replicate(&master)
                .unwrap_err()
                .contains("without assigned slots")
        );
        hub.my_slots.write().clear();
        assert_eq!(
            hub.cluster_replicate(&hub.my_id()).unwrap_err(),
            "Can't replicate myself"
        );
        assert!(
            hub.cluster_replicate(&replica)
                .unwrap_err()
                .contains("not a replica")
        );
        assert!(
            hub.cluster_replicate(&"x".repeat(40))
                .unwrap_err()
                .starts_with("Unknown node")
        );
        assert_eq!(hub.replication_master_addr(), None);

        assert_eq!(
            hub.cluster_replicate(&master),
            Ok(("127.0.0.1".to_string(), 7101))
        );
        assert_eq!(
            hub.replication_master_addr(),
            Some(("127.0.0.1".to_string(), 7101))
        );

        // A restart (nodes.conf) knows which master to resume replicating.
        let path = std::env::temp_dir().join(format!("nodes-repl-{}.conf", std::process::id()));
        hub.set_config_file(path.clone());
        hub.save_config().unwrap();
        let restarted = ClusterHub::new(7100);
        assert!(restarted.load_config(&path).unwrap());
        assert_eq!(
            restarted.replication_master_addr(),
            Some(("127.0.0.1".to_string(), 7101))
        );
        let _ = std::fs::remove_file(&path);

        assert!(restarted.cluster_failover(false).is_ok());
        assert_eq!(restarted.replication_master_addr(), None);
        assert!(
            restarted
                .cluster_failover(false)
                .unwrap_err()
                .contains("to a replica")
        );
    }

    #[test]
    fn test_cluster_quorum_pfail_to_fail_escalation() {
        let hub = ClusterHub::new(7000);
        let node2_id = "node2_abcdef0123456789abcdef0123456789abcd".to_string();
        let node3_id = "node3_abcdef0123456789abcdef0123456789abcd".to_string();

        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;

        // Insert Node 2 and Node 3 as masters
        {
            let mut nodes = hub.nodes.write();
            nodes.insert(
                node2_id.clone(),
                ClusterNodeInfo {
                    id: node2_id.clone(),
                    ip: "127.0.0.1".to_string(),
                    port: 7001,
                    cport: 17001,
                    flags: "master".to_string(),
                    fail: FailState::Ok,
                    shards: 0,
                    master_id: "-".to_string(),
                    ping_sent: now,
                    pong_recv: now.saturating_sub(6000), // silent for 6s (>5s PFAIL threshold)
                    config_epoch: 1,
                    link_state: "connected".to_string(),
                    slots: vec![(0, 5460)],
                    hostname: String::new(),
                    repl_offset: 0,
                    human_nodename: String::new(),
                },
            );
            nodes.insert(
                node3_id.clone(),
                ClusterNodeInfo {
                    id: node3_id.clone(),
                    ip: "127.0.0.1".to_string(),
                    port: 7002,
                    cport: 17002,
                    flags: "master".to_string(),
                    fail: FailState::Ok,
                    shards: 0,
                    master_id: "-".to_string(),
                    ping_sent: now,
                    pong_recv: now,
                    config_epoch: 1,
                    link_state: "connected".to_string(),
                    slots: vec![(5461, 10922)],
                    hostname: String::new(),
                    repl_offset: 0,
                    human_nodename: String::new(),
                },
            );
        }

        // Masters serving slots: hub(7000) + node2 + node3 = 3, quorum 2.
        let quorum = failure_quorum(true, false, &hub.nodes.read());
        assert_eq!(quorum, 2);
        let node2_line = |hub: &ClusterHub| {
            hub.cluster_nodes()
                .lines()
                .find(|l| l.starts_with(&node2_id))
                .unwrap()
                .to_string()
        };

        // 1. Silent past the node timeout, our view alone: PFAIL, and it
        // keeps its role (and slots).
        note_unreachable(&hub, &node2_id, now, quorum, false);
        assert!(
            node2_line(&hub).contains(" master,fail? "),
            "{}",
            node2_line(&hub)
        );
        assert!(
            node2_line(&hub).ends_with(" 0-5460"),
            "{}",
            node2_line(&hub)
        );

        // 2. A replica's report does not count toward the quorum.
        let replica_id = "node4_abcdef0123456789abcdef0123456789abcd".to_string();
        let replica = ClusterNodeInfo {
            flags: "slave".to_string(),
            id: replica_id.clone(),
            port: 7003,
            cport: 17003,
            slots: Vec::new(),
            ..hub.nodes.read()[&node3_id].clone()
        };
        hub.nodes.write().insert(replica_id.clone(), replica);
        hub.pfail_reports
            .write()
            .entry(node2_id.clone())
            .or_default()
            .insert(replica_id.clone());
        note_unreachable(&hub, &node2_id, now, quorum, false);
        assert_eq!(hub.nodes.read()[&node2_id].fail, FailState::PFail);

        // 3. Node 3 (a master) gossips that it can't reach node 2 either:
        // FAIL.
        handle_cluster_bus_line(
            &format!(
                "PING {node3_id} 1 master 5461-10922 GOSSIP {node2_id},127.0.0.1,7001,17001,master|fail?,1"
            ),
            &hub,
        );
        assert!(hub.pfail_reports.read()[&node2_id].contains(&node3_id));
        note_unreachable(&hub, &node2_id, now, quorum, false);
        assert!(
            node2_line(&hub).contains(" master,fail "),
            "{}",
            node2_line(&hub)
        );

        // 4. Reading CLUSTER NODES changes nothing; hearing from the node
        // again clears it.
        let _ = hub.cluster_nodes();
        assert_eq!(hub.nodes.read()[&node2_id].fail, FailState::Fail);
        handle_cluster_bus_line(&format!("PING {} 1 master 0-5460", node2_id), &hub);
        assert_eq!(hub.nodes.read()[&node2_id].fail, FailState::Ok);
        assert!(
            node2_line(&hub).contains(" master - "),
            "{}",
            node2_line(&hub)
        );

        // 5. Test cluster_forget cleans up pfail_reports
        hub.pfail_reports
            .write()
            .entry(node2_id.clone())
            .or_default()
            .insert(node3_id.clone());
        assert!(!hub.pfail_reports.read().get(&node2_id).unwrap().is_empty());
        hub.cluster_forget(&node2_id).unwrap();
        assert!(!hub.pfail_reports.read().contains_key(&node2_id));
    }

    /// Nodes announce their human nodename; an invalid one is ignored, and
    /// our PINGs carry ours.
    #[test]
    fn test_human_nodename_is_gossiped() {
        let hub = Arc::new(ClusterHub::new(7195));
        let peer = "a".repeat(40);
        handle_cluster_bus_line(
            &format!(
                "PING {} 1 master GOSSIP {peer},127.0.0.1,7001,17001,master,1",
                "z".repeat(40)
            ),
            &hub,
        );
        handle_cluster_bus_line(&format!("PING {peer} 1 master nodename=prod-1"), &hub);
        assert_eq!(hub.nodes.read()[&peer].human_nodename, "prod-1");
        handle_cluster_bus_line(&format!("PING {peer} 1 master nodename=bad\\x"), &hub);
        assert_eq!(hub.nodes.read()[&peer].human_nodename, "prod-1");
        *hub.human_nodename.write() = "me-1".to_string();
        assert!(hub.ping_frame("").contains(" nodename=me-1"));
    }

    /// Nodes announce their current epoch; ours rises to a known peer's
    /// (not an unknown node's), and our PINGs carry ours.
    #[test]
    fn test_current_epoch_spreads_through_pings() {
        let hub = Arc::new(ClusterHub::new(7190));
        let known = "a".repeat(40);
        handle_cluster_bus_line(
            &format!(
                "PING {} 1 master GOSSIP {known},127.0.0.1,7001,17001,master,1",
                "z".repeat(40)
            ),
            &hub,
        );
        let before = hub.current_epoch.load(Ordering::SeqCst);
        handle_cluster_bus_line(&format!("PING {} 1 master cepoch=50", "u".repeat(40)), &hub);
        assert_eq!(hub.current_epoch.load(Ordering::SeqCst), before);
        handle_cluster_bus_line(&format!("PING {known} 1 master cepoch=9"), &hub);
        assert_eq!(hub.current_epoch.load(Ordering::SeqCst), before.max(9));
        assert!(
            hub.ping_frame("")
                .contains(&format!(" cepoch={}", before.max(9)))
        );
    }

    /// A master votes only for an epoch that beats both its current epoch
    /// and the failed master's config epoch (a claim at the master's epoch
    /// ties it, and the master keeps the slots on a tie); a refusal names
    /// the epoch to beat.
    #[test]
    fn test_vote_needs_an_epoch_above_the_failed_masters() {
        let hub = Arc::new(ClusterHub::new(7180));
        let m = "a".repeat(40);
        let r = "b".repeat(40);
        handle_cluster_bus_line(
            &format!(
                "PING {} 1 master GOSSIP {m},127.0.0.1,7001,17001,master,1",
                "z".repeat(40)
            ),
            &hub,
        );
        handle_cluster_bus_line(&format!("PING {m} 5 master 0-100"), &hub);
        hub.nodes.write().get_mut(&m).unwrap().fail = FailState::Fail;
        assert_eq!(hub.nodes.read()[&m].config_epoch, 5);
        // We serve slots, so we vote.
        *hub.my_slots.write() = vec![(101, 16383)];
        let ask = |epoch: u64| {
            handle_cluster_bus_line(&format!("FAILOVER_AUTH_REQUEST {r} {epoch} {m}"), &hub)
                .unwrap_or_default()
        };
        // The master's own epoch: refused, told to beat 5.
        let no = ask(5);
        assert!(
            no.starts_with("-ERR vote rejected") && no.contains("epoch=5"),
            "{no}"
        );
        assert!(ask(6).starts_with("+FAILOVER_AUTH_ACK"));
        // And not twice for one epoch.
        assert!(ask(6).starts_with("-ERR"));
    }

    /// `cluster-replica-votes`: every node is a voter, but only while fewer
    /// than 3 masters serve slots; the failure quorum then counts them all.
    #[test]
    fn test_replicas_vote_only_with_the_setting_and_fewer_than_3_masters() {
        let hub = Arc::new(ClusterHub::new(7182));
        *hub.role.write() = "slave".to_string();
        hub.my_slots.write().clear();
        let (m, r) = ("a".repeat(40), "b".repeat(40));
        handle_cluster_bus_line(
            &format!(
                "PING {} 1 master GOSSIP {m},127.0.0.1,7001,17001,master,1;{r},127.0.0.1,7002,17002,slave,1",
                "z".repeat(40)
            ),
            &hub,
        );
        handle_cluster_bus_line(&format!("PING {m} 1 master 0-16383"), &hub);
        let nodes = || hub.nodes.read().clone();
        let z = "z".repeat(40);
        hub.nodes.write().remove(&z);
        assert!(!hub.replicas_vote(false, &nodes()), "off by default");
        assert_eq!(failure_quorum(false, false, &nodes()), 1);
        hub.replica_votes.store(true, Ordering::Relaxed);
        assert!(hub.replicas_vote(false, &nodes()));
        // The master, the other replica and us: 2 of 3.
        assert_eq!(failure_quorum(false, true, &nodes()), 2);
        // Three masters serving slots: Redis's rule again.
        for (id, port, slots) in [("c", 7003, "0-1"), ("d", 7004, "2-3")] {
            let id = id.repeat(40);
            handle_cluster_bus_line(
                &format!("PING {z} 1 master GOSSIP {id},127.0.0.1,{port},1{port},master,1"),
                &hub,
            );
            handle_cluster_bus_line(&format!("PING {id} 2 master {slots}"), &hub);
        }
        hub.nodes.write().remove(&z);
        assert!(!hub.replicas_vote(false, &nodes()));
    }

    /// With `cluster-replica-votes` a replica grants votes like a master
    /// (one per epoch, for a failed master), but only to a candidate that
    /// says how much of the master's data it holds, at least as much as
    /// this replica.
    #[test]
    fn test_replica_votes_for_a_candidate_holding_as_much_data() {
        let hub = Arc::new(ClusterHub::new(7183));
        *hub.role.write() = "slave".to_string();
        hub.my_slots.write().clear();
        let (m, c) = ("a".repeat(40), "b".repeat(40));
        handle_cluster_bus_line(
            &format!(
                "PING {} 1 master GOSSIP {m},127.0.0.1,7001,17001,master,1;{c},127.0.0.1,7002,17002,slave,1",
                "z".repeat(40)
            ),
            &hub,
        );
        handle_cluster_bus_line(&format!("PING {m} 1 master 0-16383"), &hub);
        hub.nodes.write().remove(&"z".repeat(40));
        hub.nodes.write().get_mut(&m).unwrap().fail = FailState::Fail;
        let ask = |req: &str| handle_cluster_bus_line(req, &hub).unwrap_or_default();
        let offset = hub.my_repl_offset();
        // Off: a replica has no vote.
        assert!(ask(&format!("FAILOVER_AUTH_REQUEST {c} 2 {m} {offset}")).starts_with("-ERR"));
        hub.replica_votes.store(true, Ordering::Relaxed);
        // A candidate that doesn't say its offset: no vote.
        assert!(ask(&format!("FAILOVER_AUTH_REQUEST {c} 2 {m}")).starts_with("-ERR"));
        assert!(
            ask(&format!("FAILOVER_AUTH_REQUEST {c} 2 {m} {offset}"))
                .starts_with("+FAILOVER_AUTH_ACK")
        );
        // One vote per epoch.
        assert!(ask(&format!("FAILOVER_AUTH_REQUEST {c} 2 {m} {offset}")).starts_with("-ERR"));
    }

    /// CLUSTER SLOTS leaves failed replicas out, as Redis.
    #[test]
    fn test_cluster_slots_omits_failed_replicas() {
        let hub = Arc::new(ClusterHub::new(7170));
        let m = "a".repeat(40);
        let (ok, dead) = ("b".repeat(40), "c".repeat(40));
        // A peer gossips them all in; then each announces itself.
        handle_cluster_bus_line(
            &format!(
                "PING {} 1 master GOSSIP {m},127.0.0.1,7001,17001,master,1;\
                 {ok},127.0.0.1,7002,17002,slave,1;{dead},127.0.0.1,7003,17003,slave,1",
                "z".repeat(40)
            ),
            &hub,
        );
        handle_cluster_bus_line(&format!("PING {m} 1 master 0-16383"), &hub);
        for id in [&ok, &dead] {
            handle_cluster_bus_line(&format!("PING {id} 1 slave of={m}"), &hub);
        }
        hub.nodes.write().get_mut(&dead).unwrap().fail = FailState::Fail;
        let mut out = Vec::new();
        hub.cluster_slots(&mut out, 1);
        let out = String::from_utf8_lossy(&out);
        assert!(out.contains(&ok), "{out}");
        assert!(!out.contains(&dead), "{out}");
    }

    /// Replicas announce their replication offset; a candidate ranks below
    /// each live sibling replica of the same master holding more data.
    #[test]
    fn test_election_rank_follows_announced_offsets() {
        let hub = Arc::new(ClusterHub::new(7160));
        let m = "a".repeat(40);
        let (r1, r2, r3, other) = (
            "b".repeat(40),
            "c".repeat(40),
            "d".repeat(40),
            "e".repeat(40),
        );
        handle_cluster_bus_line(&format!("PING {m} 1 master 0-100"), &hub);
        // Each sibling gossips itself in, then PINGs its own announcement.
        for (id, of, offset) in [
            (&r1, &m, 900),
            (&r2, &m, 100),
            (&r3, &m, 500),
            (&other, &r1, 5000),
        ] {
            handle_cluster_bus_line(
                &format!("PING {m} 1 master 0-100 GOSSIP {id},127.0.0.1,7002,17002,slave,1"),
                &hub,
            );
            handle_cluster_bus_line(&format!("PING {id} 1 slave of={of} offset={offset}"), &hub);
        }
        assert_eq!(hub.nodes.read()[&r1].repl_offset, 900);
        // At 500: r1 (900) is ahead; r2 is behind; `other` replicates
        // someone else.
        assert_eq!(hub.election_rank(&m, 500), 1);
        assert_eq!(hub.election_rank(&m, 1000), 0);
        assert_eq!(hub.election_rank(&m, 0), 3);
        // A failed sibling doesn't count.
        hub.nodes.write().get_mut(&r1).unwrap().fail = FailState::Fail;
        assert_eq!(hub.election_rank(&m, 500), 0);
        // A master announces no offset.
        handle_cluster_bus_line(&format!("PING {r3} 2 master offset=7"), &hub);
        assert_eq!(hub.nodes.read()[&r3].repl_offset, 0);
    }

    /// CLUSTER FORGET refuses unknown nodes and ourselves, keeps the node
    /// out of gossip for the ban, and a peer's FORGET does the same here.
    #[test]
    fn test_cluster_forget_bans_node_from_gossip() {
        let hub = Arc::new(ClusterHub::new(7150));
        let peer = "a".repeat(40);
        let x = "b".repeat(40);
        let y = "c".repeat(40);
        let gossip = |id: &str| {
            handle_cluster_bus_line(
                &format!("PING {peer} 1 master 0-100 GOSSIP {id},127.0.0.1,7002,17002,master,1"),
                &hub,
            );
        };
        gossip(&x);
        gossip(&y);
        assert!(hub.nodes.read().contains_key(&x));
        assert!(hub.nodes.read().contains_key(&y));

        assert!(
            hub.cluster_forget(&hub.my_id())
                .unwrap_err()
                .contains("myself")
        );
        assert!(
            hub.cluster_forget(&"d".repeat(40))
                .unwrap_err()
                .starts_with("Unknown node")
        );
        hub.cluster_forget(&x).unwrap();
        assert!(!hub.nodes.read().contains_key(&x));
        // Still gossiped by others: not added back during the ban.
        gossip(&x);
        assert!(!hub.nodes.read().contains_key(&x));

        // A peer forgot y.
        handle_cluster_bus_line(&format!("FORGET {y}"), &hub);
        assert!(!hub.nodes.read().contains_key(&y));
        gossip(&y);
        assert!(!hub.nodes.read().contains_key(&y));

        // Once the ban ends, gossip may add it again.
        hub.forgotten.write().insert(x.clone(), 0);
        gossip(&x);
        assert!(hub.nodes.read().contains_key(&x));
    }

    #[test]
    fn test_cluster_setslot_migrating_importing_formatting() {
        let hub = Arc::new(ClusterHub::new(7100));
        let target_node_id = "0123456789abcdef0123456789abcdef01234567";

        // Initial state: no migrating slots
        let initial_nodes = hub.cluster_nodes();
        assert!(!initial_nodes.contains("->-"));
        assert!(!initial_nodes.contains("-<-"));

        // Set slot 500 to migrating
        hub.slot_states
            .write()
            .insert(500, ("migrating".to_string(), target_node_id.to_string()));
        let migrating_nodes = hub.cluster_nodes();
        assert!(migrating_nodes.contains(&format!("[500->-{}]", target_node_id)));

        // Set slot 600 to importing
        hub.slot_states
            .write()
            .insert(600, ("importing".to_string(), target_node_id.to_string()));
        let dual_nodes = hub.cluster_nodes();
        assert!(dual_nodes.contains(&format!("[500->-{}]", target_node_id)));
        assert!(dual_nodes.contains(&format!("[600-<-{}]", target_node_id)));

        // Reset to stable
        hub.slot_states.write().remove(&500);
        hub.slot_states.write().remove(&600);
        let stable_nodes = hub.cluster_nodes();
        assert!(!stable_nodes.contains("->-"));
        assert!(!stable_nodes.contains("-<-"));
    }

    #[test]
    fn test_cluster_check_and_auto_rebalance_planner() {
        let hub = Arc::new(ClusterHub::new(7200));

        // 1. Cluster check on standalone initial master
        let report = hub.cluster_check();
        assert!(report.ok);
        assert_eq!(report.masters, 1);
        assert_eq!(report.total_slots_assigned, 16384);
        assert!(report.open_slots.is_empty());
        assert!(report.duplicate_slots.is_empty());
        assert!(
            report
                .format_report()
                .contains("[OK] All 16384 slots covered")
        );

        // 2. Add peer master node with 0 slots initially
        let peer_id = "1111111111111111111111111111111111111111".to_string();
        hub.nodes.write().insert(
            peer_id.clone(),
            ClusterNodeInfo {
                id: peer_id.clone(),
                ip: "127.0.0.1".to_string(),
                port: 7201,
                cport: 17201,
                flags: "master".to_string(),
                fail: FailState::Ok,
                shards: 0,
                master_id: "-".to_string(),
                ping_sent: 0,
                pong_recv: 0,
                config_epoch: 2,
                link_state: "connected".to_string(),
                slots: Vec::new(),
                hostname: String::new(),
                repl_offset: 0,
                human_nodename: String::new(),
            },
        );

        // 3. Compute auto-rebalance plan between the 2 masters
        let opts = RebalanceOptions::default();
        let plan = hub.compute_rebalance_plan(&opts).expect("Plan computed");
        // Each master should have 8192 slots, so exactly 8192 slots should be planned to move from hub to peer
        assert_eq!(plan.len(), 8192);
        assert_eq!(plan[0].source_node_id, hub.my_id());
        assert_eq!(plan[0].target_node_id, peer_id);

        // 4. Test programmatic reshard plan: move exactly 50 slots
        let reshard_plan = hub
            .compute_reshard_plan(&peer_id, &hub.my_id(), 50)
            .expect("Reshard plan computed");
        assert_eq!(reshard_plan.len(), 50);

        // 5. Update peer slots to simulate balanced cluster (each has 8192 slots)
        let peer_slots = vec![(8192, 16383)];
        hub.nodes.write().get_mut(&peer_id).unwrap().slots = peer_slots;
        *hub.my_slots.write() = vec![(0, 8191)];

        // Re-check: cluster is fully covered with 2 masters
        let report2 = hub.cluster_check();
        assert!(report2.ok);
        assert_eq!(report2.masters, 2);
        assert_eq!(report2.total_slots_assigned, 16384);
        assert!(report2.open_slots.is_empty());

        // Auto-rebalance on already balanced cluster should generate 0 migration plans
        let plan_balanced = hub.compute_rebalance_plan(&opts).expect("Plan computed");
        assert_eq!(plan_balanced.len(), 0);
    }

    fn assert_sane(hub: &ClusterHub) {
        let nodes = hub.nodes.read();
        assert!(nodes.len() <= MAX_CLUSTER_NODES);
        for n in nodes.values() {
            let mut total = 0usize;
            for &(s, e) in &n.slots {
                assert!(s <= e && e < 16384, "{:?}", n.slots);
                total += (e - s) as usize + 1;
            }
            assert!(total <= 16384, "{total}");
        }
        for id in hub.pfail_reports.read().keys() {
            assert!(
                nodes.contains_key(id),
                "failure report for unknown node {id}"
            );
        }
    }

    #[test]
    fn test_parse_slot_ranges_keeps_only_real_slots() {
        assert_eq!(
            parse_slot_ranges("0-100,50-200,300-300"),
            vec![(0, 200), (300, 300)]
        );
        assert_eq!(
            parse_slot_ranges("0-65535,10-5,16384-16384,x-1,,-,7"),
            vec![]
        );
        assert_eq!(parse_slot_ranges("16383-16383"), vec![(16383, 16383)]);
        let many = vec!["0-16383"; 10_000].join(",");
        assert_eq!(parse_slot_ranges(&many), vec![(0, 16383)]);
    }

    /// Peer frames used to panic while holding the node-table lock (MEET with a
    /// port above 55535 overflowed `port + 10000`), poisoning it for every later
    /// CLUSTER command, or to store slot ranges past 16383 that later loops
    /// walked slot by slot.
    #[test]
    fn test_cluster_bus_rejects_hostile_frames() {
        let hub = ClusterHub::new(7300);
        for port in ["65535", "55536", "0", "-1", "x"] {
            assert_eq!(
                handle_cluster_bus_line(&format!("MEET 1.2.3.4 {port} badnode 1 0-1"), &hub),
                Some("-ERR invalid port\r\n".to_string())
            );
        }
        assert!(hub.nodes.read().is_empty());
        assert!(
            handle_cluster_bus_line("MEET 1.2.3.4 7301 peer 1 0-65535,9-3,10-20", &hub)
                .unwrap()
                .starts_with("+PONG ")
        );
        assert_eq!(hub.nodes.read()["peer"].slots, vec![(10, 20)]);
        assert_eq!(hub.nodes.read()["peer"].cport, 17301);

        // Failure reports about unknown nodes are not kept.
        handle_cluster_bus_line("PING peer 1 master 0-1 GOSSIP ghost,1.1.1.1,0,0,fail", &hub);
        assert!(hub.pfail_reports.read().is_empty());

        // Gossip and MEET stop adding nodes at the cap.
        let gossip: Vec<String> = (0..MAX_CLUSTER_NODES + 50)
            .map(|i| format!("g{i},10.0.0.1,{},{},master", 1000 + i, 11000 + i))
            .collect();
        handle_cluster_bus_line(
            &format!("PING peer 1 master 0-1 GOSSIP {}", gossip.join(";")),
            &hub,
        );
        assert_eq!(hub.nodes.read().len(), MAX_CLUSTER_NODES);
        assert_eq!(
            handle_cluster_bus_line("MEET 1.2.3.4 7302 another 1", &hub),
            Some("-ERR too many cluster nodes\r\n".to_string())
        );
        // A known node may still re-MEET.
        assert!(handle_cluster_bus_line("MEET 1.2.3.4 7301 peer 2", &hub).is_some());

        let ranges = vec!["0-65535"; 5000].join(",");
        handle_cluster_bus_line(&format!("FAILOVER_ANNOUNCE peer 3 {ranges}"), &hub);
        handle_cluster_bus_line(&format!("FAILOVER peer 4 {ranges},1-2"), &hub);
        assert_eq!(hub.nodes.read()["peer"].slots, vec![(1, 2)]);
        assert_sane(&hub);
        assert!(hub.nodes.try_write().is_some(), "node table lock left held");
        assert!(hub.cluster_check().masters > 0);
    }

    /// Cheap deterministic fuzz: random frames built from bus keywords and
    /// hostile numbers never panic and leave the node table within bounds.
    #[test]
    fn test_cluster_bus_frames_fuzz() {
        const WORDS: &[&str] = &[
            "MEET",
            "PING",
            "FAIL",
            "FAILOVER",
            "FAILOVER_AUTH_REQUEST",
            "FAILOVER_ANNOUNCE",
            "GOSSIP",
            "peer",
            "n1",
            "master",
            "slave",
            "fail",
            "fail?",
            "127.0.0.1",
            "0",
            "1",
            "65535",
            "55535",
            "55536",
            "16383",
            "16384",
            "18446744073709551615",
            "-1",
            "0-16383",
            "0-65535",
            "5-1",
            "1-2,3-4",
            "a,b,c,d,e",
            "n1,1.2.3.4,7000,17000,fail",
            "n2,1.2.3.4,65535,0,master,1;n3,::1,1,1,fail",
            ",,,,;;;",
            "\u{fffd}",
            "",
        ];
        let hub = ClusterHub::new(7400);
        *hub.role.write() = "master".to_string();
        let mut x: u64 = 0x9E37_79B9_7F4A_7C15;
        let mut next = || {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x
        };
        for _ in 0..20_000 {
            let n = (next() % 8) as usize;
            let line: Vec<&str> = (0..n)
                .map(|_| WORDS[(next() % WORDS.len() as u64) as usize])
                .collect();
            let _ = handle_cluster_bus_line(&line.join(" "), &hub);
        }
        assert_sane(&hub);
        let _ = hub.cluster_check();
        let _ = hub.cluster_nodes();
    }

    /// Frames are whole lines: one split across reads is reassembled, and a
    /// line longer than `MAX_BUS_LINE` drops the connection.
    #[test]
    fn test_cluster_bus_framing() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let hub = Arc::new(ClusterHub::new(7500));
        let server_hub = hub.clone();
        let server = std::thread::spawn(move || {
            for _ in 0..2 {
                let (s, _) = listener.accept().unwrap();
                s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
                handle_cluster_bus_conn(s, &server_hub);
            }
        });

        let mut c = TcpStream::connect(addr).unwrap();
        c.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        c.write_all(b"MEET 1.2.3.4 7501 split").unwrap();
        c.flush().unwrap();
        std::thread::sleep(Duration::from_millis(50));
        c.write_all(b" 1 0-5\r\n").unwrap();
        let mut buf = [0u8; 256];
        let n = c.read(&mut buf).unwrap();
        assert!(buf[..n].starts_with(b"+PONG "));
        assert_eq!(hub.nodes.read()["split"].slots, vec![(0, 5)]);
        drop(c);

        let mut c = TcpStream::connect(addr).unwrap();
        c.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let huge = vec![b'A'; MAX_BUS_LINE + 10];
        let _ = c.write_all(&huge);
        let mut rest = Vec::new();
        // The server hangs up without replying.
        assert!(matches!(c.read_to_end(&mut rest), Ok(0) | Err(_)));
        server.join().unwrap();
    }

    #[test]
    fn test_cluster_save_and_load_nodes_conf() {
        let dir = std::env::temp_dir().join(format!(
            "rudis_cluster_cfg_test_{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let cfg_path = dir.join("nodes-7600.conf");

        let hub = ClusterHub::new(7600);
        hub.set_config_file(cfg_path.clone());
        assert_eq!(hub.config_file_name(), "nodes-7600.conf");
        *hub.my_id.write() = "1111111111111111111111111111111111111111".to_string();
        hub.current_epoch.store(12, Ordering::SeqCst);
        hub.config_epoch.store(7, Ordering::SeqCst);
        hub.last_vote_epoch.store(5, Ordering::SeqCst);
        *hub.my_slots.write() = vec![(0, 5460), (10000, 10000)];
        hub.slot_states.write().insert(
            5460,
            (
                "migrating".to_string(),
                "2222222222222222222222222222222222222222".to_string(),
            ),
        );
        hub.slot_states.write().insert(
            5461,
            (
                "importing".to_string(),
                "2222222222222222222222222222222222222222".to_string(),
            ),
        );
        hub.nodes.write().insert(
            "2222222222222222222222222222222222222222".to_string(),
            ClusterNodeInfo {
                id: "2222222222222222222222222222222222222222".to_string(),
                ip: "127.0.0.1".to_string(),
                port: 7601,
                cport: 17601,
                flags: "master".to_string(),
                fail: FailState::Ok,
                shards: 0,
                master_id: "-".to_string(),
                ping_sent: 0,
                pong_recv: 0,
                config_epoch: 9,
                link_state: "connected".to_string(),
                slots: vec![(5461, 9999), (10001, 16383)],
                hostname: String::new(),
                repl_offset: 0,
                human_nodename: String::new(),
            },
        );
        hub.has_nodes.store(true, Ordering::Release);
        hub.save_config().unwrap();

        let loaded = ClusterHub::new(7600);
        assert!(loaded.load_config(&cfg_path).unwrap());
        assert_eq!(loaded.my_id(), "1111111111111111111111111111111111111111");
        assert_eq!(loaded.current_epoch.load(Ordering::Relaxed), 12);
        assert_eq!(loaded.config_epoch.load(Ordering::Relaxed), 7);
        assert_eq!(loaded.last_vote_epoch.load(Ordering::Relaxed), 5);
        assert_eq!(*loaded.my_slots.read(), vec![(0, 5460), (10000, 10000)]);
        assert_eq!(
            loaded.slot_states.read().get(&5460),
            Some(&(
                "migrating".to_string(),
                "2222222222222222222222222222222222222222".to_string()
            ))
        );
        assert_eq!(
            loaded.slot_states.read().get(&5461),
            Some(&(
                "importing".to_string(),
                "2222222222222222222222222222222222222222".to_string()
            ))
        );
        let peers = loaded.nodes.read();
        let peer = peers
            .get("2222222222222222222222222222222222222222")
            .unwrap();
        assert_eq!(peer.port, 7601);
        assert_eq!(peer.cport, 17601);
        assert_eq!(peer.config_epoch, 9);
        assert_eq!(peer.slots, vec![(5461, 9999), (10001, 16383)]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Malformed bus lines from a peer are ignored (no reply, no node added)
    /// rather than panicking.
    #[test]
    fn test_malformed_bus_lines_are_ignored() {
        let hub = ClusterHub::new(17002);
        for line in [
            "",
            "MEET",
            "MEET 1.2.3.4 notaport",
            "MEET 1.2.3.4 65535 short",
            "PING",
            "PING id notanepoch master",
            "PING id 1 master 99999-1",
            "PONG \u{0}\u{ff}",
            "FAIL",
            "BOGUS 1 2 3",
        ] {
            let _ = handle_cluster_bus_line(line, &hub);
        }
        assert!(!hub.cluster_nodes().contains("notaport"));
    }
}
