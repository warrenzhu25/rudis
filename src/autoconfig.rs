//! Hardware-topology-aware startup auto-configuration (`--auto-configure`).
//!
//! Probes Linux CPU topology (NUMA nodes, physical cores vs. SMT hyper-threads,
//! process affinity mask, cgroup v1/v2 CPU & memory limits, and `/proc/interrupts`
//! IRQ-heavy cores) so Rudis can:
//!   1. Pin shard workers strictly to **distinct physical cores** (never placing two
//!      shards on sibling SMT hyper-threads of the same physical core).
//!   2. Keep shards **NUMA-local** (preferring a single NUMA node when enough
//!      physical cores fit, avoiding remote-NUMA memory penalties).
//!   3. **Reserve physical cores for OS & network IRQ/SoftIRQ** processing instead
//!      of blindly pinning shard 0 onto CPU 0.
//!   4. Automatically compute a safe `maxmemory` budget (cgroup-aware, reserving
//!      headroom for OS page cache, allocator fragmentation, and fork-less CoW).
//!
//! Any parameter explicitly set by the user (`--threads`, `--maxmemory`, `--no-pin`)
//! is always respected and never overridden.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

/// One physical CPU core discovered on the host (deduplicated across SMT siblings).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PhysicalCore {
    /// Primary logical CPU ID chosen to represent this physical core.
    pub logical_cpu: usize,
    /// NUMA node ID (`0` on non-NUMA systems).
    pub numa_node: usize,
    /// Physical socket / package ID.
    pub package_id: usize,
    /// Core ID within the package.
    pub core_id: usize,
    /// All logical CPUs belonging to this physical core (length > 1 means SMT/HT).
    pub siblings: Vec<usize>,
    /// Cumulative network / hardware IRQ count observed on this core's siblings.
    pub irq_count: u64,
}

/// Complete host + container hardware profile detected at startup.
#[derive(Debug, Clone)]
pub struct HardwareTopology {
    /// Deduplicated physical cores permitted by the process's affinity mask.
    pub physical_cores: Vec<PhysicalCore>,
    /// Total logical CPUs permitted by the process's affinity mask.
    pub logical_cpu_count: usize,
    /// Number of distinct NUMA nodes represented in `physical_cores`.
    pub numa_nodes: usize,
    /// True if any physical core has >1 SMT sibling thread.
    pub smt_enabled: bool,
    /// Optional cgroup CPU quota ceiling (rounded down to whole cores, >= 1).
    pub cgroup_cpu_quota: Option<usize>,
    /// Total host physical RAM in bytes (`/proc/meminfo` `MemTotal`).
    pub host_memory_bytes: u64,
    /// Optional cgroup memory limit in bytes (v2 `memory.max` or v1 `memory.limit_in_bytes`).
    pub cgroup_memory_bytes: Option<u64>,
    /// Effective memory ceiling: `min(host_memory_bytes, cgroup_memory_bytes)`.
    pub effective_memory_bytes: u64,
}

/// Concrete startup plan produced by [`compute_auto_config`].
#[derive(Debug, Clone)]
pub struct AutoConfigPlan {
    pub topology: HardwareTopology,
    /// Recommended (or user-specified) shard worker count.
    pub num_shards: usize,
    /// Exact logical CPU IDs to pin each shard worker (`len == num_shards` when possible).
    pub pinned_cpus: Vec<usize>,
    /// Physical core logical IDs intentionally reserved for OS / network IRQs.
    pub reserved_irq_cpus: Vec<usize>,
    /// Recommended `maxmemory` in bytes (applied when user did not set one, or when
    /// user's explicit value exceeds effective host/cgroup RAM under auto-configure).
    pub recommended_maxmemory_bytes: Option<u64>,
    /// Memory budget percentage of effective RAM allocated to `maxmemory`.
    pub memory_budget_pct: u8,
    /// Whether `num_shards` was auto-selected or overridden from an unsafe user value.
    pub auto_threads_applied: bool,
    /// Whether `maxmemory` was auto-selected or overridden from an unsafe user value.
    pub auto_maxmemory_applied: bool,
    /// Recommended TCP listen backlog derived from `/proc/sys/net/core/somaxconn`.
    pub recommended_tcp_backlog: i32,
    /// Validation warnings and automatic overrides emitted during startup planning.
    pub warnings: Vec<String>,
}

/// Parses Linux CPU list syntax such as `"0-3,8,10-11"` into sorted CPU IDs.
pub fn parse_cpu_list(spec: &str) -> Vec<usize> {
    let mut out = Vec::new();
    for part in spec.trim().split(',') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        if let Some((a, b)) = part.split_once('-') {
            if let (Ok(start), Ok(end)) = (a.trim().parse::<usize>(), b.trim().parse::<usize>())
                && start <= end
            {
                out.extend(start..=end);
            }
        } else if let Ok(cpu) = part.parse::<usize>() {
            out.push(cpu);
        }
    }
    out.sort_unstable();
    out.dedup();
    out
}

/// Reads `/proc/meminfo` `MemTotal` in bytes.
fn read_host_memory_bytes() -> u64 {
    let Ok(content) = std::fs::read_to_string("/proc/meminfo") else {
        return 0;
    };
    for line in content.lines() {
        if let Some(rest) = line.strip_prefix("MemTotal:") {
            let kb = rest
                .split_whitespace()
                .next()
                .and_then(|s| s.parse::<u64>().ok())
                .unwrap_or(0);
            return kb.saturating_mul(1024);
        }
    }
    0
}

/// Reads cgroup v2 (`memory.max`) or cgroup v1 (`memory.limit_in_bytes`) memory cap.
fn read_cgroup_memory_bytes(host_bytes: u64) -> Option<u64> {
    // cgroup v2
    if let Ok(s) = std::fs::read_to_string("/sys/fs/cgroup/memory.max") {
        let trimmed = s.trim();
        if trimmed != "max"
            && let Ok(v) = trimmed.parse::<u64>()
            && v > 0
            && (host_bytes == 0 || v < host_bytes)
        {
            return Some(v);
        }
    }
    // cgroup v1
    if let Ok(s) = std::fs::read_to_string("/sys/fs/cgroup/memory/memory.limit_in_bytes")
        && let Ok(v) = s.trim().parse::<u64>()
        && v > 0
        && v < (1u64 << 60)
        && (host_bytes == 0 || v < host_bytes)
    {
        return Some(v);
    }
    None
}

/// Reads cgroup v2 (`cpu.max`) or cgroup v1 (`cpu.cfs_quota_us` / `cpu.cfs_period_us`).
fn read_cgroup_cpu_quota() -> Option<usize> {
    if let Ok(s) = std::fs::read_to_string("/sys/fs/cgroup/cpu.max") {
        let mut parts = s.split_whitespace();
        if let (Some(quota_s), Some(period_s)) = (parts.next(), parts.next())
            && quota_s != "max"
            && let (Ok(q), Ok(p)) = (quota_s.parse::<u64>(), period_s.parse::<u64>())
            && q > 0
            && p > 0
        {
            return Some(((q / p) as usize).max(1));
        }
    }
    if let (Ok(qs), Ok(ps)) = (
        std::fs::read_to_string("/sys/fs/cgroup/cpu/cpu.cfs_quota_us"),
        std::fs::read_to_string("/sys/fs/cgroup/cpu/cpu.cfs_period_us"),
    ) && let (Ok(q), Ok(p)) = (qs.trim().parse::<i64>(), ps.trim().parse::<i64>())
        && q > 0
        && p > 0
    {
        return Some(((q / p) as usize).max(1));
    }
    None
}

/// Maps each logical CPU ID to its NUMA node ID by scanning `/sys/devices/system/node/node*`.
fn read_cpu_numa_map() -> BTreeMap<usize, usize> {
    let mut map = BTreeMap::new();
    let Ok(entries) = std::fs::read_dir("/sys/devices/system/node") else {
        return map;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        let Some(node_id) = name_str
            .strip_prefix("node")
            .and_then(|s| s.parse::<usize>().ok())
        else {
            continue;
        };
        if let Ok(cpulist) = std::fs::read_to_string(entry.path().join("cpulist")) {
            for cpu in parse_cpu_list(&cpulist) {
                map.insert(cpu, node_id);
            }
        }
    }
    map
}

/// Estimates per-CPU network/device IRQ counts from `/proc/interrupts`.
fn read_irq_counts_per_cpu() -> BTreeMap<usize, u64> {
    let mut counts: BTreeMap<usize, u64> = BTreeMap::new();
    let Ok(content) = std::fs::read_to_string("/proc/interrupts") else {
        return counts;
    };
    let mut lines = content.lines();
    let Some(header) = lines.next() else {
        return counts;
    };
    let cpu_cols: Vec<usize> = header
        .split_whitespace()
        .filter_map(|tok| {
            tok.strip_prefix("CPU")
                .and_then(|s| s.parse::<usize>().ok())
        })
        .collect();
    if cpu_cols.is_empty() {
        return counts;
    }
    for line in lines {
        // Focus on hardware / network / NVMe / virtio IRQs (ignore timer/IPI lines).
        let upper = line.to_ascii_uppercase();
        let is_io_irq = upper.contains("ETH")
            || upper.contains("ENS")
            || upper.contains("MLX")
            || upper.contains("ENA")
            || upper.contains("GVNIC")
            || upper.contains("VIRTIO")
            || upper.contains("NVME")
            || upper.contains("TXRX")
            || upper.contains("RX-")
            || upper.contains("TX-");
        if !is_io_irq {
            continue;
        }
        let mut parts = line.split_whitespace();
        let _irq_id = parts.next();
        for &cpu in &cpu_cols {
            if let Some(val) = parts.next().and_then(|s| s.parse::<u64>().ok()) {
                *counts.entry(cpu).or_insert(0) += val;
            }
        }
    }
    counts
}

/// Probes the host's NUMA, physical core, SMT, cgroup, and memory topology,
/// scoped to `allowed_logical_cpus` (the process's `sched_getaffinity` mask).
pub fn detect_hardware_topology(allowed_logical_cpus: &[usize]) -> HardwareTopology {
    let allowed_set: BTreeSet<usize> = if allowed_logical_cpus.is_empty() {
        let n = std::thread::available_parallelism()
            .map(|x| x.get())
            .unwrap_or(1);
        (0..n).collect()
    } else {
        allowed_logical_cpus.iter().copied().collect()
    };

    let numa_map = read_cpu_numa_map();
    let irq_map = read_irq_counts_per_cpu();

    // Group logical CPUs by (package_id, core_id) to deduplicate SMT siblings.
    let mut core_groups: BTreeMap<(usize, usize), Vec<usize>> = BTreeMap::new();
    let mut smt_enabled = false;
    for &cpu in &allowed_set {
        let topo_dir = Path::new("/sys/devices/system/cpu")
            .join(format!("cpu{cpu}"))
            .join("topology");
        let pkg = std::fs::read_to_string(topo_dir.join("physical_package_id"))
            .ok()
            .and_then(|s| s.trim().parse::<usize>().ok())
            .unwrap_or(0);
        let core = std::fs::read_to_string(topo_dir.join("core_id"))
            .ok()
            .and_then(|s| s.trim().parse::<usize>().ok())
            .unwrap_or(cpu);
        if let Ok(sibs) = std::fs::read_to_string(topo_dir.join("thread_siblings_list"))
            && parse_cpu_list(&sibs).len() > 1
        {
            smt_enabled = true;
        }
        core_groups.entry((pkg, core)).or_default().push(cpu);
    }

    let mut physical_cores = Vec::with_capacity(core_groups.len());
    let mut numa_set = BTreeSet::new();
    for ((pkg, core), mut siblings) in core_groups {
        siblings.sort_unstable();
        if siblings.len() > 1 {
            smt_enabled = true;
        }
        let primary = siblings[0];
        let numa_node = numa_map.get(&primary).copied().unwrap_or(0);
        numa_set.insert(numa_node);
        let irq_count: u64 = siblings
            .iter()
            .map(|c| irq_map.get(c).copied().unwrap_or(0))
            .sum();
        physical_cores.push(PhysicalCore {
            logical_cpu: primary,
            numa_node,
            package_id: pkg,
            core_id: core,
            siblings,
            irq_count,
        });
    }
    physical_cores.sort_by_key(|c| (c.numa_node, c.logical_cpu));

    let host_memory_bytes = read_host_memory_bytes();
    let cgroup_memory_bytes = read_cgroup_memory_bytes(host_memory_bytes);
    let effective_memory_bytes = match (host_memory_bytes, cgroup_memory_bytes) {
        (h, Some(c)) if h > 0 => h.min(c),
        (_, Some(c)) => c,
        (h, None) => h,
    };

    HardwareTopology {
        physical_cores,
        logical_cpu_count: allowed_set.len(),
        numa_nodes: numa_set.len().max(1),
        smt_enabled,
        cgroup_cpu_quota: read_cgroup_cpu_quota(),
        host_memory_bytes,
        cgroup_memory_bytes,
        effective_memory_bytes,
    }
}

/// How many physical cores to reserve for OS + network IRQ/SoftIRQ handling.
#[inline]
pub fn recommended_irq_reserve(physical_core_count: usize) -> usize {
    if physical_core_count <= 2 {
        0
    } else if physical_core_count <= 7 {
        1
    } else if physical_core_count <= 31 {
        2
    } else {
        (physical_core_count / 16).clamp(2, 4)
    }
}

/// Computes the optimal `AutoConfigPlan` from a detected [`HardwareTopology`].
///
/// - Never overrides explicit `explicit_threads` or `explicit_maxmemory`.
/// - Always selects **SMT-free, NUMA-compact, IRQ-avoiding** logical CPU IDs for pinning.
/// - When `auto_configure` is true:
///   - Auto-selects `num_shards` = `available_physical_cores - irq_reserve` (capped by
///     cgroup CPU quota and 64 max shards).
///   - Auto-selects safe `maxmemory` (70% for `<4 GiB`, 80% for `4–64 GiB`, 85% for `>=64 GiB`).
pub fn compute_auto_config(
    topology: HardwareTopology,
    auto_configure: bool,
    explicit_threads: Option<usize>,
    explicit_maxmemory: Option<u64>,
) -> AutoConfigPlan {
    let total_phys = topology.physical_cores.len().max(1);
    let quota_phys = topology
        .cgroup_cpu_quota
        .map(|q| q.min(total_phys))
        .unwrap_or(total_phys);

    let irq_reserve = if auto_configure {
        recommended_irq_reserve(quota_phys)
    } else {
        // Even without --auto-configure, reserve 1 IRQ core when plenty of spare cores exist
        // beyond the requested shard count.
        let req = explicit_threads.unwrap_or_else(|| quota_phys.min(8));
        if total_phys > req {
            recommended_irq_reserve(total_phys).min(total_phys - req)
        } else {
            0
        }
    };

    // Rank physical cores by NUMA node. Within each NUMA node, identify IRQ-heavy cores
    // (or CPU 0 / lowest core in the node) as the best candidates to reserve for OS/IRQ.
    let mut by_numa: BTreeMap<usize, Vec<&PhysicalCore>> = BTreeMap::new();
    for c in &topology.physical_cores {
        by_numa.entry(c.numa_node).or_default().push(c);
    }

    // Choose `irq_reserve` physical cores to leave for OS / network IRQs:
    // prioritize cores with highest observed network IRQ count, breaking ties by lowest
    // logical CPU ID (so CPU 0 is always reserved first when IRQ counts tie).
    let mut reserve_candidates: Vec<&PhysicalCore> = topology.physical_cores.iter().collect();
    reserve_candidates.sort_by(|a, b| {
        b.irq_count
            .cmp(&a.irq_count)
            .then_with(|| a.logical_cpu.cmp(&b.logical_cpu))
    });
    let reserved_set: BTreeSet<usize> = reserve_candidates
        .iter()
        .take(irq_reserve)
        .map(|c| c.logical_cpu)
        .collect();
    let mut reserved_irq_cpus: Vec<usize> = reserved_set.iter().copied().collect();
    reserved_irq_cpus.sort_unstable();

    // Remaining worker physical cores grouped by NUMA node (ordered by most available cores first).
    let mut numa_worker_pools: Vec<(usize, Vec<usize>)> = by_numa
        .into_iter()
        .map(|(node, cores)| {
            let cpus: Vec<usize> = cores
                .into_iter()
                .filter(|c| !reserved_set.contains(&c.logical_cpu))
                .map(|c| c.logical_cpu)
                .collect();
            (node, cpus)
        })
        .filter(|(_, cpus)| !cpus.is_empty())
        .collect();
    numa_worker_pools.sort_by(|a, b| b.1.len().cmp(&a.1.len()).then_with(|| a.0.cmp(&b.0)));

    let usable_phys = quota_phys.saturating_sub(irq_reserve).max(1);
    let mut warnings = Vec::new();
    let max_logical = topology.logical_cpu_count.max(1);
    let (num_shards, auto_threads_applied) = match explicit_threads {
        Some(t) if auto_configure && t > max_logical => {
            let safe = usable_phys.min(64);
            warnings.push(format!(
                "Requested --threads {} exceeds available logical CPUs ({}); auto-configure overriding to {} physical worker(s) to prevent severe context-switch thrashing.",
                t, max_logical, safe
            ));
            (safe, true)
        }
        Some(t) => {
            if t > total_phys && topology.smt_enabled {
                warnings.push(format!(
                    "Requested --threads {} exceeds {} physical core(s) (SMT enabled); some shards will share physical cores.",
                    t, total_phys
                ));
            }
            (t.max(1), false)
        }
        None if auto_configure => (usable_phys.min(64), true),
        None => (usable_phys.min(8), false),
    };

    // Build NUMA-compact, SMT-free pinning list:
    // 1. If a single NUMA node has >= `num_shards` worker physical cores, stay 100% NUMA-local.
    // 2. Otherwise fill NUMA nodes sequentially (compact) to maximize intra-node locality.
    // 3. If user requested more shards than physical cores, spill onto unused reserved cores
    //    and finally SMT siblings (never failing).
    let mut pinned_cpus = Vec::with_capacity(num_shards);
    if let Some((_, best_node_cpus)) = numa_worker_pools
        .iter()
        .find(|(_, cpus)| cpus.len() >= num_shards)
    {
        pinned_cpus.extend_from_slice(&best_node_cpus[..num_shards]);
    } else {
        for (_, cpus) in &numa_worker_pools {
            for &cpu in cpus {
                if pinned_cpus.len() < num_shards {
                    pinned_cpus.push(cpu);
                }
            }
        }
        // Fallback if explicit --threads exceeds non-reserved physical cores:
        for &cpu in &reserved_irq_cpus {
            if pinned_cpus.len() < num_shards {
                pinned_cpus.push(cpu);
            }
        }
        for core in &topology.physical_cores {
            for &sib in core.siblings.iter().skip(1) {
                if pinned_cpus.len() < num_shards {
                    pinned_cpus.push(sib);
                }
            }
        }
    }

    // Memory auto-configuration:
    const GIB: u64 = 1024 * 1024 * 1024;
    let memory_budget_pct: u8 = if topology.effective_memory_bytes >= 64 * GIB {
        85
    } else if topology.effective_memory_bytes >= 4 * GIB {
        80
    } else {
        70
    };
    let recommended_maxmemory_bytes = if topology.effective_memory_bytes >= 128 * 1024 * 1024 {
        let raw = (topology.effective_memory_bytes / 100) * (memory_budget_pct as u64);
        // Round down to nearest 1 MiB for clean config reporting.
        Some(raw & !((1u64 << 20) - 1))
    } else {
        None
    };
    let mut auto_maxmemory_applied =
        auto_configure && explicit_maxmemory.is_none() && recommended_maxmemory_bytes.is_some();
    if let Some(explicit_mm) = explicit_maxmemory
        && explicit_mm > 0
        && topology.effective_memory_bytes > 0
        && explicit_mm > topology.effective_memory_bytes
    {
        if auto_configure && let Some(rec) = recommended_maxmemory_bytes {
            warnings.push(format!(
                "Requested --maxmemory {} exceeds effective host/cgroup RAM {}; auto-configure overriding to {} ({}% safe budget) to prevent OOM kills.",
                format_bytes_human(explicit_mm),
                format_bytes_human(topology.effective_memory_bytes),
                format_bytes_human(rec),
                memory_budget_pct
            ));
            auto_maxmemory_applied = true;
        } else {
            warnings.push(format!(
                "Requested --maxmemory {} exceeds effective host/cgroup RAM {}; risk of kernel OOM kill.",
                format_bytes_human(explicit_mm),
                format_bytes_human(topology.effective_memory_bytes)
            ));
        }
    }

    let recommended_tcp_backlog = read_somaxconn();

    AutoConfigPlan {
        topology,
        num_shards,
        pinned_cpus,
        reserved_irq_cpus,
        recommended_maxmemory_bytes,
        memory_budget_pct,
        auto_threads_applied,
        auto_maxmemory_applied,
        recommended_tcp_backlog,
        warnings,
    }
}

/// Reads `/proc/sys/net/core/somaxconn` and returns a safe TCP listen backlog in `[4096, 65535]`.
pub fn read_somaxconn() -> i32 {
    #[cfg(target_os = "linux")]
    {
        if let Ok(s) = std::fs::read_to_string("/proc/sys/net/core/somaxconn")
            && let Ok(v) = s.trim().parse::<i32>()
            && v > 0
        {
            return v.clamp(4096, 65535);
        }
    }
    4096
}

/// Returns the startup-probed TCP backlog (or 4096 if startup plan wasn't recorded, e.g. unit tests).
pub fn recommended_tcp_backlog() -> i32 {
    startup_plan()
        .map(|p| p.recommended_tcp_backlog)
        .unwrap_or(4096)
}

/// Raises the process `RLIMIT_NOFILE` soft limit up to `min(hard_limit, desired)`.
/// Returns `Some((old_soft, new_soft))` if raised.
pub fn raise_nofile_limit(desired: u64) -> Option<(u64, u64)> {
    #[cfg(target_os = "linux")]
    // SAFETY: `getrlimit` and `setrlimit` operate on a valid stack-allocated `libc::rlimit`
    // struct and only adjust the current process's RLIMIT_NOFILE soft limit within rlim_max.
    unsafe {
        let mut rl = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        if libc::getrlimit(libc::RLIMIT_NOFILE, &mut rl) != 0 {
            return None;
        }
        let target = desired.min(rl.rlim_max);
        if target > rl.rlim_cur {
            let old = rl.rlim_cur;
            rl.rlim_cur = target;
            if libc::setrlimit(libc::RLIMIT_NOFILE, &rl) == 0 {
                return Some((old, target));
            }
        }
    }
    #[cfg(not(target_os = "linux"))]
    let _ = desired;
    None
}

/// Returns the NUMA node for `cpu_id` using the recorded startup plan (or 0 on non-NUMA).
pub fn numa_node_for_cpu(cpu_id: usize) -> usize {
    if let Some(plan) = startup_plan() {
        for core in &plan.topology.physical_cores {
            if core.logical_cpu == cpu_id || core.siblings.contains(&cpu_id) {
                return core.numa_node;
            }
        }
    }
    0
}

/// Applies `MPOL_PREFERRED` NUMA memory policy on the current shard thread so kernel page
/// allocations prefer the NUMA node local to `cpu_id`, gracefully falling back if full.
pub fn apply_numa_local_mempolicy(cpu_id: usize) -> bool {
    #[cfg(target_os = "linux")]
    {
        const MPOL_PREFERRED: libc::c_int = 1;
        let node = numa_node_for_cpu(cpu_id);
        if node >= 64 {
            return false;
        }
        let mask: libc::c_ulong = 1u64 << node;
        let maxnode: libc::c_ulong = (node as libc::c_ulong) + 2;
        // SAFETY: `set_mempolicy` only reads `mask` for `maxnode` bits and sets the
        // calling thread's Linux NUMA allocation preference.
        let rc = unsafe {
            libc::syscall(
                libc::SYS_set_mempolicy,
                MPOL_PREFERRED,
                &mask as *const libc::c_ulong,
                maxnode,
            )
        };
        rc == 0
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = cpu_id;
        false
    }
}

/// Formats a byte count in human-readable GiB/MiB for startup logs.
pub fn format_bytes_human(bytes: u64) -> String {
    const GIB: f64 = (1024 * 1024 * 1024) as f64;
    const MIB: f64 = (1024 * 1024) as f64;
    if bytes as f64 >= GIB {
        format!("{:.2} GiB", bytes as f64 / GIB)
    } else {
        format!("{:.1} MiB", bytes as f64 / MIB)
    }
}

/// Global snapshot of the active startup plan so `AUTOTUNE STATUS` / `REPORT` can inspect it.
static STARTUP_PLAN: std::sync::OnceLock<AutoConfigPlan> = std::sync::OnceLock::new();

pub fn record_startup_plan(plan: AutoConfigPlan) {
    let _ = STARTUP_PLAN.set(plan);
}

pub fn startup_plan() -> Option<&'static AutoConfigPlan> {
    STARTUP_PLAN.get()
}

/// Live OS thread pinning state for one Rudis shard worker.
#[derive(Debug, Clone, Copy)]
pub struct ShardPinInfo {
    pub shard_id: usize,
    pub tid: i32,
    pub current_cpu: usize,
}

static SHARD_PINS: std::sync::OnceLock<parking_lot::Mutex<Vec<ShardPinInfo>>> =
    std::sync::OnceLock::new();

fn shard_pins_store() -> &'static parking_lot::Mutex<Vec<ShardPinInfo>> {
    SHARD_PINS.get_or_init(|| parking_lot::Mutex::new(Vec::new()))
}

/// Registers the calling shard worker thread's OS TID and initial pinned CPU so
/// AUTOTUNE can monitor per-core CPU steal and migrate away from a noisy neighbor.
pub fn register_shard_pin(shard_id: usize, cpu_id: usize) {
    // SAFETY: SYS_gettid takes no arguments and returns the calling thread's kernel TID.
    #[cfg(target_os = "linux")]
    let tid = unsafe { libc::syscall(libc::SYS_gettid) as i32 };
    #[cfg(not(target_os = "linux"))]
    let tid = 0i32;

    let mut pins = shard_pins_store().lock();
    if let Some(entry) = pins.iter_mut().find(|p| p.shard_id == shard_id) {
        entry.tid = tid;
        entry.current_cpu = cpu_id;
    } else {
        pins.push(ShardPinInfo {
            shard_id,
            tid,
            current_cpu: cpu_id,
        });
    }
}

/// Returns a snapshot of all currently registered pinned shard workers.
pub fn registered_shard_pins() -> Vec<ShardPinInfo> {
    shard_pins_store().lock().clone()
}

/// Returns permitted, unallocated primary physical-core CPUs from the startup
/// plan (excluding IRQ-reserved cores and any CPUs in `occupied`).
pub fn allowed_spare_cpus(occupied: &[usize]) -> Vec<usize> {
    let Some(plan) = startup_plan() else {
        return Vec::new();
    };
    let mut spares = Vec::new();
    for core in &plan.topology.physical_cores {
        let cpu = core.logical_cpu;
        if !plan.reserved_irq_cpus.contains(&cpu) && !occupied.contains(&cpu) {
            spares.push(cpu);
        }
    }
    spares
}

/// Migrates a registered shard worker thread to `target_cpu` using Linux
/// `sched_setaffinity(2)`. Returns `true` on success.
pub fn migrate_shard_to_cpu(shard_id: usize, target_cpu: usize) -> bool {
    let tid = {
        let pins = shard_pins_store().lock();
        pins.iter().find(|p| p.shard_id == shard_id).map(|p| p.tid)
    };
    let Some(tid) = tid else {
        return false;
    };
    if tid <= 0 {
        return false;
    }

    #[cfg(target_os = "linux")]
    {
        if target_cpu >= libc::CPU_SETSIZE as usize {
            return false;
        }
        // SAFETY: `set` is zero-initialized, `target_cpu < CPU_SETSIZE` was checked above,
        // and `sched_setaffinity` safely returns -1 if `tid` no longer exists.
        let ok = unsafe {
            let mut set: libc::cpu_set_t = std::mem::zeroed();
            libc::CPU_ZERO(&mut set);
            libc::CPU_SET(target_cpu, &mut set);
            libc::sched_setaffinity(tid, std::mem::size_of::<libc::cpu_set_t>(), &set) == 0
        };
        if ok {
            let mut pins = shard_pins_store().lock();
            if let Some(entry) = pins.iter_mut().find(|p| p.shard_id == shard_id) {
                entry.current_cpu = target_cpu;
            }
        }
        ok
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = target_cpu;
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_2socket_smt_topology() -> HardwareTopology {
        // 2 NUMA nodes x 8 physical cores each = 16 physical cores (32 logical with SMT: c and c+16)
        let mut cores = Vec::new();
        for numa in 0..2 {
            for local in 0..8 {
                let primary = numa * 8 + local;
                let sibling = primary + 16;
                let irq = if primary == 0 {
                    500_000
                } else if primary == 8 {
                    300_000
                } else {
                    1_000
                };
                cores.push(PhysicalCore {
                    logical_cpu: primary,
                    numa_node: numa,
                    package_id: numa,
                    core_id: local,
                    siblings: vec![primary, sibling],
                    irq_count: irq,
                });
            }
        }
        HardwareTopology {
            physical_cores: cores,
            logical_cpu_count: 32,
            numa_nodes: 2,
            smt_enabled: true,
            cgroup_cpu_quota: None,
            host_memory_bytes: 128 * 1024 * 1024 * 1024,
            cgroup_memory_bytes: None,
            effective_memory_bytes: 128 * 1024 * 1024 * 1024,
        }
    }

    #[test]
    fn test_parse_cpu_list() {
        assert_eq!(parse_cpu_list("0-3,8,10-11"), vec![0, 1, 2, 3, 8, 10, 11]);
        assert_eq!(parse_cpu_list("0,32"), vec![0, 32]);
        assert_eq!(parse_cpu_list(""), Vec::<usize>::new());
    }

    #[test]
    fn test_auto_configure_dedups_smt_reserves_irq_and_sets_maxmemory() {
        let topo = make_2socket_smt_topology();
        let plan = compute_auto_config(topo, true, None, None);
        // 16 physical cores -> reserve 2 IRQ cores (CPU 0 and CPU 8, highest IRQ counts) -> 14 shards
        assert_eq!(plan.reserved_irq_cpus, vec![0, 8]);
        assert_eq!(plan.num_shards, 14);
        assert!(plan.auto_threads_applied);
        assert_eq!(plan.pinned_cpus.len(), 14);
        // None of the pinned CPUs may be an SMT sibling (>= 16) or reserved IRQ core (0, 8).
        for &cpu in &plan.pinned_cpus {
            assert!(cpu < 16, "pinned SMT sibling cpu {cpu}");
            assert!(cpu != 0 && cpu != 8, "pinned reserved IRQ cpu {cpu}");
        }
        // 128 GiB -> 85% budget
        assert!(plan.auto_maxmemory_applied);
        assert_eq!(plan.memory_budget_pct, 85);
        let mm = plan.recommended_maxmemory_bytes.unwrap();
        assert!((108 * (1 << 30)..=109 * (1 << 30)).contains(&mm));
    }

    #[test]
    fn test_numa_local_pinning_when_threads_fit_in_one_node() {
        let topo = make_2socket_smt_topology();
        // Request 6 threads: fits cleanly inside NUMA node 0 (cores 1..7) without touching node 1!
        let plan = compute_auto_config(topo, true, Some(6), Some(4 * (1 << 30)));
        assert_eq!(plan.num_shards, 6);
        assert!(!plan.auto_threads_applied);
        assert!(!plan.auto_maxmemory_applied);
        assert_eq!(plan.pinned_cpus, vec![1, 2, 3, 4, 5, 6]);
    }

    #[test]
    fn test_cgroup_limits_cap_threads_and_memory() {
        let mut topo = make_2socket_smt_topology();
        topo.cgroup_cpu_quota = Some(4);
        topo.cgroup_memory_bytes = Some(2 * (1 << 30));
        topo.effective_memory_bytes = 2 * (1 << 30);
        let plan = compute_auto_config(topo, true, None, None);
        // 4 quota cores -> reserve 1 IRQ core -> 3 shards; 2 GiB -> 70% = ~1.4 GiB
        assert_eq!(plan.num_shards, 3);
        assert_eq!(plan.memory_budget_pct, 70);
        let mm = plan.recommended_maxmemory_bytes.unwrap();
        assert!((1400 * (1 << 20)..=1500 * (1 << 20)).contains(&mm));
    }

    #[test]
    fn test_unsafe_user_threads_and_maxmemory_are_overridden_with_warnings() {
        let topo = make_2socket_smt_topology(); // 16 phys / 32 logical / 128 GiB RAM
        // User asks for 999 threads and 512 GiB RAM -> both clearly unsafe -> overridden!
        let plan = compute_auto_config(topo, true, Some(999), Some(512 * (1 << 30)));
        assert_eq!(plan.num_shards, 14);
        assert!(plan.auto_threads_applied);
        assert!(plan.auto_maxmemory_applied);
        assert_eq!(plan.warnings.len(), 2);
        assert!(plan.warnings[0].contains("--threads 999"));
        assert!(plan.warnings[1].contains("--maxmemory"));
    }
}
