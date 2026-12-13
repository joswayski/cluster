//! CPU and memory readings for containers (cgroup v2) and the host (`/proc`).
//!
//! Every reader takes its root directory (`/sys/fs/cgroup`, `/proc`) so tests can point
//! it at a temporary directory.

use std::path::Path;

/// One reading of a container's resource use. CPU is cumulative, so a percentage needs
/// two readings (see [`cpu_percent`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ContainerStats {
    /// CPU time used since the container started, in microseconds.
    pub cpu_usage_usec: u64,
    pub memory_bytes: u64,
    /// `None` when the container has no memory limit.
    pub memory_limit_bytes: Option<u64>,
}

/// Reads `cpu.stat`, `memory.current` and `memory.max` from the cgroup v2 directory
/// `cgroup_path` (such as `/cluster/<id>`) under `cgroup_root`.
pub fn read_cgroup_stats(cgroup_root: &Path, cgroup_path: &str) -> Option<ContainerStats> {
    let dir = cgroup_root.join(cgroup_path.trim_start_matches('/'));
    let cpu_stat = std::fs::read_to_string(dir.join("cpu.stat")).ok()?;
    let cpu_usage_usec = cpu_stat
        .lines()
        .find_map(|l| l.strip_prefix("usage_usec "))?
        .trim()
        .parse()
        .ok()?;
    let memory_bytes = std::fs::read_to_string(dir.join("memory.current"))
        .ok()?
        .trim()
        .parse()
        .ok()?;
    // `max` means unlimited.
    let memory_limit_bytes = std::fs::read_to_string(dir.join("memory.max"))
        .ok()
        .and_then(|s| s.trim().parse().ok());
    Some(ContainerStats {
        cpu_usage_usec,
        memory_bytes,
        memory_limit_bytes,
    })
}

/// CPU use between two cumulative readings taken `elapsed_usec` apart, where 100% is one
/// fully busy core (as in `top`).
pub fn cpu_percent(before_usec: u64, after_usec: u64, elapsed_usec: u64) -> f64 {
    if elapsed_usec == 0 {
        return 0.0;
    }
    after_usec.saturating_sub(before_usec) as f64 * 100.0 / elapsed_usec as f64
}

/// Cumulative host CPU time from the `cpu` line of `/proc/stat`, in clock ticks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HostCpuTimes {
    pub busy: u64,
    pub total: u64,
}

impl HostCpuTimes {
    /// Share of all cores that was busy between `self` and the later reading `after`.
    pub fn percent_until(&self, after: &HostCpuTimes) -> f64 {
        let total = after.total.saturating_sub(self.total);
        if total == 0 {
            return 0.0;
        }
        after.busy.saturating_sub(self.busy) as f64 * 100.0 / total as f64
    }
}

pub fn read_host_cpu(proc_root: &Path) -> Option<HostCpuTimes> {
    let stat = std::fs::read_to_string(proc_root.join("stat")).ok()?;
    let fields: Vec<u64> = stat
        .lines()
        .find_map(|l| l.strip_prefix("cpu "))?
        .split_whitespace()
        .map(|f| f.parse().ok())
        .collect::<Option<_>>()?;
    // user nice system idle iowait irq softirq steal; guest time is already in user/nice.
    let total: u64 = fields.iter().take(8).sum();
    let idle = fields.get(3).copied().unwrap_or(0) + fields.get(4).copied().unwrap_or(0);
    Some(HostCpuTimes {
        busy: total.saturating_sub(idle),
        total,
    })
}

/// Host memory in use (`MemTotal - MemAvailable`) and in total, in bytes.
pub fn read_host_memory(proc_root: &Path) -> Option<(u64, u64)> {
    let meminfo = std::fs::read_to_string(proc_root.join("meminfo")).ok()?;
    let field = |name: &str| -> Option<u64> {
        let kib: u64 = meminfo
            .lines()
            .find_map(|l| l.strip_prefix(name)?.strip_prefix(':'))?
            .trim()
            .trim_end_matches("kB")
            .trim()
            .parse()
            .ok()?;
        Some(kib * 1024)
    };
    let total = field("MemTotal")?;
    let available = field("MemAvailable")?;
    Some((total.saturating_sub(available), total))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_cgroup_and_host_stats_from_a_root_dir() {
        let root = std::env::temp_dir().join(format!("cluster-stats-{}", uuid::Uuid::new_v4()));
        let limited = root.join("cluster/limited");
        let unlimited = root.join("cluster/unlimited");
        std::fs::create_dir_all(&limited).unwrap();
        std::fs::create_dir_all(&unlimited).unwrap();
        for dir in [&limited, &unlimited] {
            std::fs::write(
                dir.join("cpu.stat"),
                "usage_usec 1500000\nuser_usec 1000000\nsystem_usec 500000\n",
            )
            .unwrap();
            std::fs::write(dir.join("memory.current"), "52428800\n").unwrap();
        }
        std::fs::write(limited.join("memory.max"), "268435456\n").unwrap();
        std::fs::write(unlimited.join("memory.max"), "max\n").unwrap();

        let limited_stats = read_cgroup_stats(&root, "/cluster/limited").unwrap();
        assert_eq!(limited_stats.cpu_usage_usec, 1_500_000);
        assert_eq!(limited_stats.memory_bytes, 52_428_800);
        assert_eq!(limited_stats.memory_limit_bytes, Some(268_435_456));
        // "max" is no limit, not a parse failure that drops the whole reading.
        let unlimited_stats = read_cgroup_stats(&root, "/cluster/unlimited").unwrap();
        assert_eq!(unlimited_stats.memory_limit_bytes, None);
        assert_eq!(unlimited_stats.memory_bytes, 52_428_800);
        assert_eq!(read_cgroup_stats(&root, "/cluster/gone"), None);

        // 300ms of CPU over 500ms is 60% of a core; more than one core goes past 100%.
        assert_eq!(cpu_percent(1_500_000, 1_800_000, 500_000), 60.0);
        assert_eq!(cpu_percent(1_500_000, 2_500_000, 500_000), 200.0);
        // A restarted container's counter going backwards reads as idle, not a wrap.
        assert_eq!(cpu_percent(1_800_000, 100, 500_000), 0.0);

        // Busy is everything but idle + iowait; guest columns are not counted twice.
        std::fs::write(
            root.join("stat"),
            "cpu  100 0 50 800 50 0 0 0 30 0\ncpu0 100 0 50 800 50 0 0 0 30 0\n",
        )
        .unwrap();
        let before = read_host_cpu(&root).unwrap();
        assert_eq!(
            before,
            HostCpuTimes {
                busy: 150,
                total: 1000
            }
        );
        std::fs::write(root.join("stat"), "cpu  250 0 100 850 50 0 0 0 30 0\n").unwrap();
        let after = read_host_cpu(&root).unwrap();
        // 200 busy ticks out of 250 elapsed.
        assert_eq!(before.percent_until(&after), 80.0);

        std::fs::write(
            root.join("meminfo"),
            "MemTotal:        4000000 kB\nMemFree:          500000 kB\nMemAvailable:    3000000 kB\n",
        )
        .unwrap();
        assert_eq!(
            read_host_memory(&root),
            Some((1_000_000 * 1024, 4_000_000 * 1024))
        );
        let _ = std::fs::remove_dir_all(&root);
    }
}
