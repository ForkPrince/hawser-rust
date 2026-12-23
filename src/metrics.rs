//! Host metrics collection, port of `internal/metrics/collector.go`.
//! Linux `/proc` based; other platforms report zeros like Go.

use crate::docker::Client;
use crate::protocol::HostMetrics;
use std::sync::{Arc, Mutex};

#[derive(Clone, Copy, Default)]
struct CpuStats {
    user: u64,
    nice: u64,
    system: u64,
    idle: u64,
    iowait: u64,
}

pub struct Collector {
    docker_client: Arc<Client>,
    prev_cpu: Mutex<Option<CpuStats>>,
}

impl Collector {
    pub fn new(docker_client: Arc<Client>) -> Self {
        Collector {
            docker_client,
            prev_cpu: Mutex::new(None),
        }
    }

    pub async fn collect(&self) -> HostMetrics {
        let mut metrics = HostMetrics {
            cpu_cores: num_cpus(),
            ..Default::default()
        };
        if let Ok(usage) = self.collect_cpu() {
            metrics.cpu_usage = usage;
        }
        if let Ok((total, used, free)) = collect_memory() {
            metrics.memory_total = total;
            metrics.memory_used = used;
            metrics.memory_free = free;
        }
        // Go: os.Getenv("SKIP_DF_COLLECTION") == "" collects, so an
        // explicitly empty value still collects; only non-empty skips.
        if std::env::var_os("SKIP_DF_COLLECTION")
            .map(|v| v.is_empty())
            .unwrap_or(true)
        {
            if let Ok((total, used, free)) = self.collect_disk().await {
                metrics.disk_total = total;
                metrics.disk_used = used;
                metrics.disk_free = free;
            }
        }
        if let Ok((rx, tx)) = collect_network() {
            metrics.network_rx_bytes = rx;
            metrics.network_tx_bytes = tx;
        }
        if let Ok(uptime) = collect_uptime() {
            metrics.uptime = uptime;
        }
        metrics
    }

    fn collect_cpu(&self) -> Result<f64, String> {
        if !cfg!(target_os = "linux") {
            return Ok(0.0);
        }
        let content = std::fs::read_to_string("/proc/stat").map_err(|e| e.to_string())?;
        Ok(self.cpu_usage_from(&content))
    }

    pub fn cpu_usage_from(&self, proc_stat: &str) -> f64 {
        for line in proc_stat.lines() {
            if let Some(rest) = line.strip_prefix("cpu ") {
                let fields: Vec<&str> = rest.split_whitespace().collect();
                if fields.len() < 4 {
                    continue;
                }
                let parse = |i: usize| fields.get(i).and_then(|v| v.parse().ok()).unwrap_or(0);
                let current = CpuStats {
                    user: parse(0),
                    nice: parse(1),
                    system: parse(2),
                    idle: parse(3),
                    iowait: parse(4),
                };
                let mut prev = self.prev_cpu.lock().unwrap();
                let Some(prev_stats) = *prev else {
                    *prev = Some(current);
                    return 0.0;
                };
                let user_d = current.user.wrapping_sub(prev_stats.user);
                let nice_d = current.nice.wrapping_sub(prev_stats.nice);
                let system_d = current.system.wrapping_sub(prev_stats.system);
                let idle_d = current.idle.wrapping_sub(prev_stats.idle);
                let iowait_d = current.iowait.wrapping_sub(prev_stats.iowait);
                let total = user_d + nice_d + system_d + idle_d + iowait_d;
                if total == 0 {
                    return 0.0;
                }
                let usage = (user_d + nice_d + system_d) as f64 / total as f64 * 100.0;
                *prev = Some(current);
                return usage;
            }
        }
        0.0
    }

    async fn collect_disk(&self) -> Result<(u64, u64, u64), String> {
        let data_root = self
            .docker_client
            .get_data_root()
            .await
            .unwrap_or_else(|_| "/var/lib/docker".to_string());
        statfs(&data_root)
    }
}

pub fn num_cpus() -> i64 {
    std::thread::available_parallelism()
        .map(|n| n.get() as i64)
        .unwrap_or(1)
}

pub fn parse_meminfo(content: &str) -> (u64, u64, u64) {
    let (mut total, mut free, mut available, mut buffers, mut cached) =
        (0u64, 0u64, 0u64, 0u64, 0u64);
    for line in content.lines() {
        let fields: Vec<&str> = line.split_whitespace().collect();
        if fields.len() < 2 {
            continue;
        }
        let value: u64 = fields[1].parse::<u64>().unwrap_or(0) * 1024;
        match fields[0] {
            "MemTotal:" => total = value,
            "MemFree:" => free = value,
            "MemAvailable:" => available = value,
            "Buffers:" => buffers = value,
            "Cached:" => cached = value,
            _ => {}
        }
    }
    if available == 0 {
        available = free + buffers + cached;
    }
    (total, total.saturating_sub(available), available)
}

fn collect_memory() -> Result<(u64, u64, u64), String> {
    if !cfg!(target_os = "linux") {
        return Ok((0, 0, 0));
    }
    let content = std::fs::read_to_string("/proc/meminfo").map_err(|e| e.to_string())?;
    Ok(parse_meminfo(&content))
}

pub fn statfs(path: &str) -> Result<(u64, u64, u64), String> {
    let c_path = std::ffi::CString::new(path).map_err(|e| e.to_string())?;
    // SAFETY: statfs with a valid C string and out-pointer.
    unsafe {
        let mut stat: libc::statfs = std::mem::zeroed();
        if libc::statfs(c_path.as_ptr(), &mut stat) != 0 {
            return Err(std::io::Error::last_os_error().to_string());
        }
        let total = stat.f_blocks as u64 * stat.f_bsize as u64;
        let free = stat.f_bavail as u64 * stat.f_bsize as u64;
        Ok((total, total.saturating_sub(free), free))
    }
}

pub fn parse_net_dev(content: &str) -> (u64, u64) {
    let (mut rx_total, mut tx_total) = (0u64, 0u64);
    for (i, line) in content.lines().enumerate() {
        if i < 2 {
            continue;
        }
        let fields: Vec<&str> = line.split_whitespace().collect();
        if fields.len() < 10 {
            continue;
        }
        let iface = fields[0].trim_end_matches(':');
        if iface == "lo" {
            continue;
        }
        rx_total += fields[1].parse::<u64>().unwrap_or(0);
        tx_total += fields[9].parse::<u64>().unwrap_or(0);
    }
    (rx_total, tx_total)
}

fn collect_network() -> Result<(u64, u64), String> {
    if !cfg!(target_os = "linux") {
        return Ok((0, 0));
    }
    let content = std::fs::read_to_string("/proc/net/dev").map_err(|e| e.to_string())?;
    Ok(parse_net_dev(&content))
}

pub fn parse_uptime(content: &str) -> u64 {
    content
        .split_whitespace()
        .next()
        .and_then(|v| v.parse::<f64>().ok())
        .map(|v| v as u64)
        .unwrap_or(0)
}

fn collect_uptime() -> Result<u64, String> {
    if !cfg!(target_os = "linux") {
        return Ok(0);
    }
    let content = std::fs::read_to_string("/proc/uptime").map_err(|e| e.to_string())?;
    Ok(parse_uptime(&content))
}

/// Host uptime for `/_hawser/info` (0 on failure, like Go).
pub fn host_uptime() -> u64 {
    std::fs::read_to_string("/proc/uptime")
        .map(|c| parse_uptime(&c))
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn meminfo_parsing() {
        let content = "MemTotal:       16384000 kB\nMemFree:         1024000 kB\nMemAvailable:    8192000 kB\nBuffers:          512000 kB\nCached:          2048000 kB\n";
        let (total, used, free) = parse_meminfo(content);
        assert_eq!(total, 16384000 * 1024);
        assert_eq!(free, 8192000 * 1024);
        assert_eq!(used, total - free);
        // No MemAvailable: free+buffers+cached.
        let content2 = "MemTotal: 1000 kB\nMemFree: 100 kB\nBuffers: 50 kB\nCached: 50 kB\n";
        let (t, u, f) = parse_meminfo(content2);
        assert_eq!((t, u, f), (1000 * 1024, 800 * 1024, 200 * 1024));
    }

    #[test]
    fn net_dev_parsing_skips_loopback() {
        let content = "Inter-|   Receive                                                |  Transmit\n face |bytes    packets errs drop fifo frame compressed multicast|bytes    packets errs drop fifo colls carrier compressed\n    lo: 1000 10 0 0 0 0 0 0 1000 10 0 0 0 0 0 0\n  eth0: 5000 50 0 0 0 0 0 0 3000 30 0 0 0 0 0 0\n";
        assert_eq!(parse_net_dev(content), (5000, 3000));
    }

    #[test]
    fn uptime_parsing() {
        assert_eq!(parse_uptime("12345.67 890.12\n"), 12345);
        assert_eq!(parse_uptime(""), 0);
    }

    #[test]
    fn cpu_usage_delta() {
        let client = Arc::new(Client::new_unchecked(
            crate::docker::Endpoint::Unix("/nonexistent.sock".into()),
            "/nonexistent.sock".into(),
            30,
        ));
        let collector = Collector::new(client);
        assert_eq!(
            collector.cpu_usage_from("cpu  100 0 100 800 0 0 0 0 0 0\n"),
            0.0
        );
        // +100 user, +100 system, +800 idle => 20% busy.
        let usage = collector.cpu_usage_from("cpu  200 0 200 1600 0 0 0 0 0 0\n");
        assert!((usage - 20.0).abs() < 0.001, "{usage}");
    }

    #[test]
    fn statfs_root() {
        let (total, used, free) = statfs("/").unwrap();
        assert!(total > 0);
        assert_eq!(used + free, total);
    }
}
