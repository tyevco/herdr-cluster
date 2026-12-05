//! Linux cgroup v2 memory / CPU / PSI telemetry.
//!
//! Parsers take file contents as `&str` so they are testable anywhere. When the
//! cgroup files are missing (macOS, Windows, cgroup v1) the sampler falls back
//! to [`MockHealth`] values.

use std::path::{Path, PathBuf};
use std::time::Instant;

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Sample {
    pub mem_used_bytes: u64,
    pub mem_limit_bytes: u64,
    pub mem_psi_avg10: f32,
    pub cpu_usage_ratio: f32,
}

/// Fixed telemetry used when no cgroup v2 hierarchy is available.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct MockHealth {
    pub mem_used_bytes: u64,
    pub mem_limit_bytes: u64,
    pub mem_psi_avg10: f32,
    pub cpu_usage_ratio: f32,
}

impl Default for MockHealth {
    fn default() -> Self {
        MockHealth {
            mem_used_bytes: 1 << 30,
            mem_limit_bytes: 8 << 30,
            mem_psi_avg10: 0.0,
            cpu_usage_ratio: 0.05,
        }
    }
}

/// `memory.current` / `memory.max`: a byte count, or `max` for unlimited.
pub fn parse_bytes(s: &str) -> Option<u64> {
    let t = s.trim();
    if t == "max" {
        return None;
    }
    t.parse().ok()
}

/// `MemTotal:  16314252 kB` from /proc/meminfo, in bytes.
pub fn parse_meminfo_total(s: &str) -> Option<u64> {
    s.lines().find_map(|l| {
        let rest = l.strip_prefix("MemTotal:")?;
        let kb: u64 = rest.split_whitespace().next()?.parse().ok()?;
        Some(kb * 1024)
    })
}

/// `some avg10=1.23 avg60=... total=...` from a PSI file.
pub fn parse_psi_some_avg10(s: &str) -> Option<f32> {
    let line = s.lines().find(|l| l.starts_with("some "))?;
    line.split_whitespace()
        .find_map(|kv| kv.strip_prefix("avg10="))
        .and_then(|v| v.parse().ok())
}

/// `usage_usec 123456` from cpu.stat.
pub fn parse_cpu_usage_usec(s: &str) -> Option<u64> {
    s.lines()
        .find_map(|l| l.strip_prefix("usage_usec ")?.trim().parse().ok())
}

/// `cpu.max`: `<quota> <period>` or `max <period>`. Returns allowed CPUs.
pub fn parse_cpu_max(s: &str) -> Option<f32> {
    let mut it = s.split_whitespace();
    let quota = it.next()?;
    let period: f32 = it.next()?.parse().ok()?;
    if quota == "max" || period <= 0.0 {
        return None;
    }
    let q: f32 = quota.parse().ok()?;
    Some(q / period)
}

pub struct CgroupSampler {
    root: PathBuf,
    mock: Option<MockHealth>,
    prev_cpu: Option<(u64, Instant)>,
    cpus: f32,
}

impl CgroupSampler {
    pub fn new(root: impl Into<PathBuf>, mock: Option<MockHealth>) -> Self {
        let root = root.into();
        let host_cpus = std::thread::available_parallelism()
            .map(|n| n.get() as f32)
            .unwrap_or(1.0);
        let cpus = read(&root.join("cpu.max"))
            .and_then(|s| parse_cpu_max(&s))
            .map(|c| c.min(host_cpus))
            .unwrap_or(host_cpus)
            .max(0.01);
        let mock = mock.or_else(|| {
            if root.join("memory.current").exists() {
                None
            } else {
                tracing::warn!(root = %root.display(), "no cgroup v2 memory.current; reporting mock telemetry");
                Some(MockHealth::default())
            }
        });
        CgroupSampler {
            root,
            mock,
            prev_cpu: None,
            cpus,
        }
    }

    pub fn is_mock(&self) -> bool {
        self.mock.is_some()
    }

    pub fn sample(&mut self) -> Sample {
        if let Some(m) = self.mock {
            return Sample {
                mem_used_bytes: m.mem_used_bytes,
                mem_limit_bytes: m.mem_limit_bytes,
                mem_psi_avg10: m.mem_psi_avg10,
                cpu_usage_ratio: m.cpu_usage_ratio,
            };
        }
        let mem_used_bytes = read(&self.root.join("memory.current"))
            .and_then(|s| parse_bytes(&s))
            .unwrap_or(0);
        let mem_limit_bytes = read(&self.root.join("memory.max"))
            .and_then(|s| parse_bytes(&s))
            .or_else(|| read(Path::new("/proc/meminfo")).and_then(|s| parse_meminfo_total(&s)))
            .unwrap_or(u64::MAX);
        let mem_psi_avg10 = read(&self.root.join("memory.pressure"))
            .and_then(|s| parse_psi_some_avg10(&s))
            .unwrap_or(0.0);
        let now = Instant::now();
        let cpu_usage_ratio =
            match read(&self.root.join("cpu.stat")).and_then(|s| parse_cpu_usage_usec(&s)) {
                Some(usage) => {
                    let r = match self.prev_cpu {
                        Some((prev, at)) if usage >= prev => {
                            let elapsed = now.duration_since(at).as_micros() as f32;
                            if elapsed > 0.0 {
                                ((usage - prev) as f32 / (elapsed * self.cpus)).clamp(0.0, 1.0)
                            } else {
                                0.0
                            }
                        }
                        _ => 0.0,
                    };
                    self.prev_cpu = Some((usage, now));
                    r
                }
                None => 0.0,
            };
        Sample {
            mem_used_bytes,
            mem_limit_bytes,
            mem_psi_avg10,
            cpu_usage_ratio,
        }
    }
}

fn read(p: &Path) -> Option<String> {
    std::fs::read_to_string(p).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parsers() {
        assert_eq!(parse_bytes("123456\n"), Some(123456));
        assert_eq!(parse_bytes("max\n"), None);
        assert_eq!(
            parse_meminfo_total("MemTotal:       16314252 kB\nMemFree: 1 kB\n"),
            Some(16314252 * 1024)
        );
        let psi = "some avg10=12.50 avg60=3.00 avg300=1.00 total=99\nfull avg10=2.00 avg60=0.00 avg300=0.00 total=1\n";
        assert_eq!(parse_psi_some_avg10(psi), Some(12.5));
        assert_eq!(
            parse_cpu_usage_usec("usage_usec 5000\nuser_usec 4000\n"),
            Some(5000)
        );
        assert_eq!(parse_cpu_max("200000 100000\n"), Some(2.0));
        assert_eq!(parse_cpu_max("max 100000\n"), None);
    }

    #[test]
    fn sampler_reads_fixture_cgroup() {
        let d = tempfile::tempdir().unwrap();
        let w = |n: &str, s: &str| std::fs::write(d.path().join(n), s).unwrap();
        w("memory.current", "1073741824\n");
        w("memory.max", "4294967296\n");
        w(
            "memory.pressure",
            "some avg10=3.25 avg60=0 avg300=0 total=0\n",
        );
        w("cpu.stat", "usage_usec 1000\n");
        w("cpu.max", "100000 100000\n");
        let mut s = CgroupSampler::new(d.path(), None);
        assert!(!s.is_mock());
        let a = s.sample();
        assert_eq!(a.mem_used_bytes, 1 << 30);
        assert_eq!(a.mem_limit_bytes, 4 << 30);
        assert_eq!(a.mem_psi_avg10, 3.25);
        assert_eq!(a.cpu_usage_ratio, 0.0, "first sample has no delta");
        std::thread::sleep(std::time::Duration::from_millis(20));
        w("cpu.stat", "usage_usec 11000\n");
        let b = s.sample();
        assert!(
            b.cpu_usage_ratio > 0.0 && b.cpu_usage_ratio <= 1.0,
            "{}",
            b.cpu_usage_ratio
        );
    }

    #[test]
    fn unlimited_memory_falls_back_to_meminfo() {
        let d = tempfile::tempdir().unwrap();
        std::fs::write(d.path().join("memory.current"), "10\n").unwrap();
        std::fs::write(d.path().join("memory.max"), "max\n").unwrap();
        let mut s = CgroupSampler::new(d.path(), None);
        let lim = s.sample().mem_limit_bytes;
        if cfg!(target_os = "linux") {
            assert!(lim > 10 && lim != u64::MAX);
        }
    }

    #[test]
    fn missing_cgroup_is_mock() {
        let d = tempfile::tempdir().unwrap();
        let mut s = CgroupSampler::new(d.path(), None);
        assert!(s.is_mock());
        assert_eq!(
            s.sample().mem_limit_bytes,
            MockHealth::default().mem_limit_bytes
        );
    }
}
