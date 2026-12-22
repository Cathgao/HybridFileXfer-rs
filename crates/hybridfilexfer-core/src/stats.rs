use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

#[derive(Debug, Clone)]
pub struct ChannelSnapshot {
    pub channel_id: usize,
    pub label: String,
    pub bytes: u64,
    pub ema_bps: u64,
    pub chunks: u64,
}

#[derive(Debug, Clone)]
pub struct TransferSnapshot {
    pub total_bytes: u64,
    pub total_files: u64,
    pub total_dirs: u64,
    pub elapsed: Duration,
    pub avg_bps: u64,
    pub channels: Vec<ChannelSnapshot>,
}

pub struct ChannelStats {
    pub channel_id: usize,
    pub label: String,
    pub bytes: AtomicU64,
    pub chunks: AtomicU64,
    /// Smoothed throughput in bytes/sec (integer EMA).
    ema_bps: AtomicU64,
}

impl ChannelStats {
    pub fn new(channel_id: usize, label: String, initial_bps: u64) -> Self {
        Self {
            channel_id,
            label,
            bytes: AtomicU64::new(0),
            chunks: AtomicU64::new(0),
            ema_bps: AtomicU64::new(initial_bps),
        }
    }

    #[inline]
    pub fn record_chunk(&self, bytes: u64, elapsed: Duration) {
        self.bytes.fetch_add(bytes, Ordering::Relaxed);
        self.chunks.fetch_add(1, Ordering::Relaxed);
        let secs = elapsed.as_secs_f64();
        if secs > 0.000_5 && bytes > 0 {
            let sample = (bytes as f64 / secs) as u64;
            let prev = self.ema_bps.load(Ordering::Relaxed);
            let next = if prev == 0 {
                sample
            } else {
                // 35% new sample, 65% history for smooth adaptive chunking
                ((prev as u128 * 65 + sample as u128 * 35) / 100) as u64
            };
            self.ema_bps.store(next.max(1), Ordering::Relaxed);
        }
    }

    #[inline]
    pub fn ema_bps(&self) -> u64 {
        self.ema_bps.load(Ordering::Relaxed)
    }

    pub fn snapshot(&self) -> ChannelSnapshot {
        ChannelSnapshot {
            channel_id: self.channel_id,
            label: self.label.clone(),
            bytes: self.bytes.load(Ordering::Relaxed),
            ema_bps: self.ema_bps.load(Ordering::Relaxed),
            chunks: self.chunks.load(Ordering::Relaxed),
        }
    }
}

pub struct TransferStats {
    start: Instant,
    pub total_bytes: AtomicU64,
    pub total_files: AtomicU64,
    pub total_dirs: AtomicU64,
    pub channels: Vec<ChannelStats>,
}

impl TransferStats {
    pub fn new(channel_labels: Vec<String>) -> Self {
        let channels = channel_labels
            .into_iter()
            .enumerate()
            .map(|(i, label)| ChannelStats::new(i, label, 32 * 1024 * 1024))
            .collect();
        Self {
            start: Instant::now(),
            total_bytes: AtomicU64::new(0),
            total_files: AtomicU64::new(0),
            total_dirs: AtomicU64::new(0),
            channels,
        }
    }

    #[inline]
    pub fn add_bytes(&self, n: u64) {
        self.total_bytes.fetch_add(n, Ordering::Relaxed);
    }

    #[inline]
    pub fn add_file(&self) {
        self.total_files.fetch_add(1, Ordering::Relaxed);
    }

    #[inline]
    pub fn add_dir(&self) {
        self.total_dirs.fetch_add(1, Ordering::Relaxed);
    }

    pub fn snapshot(&self) -> TransferSnapshot {
        let elapsed = self.start.elapsed();
        let total_bytes = self.total_bytes.load(Ordering::Relaxed);
        let secs = elapsed.as_secs_f64();
        let avg_bps = if secs > 0.000_001 {
            (total_bytes as f64 / secs) as u64
        } else {
            0
        };
        TransferSnapshot {
            total_bytes,
            total_files: self.total_files.load(Ordering::Relaxed),
            total_dirs: self.total_dirs.load(Ordering::Relaxed),
            elapsed,
            avg_bps,
            channels: self.channels.iter().map(|c| c.snapshot()).collect(),
        }
    }
}

pub fn format_bytes(bytes: u64) -> String {
    const KB: f64 = 1024.0;
    const MB: f64 = KB * 1024.0;
    const GB: f64 = MB * 1024.0;
    let b = bytes as f64;
    if b < KB {
        format!("{bytes} B")
    } else if b < MB {
        format!("{:.2} KB", b / KB)
    } else if b < GB {
        format!("{:.2} MB", b / MB)
    } else {
        format!("{:.2} GB", b / GB)
    }
}

pub fn format_speed(bps: u64) -> String {
    format!("{}/s", format_bytes(bps))
}
