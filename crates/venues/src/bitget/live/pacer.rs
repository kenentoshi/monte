//! Token buckets that pace the session's request frames: a dedicated cap
//! on `batch-cancel` frames (past it, cancels go one by one rather than
//! wait), and an optional cap on all frames that keeps 30% of its tokens for
//! cancels and position-reducing placements.

use std::time::Duration;
use tokio::time::Instant;

/// Token buckets that pace request frames: `batch-cancel` frames, and
/// optionally all frames with 30% kept for cancels and position-reducing
/// placements.
pub(crate) struct Pacer {
    batch: Bucket,
    overall: Option<Bucket>,
}

struct Bucket {
    capacity: f64,
    tokens: f64,
    per_sec: f64,
    at: Instant,
}

impl Bucket {
    fn new(per_sec: u32, now: Instant) -> Self {
        let per_sec = f64::from(per_sec);
        Self {
            capacity: per_sec,
            tokens: per_sec,
            per_sec,
            at: now,
        }
    }

    fn refill(&mut self, now: Instant) -> f64 {
        let elapsed = now.saturating_duration_since(self.at).as_secs_f64();
        self.tokens = (self.tokens + elapsed * self.per_sec).min(self.capacity);
        self.at = now;
        self.tokens
    }
}

impl Pacer {
    pub(crate) fn new(batch_per_sec: u32, overall_per_sec: Option<u32>, now: Instant) -> Self {
        Self {
            batch: Bucket::new(batch_per_sec.max(1), now),
            overall: overall_per_sec.map(|rate| Bucket::new(rate, now)),
        }
    }

    /// Frames any request may still send now.
    pub(super) fn available(&mut self, now: Instant) -> usize {
        self.overall.as_mut().map_or(usize::MAX, |bucket| {
            bucket.refill(now).floor().max(0.0) as usize
        })
    }

    /// Whether an opening placement may use a frame (keeps 30% in reserve).
    pub(super) fn opening_allowed(&mut self, now: Instant) -> bool {
        self.overall
            .as_mut()
            .is_none_or(|bucket| bucket.refill(now) - 1.0 >= 0.3 * bucket.capacity)
    }

    pub(super) fn take_batch(&mut self, now: Instant) -> bool {
        if self.batch.refill(now) >= 1.0 {
            self.batch.tokens -= 1.0;
            return true;
        }
        false
    }

    pub(super) fn spend(&mut self, frames: usize) {
        if let Some(bucket) = self.overall.as_mut() {
            bucket.tokens -= frames as f64;
        }
    }

    /// How long until the next frame may go, when paced at all.
    pub(super) fn wait(&self) -> Option<Duration> {
        let bucket = self.overall.as_ref()?;
        let short = (1.0 - bucket.tokens).max(0.0);
        Some(Duration::from_secs_f64(short / bucket.per_sec).max(Duration::from_millis(1)))
    }
}
