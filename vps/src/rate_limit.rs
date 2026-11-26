use dashmap::DashMap;
use std::time::Instant;

struct Bucket {
    tokens: f64,
    last: Instant,
}

pub struct RateLimiter {
    buckets: DashMap<String, Bucket>,
    max_entries: usize,
}

impl RateLimiter {
    pub fn new(max_entries: usize) -> Self {
        Self {
            buckets: DashMap::new(),
            max_entries,
        }
    }

    pub fn allow(&self, key: &str, capacity: f64, refill_per_sec: f64) -> bool {
        let now = Instant::now();
        if self.buckets.len() >= self.max_entries && !self.buckets.contains_key(key) {
            // Simple bounded eviction
            if let Some(first) = self.buckets.iter().next().map(|e| e.key().clone()) {
                self.buckets.remove(&first);
            }
        }

        let mut entry = self.buckets.entry(key.to_string()).or_insert(Bucket {
            tokens: capacity,
            last: now,
        });
        let elapsed = now.duration_since(entry.last).as_secs_f64();
        entry.tokens = (entry.tokens + elapsed * refill_per_sec).min(capacity);
        entry.last = now;

        if entry.tokens < 1.0 {
            return false;
        }
        entry.tokens -= 1.0;
        true
    }
}
