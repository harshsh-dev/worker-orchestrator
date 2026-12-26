//! Rate limits toward downstream systems: token buckets, per queue or per named resource.

use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

/// Highest accepted `rate_per_sec` and `burst`.
pub const MAX_RATE: u32 = 100_000;

/// While someone waits, tokens worth this much time are kept beyond `burst`, so that a
/// waiter waking a little late does not lower the rate.
const LATE_SLACK_SECS: f64 = 0.05;
/// How long past its retry time a refused caller still counts as waiting.
const WAIT_GRACE: Duration = Duration::from_millis(100);

/// A rate: `rate_per_sec` on average, at most `burst` at once.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RateLimit {
    pub rate_per_sec: u32,
    #[serde(default = "one")]
    pub burst: u32,
}

fn one() -> u32 {
    1
}

/// When a resource's token is taken.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LimitMode {
    /// When a task of a queue using the resource is handed to a worker.
    #[default]
    TaskStart,
    /// When a handler asks for it, just before calling the downstream system.
    PerCall,
}

/// A named downstream system that several queues may share.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResourceConfig {
    #[serde(flatten)]
    pub limit: RateLimit,
    #[serde(default)]
    pub mode: LimitMode,
}

/// The state of one token bucket. Not persisted: after a restart it holds one token.
#[derive(Debug, Clone)]
pub(crate) struct Bucket {
    tokens: f64,
    updated: Option<Instant>,
    waited_until: Option<Instant>,
}

impl Default for Bucket {
    fn default() -> Self {
        Self {
            tokens: 1.0,
            updated: None,
            waited_until: None,
        }
    }
}

impl Bucket {
    /// `None` if a token is there to take; otherwise how long until one is.
    pub(crate) fn wait(&mut self, limit: RateLimit, now: Instant) -> Option<Duration> {
        let rate = f64::from(limit.rate_per_sec.max(1));
        let elapsed = self
            .updated
            .map_or(Duration::ZERO, |t| now.saturating_duration_since(t));
        let mut cap = f64::from(limit.burst.max(1));
        if self.waited_until.is_some_and(|t| now <= t) {
            cap += rate * LATE_SLACK_SECS;
        }
        self.tokens = (self.tokens + elapsed.as_secs_f64() * rate).min(cap);
        self.updated = Some(self.updated.map_or(now, |t| t.max(now)));
        // Tolerates rounding in the sum above.
        if self.tokens >= 1.0 - 1e-6 {
            return None;
        }
        let wait = Duration::from_secs_f64((1.0 - self.tokens) / rate);
        self.waited_until = Some(now + wait + WAIT_GRACE);
        Some(wait)
    }

    /// Takes the token that `wait` found.
    pub(crate) fn take(&mut self) {
        self.tokens -= 1.0;
    }
}
