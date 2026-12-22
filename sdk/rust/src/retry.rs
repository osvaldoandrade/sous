//! When a call is repeated.

use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hasher};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

/// How many times a call is tried, and how long to wait between tries.
///
/// A call is repeated only when repeating it cannot do the work twice:
///
/// - any call that carries an `Idempotency-Key`, whatever its method (see
///   [`Call::idempotency_key`](crate::Call::idempotency_key));
/// - a `GET`, `PUT` or `DELETE` of the control plane;
/// - a `GET` or `HEAD` through the gateway
///   ([`Invocations::http`](crate::services::Invocations::http)), whose other
///   methods may reach a function that is not idempotent.
///
/// [`SigningKeys::rotate`](crate::services::SigningKeys::rotate) is never
/// repeated: the server ignores its key, so a repeat would rotate twice.
///
/// It is repeated after a network failure that got no answer, and after an
/// answer 429 or 503 (through the gateway, only the gateway's own, in the
/// error envelope), waiting for the answer's `Retry-After` when it has one
/// and otherwise for an exponential backoff with jitter. It is never repeated
/// after 500 or 504: 504 means that the function itself ran out of time.
///
/// The default is 3 attempts in all; [`RetryPolicy::none`] is 1, which turns
/// retries off.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RetryPolicy {
    max_attempts: u32,
    initial_backoff: Duration,
    max_backoff: Duration,
    max_retry_after: Duration,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        RetryPolicy {
            max_attempts: 3,
            initial_backoff: Duration::from_millis(200),
            max_backoff: Duration::from_secs(5),
            max_retry_after: Duration::from_secs(60),
        }
    }
}

impl RetryPolicy {
    /// A policy of `max_attempts` attempts in all, the first one included. 0
    /// counts as 1.
    pub fn new(max_attempts: u32) -> Self {
        RetryPolicy {
            max_attempts: max_attempts.max(1),
            ..RetryPolicy::default()
        }
    }

    /// One attempt: no call is repeated.
    pub fn none() -> Self {
        RetryPolicy::new(1)
    }

    /// The backoff before the second attempt, doubled for each attempt after
    /// it up to `max`. Each wait is drawn between half of it and all of it.
    /// 200 ms and 5 s by default.
    pub fn with_backoff(mut self, initial: Duration, max: Duration) -> Self {
        self.initial_backoff = initial;
        self.max_backoff = max.max(initial);
        self
    }

    /// The longest `Retry-After` that is waited for. A server that asks for a
    /// longer wait gets the error back at once, with its
    /// [`retry_after`](crate::Error::retry_after), instead of a call that
    /// hangs. 60 s by default.
    pub fn with_max_retry_after(mut self, max: Duration) -> Self {
        self.max_retry_after = max;
        self
    }

    /// The attempts in all.
    pub fn max_attempts(&self) -> u32 {
        self.max_attempts
    }

    /// The wait before attempt `attempt + 1`, after `attempt` failed, when
    /// the answer did not say how long.
    pub(crate) fn backoff(&self, attempt: u32) -> Duration {
        let doublings = attempt.saturating_sub(1).min(16);
        let full = self
            .initial_backoff
            .saturating_mul(1 << doublings)
            .min(self.max_backoff);
        let half = full / 2;
        half + jitter(full - half)
    }

    /// Whether a wait the server asked for is one to wait for.
    pub(crate) fn honours(&self, retry_after: Duration) -> bool {
        retry_after <= self.max_retry_after
    }
}

/// A duration drawn between 0 and `max`, from a seed that the standard
/// library randomises per process, so that clients that failed together do
/// not come back together.
fn jitter(max: Duration) -> Duration {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let nanos = u64::try_from(max.as_nanos()).unwrap_or(u64::MAX);
    if nanos == 0 {
        return Duration::ZERO;
    }
    let mut hasher = RandomState::new().build_hasher();
    hasher.write_u64(COUNTER.fetch_add(1, Ordering::Relaxed));
    Duration::from_nanos(hasher.finish() % nanos.saturating_add(1))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_default_is_three_attempts() {
        assert_eq!(RetryPolicy::default().max_attempts(), 3);
        assert_eq!(RetryPolicy::none().max_attempts(), 1);
        assert_eq!(RetryPolicy::new(0).max_attempts(), 1);
    }

    #[test]
    fn the_backoff_doubles_within_its_bounds() {
        let policy = RetryPolicy::default()
            .with_backoff(Duration::from_millis(100), Duration::from_millis(350));
        for _ in 0..100 {
            let first = policy.backoff(1);
            assert!(first >= Duration::from_millis(50) && first <= Duration::from_millis(100));
            let second = policy.backoff(2);
            assert!(second >= Duration::from_millis(100) && second <= Duration::from_millis(200));
            let capped = policy.backoff(10);
            assert!(capped >= Duration::from_millis(175) && capped <= Duration::from_millis(350));
        }
    }

    #[test]
    fn a_long_retry_after_is_not_waited_for() {
        let policy = RetryPolicy::default().with_max_retry_after(Duration::from_secs(5));
        assert!(policy.honours(Duration::from_secs(5)));
        assert!(!policy.honours(Duration::from_secs(6)));
    }
}
