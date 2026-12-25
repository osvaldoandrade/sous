//! When a call is repeated.

use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hasher};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use crate::error::{Error, Result};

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
/// repeated, and sends no key even when given one: the server does not honour
/// a key there, so a repeat would rotate twice.
///
/// It is repeated after an attempt that got no complete answer: no answer at
/// all, or one whose body broke off while it was read, whatever its status.
/// It is not repeated after an answer longer than the 32 MiB the client
/// reads, [`Error::AnswerTooLarge`](crate::Error::AnswerTooLarge): the same
/// request would get it again.
/// It is also repeated after an answer 429 or 503, waiting for the answer's
/// `Retry-After` when it has one and otherwise for an exponential backoff
/// with jitter. Through the gateway only the gateway's own 429 and 503 count,
/// not the function's; the answer to a `HEAD` has no body to tell them from
/// the function's, so a `HEAD` is repeated only after an attempt that got no
/// answer. A call is never repeated after 500 or 504: 504 means that the
/// function itself ran out of time.
///
/// A `Retry-After` is a whole number of seconds, written in digits alone, or
/// an HTTP date in the IMF-fixdate form, `Sun, 06 Nov 1994 08:49:37 GMT`;
/// anything else, such as `+3`, `1.5` or a date of another form, counts as
/// absent, and so does one of 0 or of a time that has passed: the call waits
/// its backoff. One of more than a day counts as a day. Any other is waited for
/// whole. One that asks for more than the maximum backoff, 30 s by default,
/// is not: the call is not repeated, and its
/// [`Error::Api`](crate::Error::Api) goes back at once with its `retry_after`,
/// for the caller to decide. Dropping the future of a call ends its wait at
/// once.
///
/// The default is 3 attempts in all, and a policy of 0 attempts is the
/// default; [`RetryPolicy::none`] is 1, which turns retries off.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RetryPolicy {
    max_attempts: u32,
    initial_backoff: Duration,
    max_backoff: Duration,
}

/// The attempts of the default policy, and of a policy of 0 attempts.
const DEFAULT_MAX_ATTEMPTS: u32 = 3;

impl Default for RetryPolicy {
    fn default() -> Self {
        RetryPolicy {
            max_attempts: DEFAULT_MAX_ATTEMPTS,
            initial_backoff: Duration::from_millis(200),
            max_backoff: Duration::from_secs(30),
        }
    }
}

impl RetryPolicy {
    /// A policy of `max_attempts` attempts in all, the first one included. 0
    /// is the default of 3, as in the Go SDK: a count nobody set. Use
    /// [`RetryPolicy::none`] to turn retries off.
    pub fn new(max_attempts: u32) -> Self {
        RetryPolicy {
            max_attempts: if max_attempts == 0 {
                DEFAULT_MAX_ATTEMPTS
            } else {
                max_attempts
            },
            ..RetryPolicy::default()
        }
    }

    /// One attempt: no call is repeated.
    pub fn none() -> Self {
        RetryPolicy::new(1)
    }

    /// The backoff before the second attempt, doubled for each attempt after
    /// it up to `max`. Each wait is drawn between half of it and all of it.
    /// A `Retry-After` longer than `max` is not waited for. 200 ms and 30 s by
    /// default.
    pub fn with_backoff(mut self, initial: Duration, max: Duration) -> Self {
        self.initial_backoff = initial;
        self.max_backoff = max.max(initial);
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

    /// The wait before attempt `attempt + 1`, after an answer 429 or 503:
    /// its whole `Retry-After`, or the backoff when it has none. `None` when
    /// `Retry-After` asks for more than the maximum backoff: the call is not
    /// repeated, and its error, with its `retry_after`, goes back at once.
    pub(crate) fn wait_after(
        &self,
        retry_after: Option<Duration>,
        attempt: u32,
    ) -> Option<Duration> {
        match retry_after {
            Some(wait) if wait > self.max_backoff => None,
            Some(wait) => Some(wait),
            None => Some(self.backoff(attempt)),
        }
    }
}

/// A new random `Idempotency-Key`, for a call the crate makes repeatable on
/// its own: 32 hexadecimal characters, of 16 bytes the system gives, as the
/// Go and TypeScript SDKs make them. A key is made once for each operation,
/// before its first attempt: a new key on each attempt would run the
/// operation again.
pub(crate) fn new_idempotency_key() -> Result<String> {
    let mut bytes = [0u8; 16];
    getrandom::getrandom(&mut bytes).map_err(|err| Error::Random(err.into()))?;
    Ok(bytes.iter().map(|byte| format!("{byte:02x}")).collect())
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
        assert_eq!(RetryPolicy::new(1).max_attempts(), 1);
        assert_eq!(RetryPolicy::new(5).max_attempts(), 5);
    }

    /// A policy of 0 attempts is one nobody set, as in the Go SDK: the
    /// default, not a policy that sends nothing or turns retries off.
    #[test]
    fn a_policy_of_zero_attempts_is_the_default_of_three() {
        assert_eq!(RetryPolicy::new(0).max_attempts(), 3);
        assert_eq!(RetryPolicy::new(0), RetryPolicy::default());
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
    fn an_idempotency_key_is_32_hexadecimal_characters_and_no_two_are_the_same() {
        let keys: Vec<String> = (0..100)
            .map(|_| new_idempotency_key().expect("a key"))
            .collect();
        for key in &keys {
            assert!(
                key.len() == 32 && key.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')),
                "{key:?}"
            );
        }
        let distinct: std::collections::HashSet<&String> = keys.iter().collect();
        assert_eq!(distinct.len(), keys.len());
    }

    #[test]
    fn retry_after_is_waited_for_whole_up_to_the_maximum_backoff() {
        let policy = RetryPolicy::default();
        assert_eq!(policy.wait_after(Some(Duration::from_secs(120)), 1), None);
        assert_eq!(
            policy.wait_after(Some(Duration::from_secs(30)), 1),
            Some(Duration::from_secs(30))
        );
        assert_eq!(
            policy.wait_after(Some(Duration::from_secs(2)), 1),
            Some(Duration::from_secs(2))
        );
        let short = policy.with_backoff(Duration::from_millis(10), Duration::from_millis(50));
        assert_eq!(short.wait_after(Some(Duration::from_secs(1)), 2), None);
        assert!(
            short
                .wait_after(None, 1)
                .is_some_and(|d| d <= Duration::from_millis(10))
        );
        assert!(
            short
                .wait_after(None, 9)
                .is_some_and(|d| d <= Duration::from_millis(50))
        );
    }
}
