//! Input checks that keep every accepted change storable.
//!
//! The store writes changes in order and retries a failed write forever, so a value the
//! database can never accept would block all later writes. Such values are refused here.

use serde_json::Value;

use crate::error::Error;
use crate::model::{MAX_DELAY_MS, MAX_TIMEOUT_MS, Outcome, RetryPolicy, SubmitRequest};
use crate::plan::Step;

/// Longest idempotency key. The key is in a unique index together with the queue name,
/// and PostgreSQL limits an index entry to about 2,700 bytes.
pub const MAX_IDEMPOTENCY_KEY_BYTES: usize = 2_048;

/// PostgreSQL cannot store NUL characters in `text` or `jsonb`.
pub(crate) fn text(what: &str, s: &str) -> Result<(), Error> {
    if s.contains('\0') {
        return Err(Error::Invalid(format!(
            "{what} must not contain NUL characters (\\u0000)"
        )));
    }
    Ok(())
}

pub(crate) fn json(what: &str, v: &Value) -> Result<(), Error> {
    match v {
        Value::String(s) => text(what, s),
        Value::Array(items) => items.iter().try_for_each(|v| json(what, v)),
        Value::Object(map) => map.iter().try_for_each(|(k, v)| {
            text(what, k)?;
            json(what, v)
        }),
        Value::Null | Value::Bool(_) | Value::Number(_) => Ok(()),
    }
}

/// A time limit must be between 1 ms and [`MAX_TIMEOUT_MS`].
fn limit(what: &str, ms: Option<u64>) -> Result<(), Error> {
    match ms {
        Some(ms) if ms == 0 || ms > MAX_TIMEOUT_MS => Err(Error::Invalid(format!(
            "{what} must be between 1 and {MAX_TIMEOUT_MS} (30 days)"
        ))),
        _ => Ok(()),
    }
}

/// A delay or sleep must be between 1 ms and [`MAX_DELAY_MS`].
pub(crate) fn delay(what: &str, ms: Option<u64>) -> Result<(), Error> {
    match ms {
        Some(ms) if ms == 0 || ms > MAX_DELAY_MS => Err(Error::Invalid(format!(
            "{what} must be between 1 and {MAX_DELAY_MS} (365 days)"
        ))),
        _ => Ok(()),
    }
}

/// Most attempts a retry policy may allow.
pub const MAX_RETRY_ATTEMPTS: u32 = 10_000;
/// Most entries in `non_retryable_errors`.
pub const MAX_NON_RETRYABLE: usize = 100;

/// Checks a retry policy, at `what` ("retry" or "block retry"), beside the `max_attempts`
/// of the same level.
pub(crate) fn retry(
    what: &str,
    policy: Option<&RetryPolicy>,
    max_attempts: Option<u32>,
) -> Result<(), Error> {
    let Some(p) = policy else {
        return Ok(());
    };
    limit(&format!("{what}.initial_ms"), p.initial_ms)?;
    limit(&format!("{what}.max_ms"), p.max_ms)?;
    if p.multiplier
        .is_some_and(|m| !m.is_finite() || !(1.0..=100.0).contains(&m))
    {
        return Err(Error::Invalid(format!(
            "{what}.multiplier must be between 1 and 100"
        )));
    }
    if let Some(n) = p.max_attempts {
        if n == 0 || n > MAX_RETRY_ATTEMPTS {
            return Err(Error::Invalid(format!(
                "{what}.max_attempts must be between 1 and {MAX_RETRY_ATTEMPTS}"
            )));
        }
        if max_attempts.is_some_and(|m| m != n) {
            return Err(Error::Invalid(format!(
                "{what}.max_attempts and max_attempts differ; set one"
            )));
        }
    }
    if let Some(list) = &p.non_retryable_errors {
        if list.len() > MAX_NON_RETRYABLE {
            return Err(Error::Invalid(format!(
                "{what}.non_retryable_errors may have at most {MAX_NON_RETRYABLE} entries"
            )));
        }
        for e in list {
            if e.is_empty() {
                return Err(Error::Invalid(format!(
                    "{what}.non_retryable_errors may not contain an empty text"
                )));
            }
            text(&format!("{what}.non_retryable_errors"), e)?;
        }
    }
    Ok(())
}

pub(crate) fn submit(req: &SubmitRequest) -> Result<(), Error> {
    json("payload", &req.payload)?;
    retry("retry", req.retry.as_ref(), req.max_attempts)?;
    delay("delay_ms", req.delay_ms)?;
    if let (Some(delay), Some(deadline)) = (req.delay_ms, req.start_deadline_ms)
        && delay >= deadline
    {
        return Err(Error::Invalid(
            "delay_ms must be shorter than start_deadline_ms, or the task could never start".into(),
        ));
    }
    limit("timeout_ms", req.timeout_ms)?;
    limit("max_duration_ms", req.max_duration_ms)?;
    if let Some(key) = &req.concurrency_key {
        text("concurrency_key", key)?;
    }
    if let Some(key) = &req.idempotency_key {
        text("idempotency_key", key)?;
        if key.len() > MAX_IDEMPOTENCY_KEY_BYTES {
            return Err(Error::Invalid(format!(
                "idempotency_key must be at most {MAX_IDEMPOTENCY_KEY_BYTES} bytes"
            )));
        }
    }
    if req
        .idempotency_ttl_ms
        .is_some_and(|ttl| ttl > crate::model::MAX_IDEMPOTENCY_TTL_MS)
    {
        return Err(Error::Invalid(format!(
            "idempotency_ttl_ms must be at most {} (400 days)",
            crate::model::MAX_IDEMPOTENCY_TTL_MS
        )));
    }
    if let Some(trace) = &req.trace_context {
        text("trace_context", trace)?;
    }
    Ok(())
}

/// Checks the values inside a plan. Call after `Graph::compile`, which bounds its depth
/// and checks block names.
pub(crate) fn plan(step: &Step) -> Result<(), Error> {
    match step {
        Step::Block(b) => {
            json("block payload", &b.payload)?;
            limit("block timeout_ms", b.timeout_ms)?;
            limit("block max_duration_ms", b.max_duration_ms)?;
            delay("block delay_ms", b.delay_ms)?;
            retry("block retry", b.retry.as_deref(), b.max_attempts)?;
            if let Some(key) = &b.concurrency_key {
                text("block concurrency_key", key)?;
            }
            Ok(())
        }
        Step::Sequence(steps) => steps.iter().try_for_each(plan),
        Step::Parallel(p) => p.steps.iter().try_for_each(plan),
    }
}

pub(crate) fn outcome(outcome: &Outcome) -> Result<(), Error> {
    match outcome {
        Outcome::Success { result } => json("result", result),
        Outcome::Failure { error, .. } => text("error", error),
    }
}
