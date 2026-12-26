use std::time::{Duration, Instant};

use crate::{
    Error, LimitMode, QueueAction, QueueConfig, RateLimit, ResourceConfig, Scheduler, SubmitRequest,
};

type TestResult = Result<(), Error>;

fn scheduler() -> Scheduler {
    Scheduler::new(QueueConfig::default(), Duration::from_secs(60))
}

fn resource(rate_per_sec: u32, mode: LimitMode) -> ResourceConfig {
    ResourceConfig {
        limit: RateLimit {
            rate_per_sec,
            burst: 1,
        },
        mode,
    }
}

fn queue_using(s: &mut Scheduler, queue: &str, name: &str) -> TestResult {
    s.configure_queue(
        queue,
        QueueConfig {
            max_running: 100_000,
            resource: Some(name.into()),
            ..QueueConfig::default()
        },
    )
}

fn fill(s: &mut Scheduler, queue: &str, n: usize, now: Instant) -> TestResult {
    for _ in 0..n {
        let req = SubmitRequest {
            queue: queue.into(),
            ..SubmitRequest::default()
        };
        s.submit(req, now)?;
    }
    Ok(())
}

/// Polls the queues every millisecond for `secs` seconds; returns how many tasks started.
fn started(s: &mut Scheduler, queues: &[&str], from: Instant, secs: u64) -> usize {
    (1..=secs * 1000)
        .map(|ms| {
            let now = from + Duration::from_millis(ms);
            queues
                .iter()
                .map(|q| s.poll(q, 100, now).len())
                .sum::<usize>()
        })
        .sum()
}

#[test]
fn a_queue_limit_holds_the_start_rate() -> TestResult {
    let mut s = scheduler();
    let t0 = Instant::now();
    s.configure_queue(
        "q",
        QueueConfig {
            max_running: 100_000,
            rate_limit: Some(RateLimit {
                rate_per_sec: 100,
                burst: 1,
            }),
            ..QueueConfig::default()
        },
    )?;
    fill(&mut s, "q", 1000, t0)?;
    let n = started(&mut s, &["q"], t0, 5);
    assert!((495..=505).contains(&n), "{n}");
    Ok(())
}

#[test]
fn queues_share_a_resource_and_its_limit_changes_at_once() -> TestResult {
    let mut s = scheduler();
    let t0 = Instant::now();
    s.configure_resource("stripe", resource(100, LimitMode::TaskStart))?;
    queue_using(&mut s, "pay", "stripe")?;
    queue_using(&mut s, "refund", "stripe")?;
    fill(&mut s, "pay", 2000, t0)?;
    fill(&mut s, "refund", 2000, t0)?;
    let n = started(&mut s, &["pay", "refund"], t0, 5);
    assert!((495..=505).contains(&n), "{n}");
    s.configure_resource("stripe", resource(200, LimitMode::TaskStart))?;
    let n = started(&mut s, &["pay", "refund"], t0 + Duration::from_secs(5), 5);
    assert!((990..=1010).contains(&n), "{n}");
    Ok(())
}

#[test]
fn per_call_limits_calls_and_not_starts() -> TestResult {
    let mut s = scheduler();
    let t0 = Instant::now();
    s.configure_resource("stripe", resource(10, LimitMode::PerCall))?;
    queue_using(&mut s, "q", "stripe")?;
    fill(&mut s, "q", 50, t0)?;
    assert_eq!(s.poll("q", 100, t0).len(), 50);
    assert_eq!(s.acquire("stripe", t0)?, None);
    assert!(s.acquire("stripe", t0)?.is_some());
    assert_eq!(s.acquire("stripe", t0 + Duration::from_millis(101))?, None);
    Ok(())
}

#[test]
fn an_idle_bucket_holds_no_more_than_its_burst() -> TestResult {
    let mut s = scheduler();
    let t0 = Instant::now();
    s.configure_resource("r", resource(100, LimitMode::PerCall))?;
    assert_eq!(s.acquire("r", t0)?, None);
    let later = t0 + Duration::from_secs(60);
    assert_eq!(s.acquire("r", later)?, None);
    assert!(s.acquire("r", later)?.is_some());
    Ok(())
}

#[test]
fn bad_limits_and_unknown_resources_are_refused() {
    let mut s = scheduler();
    assert!(
        s.configure_resource("r", resource(0, LimitMode::TaskStart))
            .is_err()
    );
    assert!(queue_using(&mut s, "q", "missing").is_err());
    assert!(s.acquire("missing", Instant::now()).is_err());
}

#[test]
fn a_paused_queue_asks_for_no_rate_limit_wakeups() -> TestResult {
    let mut s = scheduler();
    let t0 = Instant::now();
    s.configure_resource("r", resource(10, LimitMode::TaskStart))?;
    queue_using(&mut s, "q", "r")?;
    fill(&mut s, "q", 5, t0)?;
    assert!(s.rate_wait("q", t0).is_some());
    s.control_queue("q", QueueAction::Pause, false, "test", None, t0)?;
    assert_eq!(s.rate_wait("q", t0), None);
    Ok(())
}
