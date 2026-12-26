//! Prometheus metrics. Labels stay low-cardinality: queue and state only, never task ids or keys.

use prometheus::{
    Encoder, HistogramOpts, HistogramVec, IntCounterVec, IntGauge, IntGaugeVec, Opts, Registry,
    TextEncoder,
};
use wo_core::{Event, NodeStatus, QueueStats};

/// Close enough together for useful quantiles up to 10 minutes: with a large backlog, waits
/// of one to five minutes are normal.
const LATENCY_BUCKETS: &[f64] = &[
    0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 20.0, 30.0, 45.0,
    60.0, 90.0, 120.0, 180.0, 300.0, 600.0,
];

pub struct Metrics {
    registry: Registry,
    submitted: IntCounterVec,
    started: IntCounterVec,
    finished: IntCounterVec,
    retried: IntCounterVec,
    lease_expired: IntCounterVec,
    timeouts: IntCounterVec,
    polls: IntCounterVec,
    queue_wait: HistogramVec,
    run_time: HistogramVec,
    total_time: HistogramVec,
    running: IntGaugeVec,
    max_running: IntGaugeVec,
    ready: IntGaugeVec,
    key_blocked: IntGaugeVec,
    retry_wait: IntGaugeVec,
    sleeping: IntGaugeVec,
    paged: IntGaugeVec,
    paused: IntGaugeVec,
    rejecting: IntGaugeVec,
    queue_controls: IntCounterVec,
    paged_in: IntCounterVec,
    wake_lag: HistogramVec,
    tasks_in_memory: IntGauge,
    leader: IntGauge,
    task_graphs_finished: IntCounterVec,
    task_graph_time: HistogramVec,
    checkpoints: IntCounterVec,
    joins: IntCounterVec,
    store_writes: IntCounterVec,
    store_write_time: HistogramVec,
    store_batch_size: HistogramVec,
}

fn counter(
    registry: &Registry,
    name: &str,
    help: &str,
    labels: &[&str],
) -> Result<IntCounterVec, prometheus::Error> {
    let c = IntCounterVec::new(Opts::new(name, help), labels)?;
    registry.register(Box::new(c.clone()))?;
    Ok(c)
}

fn gauge(registry: &Registry, name: &str, help: &str) -> Result<IntGaugeVec, prometheus::Error> {
    let g = IntGaugeVec::new(Opts::new(name, help), &["queue"])?;
    registry.register(Box::new(g.clone()))?;
    Ok(g)
}

fn histogram(
    registry: &Registry,
    name: &str,
    help: &str,
    labels: &[&str],
) -> Result<HistogramVec, prometheus::Error> {
    let h = HistogramVec::new(
        HistogramOpts::new(name, help).buckets(LATENCY_BUCKETS.to_vec()),
        labels,
    )?;
    registry.register(Box::new(h.clone()))?;
    Ok(h)
}

impl Metrics {
    /// Fails only if a metric is malformed, which the tests rule out for these fixed names.
    pub fn new() -> Result<Self, prometheus::Error> {
        let r = Registry::new_custom(Some("wo".into()), None)?;
        let tasks_in_memory = IntGauge::new(
            "tasks_in_memory",
            "Tasks held by the scheduler, including finished ones within retention",
        )?;
        r.register(Box::new(tasks_in_memory.clone()))?;
        let leader = IntGauge::new(
            "leader",
            "1 while this orchestrator leads and serves; 0 as a standby or with a lapsed lease",
        )?;
        r.register(Box::new(leader.clone()))?;
        Ok(Self {
            leader,
            submitted: counter(&r, "tasks_submitted_total", "Tasks accepted", &["queue"])?,
            started: counter(
                &r,
                "tasks_started_total",
                "Executions leased to workers",
                &["queue"],
            )?,
            finished: counter(
                &r,
                "tasks_finished_total",
                "Tasks reaching a terminal state",
                &["queue", "state"],
            )?,
            retried: counter(
                &r,
                "tasks_retried_total",
                "Executions scheduled for retry",
                &["queue"],
            )?,
            lease_expired: counter(
                &r,
                "lease_expired_total",
                "Leases that expired without completion",
                &["queue"],
            )?,
            timeouts: counter(
                &r,
                "task_timeouts_total",
                "Executions out of time, by block (the queue for a task without a plan): \
                 kind=attempt (timeout_ms) or total (max_duration_ms)",
                &["queue", "block", "kind"],
            )?,
            polls: counter(
                &r,
                "worker_polls_total",
                "Worker poll requests",
                &["queue", "result"],
            )?,
            queue_wait: histogram(
                &r,
                "task_queue_wait_seconds",
                "Time from ready to started",
                &["queue"],
            )?,
            run_time: histogram(
                &r,
                "task_run_seconds",
                "Time of the last execution attempt",
                &["queue", "state"],
            )?,
            total_time: histogram(
                &r,
                "task_total_seconds",
                "Time from submit to terminal state",
                &["queue", "state"],
            )?,
            running: gauge(&r, "queue_running", "Executions running now")?,
            max_running: gauge(&r, "queue_max_running", "Concurrency limit of the queue")?,
            ready: gauge(&r, "queue_ready", "Tasks ready and waiting for a permit")?,
            key_blocked: gauge(
                &r,
                "queue_key_blocked",
                "Tasks waiting behind their concurrency key",
            )?,
            retry_wait: gauge(&r, "queue_retry_wait", "Tasks waiting for retry backoff")?,
            sleeping: gauge(
                &r,
                "queue_sleeping",
                "Executions and tasks waiting for a timer (delay_ms or sleep), holding no worker",
            )?,
            paged: gauge(
                &r,
                "queue_paged",
                "Tasks waiting in PostgreSQL, not in memory, until those ahead of them start",
            )?,
            paused: gauge(
                &r,
                "queue_paused",
                "1 while the queue is paused: no new leases",
            )?,
            rejecting: gauge(
                &r,
                "queue_rejecting_submits",
                "1 while the queue refuses new tasks (drain, or pause with reject_submits)",
            )?,
            queue_controls: counter(
                &r,
                "queue_controls_total",
                "Operator actions on queues; each also has an audit entry",
                &["queue", "action"],
            )?,
            paged_in: counter(
                &r,
                "paged_in_total",
                "Waiting tasks loaded from PostgreSQL into memory",
                &["queue"],
            )?,
            wake_lag: histogram(
                &r,
                "timer_wake_lag_seconds",
                "How late timers fire after their due time (delay_ms and sleep)",
                &["queue"],
            )?,
            tasks_in_memory,
            task_graphs_finished: counter(
                &r,
                "task_graphs_finished_total",
                "Multi-block tasks reaching a terminal state",
                &["state"],
            )?,
            task_graph_time: histogram(
                &r,
                "task_graph_total_seconds",
                "Time from submit to terminal state of multi-block tasks",
                &["state"],
            )?,
            checkpoints: counter(
                &r,
                "checkpoints_total",
                "Sub-block checkpoints recorded",
                &["queue"],
            )?,
            joins: counter(
                &r,
                "child_joins_total",
                "Groups of child tasks whose join was decided, by outcome",
                &["queue", "outcome"],
            )?,
            store_writes: counter(
                &r,
                "store_writes_total",
                "Store transactions by result",
                &["result"],
            )?,
            store_write_time: histogram(
                &r,
                "store_write_seconds",
                "Time to commit one store batch",
                &[],
            )?,
            store_batch_size: {
                let h = HistogramVec::new(
                    HistogramOpts::new(
                        "store_batch_changes",
                        "Changes merged into one store transaction",
                    )
                    .buckets(vec![
                        1.0, 5.0, 10.0, 50.0, 100.0, 500.0, 1_000.0, 5_000.0, 20_000.0,
                    ]),
                    &[],
                )?;
                r.register(Box::new(h.clone()))?;
                h
            },
            registry: r,
        })
    }

    pub fn record(&self, event: &Event) {
        match event {
            Event::Submitted { queue, .. } => self.submitted.with_label_values(&[queue]).inc(),
            Event::Started { queue, queue_wait } => {
                self.started.with_label_values(&[queue]).inc();
                self.queue_wait
                    .with_label_values(&[queue])
                    .observe(queue_wait.as_secs_f64());
            }
            Event::Retrying { queue, .. } => self.retried.with_label_values(&[queue]).inc(),
            Event::Requeued { .. } => {}
            Event::LeaseExpired { queue, .. } => {
                self.lease_expired.with_label_values(&[queue]).inc()
            }
            Event::Woke { queue, lag, .. } => self
                .wake_lag
                .with_label_values(&[queue.as_str()])
                .observe(lag.as_secs_f64()),
            Event::Sleeping { .. } | Event::Awaiting { .. } => {}
            Event::Joined { queue, outcome, .. } => self
                .joins
                .with_label_values(&[
                    queue.as_str(),
                    match outcome {
                        NodeStatus::Succeeded => "succeeded",
                        NodeStatus::Failed => "failed",
                        NodeStatus::Running => "running",
                    },
                ])
                .inc(),
            Event::QueueControlled { queue, action, .. } => self
                .queue_controls
                .with_label_values(&[queue.as_str(), action.as_str()])
                .inc(),
            Event::TimedOut { run, queue, total } => self
                .timeouts
                .with_label_values(&[
                    queue.as_str(),
                    run.block.as_deref().unwrap_or(queue),
                    if *total { "total" } else { "attempt" },
                ])
                .inc(),
            Event::Finished {
                queue,
                state,
                run_time,
                total_time,
                ..
            } => {
                let labels = [queue.as_str(), state.as_str()];
                self.finished.with_label_values(&labels).inc();
                if let Some(run) = run_time {
                    self.run_time
                        .with_label_values(&labels)
                        .observe(run.as_secs_f64());
                }
                self.total_time
                    .with_label_values(&labels)
                    .observe(total_time.as_secs_f64());
            }
            Event::TaskFinished {
                state, total_time, ..
            } => {
                self.task_graphs_finished
                    .with_label_values(&[state.as_str()])
                    .inc();
                self.task_graph_time
                    .with_label_values(&[state.as_str()])
                    .observe(total_time.as_secs_f64());
            }
            Event::Checkpointed { queue } => self.checkpoints.with_label_values(&[queue]).inc(),
            Event::PagedIn { queue, count } => self
                .paged_in
                .with_label_values(&[queue])
                .inc_by(u64::try_from(*count).unwrap_or(u64::MAX)),
        }
    }

    pub fn record_store_write(&self, changes: usize, took: std::time::Duration, ok: bool) {
        self.store_writes
            .with_label_values(&[if ok { "ok" } else { "error" }])
            .inc();
        if ok {
            self.store_write_time
                .with_label_values(&[] as &[&str])
                .observe(took.as_secs_f64());
            #[allow(clippy::cast_precision_loss)]
            self.store_batch_size
                .with_label_values(&[] as &[&str])
                .observe(changes as f64);
        }
    }

    pub fn record_poll(&self, queue: &str, got_tasks: bool) {
        let result = if got_tasks { "tasks" } else { "empty" };
        self.polls.with_label_values(&[queue, result]).inc();
    }

    pub fn set_leader(&self, serving: bool) {
        self.leader.set(i64::from(serving));
    }

    pub fn set_queue_stats(&self, stats: &[QueueStats], tasks_in_memory: usize) {
        for s in stats {
            let q = [s.name.as_str()];
            self.running.with_label_values(&q).set(i64::from(s.running));
            self.max_running
                .with_label_values(&q)
                .set(i64::from(s.max_running));
            self.ready.with_label_values(&q).set(to_i64(s.ready));
            self.key_blocked
                .with_label_values(&q)
                .set(to_i64(s.key_blocked));
            self.retry_wait
                .with_label_values(&q)
                .set(to_i64(s.retry_wait));
            self.sleeping.with_label_values(&q).set(to_i64(s.sleeping));
            self.paged
                .with_label_values(&q)
                .set(i64::try_from(s.paged).unwrap_or(i64::MAX));
            self.paused.with_label_values(&q).set(i64::from(s.paused));
            self.rejecting
                .with_label_values(&q)
                .set(i64::from(s.reject_submits));
        }
        self.tasks_in_memory.set(to_i64(tasks_in_memory));
    }

    pub fn render(&self) -> String {
        let mut buf = Vec::new();
        if let Err(err) = TextEncoder::new().encode(&self.registry.gather(), &mut buf) {
            tracing::error!(%err, "metrics encoding failed");
        }
        String::from_utf8(buf).unwrap_or_default()
    }
}

fn to_i64(n: usize) -> i64 {
    i64::try_from(n).unwrap_or(i64::MAX)
}
