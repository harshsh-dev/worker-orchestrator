//! Shared server state: the scheduler behind one mutex, plus the machinery that turns
//! scheduler events into metrics, woken pollers, answered synchronous callers and
//! durable writes.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use tokio::sync::{Notify, mpsc, oneshot};
use wo_core::{Change, Event, LeasedTask, RunRef, Scheduler, TaskId, TaskView};
use wo_store::{Store, StoreError, coalesce};

use crate::history;
use crate::metrics::Metrics;

/// How long a durable operation waits for its write before answering 503.
const DURABLE_TIMEOUT: Duration = Duration::from_secs(10);
/// Most changes merged into one database transaction.
const MAX_BATCH_CHANGES: usize = 20_000;

pub struct Inner {
    pub sched: Scheduler,
    /// Synchronous callers waiting for a task to finish.
    waiters: HashMap<TaskId, Vec<oneshot::Sender<TaskView>>>,
}

impl Inner {
    /// Registers interest in a task's terminal state. Call while holding the lock,
    /// right after submit, so a fast completion cannot be missed.
    pub fn watch(&mut self, id: TaskId) -> oneshot::Receiver<TaskView> {
        let (tx, rx) = oneshot::channel();
        self.waiters.entry(id).or_default().push(tx);
        rx
    }

    pub fn unwatch_closed(&mut self, id: TaskId) {
        if let Some(list) = self.waiters.get_mut(&id) {
            list.retain(|tx| !tx.is_closed());
            if list.is_empty() {
                self.waiters.remove(&id);
            }
        }
    }
}

/// Changes on their way to the store, with an optional acknowledgement once committed.
struct Batch {
    changes: Vec<Change>,
    /// Every submit up to this one is in this batch or an earlier one.
    submit_seq: u64,
    ack: Option<oneshot::Sender<()>>,
}

/// The write did not commit in time. The change is applied in memory and will still be
/// written; the caller should retry with the same idempotency key.
#[derive(Debug)]
pub struct NotDurable;

pub struct AppState {
    inner: Mutex<Inner>,
    /// Ordered channel to the single store writer; `None` in in-memory mode.
    persist: Option<mpsc::UnboundedSender<Batch>>,
    /// Every submit up to this number is committed.
    committed: Arc<AtomicU64>,
    /// Set once another orchestrator has taken over the database.
    replaced: Arc<AtomicBool>,
    /// Woken whenever capacity or ready work may have changed, so long-polling workers re-check.
    pub work_changed: Arc<Notify>,
    pub metrics: Arc<Metrics>,
}

impl AppState {
    /// In-memory mode: nothing survives a restart.
    pub fn in_memory(sched: Scheduler) -> Arc<Self> {
        Arc::new(Self {
            inner: Mutex::new(Inner {
                sched,
                waiters: HashMap::new(),
            }),
            persist: None,
            // Without a store there is nothing to wait for.
            committed: Arc::new(AtomicU64::new(u64::MAX)),
            replaced: Arc::default(),
            work_changed: Arc::new(Notify::new()),
            metrics: Arc::new(Metrics::new()),
        })
    }

    /// Durable mode: every change is written to `store` by one background writer that
    /// merges concurrent changes into a single transaction (group commit).
    pub fn with_store<S: Store>(sched: Scheduler, store: S) -> Arc<Self> {
        let (tx, rx) = mpsc::unbounded_channel();
        let metrics = Arc::new(Metrics::new());
        // Everything restored from the store is committed.
        let committed = Arc::new(AtomicU64::new(sched.last_submit_seq()));
        let replaced = Arc::new(AtomicBool::new(false));
        let work_changed = Arc::new(Notify::new());
        tokio::spawn(writer(
            store,
            rx,
            Arc::clone(&committed),
            Arc::clone(&replaced),
            Arc::clone(&work_changed),
            Arc::clone(&metrics),
        ));
        Arc::new(Self {
            inner: Mutex::new(Inner {
                sched,
                waiters: HashMap::new(),
            }),
            persist: Some(tx),
            committed,
            replaced,
            work_changed,
            metrics,
        })
    }

    /// Leases ready tasks to a worker, passing over those whose submit is not committed yet.
    /// `work_changed` fires when more submits are committed.
    ///
    /// Otherwise a crash could undo a task that a worker already started. Its client, whose
    /// submit was never confirmed, would create it anew under a different id, and its side
    /// effects would repeat under different idempotency keys. Only the submit matters: later
    /// blocks of a task get the same ids when they are created again, and a lost lease just
    /// means the same execution is handed out again.
    pub fn lease(&self, queue: &str, max: usize) -> Vec<LeasedTask> {
        if self.is_replaced() {
            return Vec::new(); // the new owner hands them out
        }
        let committed = self.committed.load(Ordering::Acquire);
        self.run(|inner, now| inner.sched.poll_submitted(queue, max, committed, now))
    }

    /// True once another orchestrator owns the database: nothing done here is kept.
    pub fn is_replaced(&self) -> bool {
        self.replaced.load(Ordering::Acquire)
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        // A panic while holding the lock must not take the whole server down.
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Runs `f` against the scheduler. Its changes are persisted in order, but the call
    /// does not wait for the write (used for leases, heartbeats and housekeeping, which
    /// at-least-once delivery tolerates losing in a crash).
    pub fn run<R>(&self, f: impl FnOnce(&mut Inner, Instant) -> R) -> R {
        self.run_inner(f, false).0
    }

    /// Runs `f` and waits until its changes are committed to the store.
    pub async fn run_durable<R>(
        &self,
        f: impl FnOnce(&mut Inner, Instant) -> R,
    ) -> Result<R, NotDurable> {
        let (out, ack) = self.run_inner(f, true);
        if let Some(ack) = ack {
            match tokio::time::timeout(DURABLE_TIMEOUT, ack).await {
                Ok(Ok(())) => {}
                _ => return Err(NotDurable),
            }
        }
        Ok(out)
    }

    fn run_inner<R>(
        &self,
        f: impl FnOnce(&mut Inner, Instant) -> R,
        want_ack: bool,
    ) -> (R, Option<oneshot::Receiver<()>>) {
        let now = Instant::now();
        let mut inner = self.lock();
        let out = f(&mut inner, now);

        // Hand changes to the writer while still holding the lock, so batches stay in order.
        let changes = inner.sched.drain_changes();
        let mut ack_rx = None;
        if let Some(persist) = &self.persist
            && (!changes.is_empty() || want_ack)
        {
            let ack = want_ack.then(|| {
                let (tx, rx) = oneshot::channel();
                ack_rx = Some(rx);
                tx
            });
            let submit_seq = inner.sched.last_submit_seq();
            if persist
                .send(Batch {
                    changes,
                    submit_seq,
                    ack,
                })
                .is_err()
            {
                tracing::error!("store writer stopped; changes are not being persisted");
            }
        }

        let events = inner.sched.drain_events();
        let mut wake_pollers = false;
        let mut answers = Vec::new();
        for event in &events {
            self.metrics.record(event);
            match event {
                Event::Finished {
                    run: RunRef { id, .. },
                    ..
                }
                | Event::TaskFinished { id, .. } => {
                    wake_pollers = true;
                    if let Some(txs) = inner.waiters.remove(id)
                        && let Some(view) = inner.sched.get(*id)
                    {
                        answers.extend(txs.into_iter().map(|tx| (tx, view.clone())));
                    }
                }
                Event::Submitted { .. } | Event::Requeued { .. } | Event::LeaseExpired { .. } => {
                    wake_pollers = true;
                }
                Event::Started { .. } | Event::Retrying { .. } | Event::Checkpointed { .. } => {}
            }
        }
        drop(inner);
        events.iter().for_each(history::log);
        for (tx, view) in answers {
            let _ = tx.send(view); // the caller may have given up; that is fine
        }
        if wake_pollers {
            self.work_changed.notify_waiters();
        }
        (out, ack_rx)
    }

    /// Periodic housekeeping plus gauge refresh.
    pub fn tick(&self) {
        let (stats, count) = self.run(|inner, now| {
            inner.sched.tick(now);
            (inner.sched.queue_stats(), inner.sched.task_count())
        });
        self.metrics.set_queue_stats(&stats, count);
    }

    /// Waits until everything handed to the writer so far is committed.
    pub async fn flush(&self) -> Result<(), NotDurable> {
        self.run_durable(|_, _| ()).await
    }
}

/// The single store writer. Takes everything queued since its last write, merges it and
/// commits it in one transaction (group commit). Retries forever on failure so no change
/// is skipped; callers waiting on durability get 503 meanwhile. Gives up only when another
/// orchestrator has taken over the database.
async fn writer<S: Store>(
    store: S,
    mut rx: mpsc::UnboundedReceiver<Batch>,
    committed: Arc<AtomicU64>,
    replaced: Arc<AtomicBool>,
    work_changed: Arc<Notify>,
    metrics: Arc<Metrics>,
) {
    while let Some(first) = rx.recv().await {
        let mut changes = first.changes;
        let mut submit_seq = first.submit_seq;
        let mut acks = vec![first.ack];
        while changes.len() < MAX_BATCH_CHANGES {
            match rx.try_recv() {
                Ok(b) => {
                    changes.extend(b.changes);
                    submit_seq = b.submit_seq;
                    acks.push(b.ack);
                }
                Err(_) => break,
            }
        }
        let batch = coalesce(changes);
        let mut backoff = Duration::from_millis(50);
        loop {
            let started = Instant::now();
            match store.apply(&batch).await {
                Ok(()) => {
                    metrics.record_store_write(batch.len(), started.elapsed(), true);
                    break;
                }
                Err(err @ StoreError::NotOwner) => {
                    metrics.record_store_write(batch.len(), started.elapsed(), false);
                    tracing::error!(%err, "this orchestrator stops working; restart it to take over again");
                    replaced.store(true, Ordering::Release);
                    drop(acks);
                    // Dropping the acks answers callers at once instead of after a timeout.
                    while rx.recv().await.is_some() {}
                    return;
                }
                Err(err) => {
                    metrics.record_store_write(batch.len(), started.elapsed(), false);
                    tracing::error!(%err, changes = batch.len(), ?backoff, "store write failed; retrying");
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(Duration::from_secs(5));
                }
            }
        }
        if committed.swap(submit_seq, Ordering::AcqRel) != submit_seq {
            work_changed.notify_waiters(); // workers may start these tasks now
        }
        for ack in acks.into_iter().flatten() {
            let _ = ack.send(());
        }
    }
}
