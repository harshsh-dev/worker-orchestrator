//! Shared server state: the scheduler behind one mutex, plus the machinery that turns
//! scheduler events into metrics, woken pollers, answered synchronous callers and
//! durable writes.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use tokio::sync::{Notify, mpsc, oneshot};
use wo_core::{Change, Event, KeyRecord, LeasedTask, RunRef, Scheduler, TaskId, TaskView};
use wo_store::{Store, StoreError, coalesce};

use crate::history;
use crate::metrics::Metrics;

/// How long a durable operation waits for its write before answering 503.
const DURABLE_TIMEOUT: Duration = Duration::from_secs(10);
/// Most changes merged into one database transaction.
const MAX_BATCH_CHANGES: usize = 20_000;
/// Longest a submit waits for the store to look up an idempotency key.
const KEY_LOOKUP_TIMEOUT: Duration = Duration::from_secs(5);
/// Shortest time archived idempotency keys stay in memory with a store: longer than a
/// change takes from the scheduler to a commit, so a key is always in one or the other.
const MIN_ARCHIVE_HOLD: Duration = Duration::from_secs(60);
/// How often expired idempotency keys are deleted from the store, and how many at a time.
const PURGE_EVERY: Duration = Duration::from_secs(60);
const PURGE_BATCH: u32 = 10_000;

/// Most idempotency keys looked up in one query.
const MAX_KEY_LOOKUPS: usize = 1_000;

/// An idempotency key (queue, key, has a plan) to look up, and where to send the answer.
type KeyQuery = (
    (String, String, bool),
    oneshot::Sender<Result<Option<KeyRecord>, ()>>,
);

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

/// Until when this orchestrator may serve, as it sees its leader lease. It stops serving a
/// little before the lease could run out in the database, where a standby would take over.
pub struct Lease {
    base: Instant,
    /// Milliseconds after `base`; `u64::MAX`: always (no election).
    until_ms: AtomicU64,
}

impl Lease {
    /// Without election: always serves.
    pub fn always() -> Arc<Self> {
        Arc::new(Self {
            base: Instant::now(),
            until_ms: AtomicU64::new(u64::MAX),
        })
    }

    /// With election: serves only until a renewal extends it.
    pub fn until(t: Instant) -> Arc<Self> {
        let lease = Self {
            base: Instant::now(),
            until_ms: AtomicU64::new(0),
        };
        lease.extend_to(t);
        Arc::new(lease)
    }

    pub fn extend_to(&self, t: Instant) {
        let ms = t.saturating_duration_since(self.base).as_millis();
        self.until_ms
            .store(u64::try_from(ms).unwrap_or(u64::MAX - 1), Ordering::Release);
    }

    pub fn is_valid(&self) -> bool {
        let now = u64::try_from(self.base.elapsed().as_millis()).unwrap_or(u64::MAX);
        now < self.until_ms.load(Ordering::Acquire)
    }
}

pub struct AppState {
    inner: Mutex<Inner>,
    lease: Arc<Lease>,
    /// Ordered channel to the single store writer; `None` in in-memory mode.
    persist: Option<mpsc::UnboundedSender<Batch>>,
    /// Every submit up to this number is committed.
    committed: Arc<AtomicU64>,
    /// Set once another orchestrator has taken over the database.
    replaced: Arc<AtomicBool>,
    /// Looks up idempotency keys the scheduler no longer holds; `None` in in-memory mode.
    keys: Option<mpsc::UnboundedSender<KeyQuery>>,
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
            lease: Lease::always(),
            persist: None,
            // Without a store there is nothing to wait for.
            committed: Arc::new(AtomicU64::new(u64::MAX)),
            replaced: Arc::default(),
            keys: None,
            work_changed: Arc::new(Notify::new()),
            metrics: Arc::new(Metrics::new()),
        })
    }

    /// Durable mode: every change is written to `store` by one background writer that
    /// merges concurrent changes into a single transaction (group commit).
    ///
    /// Idempotency keys of removed tasks stay in memory only briefly; after that the store
    /// answers for them, and expired ones are deleted from it in the background.
    pub fn with_store<S: Store + Clone>(sched: Scheduler, store: S) -> Arc<Self> {
        Self::with_store_and_lease(sched, store, Lease::always())
    }

    /// Like `with_store`, for a leader that serves only while `lease` is valid.
    pub fn with_store_and_lease<S: Store + Clone>(
        mut sched: Scheduler,
        store: S,
        lease: Arc<Lease>,
    ) -> Arc<Self> {
        sched.hold_archived_keys_for(sched.retention().max(MIN_ARCHIVE_HOLD));
        let (keys, queries) = mpsc::unbounded_channel();
        tokio::spawn(find_keys(store.clone(), queries));
        tokio::spawn(purge_keys(store.clone()));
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
            lease,
            persist: Some(tx),
            committed,
            replaced,
            keys: Some(keys),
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
        if !self.is_serving() {
            return Vec::new(); // the leader hands them out
        }
        let committed = self.committed.load(Ordering::Acquire);
        self.run(|inner, now| inner.sched.poll_submitted(queue, max, committed, now))
    }

    /// The archived record of an idempotency key whose task was removed, if the scheduler no
    /// longer holds the key but the store does. `Ok(None)` means the key is free or still in
    /// memory, so the submit goes to the scheduler, which then decides.
    pub async fn archived_key(
        &self,
        queue: &str,
        key: &str,
        graph: bool,
    ) -> Result<Option<KeyRecord>, NotDurable> {
        let Some(keys) = &self.keys else {
            return Ok(None);
        };
        if self.run(|inner, now| inner.sched.knows_key(queue, key, graph, now)) {
            return Ok(None);
        }
        let (tx, rx) = oneshot::channel();
        keys.send(((queue.to_owned(), key.to_owned(), graph), tx))
            .map_err(|_| NotDurable)?;
        match tokio::time::timeout(KEY_LOOKUP_TIMEOUT, rx).await {
            Ok(Ok(Ok(found))) => Ok(found),
            _ => Err(NotDurable),
        }
    }

    /// True once another orchestrator owns the database: nothing done here is kept.
    pub fn is_replaced(&self) -> bool {
        self.replaced.load(Ordering::Acquire)
    }

    /// Marks this orchestrator as replaced: another one has taken over the database.
    pub fn mark_replaced(&self) {
        self.replaced.store(true, Ordering::Release);
    }

    /// True while this orchestrator leads: not replaced, and its lease is valid.
    pub fn is_serving(&self) -> bool {
        !self.is_replaced() && self.lease.is_valid()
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
                Event::Submitted { .. }
                | Event::Requeued { .. }
                | Event::LeaseExpired { .. }
                | Event::Woke { .. } => {
                    wake_pollers = true;
                }
                Event::Started { .. }
                | Event::Retrying { .. }
                | Event::Checkpointed { .. }
                | Event::TimedOut { .. }
                | Event::Sleeping { .. } => {}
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
        let serving = self.is_serving();
        self.metrics.set_leader(serving);
        if !serving {
            // Expiring leases now would only punish workers that cannot reach a leader.
            return;
        }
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

/// Looks up idempotency keys for submits: everything asked since the last query goes into
/// one query, so many concurrent submits cost one round trip.
async fn find_keys<S: Store>(store: S, mut queries: mpsc::UnboundedReceiver<KeyQuery>) {
    while let Some(first) = queries.recv().await {
        let mut batch = vec![first];
        while batch.len() < MAX_KEY_LOOKUPS {
            match queries.try_recv() {
                Ok(q) => batch.push(q),
                Err(_) => break,
            }
        }
        let wanted = batch.iter().map(|(k, _)| k.clone()).collect();
        match store.find_keys(wanted, unix_ms()).await {
            Ok(found) => {
                let mut found: HashMap<_, _> = found
                    .into_iter()
                    .map(|r| ((r.queue.clone(), r.key.clone(), r.graph), r))
                    .collect();
                for (k, tx) in batch {
                    let _ = tx.send(Ok(found.remove(&k)));
                }
            }
            Err(err) => {
                tracing::error!(%err, "cannot look up idempotency keys");
                for (_, tx) in batch {
                    let _ = tx.send(Err(()));
                }
            }
        }
    }
}

/// Deletes expired idempotency keys from the store, a batch at a time.
async fn purge_keys<S: Store>(store: S) {
    let mut interval = tokio::time::interval(PURGE_EVERY);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        interval.tick().await;
        loop {
            match store.purge_keys(unix_ms(), PURGE_BATCH).await {
                Ok(n) if n >= u64::from(PURGE_BATCH) => tokio::task::yield_now().await,
                Ok(_) => break,
                Err(err) => {
                    tracing::warn!(%err, "cannot delete expired idempotency keys");
                    break;
                }
            }
        }
    }
}

fn unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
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
