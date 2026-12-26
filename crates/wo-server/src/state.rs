//! Shared server state: the scheduler behind one mutex, plus the machinery that turns
//! scheduler events into metrics, woken pollers, answered synchronous callers and
//! durable writes.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, Weak};
use std::time::{Duration, Instant};

use tokio::sync::{Notify, mpsc, oneshot};
use wo_core::{Change, Event, KeyRecord, LeasedTask, RunRef, Scheduler, Stored, TaskId, TaskView};
use wo_store::{
    AuditQuery, AuditRecord, DeadLetterEntry, DeadLetterQuery, Store, StoreError, coalesce,
};

use crate::dead::MemoryDeadLetters;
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

/// How long dead letters are kept unless `DEAD_LETTER_RETENTION_SECS` says otherwise.
pub const DEAD_LETTER_RETENTION: Duration = Duration::from_secs(7 * 24 * 3600);

fn dead_letter_retention() -> Duration {
    retention_of(std::env::var("DEAD_LETTER_RETENTION_SECS").ok().as_deref())
}

/// Seconds from the environment, or the default if unset or not a number.
fn retention_of(secs: Option<&str>) -> Duration {
    secs.and_then(|v| v.parse().ok())
        .map_or(DEAD_LETTER_RETENTION, Duration::from_secs)
}
/// Most dead letters kept without a store.
const MAX_DEAD_IN_MEMORY: usize = 100_000;
/// Most audit entries kept without a store.
const MAX_AUDIT_IN_MEMORY: usize = 10_000;

/// Most idempotency keys looked up in one query.
const MAX_KEY_LOOKUPS: usize = 1_000;

/// How often the pager looks for queues whose hot window runs low.
const PAGE_EVERY: Duration = Duration::from_millis(20);

/// An idempotency key (queue, key, has a plan) to look up: among stored tasks (`live`), among
/// archived keys (`archived`), and where to send the answer.
struct KeyQuery {
    key: (String, String, bool),
    live: bool,
    archived: bool,
    answer: oneshot::Sender<Result<Option<Found>, ()>>,
}

/// What a key lookup found in the store.
enum Found {
    Archived(KeyRecord),
    Live(Stored),
}

type StoreFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, StoreError>> + Send + 'a>>;

/// The store calls the API makes directly, without the scheduler's writer.
trait StoreCalls: Send + Sync {
    fn fetch(&self, id: TaskId) -> StoreFuture<'_, Option<Stored>>;
    fn claim(&self, id: TaskId) -> StoreFuture<'_, Option<Stored>>;
    fn dead_letters(&self, q: DeadLetterQuery) -> StoreFuture<'_, Vec<DeadLetterEntry>>;
    fn dead_letter(&self, id: TaskId) -> StoreFuture<'_, Option<DeadLetterEntry>>;
    fn record_replay(&self, original: TaskId, replay: TaskId) -> StoreFuture<'_, ()>;
    fn replay_of(&self, id: TaskId) -> StoreFuture<'_, Option<TaskId>>;
    fn audit_log(&self, q: AuditQuery) -> StoreFuture<'_, Vec<AuditRecord>>;
}

impl<S: Store> StoreCalls for S {
    fn fetch(&self, id: TaskId) -> StoreFuture<'_, Option<Stored>> {
        Box::pin(Store::fetch(self, id))
    }

    fn claim(&self, id: TaskId) -> StoreFuture<'_, Option<Stored>> {
        Box::pin(Store::claim(self, id))
    }

    fn dead_letters(&self, q: DeadLetterQuery) -> StoreFuture<'_, Vec<DeadLetterEntry>> {
        Box::pin(Store::dead_letters(self, q))
    }

    fn dead_letter(&self, id: TaskId) -> StoreFuture<'_, Option<DeadLetterEntry>> {
        Box::pin(Store::dead_letter(self, id))
    }

    fn record_replay(&self, original: TaskId, replay: TaskId) -> StoreFuture<'_, ()> {
        Box::pin(Store::record_replay(self, original, replay, unix_ms()))
    }

    fn replay_of(&self, id: TaskId) -> StoreFuture<'_, Option<TaskId>> {
        Box::pin(Store::replay_of(self, id))
    }

    fn audit_log(&self, q: AuditQuery) -> StoreFuture<'_, Vec<AuditRecord>> {
        Box::pin(Store::audit_log(self, q))
    }
}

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
    /// The first background task that panicked; then this orchestrator stops serving.
    failed: Arc<OnceLock<&'static str>>,
    /// Looks up idempotency keys the scheduler no longer holds; `None` in in-memory mode.
    keys: Option<mpsc::UnboundedSender<KeyQuery>>,
    /// Reads tasks the scheduler does not hold; `None` in in-memory mode.
    store: Option<Arc<dyn StoreCalls>>,
    /// Dead letters in in-memory mode (the store keeps them otherwise).
    dead: Mutex<MemoryDeadLetters>,
    /// How long dead letters are kept.
    dead_retention: Duration,
    /// Audit entries in in-memory mode, oldest first.
    audit: Mutex<std::collections::VecDeque<AuditRecord>>,
    /// Woken whenever capacity or ready work may have changed, so long-polling workers re-check.
    pub work_changed: Arc<Notify>,
    pub metrics: Arc<Metrics>,
}

impl AppState {
    /// In-memory mode: nothing survives a restart.
    pub fn in_memory(sched: Scheduler) -> Result<Arc<Self>, prometheus::Error> {
        Ok(Arc::new(Self {
            inner: Mutex::new(Inner {
                sched,
                waiters: HashMap::new(),
            }),
            lease: Lease::always(),
            persist: None,
            // Without a store there is nothing to wait for.
            committed: Arc::new(AtomicU64::new(u64::MAX)),
            replaced: Arc::default(),
            failed: Arc::default(),
            keys: None,
            store: None,
            dead: Mutex::new(MemoryDeadLetters::new(MAX_DEAD_IN_MEMORY)),
            dead_retention: dead_letter_retention(),
            audit: Mutex::default(),
            work_changed: Arc::new(Notify::new()),
            metrics: Arc::new(Metrics::new()?),
        }))
    }

    /// Durable mode: every change is written to `store` by one background writer that
    /// merges concurrent changes into a single transaction (group commit).
    ///
    /// Idempotency keys of removed tasks stay in memory only briefly; after that the store
    /// answers for them, and expired ones are deleted from it in the background.
    pub fn with_store<S: Store + Clone>(
        sched: Scheduler,
        store: S,
    ) -> Result<Arc<Self>, prometheus::Error> {
        Self::with_store_and_lease(sched, store, Lease::always())
    }

    /// Like `with_store`, for a leader that serves only while `lease` is valid.
    pub fn with_store_and_lease<S: Store + Clone>(
        mut sched: Scheduler,
        store: S,
        lease: Arc<Lease>,
    ) -> Result<Arc<Self>, prometheus::Error> {
        sched.hold_archived_keys_for(sched.retention().max(MIN_ARCHIVE_HOLD));
        let failed: Arc<OnceLock<&'static str>> = Arc::default();
        let (keys, queries) = mpsc::unbounded_channel();
        supervise("key lookup", &failed, find_keys(store.clone(), queries));
        supervise("key purge", &failed, purge_keys(store.clone()));
        supervise(
            "dead letter purge",
            &failed,
            purge_dead_letters(store.clone(), dead_letter_retention()),
        );
        let (tx, rx) = mpsc::unbounded_channel();
        let metrics = Arc::new(Metrics::new()?);
        // Everything restored from the store is committed.
        let committed = Arc::new(AtomicU64::new(sched.last_submit_seq()));
        let replaced = Arc::new(AtomicBool::new(false));
        let work_changed = Arc::new(Notify::new());
        let calls: Arc<dyn StoreCalls> = Arc::new(store.clone());
        let paging = sched.is_paging();
        let pager_store = store.clone();
        supervise(
            "store writer",
            &failed,
            writer(
                store,
                rx,
                Arc::clone(&committed),
                Arc::clone(&replaced),
                Arc::clone(&work_changed),
                Arc::clone(&metrics),
            ),
        );
        let state = Arc::new(Self {
            inner: Mutex::new(Inner {
                sched,
                waiters: HashMap::new(),
            }),
            lease,
            persist: Some(tx),
            committed,
            replaced,
            failed: Arc::clone(&failed),
            keys: Some(keys),
            store: Some(calls),
            dead: Mutex::new(MemoryDeadLetters::new(0)),
            dead_retention: dead_letter_retention(),
            audit: Mutex::default(),
            work_changed,
            metrics,
        });
        if paging {
            supervise("pager", &failed, pager(Arc::downgrade(&state), pager_store));
        }
        Ok(state)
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

    /// The task of an idempotency key that only the store holds: a waiting task paged out
    /// of memory, or (with `archived`) the archived record of a removed task. `Ok(None)`
    /// means the key is free or in memory, so the submit goes to the scheduler, which decides.
    pub async fn stored_key(
        &self,
        queue: &str,
        key: &str,
        graph: bool,
        archived: bool,
    ) -> Result<Option<TaskView>, NotDurable> {
        let Some(keys) = &self.keys else {
            return Ok(None);
        };
        let (known, live) = self.run(|inner, now| {
            (
                inner.sched.knows_key(queue, key, graph, now),
                inner.sched.has_paged(queue),
            )
        });
        if known || !(live || archived) {
            return Ok(None);
        }
        let (tx, rx) = oneshot::channel();
        keys.send(KeyQuery {
            key: (queue.to_owned(), key.to_owned(), graph),
            live,
            archived,
            answer: tx,
        })
        .map_err(|_| NotDurable)?;
        match tokio::time::timeout(KEY_LOOKUP_TIMEOUT, rx).await {
            Ok(Ok(Ok(None))) => Ok(None),
            Ok(Ok(Ok(Some(Found::Archived(rec))))) => Ok(Some(rec.view())),
            Ok(Ok(Ok(Some(Found::Live(stored))))) => Ok(self
                .run(|inner, now| inner.sched.view_of(&stored, now))
                .ok()),
            _ => Err(NotDurable),
        }
    }

    /// A task only the store holds, as a client sees it.
    pub async fn stored_view(&self, id: TaskId) -> Result<Option<TaskView>, NotDurable> {
        let Some(store) = &self.store else {
            return Ok(None);
        };
        match store.fetch(id).await {
            Ok(Some(stored)) => Ok(self
                .run(|inner, now| inner.sched.view_of(&stored, now))
                .ok()),
            Ok(None) => Ok(None),
            Err(err) => {
                tracing::error!(%err, "cannot read a task from the store");
                Err(NotDurable)
            }
        }
    }

    /// Takes a waiting task out of the store into memory, if only the store holds it.
    pub async fn claim(&self, id: TaskId) -> Result<Option<Stored>, NotDurable> {
        let Some(store) = &self.store else {
            return Ok(None);
        };
        if self.flush().await.is_err() {
            return Err(NotDurable);
        }
        store.claim(id).await.map_err(|err| {
            tracing::error!(%err, "cannot load a task from the store");
            NotDurable
        })
    }

    fn memory_dead(&self) -> MutexGuard<'_, MemoryDeadLetters> {
        self.dead.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Dead letters of a queue, oldest failure first, including those of tasks that just
    /// failed.
    pub async fn dead_letters(
        &self,
        query: DeadLetterQuery,
    ) -> Result<Vec<DeadLetterEntry>, NotDurable> {
        let Some(store) = &self.store else {
            return Ok(self.memory_dead().list(&query));
        };
        self.flush().await?;
        store.dead_letters(query).await.map_err(|err| {
            tracing::error!(%err, "cannot read dead letters");
            NotDurable
        })
    }

    /// The dead letter of task `id`, if it failed for good.
    pub async fn dead_letter(&self, id: TaskId) -> Result<Option<DeadLetterEntry>, NotDurable> {
        let Some(store) = &self.store else {
            return Ok(self.memory_dead().get(id));
        };
        self.flush().await?;
        store.dead_letter(id).await.map_err(|err| {
            tracing::error!(%err, "cannot read a dead letter");
            NotDurable
        })
    }

    /// Records that task `replay` was made from dead letter `original`.
    pub async fn record_replay(&self, original: TaskId, replay: TaskId) -> Result<(), NotDurable> {
        let Some(store) = &self.store else {
            self.memory_dead().record_replay(original, replay);
            return Ok(());
        };
        // The store refuses if another orchestrator took over.
        store.record_replay(original, replay).await.map_err(|err| {
            if matches!(err, StoreError::NotOwner) {
                self.mark_replaced();
            }
            tracing::error!(%err, "cannot record a replay");
            NotDurable
        })
    }

    /// The dead letter task `id` was replayed from, if it is a replay.
    pub async fn replay_of(&self, id: TaskId) -> Result<Option<TaskId>, NotDurable> {
        let Some(store) = &self.store else {
            return Ok(self.memory_dead().replay_of(id));
        };
        store.replay_of(id).await.map_err(|err| {
            tracing::error!(%err, "cannot read replay lineage");
            NotDurable
        })
    }

    /// Audit entries, newest first, including those of actions just taken.
    pub async fn audit_log(&self, query: AuditQuery) -> Result<Vec<AuditRecord>, NotDurable> {
        let Some(store) = &self.store else {
            let audit = self.audit.lock().unwrap_or_else(PoisonError::into_inner);
            return Ok(audit
                .iter()
                .rev()
                .filter(|r| query.before.is_none_or(|b| r.id < b))
                .filter(|r| query.queue.as_ref().is_none_or(|q| *q == r.entry.queue))
                .take(query.limit)
                .cloned()
                .collect());
        };
        self.flush().await?;
        store.audit_log(query).await.map_err(|err| {
            tracing::error!(%err, "cannot read the audit log");
            NotDurable
        })
    }

    /// Drops dead letters older than their retention (in-memory mode; a store purges its own).
    fn purge_memory_dead(&self) {
        if self.store.is_none() {
            let before = unix_ms().saturating_sub(duration_ms(self.dead_retention));
            self.memory_dead().purge(before);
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

    /// Why this orchestrator must stop leading, if it must: another one took over the
    /// database, or one of its background tasks failed.
    pub fn stop_reason(&self) -> Option<String> {
        if self.is_replaced() {
            return Some("another orchestrator has taken over the database".into());
        }
        self.failed_task()
            .map(|task| format!("background task failed: {task}"))
    }

    /// The background task that failed, if one did.
    pub fn failed_task(&self) -> Option<&'static str> {
        self.failed.get().copied()
    }

    /// True while this orchestrator leads: not replaced, and its lease is valid.
    pub fn is_serving(&self) -> bool {
        !self.is_replaced() && self.failed_task().is_none() && self.lease.is_valid()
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
        let mut changes = inner.sched.drain_changes();
        if self.persist.is_none() {
            let mut dead = self.dead.lock().unwrap_or_else(PoisonError::into_inner);
            let mut audit = self.audit.lock().unwrap_or_else(PoisonError::into_inner);
            for c in changes.drain(..) {
                match c {
                    Change::DeadLetter(d) => dead.add(*d),
                    Change::Audit(entry) => {
                        let id = audit.back().map_or(1, |last| last.id + 1);
                        audit.push_back(AuditRecord { id, entry: *entry });
                        if audit.len() > MAX_AUDIT_IN_MEMORY {
                            audit.pop_front();
                        }
                    }
                    _ => {}
                }
            }
        }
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
                | Event::PagedIn { .. }
                | Event::Requeued { .. }
                | Event::LeaseExpired { .. }
                | Event::Woke { .. }
                | Event::Joined { .. }
                | Event::QueueControlled { .. } => {
                    wake_pollers = true;
                }
                Event::Started { .. }
                | Event::Retrying { .. }
                | Event::Checkpointed { .. }
                | Event::TimedOut { .. }
                | Event::Sleeping { .. }
                | Event::Awaiting { .. } => {}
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
        self.purge_memory_dead();
        if !serving {
            // Expiring leases now would only punish workers that cannot reach a leader.
            return;
        }
        let committed = self.committed.load(Ordering::Acquire);
        let (stats, count) = self.run(|inner, now| {
            inner.sched.tick(now);
            inner.sched.forget_paged_keys(committed);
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
        let live_keys: Vec<_> = batch
            .iter()
            .filter(|q| q.live)
            .map(|q| q.key.clone())
            .collect();
        let archived_keys: Vec<_> = batch
            .iter()
            .filter(|q| q.archived)
            .map(|q| q.key.clone())
            .collect();
        let found = async {
            let mut found = HashMap::new();
            if !archived_keys.is_empty() {
                for r in store.find_keys(archived_keys, unix_ms()).await? {
                    found.insert(
                        (r.queue.clone(), r.key.clone(), r.graph),
                        Found::Archived(r),
                    );
                }
            }
            // A task that is still stored wins over an archived record of an older one.
            if !live_keys.is_empty() {
                for stored in store.find_live(live_keys).await? {
                    let key = match &stored {
                        Stored::Task(r) => r
                            .idempotency_key
                            .clone()
                            .map(|k| (r.queue.clone(), k, false)),
                        Stored::Graph(r) => r
                            .idempotency_key
                            .clone()
                            .map(|k| (r.queue.clone(), k, true)),
                    };
                    if let Some(key) = key {
                        found.insert(key, Found::Live(stored));
                    }
                }
            }
            Ok::<_, StoreError>(found)
        };
        match found.await {
            Ok(mut found) => {
                for q in batch {
                    let _ = q.answer.send(Ok(found.remove(&q.key)));
                }
            }
            Err(err) => {
                tracing::error!(%err, "cannot look up idempotency keys");
                for q in batch {
                    let _ = q.answer.send(Err(()));
                }
            }
        }
    }
}

/// Keeps each queue's hot window filled: loads the next waiting tasks from the store as the
/// ones in memory start. A page-in starts only once every change so far is committed, so
/// the store's view of what waits matches the scheduler's.
async fn pager<S: Store>(state: Weak<AppState>, store: S) {
    let mut interval = tokio::time::interval(PAGE_EVERY);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // After a full page-in, goes again at once: workers may drain faster than one window a tick.
    let mut more = false;
    // Queues whose last page-in failed.
    let mut repair = std::collections::HashSet::new();
    loop {
        if !more {
            interval.tick().await;
        }
        more = false;
        let Some(st) = state.upgrade() else {
            return;
        };
        if !st.is_serving() {
            continue;
        }
        more |= cancel_stored_children(&st, &store).await;
        let requests = st.run(|inner, now| inner.sched.page_requests(now));
        if requests.is_empty() {
            continue;
        }
        if st.flush().await.is_err() {
            st.run(|inner, now| {
                for r in &requests {
                    inner.sched.page_failed(&r.queue, now);
                }
            });
            continue;
        }
        for request in requests {
            let queue = request.queue.clone();
            // A page-in that failed may have committed without an answer: its tasks are marked
            // as in memory but are not. Release them before loading more.
            if repair.contains(&queue) {
                if let Err(err) = unpage(&st, &store, &queue).await {
                    tracing::warn!(%err, %queue, "cannot release tasks of a failed page-in");
                    st.run(|inner, now| inner.sched.page_failed(&queue, now));
                    continue;
                }
                repair.remove(&queue);
            }
            match store.page_in(request.clone()).await {
                Ok(items) => {
                    let full = items.len() >= request.limit;
                    st.run(|inner, now| inner.sched.page_in(&request, items, now));
                    more |= full;
                }
                Err(err) => {
                    tracing::warn!(%err, %queue, "page-in failed; retrying");
                    repair.insert(queue.clone());
                    st.run(|inner, now| inner.sched.page_failed(&queue, now));
                }
            }
        }
    }
}

/// Most children waiting in the store that one round loads to cancel.
const STORE_CANCELS_PER_ROUND: usize = 1_000;

/// Loads and cancels children waiting in the store whose join was decided or whose parent
/// ended, as a cancel through the API would. Returns true if more are left. A child missed
/// here (the orchestrator restarted) is cancelled when paging loads it.
async fn cancel_stored_children<S: Store>(st: &AppState, store: &S) -> bool {
    let ids = st.run(|inner, _| inner.sched.take_store_cancels(STORE_CANCELS_PER_ROUND));
    if ids.is_empty() {
        return false;
    }
    let more = ids.len() >= STORE_CANCELS_PER_ROUND;
    if st.flush().await.is_err() {
        return more; // the lazy cancel on load covers them
    }
    for id in ids {
        match store.claim(id).await {
            // Loading it cancels it (see `Scheduler::unwanted_child`).
            Ok(Some(item)) => st.run(|inner, now| inner.sched.page_in_one(item, now)),
            Ok(None) => {} // already in memory, finished, or removed
            Err(err) => tracing::warn!(%err, %id, "cannot load a child to cancel it"),
        }
    }
    more
}

/// Releases a queue's tasks the store marks as in memory that are not.
async fn unpage<S: Store>(st: &AppState, store: &S, queue: &str) -> Result<(), StoreError> {
    let (keep, up_to) =
        st.run(|inner, _| (inner.sched.resident(queue), inner.sched.last_submit_seq()));
    let released = store.unpage(queue.to_owned(), keep, up_to).await?;
    if released > 0 {
        tracing::info!(released, %queue, "released tasks of a failed page-in");
    }
    Ok(())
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

/// Deletes dead letters (and replay lineage) older than `retention`, a batch at a time.
async fn purge_dead_letters<S: Store>(store: S, retention: Duration) {
    let mut interval = tokio::time::interval(PURGE_EVERY);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        interval.tick().await;
        let before = unix_ms().saturating_sub(duration_ms(retention));
        loop {
            match store.purge_dead_letters(before, PURGE_BATCH).await {
                Ok(n) if n >= u64::from(PURGE_BATCH) => tokio::task::yield_now().await,
                Ok(_) => break,
                Err(err) => {
                    tracing::warn!(%err, "cannot delete old dead letters");
                    break;
                }
            }
        }
    }
}

fn duration_ms(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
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
/// Runs a background task and watches it: if it panics, the orchestrator records which one
/// and stops serving, rather than carrying on without it. A task that ends normally (its
/// state was dropped, or another orchestrator took over) is not a failure.
fn supervise<F>(name: &'static str, failed: &Arc<OnceLock<&'static str>>, task: F)
where
    F: Future<Output = ()> + Send + 'static,
{
    let handle = tokio::spawn(task);
    let failed = Arc::clone(failed);
    tokio::spawn(async move {
        if let Err(err) = handle.await
            && err.is_panic()
        {
            tracing::error!(
                task = name,
                "background task panicked; this orchestrator stops serving"
            );
            let _ = failed.set(name);
        }
    });
}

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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dead_letter_retention_comes_from_the_environment() {
        assert_eq!(retention_of(Some("60")), Duration::from_secs(60));
        assert_eq!(retention_of(Some("a week")), DEAD_LETTER_RETENTION);
        assert_eq!(retention_of(None), DEAD_LETTER_RETENTION);
    }
}
