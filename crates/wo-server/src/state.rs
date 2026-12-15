//! Shared server state: the scheduler behind one mutex, plus the machinery that turns
//! scheduler events into metrics, woken pollers and answered synchronous callers.

use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Instant;

use tokio::sync::{Notify, oneshot};
use wo_core::{Event, Scheduler, TaskId, TaskView};

use crate::metrics::Metrics;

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

pub struct AppState {
    inner: Mutex<Inner>,
    /// Woken whenever capacity or ready work may have changed, so long-polling workers re-check.
    pub work_changed: Notify,
    pub metrics: Metrics,
}

impl AppState {
    pub fn new(sched: Scheduler) -> Self {
        Self {
            inner: Mutex::new(Inner {
                sched,
                waiters: HashMap::new(),
            }),
            work_changed: Notify::new(),
            metrics: Metrics::new(),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        // A panic while holding the lock must not take the whole server down.
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Runs `f` against the scheduler, then records metrics, answers waiters of finished
    /// tasks and wakes pollers. Never hold this across an `.await`.
    pub fn run<R>(&self, f: impl FnOnce(&mut Inner, Instant) -> R) -> R {
        let now = Instant::now();
        let mut inner = self.lock();
        let out = f(&mut inner, now);
        let events = inner.sched.drain_events();
        let mut wake_pollers = false;
        let mut answers = Vec::new();
        for event in &events {
            self.metrics.record(event);
            match event {
                Event::Finished { id, .. } => {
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
                Event::Started { .. } | Event::Retrying { .. } => {}
            }
        }
        drop(inner);
        for (tx, view) in answers {
            let _ = tx.send(view); // the caller may have given up; that is fine
        }
        if wake_pollers {
            self.work_changed.notify_waiters();
        }
        out
    }

    /// Periodic housekeeping plus gauge refresh.
    pub fn tick(&self) {
        let (stats, count) = self.run(|inner, now| {
            inner.sched.tick(now);
            (inner.sched.queue_stats(), inner.sched.task_count())
        });
        self.metrics.set_queue_stats(&stats, count);
    }
}
