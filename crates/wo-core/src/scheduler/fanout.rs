//! Dynamic fan-out: a running execution spawns child tasks and waits for a group of them.
//!
//! ```text
//! parent execution ── spawn(group, start, children[]) ──▶ child tasks (ordinary tasks)
//!        │                                                   │ each end counts once
//!        └── await(group, join) ─ lease ends, `waiting` ◀────┘ join decided: queued again
//! ```
//!
//! Children are ordinary tasks, with or without a plan, in any queue. Their ids derive from
//! (parent, group, number), and the parent counts per group how many it spawned and how many
//! ended. Spawning child `n` and raising the count happen in one store batch, so a handler
//! that runs again after a crash repeats its spawns without creating a child twice. A large
//! fan-out is spawned in calls of at most [`MAX_SPAWN_BATCH`] children: each is its own
//! store transaction.

use std::time::Instant;

use uuid::Uuid;

use super::{Event, Scheduler, check_sub_block_name, validate_name};
use crate::error::Error;
use crate::model::{
    AwaitAck, ChildGroup, MAX_CHILD_GROUPS, MAX_GROUP_CHILDREN, MAX_SPAWN_BATCH, ParentClose,
    SpawnAck, SpawnRequest, SpawnedBy, SubmitRequest, TaskId, TaskState,
};
use crate::plan::{Graph, Join, OnFailure};
use crate::validate;

/// Id of a child task, derived from its parent, group and number. A handler that runs again
/// spawns the same children, and they must be found under the same ids, in memory or in the
/// store.
pub(crate) fn child_id(link: &SpawnedBy) -> TaskId {
    child_id_of(link.parent, &link.group, link.index)
}

/// 128-bit FNV-1a of the parent id, group and number: fixed for good, unlike the standard
/// library's hasher, so ids stay the same across versions.
pub fn child_id_of(parent: TaskId, group: &str, index: u32) -> TaskId {
    const OFFSET: u128 = 0x6c62_272e_07bb_0142_62b8_2175_6295_c58d;
    const PRIME: u128 = 0x0000_0000_0100_0000_0000_0000_0000_013b;
    let index = index.to_be_bytes();
    let bytes = parent
        .as_bytes()
        .iter()
        .chain(b"/child/")
        .chain(group.as_bytes())
        .chain(b"/")
        .chain(&index);
    let mut h = OFFSET;
    for b in bytes {
        h ^= u128::from(*b);
        h = h.wrapping_mul(PRIME);
    }
    Uuid::from_u128(h)
}

impl Scheduler {
    /// Starts child tasks of a running execution, in group `req.group` (see [`SpawnRequest`]).
    /// Fenced by the lease token, and extends the lease like a checkpoint.
    ///
    /// Children numbered below the group's count already exist and are not created again;
    /// their ids are returned all the same. A group that was awaited takes no new children.
    /// If a child cannot be placed (its queue refuses new tasks, or memory is full), the
    /// children before it stay spawned and the error is returned: calling again with the
    /// same request goes on from there.
    pub fn spawn(
        &mut self,
        id: TaskId,
        req: SpawnRequest,
        now: Instant,
    ) -> Result<SpawnAck, Error> {
        check_group_name(&req.group)?;
        if req.children.len() > MAX_SPAWN_BATCH {
            return Err(Error::Invalid(format!(
                "spawn at most {MAX_SPAWN_BATCH} children per call; send the rest in further calls"
            )));
        }
        let lease_ms = self.lease_ms_of(id)?;
        let task = self.running_task_mut(id, req.lease_token)?;
        let (spawned, sealed) = match task.children.iter().find(|g| g.name == req.group) {
            Some(g) if g.on_parent_close != req.on_parent_close => {
                return Err(Error::Invalid(format!(
                    "group {:?} was spawned with another on_parent_close",
                    req.group
                )));
            }
            Some(g) => (g.spawned, g.join.is_some()),
            None if task.children.len() >= MAX_CHILD_GROUPS => {
                return Err(Error::Invalid(format!(
                    "an execution spawns at most {MAX_CHILD_GROUPS} groups of children"
                )));
            }
            None => (0, false),
        };
        let count = u32::try_from(req.children.len()).unwrap_or(u32::MAX);
        let end = req.start.saturating_add(count);
        if req.start > spawned {
            return Err(Error::Invalid(format!(
                "group {:?} has {spawned} children; the next spawn starts at {spawned}, not {}",
                req.group, req.start
            )));
        }
        if end > spawned && sealed {
            return Err(Error::Invalid(format!(
                "group {:?} was awaited and takes no new children; spawn them into a new group",
                req.group
            )));
        }
        if end > MAX_GROUP_CHILDREN {
            return Err(Error::Invalid(format!(
                "a group holds at most {MAX_GROUP_CHILDREN} children"
            )));
        }
        let skip = usize::try_from(spawned - req.start).unwrap_or(usize::MAX);
        let held_keys = self.keys_held_by(id);
        for child in req.children.iter().skip(skip) {
            check_child(child)?;
            if let Some(key) = &child.concurrency_key
                && held_keys.contains(&(child.queue.clone(), key.clone()))
            {
                return Err(Error::Invalid(format!(
                    "a child cannot take concurrency key {key:?} on queue {:?}: its parent holds \
                     it while it waits, so the child could never start",
                    child.queue
                )));
            }
        }
        let task = self.running_task_mut(id, req.lease_token)?;

        let expires = task.lease_end(now, lease_ms);
        task.lease_expires = Some(expires);
        let trace_context = task.trace_context.clone();
        let cancel_requested = task.cancel_requested;
        if !task.children.iter().any(|g| g.name == req.group) {
            task.children
                .push(ChildGroup::new(req.group.clone(), req.on_parent_close));
        }
        self.leases.insert((expires, req.lease_token, id));
        self.dirty.insert(id);

        // At most MAX_SPAWN_BATCH: checked above.
        let mut ids = Vec::with_capacity(req.children.len().min(MAX_SPAWN_BATCH));
        for (index, mut child) in (req.start..).zip(req.children) {
            let link = SpawnedBy {
                parent: id,
                group: req.group.clone(),
                index,
                on_parent_close: req.on_parent_close,
            };
            if index < spawned {
                ids.push(child_id(&link));
                continue;
            }
            if child.trace_context.is_none() {
                child.trace_context.clone_from(&trace_context);
            }
            let (view, _) = self.submit_from(child, Some(link), now)?;
            ids.push(view.id);
            if let Some(g) = self.group_mut(id, &req.group) {
                g.spawned = index + 1;
            }
        }
        let spawned = self.group_mut(id, &req.group).map_or(0, |g| g.spawned);
        Ok(SpawnAck {
            ids,
            spawned,
            cancel_requested,
        })
    }

    /// Waits for a group of children of a running execution. The first await fixes the join
    /// (over the children spawned so far) and closes the group to new children.
    ///
    /// If the join is decided, the answer has the group's `outcome` and the lease goes on. If
    /// not, the lease ends and the execution is `waiting`, holding no worker or permit but its
    /// concurrency key; once the join is decided it is queued again and its handler runs from
    /// the start, without using up an attempt. Spawns and the await then answer at once from
    /// what is recorded. A cancelled execution ends as cancelled instead.
    ///
    /// Deciding the join cancels the children that are still unfinished (`any`, `at_least`,
    /// or a failure with `fail_fast`), as in a parallel group of a plan.
    pub fn await_children(
        &mut self,
        id: TaskId,
        token: u64,
        group: &str,
        join: Join,
        on_failure: OnFailure,
        now: Instant,
    ) -> Result<AwaitAck, Error> {
        check_group_name(group)?;
        let lease_ms = self.lease_ms_of(id)?;
        let task = self.running_task_mut(id, token)?;
        if !task.children.iter().any(|g| g.name == group) {
            // Nothing was spawned, for example for an empty list: the group is empty.
            if task.children.len() >= MAX_CHILD_GROUPS {
                return Err(Error::Invalid(format!(
                    "an execution spawns at most {MAX_CHILD_GROUPS} groups of children"
                )));
            }
            task.children
                .push(ChildGroup::new(group.to_owned(), ParentClose::default()));
        }
        let Some(g) = task.children.iter_mut().find(|g| g.name == group) else {
            return Err(Error::NotFound(id));
        };
        let mut decided_now = false;
        match g.join {
            None => {
                check_join(join, g.spawned)?;
                g.join = Some(join);
                g.on_failure = Some(on_failure);
                g.outcome = g.evaluate();
                decided_now = g.outcome.is_some();
            }
            Some(j) if j != join || g.on_failure != Some(on_failure) => {
                return Err(Error::Invalid(format!(
                    "group {group:?} was awaited with another join or on_failure"
                )));
            }
            Some(_) => {}
        }
        let snapshot = g.clone();
        let (run, queue) = (task.run_ref(), task.queue.clone());
        self.dirty.insert(id);
        if decided_now {
            self.joined(id, &snapshot, now);
        }
        if let Some(outcome) = snapshot.outcome {
            if let Some(task) = self.tasks.get_mut(&id) {
                let expires = task.lease_end(now, lease_ms);
                task.lease_expires = Some(expires);
                self.leases.insert((expires, token, id));
            }
            if decided_now {
                self.events.push(Event::Joined {
                    run,
                    queue,
                    group: group.to_owned(),
                    outcome,
                });
            }
            self.pump(now);
            return Ok(AwaitAck { group: snapshot });
        }

        // Not decided: the lease ends.
        let Some(task) = self.tasks.get_mut(&id) else {
            return Err(Error::NotFound(id));
        };
        task.lease_token = None;
        task.lease_expires = None;
        let cancelled = task.cancel_requested;
        let total = task.limits.as_ref().and_then(|l| l.total_deadline);
        let out_of_time = task.limits.as_ref().filter(|l| l.total_passed(now));
        let timed_out = out_of_time.map(|l| l.total_error());
        if !cancelled && timed_out.is_none() {
            task.state = TaskState::Waiting;
        }
        if let Some(q) = self.queues.get_mut(&queue) {
            q.running = q.running.saturating_sub(1);
        }
        if cancelled {
            self.finish(id, TaskState::Cancelled, Some("cancelled".into()), now);
        } else if let Some(error) = timed_out {
            self.events.push(Event::TimedOut {
                run,
                queue,
                total: true,
            });
            self.finish(id, TaskState::Failed, Some(error), now);
        } else {
            // `max_duration_ms` keeps counting while it waits.
            if let Some(at) = total {
                self.timers.insert((at, id));
            }
            self.events.push(Event::Awaiting {
                run,
                queue,
                group: group.to_owned(),
            });
        }
        self.pump(now);
        let group = self
            .tasks
            .get(&id)
            .and_then(|t| t.children.iter().find(|g| g.name == group).cloned())
            .unwrap_or(snapshot);
        Ok(AwaitAck { group })
    }

    /// The group `group` of execution `id`, if it has one.
    pub fn child_group(&self, id: TaskId, group: &str) -> Option<ChildGroup> {
        self.tasks
            .get(&id)?
            .children
            .iter()
            .find(|g| g.name == group)
            .cloned()
    }

    /// Counts a child that ended in its parent's group, and decides the group's join.
    pub(super) fn child_finished(&mut self, child: TaskId, now: Instant) {
        let (link, state) = if let Some(t) = self.tasks.get(&child) {
            (t.spawned_by.as_deref().cloned(), t.state)
        } else if let Some(g) = self.graphs.get(&child) {
            (g.spawned_by.as_deref().cloned(), g.state)
        } else {
            return;
        };
        let Some(link) = link else {
            return;
        };
        let Some(parent) = self.tasks.get_mut(&link.parent) else {
            return; // the parent was removed after its retention
        };
        let Some(g) = parent.children.iter_mut().find(|g| g.name == link.group) else {
            return;
        };
        if link.index >= g.spawned || g.finished() >= g.spawned {
            return;
        }
        match state {
            TaskState::Succeeded => g.succeeded += 1,
            TaskState::Cancelled => g.cancelled += 1,
            _ => g.failed += 1,
        }
        self.dirty.insert(link.parent);
        if g.outcome.is_some() {
            return;
        }
        let Some(outcome) = g.evaluate() else {
            return;
        };
        g.outcome = Some(outcome);
        let snapshot = g.clone();
        let (run, queue) = (parent.run_ref(), parent.queue.clone());
        self.events.push(Event::Joined {
            run,
            queue,
            group: link.group,
            outcome,
        });
        self.joined(link.parent, &snapshot, now);
        self.wake_if_joined(link.parent, now);
    }

    /// After a group's join was decided: cancels its unfinished children.
    fn joined(&mut self, parent: TaskId, group: &ChildGroup, now: Instant) {
        if group.has_unfinished() {
            self.cancel_children(parent, group, now);
        }
    }

    /// Queues a waiting execution again once the join of the group it waits for is decided.
    pub(super) fn wake_if_joined(&mut self, id: TaskId, now: Instant) {
        let Some(task) = self.tasks.get(&id) else {
            return;
        };
        if task.state != TaskState::Waiting {
            return;
        }
        // The group it waits for is the one awaited and not decided; none left means go on.
        let still_waiting = task
            .children
            .iter()
            .any(|g| g.join.is_some() && g.outcome.is_none());
        if !still_waiting {
            self.requeue_after_wait(id, now);
        }
    }

    /// The execution `parent` ended: applies `on_parent_close` to its unfinished children.
    pub(super) fn parent_closed(&mut self, parent: TaskId, now: Instant) {
        let groups: Vec<ChildGroup> = self
            .tasks
            .get(&parent)
            .map(|t| {
                t.children
                    .iter()
                    .filter(|g| g.on_parent_close == ParentClose::Cancel && g.has_unfinished())
                    .cloned()
                    .collect()
            })
            .unwrap_or_default();
        for g in groups {
            self.cancel_children(parent, &g, now);
        }
    }

    /// Cancels the children of `group`. Those waiting in the store are handed to the server
    /// to load and cancel (`take_store_cancels`), or else cancelled when paging loads them
    /// (see `unwanted_child`).
    fn cancel_children(&mut self, parent: TaskId, group: &ChildGroup, now: Instant) {
        for index in 0..group.spawned {
            let id = child_id_of(parent, &group.name, index);
            if let Some(t) = self.tasks.get(&id) {
                if !t.state.is_terminal() {
                    let _ = self.cancel_run(id, now);
                }
            } else if let Some(g) = self.graphs.get(&id) {
                if !g.state.is_terminal() {
                    self.cancel_graph(id, now);
                }
            } else if self.hot_per_queue.is_some() {
                // Waiting in the store, or long finished and removed.
                self.store_cancels.push(id);
            }
        }
    }

    /// True for a child, loaded from the store, that must not run any more: its parent ended
    /// and cancels its children, or the join of its group was decided.
    pub(super) fn unwanted_child(&self, link: &SpawnedBy) -> bool {
        let cancel_on_close = link.on_parent_close == ParentClose::Cancel;
        match self.tasks.get(&link.parent) {
            // A parent that spawned has run, so it is held in memory until it is removed
            // after its retention, long after it ended.
            None => cancel_on_close,
            Some(p) => {
                let decided = p
                    .children
                    .iter()
                    .any(|g| g.name == link.group && g.outcome.is_some());
                decided || (p.state.is_terminal() && cancel_on_close)
            }
        }
    }

    /// Up to `max` children waiting in the store that must be cancelled: the server loads
    /// each (`Store::claim`, then `page_in_one`), which cancels it. Ones it misses, after a
    /// restart, are cancelled when paging loads them.
    pub fn take_store_cancels(&mut self, max: usize) -> Vec<TaskId> {
        let n = max.min(self.store_cancels.len());
        self.store_cancels.drain(..n).collect()
    }

    /// (queue, key) pairs execution `id` holds while it waits: its own key, and the
    /// task-level key of the multi-block task it is a block of.
    fn keys_held_by(&self, id: TaskId) -> Vec<(String, String)> {
        let Some(task) = self.tasks.get(&id) else {
            return Vec::new();
        };
        let own = task
            .concurrency_key
            .as_ref()
            .map(|k| (task.queue.clone(), k.clone()));
        let graph = task
            .parent
            .and_then(|(g, _)| self.graphs.get(&g))
            .and_then(|g| Some((g.queue.clone(), g.concurrency_key.clone()?)));
        own.into_iter().chain(graph).collect()
    }

    fn group_mut(&mut self, id: TaskId, group: &str) -> Option<&mut ChildGroup> {
        self.tasks
            .get_mut(&id)?
            .children
            .iter_mut()
            .find(|g| g.name == group)
    }

    fn lease_ms_of(&self, id: TaskId) -> Result<u64, Error> {
        let task = self.tasks.get(&id).ok_or(Error::NotFound(id))?;
        Ok(self
            .queues
            .get(&task.queue)
            .map_or(self.default_config.lease_ms, |q| q.config.lease_ms))
    }
}

fn check_group_name(name: &str) -> Result<(), Error> {
    check_sub_block_name(name)
        .map_err(|_| Error::Invalid("a group name must be 1-128 characters, without NUL".into()))
}

/// A join must be reachable with the children spawned so far.
fn check_join(join: Join, spawned: u32) -> Result<(), Error> {
    match join {
        Join::All => Ok(()),
        Join::Any if spawned == 0 => Err(Error::Invalid(
            "join any needs at least one child; the group has none".into(),
        )),
        Join::Any => Ok(()),
        Join::AtLeast(k) if k == 0 || k > spawned => Err(Error::Invalid(format!(
            "at_least must be between 1 and {spawned}, the children spawned"
        ))),
        Join::AtLeast(_) => Ok(()),
    }
}

/// Checks a child before any child of the call is created, so a bad one creates none.
fn check_child(child: &SubmitRequest) -> Result<(), Error> {
    if child.idempotency_key.is_some() {
        return Err(Error::Invalid(
            "a child task cannot have an idempotency_key: spawns are idempotent by number".into(),
        ));
    }
    validate_name(&child.queue)?;
    validate::submit(child)?;
    match &child.plan {
        Some(plan) => {
            let graph = Graph::compile(plan, child.on_failure.as_ref())?;
            validate::plan(plan)?;
            child.on_failure.as_ref().map_or(Ok(()), validate::plan)?;
            for spec in graph.blocks() {
                if let Some(q) = &spec.queue {
                    validate_name(q)?;
                }
            }
            Ok(())
        }
        None if child.on_failure.is_some() => Err(Error::Invalid("on_failure needs a plan".into())),
        None => Ok(()),
    }
}
