//! Task plans: a task is a tree of blocks that run in sequence or in parallel.
//!
//! ```text
//! Task
//!  └─ Step = Block | Sequence[Step..] | Parallel{Step.., join, on_failure}
//!                │
//!                └─ sub-blocks: checkpoints inside one block execution (worker side)
//! ```
//!
//! A block is the unit the scheduler leases to a worker. Sub-blocks are not declared here:
//! a handler records them as it goes (see `Scheduler::checkpoint`), and a retried
//! execution receives the checkpoints of earlier attempts so it resumes after the last one.
//!
//! The plan is declared up front, so the orchestrator never replays handler code to find
//! out what to do next. [`Graph`] is the pure state machine that walks a plan.

use std::collections::HashSet;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::error::Error;

/// Most blocks in one task. Keeps per-task evaluation cheap and records small.
pub const MAX_BLOCKS: usize = 1_000;
/// Deepest nesting of sequences and parallel groups.
pub const MAX_DEPTH: usize = 32;

/// One node of a task plan.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Step {
    /// A unit of work leased to one worker.
    Block(BlockSpec),
    /// Children run one after another; the first failure fails the sequence.
    Sequence(Vec<Step>),
    /// Children start together; `join` and `on_failure` decide the outcome.
    Parallel(ParallelSpec),
}

impl Step {
    /// A block with only a name; set other fields with struct update syntax if needed.
    pub fn block(name: impl Into<String>) -> Self {
        Step::Block(BlockSpec {
            name: name.into(),
            ..BlockSpec::default()
        })
    }

    /// Steps that run one after another.
    pub fn sequence(steps: impl IntoIterator<Item = Step>) -> Self {
        Step::Sequence(steps.into_iter().collect())
    }

    /// Steps that run together; all must succeed, and the first failure cancels the rest.
    pub fn parallel(steps: impl IntoIterator<Item = Step>) -> Self {
        Self::parallel_with(steps, Join::All, OnFailure::FailFast)
    }

    pub fn parallel_with(
        steps: impl IntoIterator<Item = Step>,
        join: Join,
        on_failure: OnFailure,
    ) -> Self {
        Step::Parallel(ParallelSpec {
            steps: steps.into_iter().collect(),
            join,
            on_failure,
        })
    }
}

/// A block: what a worker executes. Fields left out inherit from the task.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct BlockSpec {
    /// Unique within the task. Handlers dispatch on it.
    pub name: String,
    /// Queue whose limits and workers run this block. Defaults to the task's queue.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue: Option<String>,
    /// Block input. The task's payload and earlier block results are delivered alongside.
    #[serde(default, skip_serializing_if = "Value::is_null")]
    pub payload: Value,
    /// Limits this block per key, like a task's concurrency key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub concurrency_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_attempts: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub priority: Option<u8>,
    /// Longest one attempt may run, even while its worker heartbeats.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
    /// Longest all attempts together may take, from the first start.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_duration_ms: Option<u64>,
    /// Waits this long before the block starts, counted from when it would have started.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delay_ms: Option<u64>,
    /// How this block's failed attempts are retried; unset fields come from the task.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry: Option<Box<crate::RetryPolicy>>,
}

/// How many children of a parallel group must succeed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Join {
    /// Every child must succeed.
    #[default]
    All,
    /// The first success wins; the other children are cancelled.
    Any,
    /// At least this many must succeed; the rest are cancelled once the quorum is met.
    AtLeast(u32),
}

/// What a parallel group does once it can no longer succeed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OnFailure {
    /// Fail at once and cancel the children still running.
    #[default]
    FailFast,
    /// Let every branch run to its end, then fail. Useful when each branch must reach
    /// a clean end (for example to release what it reserved).
    WaitAll,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ParallelSpec {
    pub steps: Vec<Step>,
    #[serde(default)]
    pub join: Join,
    #[serde(default)]
    pub on_failure: OnFailure,
}

/// State of one block within a task.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BlockState {
    /// Not started yet.
    Pending,
    /// Handed to the scheduler (queued, running or waiting for a retry).
    Active,
    Succeeded,
    /// Failed after its retries, or expired.
    Failed,
    /// Cancelled while active (the task was cancelled or its group was already decided).
    Cancelled,
    /// Never started because the outcome was already decided.
    Skipped,
}

impl BlockState {
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            BlockState::Succeeded
                | BlockState::Failed
                | BlockState::Cancelled
                | BlockState::Skipped
        )
    }
}

/// Outcome of a plan node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeStatus {
    Running,
    Succeeded,
    Failed,
}

#[derive(Debug, Clone, PartialEq)]
enum NodeKind {
    Block(usize),
    Sequence(Vec<usize>),
    Parallel {
        children: Vec<usize>,
        need: usize,
        on_failure: OnFailure,
    },
}

/// What the scheduler must do after a graph changed.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Actions {
    /// Blocks to submit, by index.
    pub start: Vec<usize>,
    /// Active blocks to cancel, by index.
    pub cancel: Vec<usize>,
    /// Set once the whole plan is decided and its failure steps, if they run, are done.
    pub finished: Option<NodeStatus>,
}

/// A compiled plan plus the progress of its blocks. Pure: no time, no I/O.
#[derive(Debug, Clone, PartialEq)]
pub struct Graph {
    /// Immutable after compile; shared so evaluation can walk it while updating state.
    nodes: Arc<Vec<NodeKind>>,
    root: usize,
    /// Steps to run if `root` fails. Their blocks come after the plan's own.
    on_failure: Option<usize>,
    /// How many of `blocks` belong to the plan itself.
    plan_blocks: usize,
    blocks: Vec<BlockSpec>,
    states: Vec<BlockState>,
    /// Decided outcome per node. Once a node is decided it never changes, so a late
    /// success of a branch that was already cancelled cannot flip a decision.
    decided: Vec<Option<NodeStatus>>,
}

impl Graph {
    /// Validates and compiles a plan, and the steps to run if it fails.
    pub fn compile(plan: &Step, on_failure: Option<&Step>) -> Result<Self, Error> {
        let mut nodes = Vec::new();
        let mut blocks = Vec::new();
        let mut names = HashSet::new();
        let root = add(plan, 0, &mut names, &mut nodes, &mut blocks)?;
        if blocks.is_empty() {
            return Err(Error::Invalid("a plan needs at least one block".into()));
        }
        let plan_blocks = blocks.len();
        let on_failure = on_failure
            .map(|step| add(step, 0, &mut names, &mut nodes, &mut blocks))
            .transpose()?;
        if on_failure.is_some() && blocks.len() == plan_blocks {
            return Err(Error::Invalid("on_failure needs at least one block".into()));
        }
        Ok(Self {
            on_failure,
            plan_blocks,
            states: vec![BlockState::Pending; blocks.len()],
            decided: vec![None; nodes.len()],
            nodes: Arc::new(nodes),
            root,
            blocks,
        })
    }

    /// Rebuilds a graph from a persisted plan and progress.
    pub fn restore(
        plan: &Step,
        on_failure: Option<&Step>,
        states: Vec<BlockState>,
        decided: Vec<Option<NodeStatus>>,
    ) -> Result<Self, Error> {
        let mut g = Self::compile(plan, on_failure)?;
        if states.len() != g.states.len() || decided.len() != g.decided.len() {
            return Err(Error::Invalid(
                "persisted progress does not match the plan".into(),
            ));
        }
        g.states = states;
        g.decided = decided;
        Ok(g)
    }

    pub fn blocks(&self) -> &[BlockSpec] {
        &self.blocks
    }

    pub fn states(&self) -> &[BlockState] {
        &self.states
    }

    /// True while a block is queued, running or waiting for a retry.
    pub fn has_active_blocks(&self) -> bool {
        self.states.contains(&BlockState::Active)
    }

    pub fn decided(&self) -> &[Option<NodeStatus>] {
        &self.decided
    }

    pub fn block_index(&self, name: &str) -> Option<usize> {
        self.blocks.iter().position(|b| b.name == name)
    }

    /// How many blocks belong to the plan; the ones after them run only if it fails.
    pub fn plan_blocks(&self) -> usize {
        self.plan_blocks
    }

    /// Outcome of the plan itself, without its failure steps.
    pub fn status(&self) -> NodeStatus {
        self.decided_at(self.root).unwrap_or(NodeStatus::Running)
    }

    /// What a node was decided as, if it was.
    fn decided_at(&self, node: usize) -> Option<NodeStatus> {
        self.decided.get(node).copied().flatten()
    }

    fn decide(&mut self, node: usize, status: NodeStatus) {
        if let Some(d) = self.decided.get_mut(node) {
            *d = Some(status);
        }
    }

    /// Drops what only running the plan needs; names, states and outcomes stay.
    pub fn compact(&mut self) {
        for b in &mut self.blocks {
            *b = BlockSpec {
                name: std::mem::take(&mut b.name),
                ..BlockSpec::default()
            };
        }
        self.nodes = Arc::default();
    }

    /// Records the end of a block (`outcome` must be terminal). Ignored unless the block
    /// was active, so a duplicate report is harmless.
    pub fn block_finished(&mut self, block: usize, outcome: BlockState) {
        if let Some(s) = self.states.get_mut(block)
            && *s == BlockState::Active
            && outcome.is_terminal()
        {
            *s = outcome;
        }
    }

    /// Decides what runs next. Started blocks are marked active; the caller must submit
    /// them. Call after creation and after every `block_finished`.
    pub fn advance(&mut self) -> Actions {
        let mut actions = Actions::default();
        if self.decided_at(self.root).is_none() {
            self.visit(self.root, &mut actions);
        }
        if let Some(status) = self.decided_at(self.root) {
            // Whatever is left can no longer matter.
            self.stop(self.root, &mut actions);
            if self.after_plan(status, &mut actions) {
                actions.finished = Some(status);
            }
        }
        actions
    }

    /// Runs the failure steps if the plan failed. Returns whether nothing is left to do.
    fn after_plan(&mut self, status: NodeStatus, actions: &mut Actions) -> bool {
        let Some(steps) = self.on_failure else {
            return true;
        };
        if status == NodeStatus::Succeeded {
            self.stop(steps, actions);
            return true;
        }
        // A cancelled block may still run on its worker. Undoing its work before it has
        // stopped would race with it.
        let plan = self.states.get(..self.plan_blocks).unwrap_or(&self.states);
        if plan.contains(&BlockState::Active) {
            return false;
        }
        self.visit(steps, actions) != NodeStatus::Running
    }

    /// Cancels the plan: pending blocks are skipped, active ones cancelled. The failure
    /// steps follow, unless `run_on_failure` is false.
    pub fn cancel(&mut self, run_on_failure: bool) -> Actions {
        let mut actions = Actions::default();
        if self.decided_at(self.root).is_none() {
            self.decide(self.root, NodeStatus::Failed);
        }
        if !run_on_failure && let Some(steps) = self.on_failure {
            self.decide(steps, NodeStatus::Failed);
            self.stop(steps, &mut actions);
        }
        let rest = self.advance();
        actions.start.extend(rest.start);
        actions.cancel.extend(rest.cancel);
        // Without failure steps, a cancelled plan is decided although blocks still stop.
        actions.finished = if run_on_failure {
            rest.finished
        } else {
            self.decided_at(self.root)
        };
        actions
    }

    /// Evaluates a node that is allowed to run, starting what is due.
    fn visit(&mut self, node: usize, actions: &mut Actions) -> NodeStatus {
        if let Some(done) = self.decided_at(node) {
            return done;
        }
        let nodes = Arc::clone(&self.nodes);
        // Only a compacted graph lacks its nodes; nothing may start there any more.
        let Some(kind) = nodes.get(node) else {
            self.decide(node, NodeStatus::Failed);
            return NodeStatus::Failed;
        };
        let status = match kind {
            NodeKind::Block(b) => match self.states.get_mut(*b) {
                Some(state @ BlockState::Pending) => {
                    *state = BlockState::Active;
                    actions.start.push(*b);
                    NodeStatus::Running
                }
                None => NodeStatus::Failed,
                Some(state) => match *state {
                    BlockState::Pending | BlockState::Active => NodeStatus::Running,
                    BlockState::Succeeded => NodeStatus::Succeeded,
                    BlockState::Failed | BlockState::Cancelled | BlockState::Skipped => {
                        NodeStatus::Failed
                    }
                },
            },
            NodeKind::Sequence(children) => {
                let mut status = NodeStatus::Succeeded;
                for &child in children {
                    match self.visit(child, actions) {
                        NodeStatus::Succeeded => {}
                        other => {
                            status = other;
                            break;
                        }
                    }
                }
                status
            }
            NodeKind::Parallel {
                children,
                need,
                on_failure,
            } => {
                let (mut ok, mut failed) = (0, 0);
                for &child in children {
                    match self.visit(child, actions) {
                        NodeStatus::Succeeded => ok += 1,
                        NodeStatus::Failed => failed += 1,
                        NodeStatus::Running => {}
                    }
                }
                let n = children.len();
                let need = *need;
                if ok >= need {
                    NodeStatus::Succeeded
                } else if failed > n - need {
                    match on_failure {
                        OnFailure::FailFast => NodeStatus::Failed,
                        OnFailure::WaitAll if ok + failed == n => NodeStatus::Failed,
                        OnFailure::WaitAll => NodeStatus::Running,
                    }
                } else {
                    NodeStatus::Running
                }
            }
        };
        if status != NodeStatus::Running {
            self.decide(node, status);
            // A decided group stops its remaining children (cancel losers, skip the rest).
            self.stop(node, actions);
        }
        status
    }

    /// Skips pending blocks and cancels active ones under `node`.
    fn stop(&mut self, node: usize, actions: &mut Actions) {
        let nodes = Arc::clone(&self.nodes);
        match nodes.get(node) {
            None => {}
            Some(NodeKind::Block(b)) => match self.states.get_mut(*b) {
                Some(state @ BlockState::Pending) => *state = BlockState::Skipped,
                Some(BlockState::Active) if !actions.cancel.contains(b) => actions.cancel.push(*b),
                _ => {}
            },
            Some(NodeKind::Sequence(children) | NodeKind::Parallel { children, .. }) => {
                for &child in children {
                    self.stop(child, actions);
                }
            }
        }
    }
}

/// Adds a step and its children to the arena; returns the step's node index.
fn add(
    step: &Step,
    depth: usize,
    names: &mut HashSet<String>,
    nodes: &mut Vec<NodeKind>,
    blocks: &mut Vec<BlockSpec>,
) -> Result<usize, Error> {
    if depth > MAX_DEPTH {
        return Err(Error::Invalid(format!(
            "plan nests deeper than {MAX_DEPTH}"
        )));
    }
    let kind = match step {
        Step::Block(spec) => {
            validate_block_name(&spec.name)?;
            if !names.insert(spec.name.clone()) {
                return Err(Error::Invalid(format!(
                    "block name {:?} is used twice",
                    spec.name
                )));
            }
            if blocks.len() >= MAX_BLOCKS {
                return Err(Error::Invalid(format!(
                    "a plan holds at most {MAX_BLOCKS} blocks"
                )));
            }
            blocks.push(spec.clone());
            NodeKind::Block(blocks.len() - 1)
        }
        Step::Sequence(steps) => {
            if steps.is_empty() {
                return Err(Error::Invalid("a sequence needs at least one step".into()));
            }
            let children = steps
                .iter()
                .map(|s| add(s, depth + 1, names, nodes, blocks))
                .collect::<Result<Vec<_>, _>>()?;
            NodeKind::Sequence(children)
        }
        Step::Parallel(p) => {
            if p.steps.is_empty() {
                return Err(Error::Invalid(
                    "a parallel group needs at least one step".into(),
                ));
            }
            let n = p.steps.len();
            let need = match p.join {
                Join::All => n,
                Join::Any => 1,
                Join::AtLeast(k) => {
                    let k = usize::try_from(k).unwrap_or(usize::MAX);
                    if k == 0 || k > n {
                        return Err(Error::Invalid(format!(
                            "at_least must be between 1 and {n}, the number of steps"
                        )));
                    }
                    k
                }
            };
            let children = p
                .steps
                .iter()
                .map(|s| add(s, depth + 1, names, nodes, blocks))
                .collect::<Result<Vec<_>, _>>()?;
            NodeKind::Parallel {
                children,
                need,
                on_failure: p.on_failure,
            }
        }
    };
    nodes.push(kind);
    Ok(nodes.len() - 1)
}

fn validate_block_name(name: &str) -> Result<(), Error> {
    let ok = !name.is_empty()
        && name.len() <= 128
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'));
    if ok {
        Ok(())
    } else {
        Err(Error::Invalid(format!(
            "block name must be 1-128 characters of [A-Za-z0-9-_.], got {name:?}"
        )))
    }
}
