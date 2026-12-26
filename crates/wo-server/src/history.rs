//! The history of each workflow, as log lines under one target. The dashboards build their
//! workflow list and timelines from them; `docs/WORKFLOW_UI.md` describes the fields.
//! Workers add when an attempt starts and ends (see `wo_sdk::Worker`).

use std::time::{SystemTime, UNIX_EPOCH};

use wo_core::{Event, RunRef, TaskState, TaskView};
use wo_telemetry::HISTORY as TARGET;

/// The dashboards open a workflow from `view_from_ms` to `view_to_ms`, just around it.
const VIEW_MARGIN_MS: u64 = 100;

macro_rules! activity {
    ($level:ident, $run:expr, $queue:expr, $status:expr, $($rest:tt)+) => {{
        let run: &RunRef = $run;
        tracing::$level!(
            target: TARGET,
            status = $status,
            workflow.id = %run.workflow_id,
            task.id = %run.id,
            activity = %run.block.as_deref().unwrap_or($queue),
            attempt = run.attempt,
            task.queue = %$queue,
            $($rest)+
        )
    }};
}

/// Call right after the submit: its first activities are logged when the lock is released.
pub fn submitted(task: &TaskView, label: Option<&str>) {
    tracing::info!(
        target: TARGET,
        event = "workflow_submitted",
        workflow.id = %task.id,
        task.queue = %task.queue,
        label = label.unwrap_or_default(),
        view_from_ms = task.created_at_ms.saturating_sub(VIEW_MARGIN_MS),
        "workflow submitted"
    );
}

pub fn log(event: &Event) {
    match event {
        Event::Submitted { run, queue } => {
            activity!(info, run, queue, "waiting", "activity scheduled");
        }
        Event::Retrying {
            run,
            queue,
            backoff,
        } => {
            let backoff_ms = backoff.as_millis() as u64;
            activity!(
                info,
                run,
                queue,
                "retrying",
                backoff_ms,
                "activity will be retried"
            );
        }
        Event::QueueControlled {
            queue,
            action,
            paused,
            reject_submits,
        } => {
            tracing::warn!(
                target: "wo::audit",
                %queue,
                action = action.as_str(),
                paused,
                reject_submits,
                "queue {}", action.as_str()
            );
        }
        Event::Sleeping {
            run,
            queue,
            duration,
        } => {
            let duration_ms = duration.as_millis() as u64;
            activity!(
                info,
                run,
                queue,
                "sleeping",
                duration_ms,
                "the activity sleeps; no worker is held"
            );
        }
        Event::Awaiting { run, queue, group } => activity!(
            info,
            run,
            queue,
            "waiting_for_children",
            group = %group,
            "the activity waits for its children; no worker is held"
        ),
        Event::Joined {
            run,
            queue,
            group,
            outcome,
        } => activity!(
            info,
            run,
            queue,
            "children_joined",
            group = %group,
            outcome = ?outcome,
            "the join of its children is decided; the activity is queued"
        ),
        Event::Woke { run, queue, lag } => {
            let lag_ms = lag.as_millis() as u64;
            activity!(
                info,
                run,
                queue,
                "woke",
                lag_ms,
                "timer fired; the activity is queued"
            );
        }
        Event::TimedOut { run, queue, total } => activity!(
            warn,
            run,
            queue,
            "timed_out",
            total = *total,
            "the activity ran out of time"
        ),
        Event::LeaseExpired { run, queue } => activity!(
            warn,
            run,
            queue,
            "lost",
            "the worker stopped responding; its lease expired"
        ),
        Event::Finished {
            run,
            queue,
            state,
            error,
            total_time,
            ..
        } => {
            // The worker logged a success.
            if *state != TaskState::Succeeded {
                let error = error.as_deref().unwrap_or_default();
                activity!(
                    warn,
                    run,
                    queue,
                    state.as_str(),
                    error,
                    "activity ended without success"
                );
            }
            if run.workflow_id == run.id {
                finished(run.id, queue, *state, *total_time);
            }
        }
        Event::TaskFinished {
            id,
            queue,
            state,
            total_time,
        } => finished(*id, queue, *state, *total_time),
        Event::Started { .. }
        | Event::Requeued { .. }
        | Event::Checkpointed { .. }
        | Event::PagedIn { .. } => {}
    }
}

fn finished(id: wo_core::TaskId, queue: &str, state: TaskState, took: std::time::Duration) {
    let duration_ms = took.as_millis() as u64;
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64);
    let view_to_ms = now_ms + VIEW_MARGIN_MS.max(duration_ms / 20);
    macro_rules! line {
        ($level:ident) => {
            tracing::$level!(
                target: TARGET,
                event = "workflow_finished",
                workflow.id = %id,
                task.queue = %queue,
                state = state.as_str(),
                duration_ms,
                view_to_ms,
                "workflow finished"
            )
        };
    }
    // Warnings are always exported, so no unsuccessful workflow is missing from the list.
    if state == TaskState::Succeeded {
        line!(info);
    } else {
        line!(warn);
    }
}
