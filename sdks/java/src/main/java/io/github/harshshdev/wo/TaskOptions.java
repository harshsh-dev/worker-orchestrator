package io.github.harshshdev.wo;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

/** Optional settings of a task: {@code new TaskOptions().concurrencyKey("account-42")}. */
public final class TaskOptions {
    private String concurrencyKey;
    private String idempotencyKey;
    private Long idempotencyTtlMs;
    private Integer priority;
    private Integer maxAttempts;
    private Long startDeadlineMs;
    private Long timeoutMs;
    private Long maxDurationMs;
    private Long delayMs;
    private Step onFailure;
    private RetryPolicy retry;
    String traceparent;

    /** Tasks with the same key run one at a time, in arrival order. */
    public TaskOptions concurrencyKey(String key) {
        concurrencyKey = key;
        return this;
    }

    /** Submitting again with the same key returns the first task. */
    public TaskOptions idempotencyKey(String key) {
        idempotencyKey = key;
        return this;
    }

    /**
     * How long after the task finished its idempotency key still returns it, instead of the
     * queue's setting (7 days by default).
     */
    public TaskOptions idempotencyTtlMs(long value) {
        idempotencyTtlMs = value;
        return this;
    }

    /** From 0 to 255; higher runs first. */
    public TaskOptions priority(int value) {
        priority = value;
        return this;
    }

    public TaskOptions maxAttempts(int value) {
        maxAttempts = value;
        return this;
    }

    /** The task expires if it has not started by then. */
    public TaskOptions startDeadlineMs(long value) {
        startDeadlineMs = value;
        return this;
    }

    /**
     * Longest one attempt may run, even while its worker heartbeats. Then it fails and is retried.
     * With a plan: the default of its blocks.
     */
    public TaskOptions timeoutMs(long value) {
        timeoutMs = value;
        return this;
    }

    /**
     * Longest all attempts together may take, from the first start. Then the task fails. With a
     * plan: the default of its blocks.
     */
    public TaskOptions maxDurationMs(long value) {
        maxDurationMs = value;
        return this;
    }

    /** Starts the task this long after the submit; until then it is sleeping and holds nothing. */
    public TaskOptions delayMs(long value) {
        delayMs = value;
        return this;
    }

    /**
     * Steps to run if the plan fails, or is cancelled after it began. They start when all blocks of
     * the plan have stopped, and find the reason in {@link Context#failure}. The task still ends as
     * failed or cancelled.
     */
    public TaskOptions onFailure(Step step) {
        onFailure = step;
        return this;
    }

    /** Runs these blocks one after another, see {@link #onFailure(Step)}. */
    public TaskOptions onFailure(String... blocks) {
        return onFailure(Step.sequence(blocks));
    }

    /** How failed attempts are retried; with a plan, the default of its blocks. */
    public TaskOptions retry(RetryPolicy policy) {
        retry = policy;
        return this;
    }

    /** Continues a W3C trace. */
    public TaskOptions traceparent(String value) {
        traceparent = value;
        return this;
    }

    void writeTo(ObjectNode body, ObjectMapper mapper) {
        if (retry != null) {
            body.set("retry", mapper.valueToTree(retry));
        }
        if (onFailure != null) {
            body.set("on_failure", mapper.valueToTree(onFailure));
        }
        body.put("idempotency_key",
                idempotencyKey != null ? idempotencyKey : java.util.UUID.randomUUID().toString());
        if (idempotencyTtlMs != null) {
            body.put("idempotency_ttl_ms", idempotencyTtlMs);
        } else if (idempotencyKey == null) {
            // A random key only makes retries safe; nobody submits it again later.
            body.put("idempotency_ttl_ms", 0L);
        }
        if (concurrencyKey != null) {
            body.put("concurrency_key", concurrencyKey);
        }
        if (priority != null) {
            body.put("priority", priority);
        }
        if (maxAttempts != null) {
            body.put("max_attempts", maxAttempts);
        }
        if (startDeadlineMs != null) {
            body.put("start_deadline_ms", startDeadlineMs);
        }
        if (timeoutMs != null) {
            body.put("timeout_ms", timeoutMs);
        }
        if (maxDurationMs != null) {
            body.put("max_duration_ms", maxDurationMs);
        }
        if (delayMs != null) {
            body.put("delay_ms", delayMs);
        }
    }
}
