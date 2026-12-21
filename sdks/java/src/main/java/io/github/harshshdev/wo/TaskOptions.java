package io.github.harshshdev.wo;

import com.fasterxml.jackson.databind.node.ObjectNode;

/** Optional settings of a task: {@code new TaskOptions().concurrencyKey("account-42")}. */
public final class TaskOptions {
    private String concurrencyKey;
    private String idempotencyKey;
    private Integer priority;
    private Integer maxAttempts;
    private Long startDeadlineMs;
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

    /** Continues a W3C trace. */
    public TaskOptions traceparent(String value) {
        traceparent = value;
        return this;
    }

    void writeTo(ObjectNode body) {
        body.put("idempotency_key",
                idempotencyKey != null ? idempotencyKey : java.util.UUID.randomUUID().toString());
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
    }
}
