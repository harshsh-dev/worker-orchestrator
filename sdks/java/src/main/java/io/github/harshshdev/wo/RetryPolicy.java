package io.github.harshshdev.wo;

import com.fasterxml.jackson.annotation.JsonValue;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * How failed attempts are retried: {@code new RetryPolicy().initialMs(200).multiplier(3)}.
 *
 * <p>The wait before attempt n+1 is {@code initialMs * multiplier^(n-1)}, at most {@code maxMs}. A
 * failure whose error starts with one of {@link #nonRetryableErrors} is not retried; this worker
 * reports errors as {@code Throwable.toString()}, so the exception's full class name works. What
 * is not set comes from the task, then from the queue.
 */
public final class RetryPolicy {
    private final Map<String, Object> fields = new LinkedHashMap<>();

    /** Wait before the second attempt. */
    public RetryPolicy initialMs(long ms) {
        fields.put("initial_ms", ms);
        return this;
    }

    /** Each further wait is this many times the one before, from 1 to 100. */
    public RetryPolicy multiplier(double factor) {
        fields.put("multiplier", factor);
        return this;
    }

    /** Longest wait between attempts. */
    public RetryPolicy maxMs(long ms) {
        fields.put("max_ms", ms);
        return this;
    }

    /** Attempts in all, the first included. */
    public RetryPolicy maxAttempts(int attempts) {
        fields.put("max_attempts", attempts);
        return this;
    }

    /** A failure whose error starts with one of these is not retried. */
    public RetryPolicy nonRetryableErrors(String... prefixes) {
        fields.put("non_retryable_errors", List.of(prefixes));
        return this;
    }

    @JsonValue
    Map<String, Object> fields() {
        return new LinkedHashMap<>(fields);
    }
}
