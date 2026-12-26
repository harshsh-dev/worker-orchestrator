package io.github.harshshdev.wo;

import com.fasterxml.jackson.annotation.JsonValue;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** One node of a plan: a block, a sequence or a parallel group. */
public sealed class Step {
    private final Map<String, Object> json;

    private Step(Map<String, Object> json) {
        this.json = json;
    }

    /** One unit of work. Its name selects the handler. */
    public static Block block(String name) {
        return new Block(Map.of("name", name));
    }

    /** Steps that run one after another. The first failure skips the rest. */
    public static Step sequence(Step... steps) {
        return new Step(Map.of("sequence", List.of(steps)));
    }

    public static Step sequence(String... blocks) {
        return sequence(named(blocks));
    }

    /** Steps that run at the same time. All must succeed; a failure cancels the others. */
    public static Step parallel(Step... steps) {
        return group("all", "fail_fast", steps);
    }

    public static Step parallel(String... blocks) {
        return parallel(named(blocks));
    }

    /** Like {@link #parallel}, but after a failure the others may finish first. */
    public static Step parallelWaitAll(Step... steps) {
        return group("all", "wait_all", steps);
    }

    /** Runs steps at the same time and cancels the rest once {@code n} have succeeded. */
    public static Step atLeast(int n, Step... steps) {
        return group(Map.of("at_least", n), "fail_fast", steps);
    }

    private static Step group(Object join, String onFailure, Step... steps) {
        return new Step(Map.of("parallel",
                Map.of("steps", List.of(steps), "join", join, "on_failure", onFailure)));
    }

    private static Step[] named(String... blocks) {
        return Arrays.stream(blocks).map(Step::block).toArray(Step[]::new);
    }

    @JsonValue
    Map<String, Object> json() {
        return json;
    }

    /** A block. Its methods return a changed copy; what is not set is taken from the task. */
    public static final class Block extends Step {
        private final Map<String, Object> spec;

        private Block(Map<String, Object> spec) {
            super(Map.of("block", spec));
            this.spec = spec;
        }

        /** Runs the block on another queue, with that queue's limits and workers. */
        public Block queue(String queue) {
            return with("queue", queue);
        }

        /** The block's own payload, next to the task's input. */
        public Block payload(Object payload) {
            return with("payload", payload);
        }

        /** Limits this block alone: blocks with the same key run one at a time. */
        public Block concurrencyKey(String key) {
            return with("concurrency_key", key);
        }

        /** How this block's failed attempts are retried; unset fields come from the task. */
        public Block retry(RetryPolicy policy) {
            return with("retry", policy);
        }

        /** How often the block is tried, including the first time. */
        public Block maxAttempts(int attempts) {
            return with("max_attempts", attempts);
        }

        /**
         * Longest one attempt may run, even while the worker heartbeats. Then the attempt fails and
         * is retried.
         */
        public Block timeoutMs(long ms) {
            return with("timeout_ms", ms);
        }

        /** Longest all attempts together may take, from the first start. */
        public Block maxDurationMs(long ms) {
            return with("max_duration_ms", ms);
        }

        /** Waits this long before the block starts, holding nothing. */
        public Block delayMs(long ms) {
            return with("delay_ms", ms);
        }

        /** From 0 to 255; higher runs first. */
        public Block priority(int priority) {
            return with("priority", priority);
        }

        private Block with(String key, Object value) {
            Map<String, Object> changed = new LinkedHashMap<>(spec);
            changed.put(key, value);
            return new Block(changed);
        }
    }
}
