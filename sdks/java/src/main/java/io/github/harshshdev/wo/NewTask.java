package io.github.harshshdev.wo;

/**
 * One task of {@link Client#submitBatch}: what {@link Client#submit(String, Object, Step,
 * TaskOptions)} takes.
 *
 * @param plan the blocks to run, or null for a task of one step
 * @param options null for the defaults
 */
public record NewTask(String queue, Object payload, Step plan, TaskOptions options) {
    public static NewTask of(String queue, Object payload) {
        return new NewTask(queue, payload, null, null);
    }

    public static NewTask of(String queue, Object payload, TaskOptions options) {
        return new NewTask(queue, payload, null, options);
    }
}
