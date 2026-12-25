package io.github.harshshdev.wo;

/**
 * What became of one task of {@link Client#submitBatch}: the task, or the error it was refused
 * with (then {@code task} is null).
 */
public record BatchResult(Task task, ApiException error) {
    public boolean ok() {
        return task != null;
    }
}
