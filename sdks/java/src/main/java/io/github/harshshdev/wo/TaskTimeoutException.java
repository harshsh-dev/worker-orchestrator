package io.github.harshshdev.wo;

/** The task was not finished in time. It keeps running. */
public class TaskTimeoutException extends OrchestratorException {
    private final transient Task task;

    TaskTimeoutException(Task task) {
        super("task " + task.id() + " is still " + task.state(), null);
        this.task = task;
    }

    public Task task() {
        return task;
    }
}
