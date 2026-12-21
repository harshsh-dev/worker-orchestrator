package io.github.harshshdev.wo;

/** The task ended without success. */
public class TaskFailedException extends OrchestratorException {
    private final transient Task task;

    TaskFailedException(Task task) {
        super("task " + task.id() + " " + task.state() + ": " + task.error(), null);
        this.task = task;
    }

    public Task task() {
        return task;
    }
}
