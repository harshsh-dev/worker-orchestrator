package io.github.harshshdev.wo;

/**
 * Thrown by {@link Context#sleep} once the execution sleeps. Let it pass through the handler: the
 * worker then drops this attempt without reporting, and the handler runs again when the sleep is
 * over.
 */
public class SleepingException extends LeaseLostException {
    SleepingException() {
        super("sleeping");
    }
}
