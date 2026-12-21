package io.github.harshshdev.wo;

/** Another worker may run this execution now. Let it pass through the handler. */
public class LeaseLostException extends RuntimeException {
    LeaseLostException() {
        super("lease lost");
    }
}
