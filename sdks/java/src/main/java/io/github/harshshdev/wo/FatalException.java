package io.github.harshshdev.wo;

/**
 * Throw it from a handler when trying again is useless. Any other exception is retried until the
 * attempts run out.
 */
public class FatalException extends RuntimeException {
    public FatalException(String message) {
        super(message);
    }

    public FatalException(String message, Throwable cause) {
        super(message, cause);
    }
}
