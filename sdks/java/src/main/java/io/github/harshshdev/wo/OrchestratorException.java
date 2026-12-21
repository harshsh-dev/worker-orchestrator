package io.github.harshshdev.wo;

/** Something went wrong between this program and the orchestrator. Base of all errors here. */
public class OrchestratorException extends RuntimeException {
    public OrchestratorException(String message, Throwable cause) {
        super(message, cause);
    }

    boolean leaseLost() {
        return false;
    }

    /** The request itself was refused, so sending it again is useless. */
    boolean rejected() {
        return false;
    }
}
