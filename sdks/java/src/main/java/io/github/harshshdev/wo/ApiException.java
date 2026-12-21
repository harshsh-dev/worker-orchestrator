package io.github.harshshdev.wo;

/** The orchestrator answered with an error. */
public class ApiException extends OrchestratorException {
    private final int status;
    private final String code;

    ApiException(int status, String code, String message) {
        super("orchestrator returned " + status + " (" + code + "): " + message, null);
        this.status = status;
        this.code = code;
    }

    public int status() {
        return status;
    }

    public String code() {
        return code;
    }

    @Override
    boolean leaseLost() {
        return code.equals("lease_lost");
    }

    @Override
    boolean rejected() {
        return status >= 400 && status < 500 && status != 408 && status != 429;
    }
}
