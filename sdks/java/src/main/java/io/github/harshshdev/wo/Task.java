package io.github.harshshdev.wo;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/** The state of a submitted task. */
public final class Task {
    private final JsonNode json;
    private final ObjectMapper mapper;

    Task(JsonNode json, ObjectMapper mapper) {
        this.json = json;
        this.mapper = mapper;
    }

    public String id() {
        return json.path("id").asText();
    }

    /** queued, running, retry_wait, sleeping, succeeded, failed, cancelled or expired. */
    public String state() {
        return json.path("state").asText();
    }

    public boolean done() {
        return switch (state()) {
            case "succeeded", "failed", "cancelled", "expired" -> true;
            default -> false;
        };
    }

    public boolean succeeded() {
        return state().equals("succeeded");
    }

    /** Null if there was none. */
    public String error() {
        return json.path("error").asText(null);
    }

    /** False if the idempotency key matched an earlier task, which is returned instead. */
    public boolean created() {
        return json.path("created").asBoolean(true);
    }

    /**
     * True if that earlier task was already removed: its state is final, but its result, error
     * and blocks are no longer kept.
     */
    public boolean archived() {
        return json.path("archived").asBoolean(false);
    }

    /** The retry policy in effect, every field resolved; null if not shown. */
    public JsonNode retry() {
        JsonNode retry = json.get("retry");
        return retry == null || retry.isNull() ? null : retry;
    }

    /** While the task waits for a retry: when it starts, in ms since the Unix epoch; else null. */
    public Long nextRetryAtMs() {
        JsonNode at = json.get("next_retry_at_ms");
        return at == null || at.isNull() ? null : at.asLong();
    }

    /** The result. Of a task with a plan: the results of its blocks by name. */
    public <T> T result(Class<T> type) {
        return Json.read(mapper, json.path("result"), type, "result");
    }

    /** The result of one block. */
    public <T> T result(String block, Class<T> type) {
        JsonNode result = json.path("result").path(block);
        if (result.isMissingNode()) {
            throw new IllegalArgumentException("no result of a block " + block);
        }
        return Json.read(mapper, result, type, "result of " + block);
    }

    /** Everything the orchestrator said, with the state of each block under {@code blocks}. */
    public JsonNode json() {
        return json;
    }

    @Override
    public String toString() {
        return json.toString();
    }
}
