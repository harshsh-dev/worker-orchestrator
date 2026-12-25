package io.github.harshshdev.wo;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;

/** What submit sends. */
class SubmitBodyTest {
    private final ObjectMapper mapper = new ObjectMapper();

    private ObjectNode body(TaskOptions options) {
        ObjectNode body = mapper.createObjectNode();
        options.writeTo(body, mapper);
        return body;
    }

    @Test
    void randomKeysAreKeptOnlyWithTheTask() {
        ObjectNode random = body(new TaskOptions());
        assertFalse(random.path("idempotency_key").asText().isEmpty());
        assertEquals(0, random.path("idempotency_ttl_ms").asLong(-1));

        assertFalse(body(new TaskOptions().idempotencyKey("pay-1")).has("idempotency_ttl_ms"));
        assertEquals(60_000, body(new TaskOptions().idempotencyKey("pay-2").idempotencyTtlMs(60_000))
                .path("idempotency_ttl_ms").asLong());
    }
}
