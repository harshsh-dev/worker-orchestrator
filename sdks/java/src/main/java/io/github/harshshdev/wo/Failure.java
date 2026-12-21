package io.github.harshshdev.wo;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.List;
import java.util.stream.StreamSupport;

/** Why the plan of a task did not succeed. */
public final class Failure {
    private final JsonNode json;
    private final List<Block> blocks;

    Failure(JsonNode json, ObjectMapper mapper) {
        this.json = json;
        this.blocks = StreamSupport.stream(json.path("blocks").spliterator(), false)
                .map(b -> new Block(b, mapper))
                .toList();
    }

    /** The task was cancelled; otherwise a block failed. */
    public boolean cancelled() {
        return json.path("cancelled").asBoolean();
    }

    /** Null if the task was cancelled. */
    public String error() {
        return json.path("error").asText(null);
    }

    /** The blocks that started and did not succeed. */
    public List<Block> blocks() {
        return blocks;
    }

    /**
     * A block that started and did not succeed. Its work may be done in part or, if only the answer
     * got lost, completely.
     */
    public static final class Block {
        private final JsonNode json;
        private final ObjectMapper mapper;

        private Block(JsonNode json, ObjectMapper mapper) {
            this.json = json;
            this.mapper = mapper;
        }

        public String name() {
            return json.path("name").asText();
        }

        public boolean cancelled() {
            return json.path("state").asText().equals("cancelled");
        }

        /** How many times a worker took it. 0: it never ran. */
        public int attempts() {
            return json.path("attempts").asInt();
        }

        /** May be null. */
        public String error() {
            return json.path("error").asText(null);
        }

        /** The key its sub-block ran with, to look up or reverse what it did. */
        public String idempotencyKey(String name) {
            return json.path("run_id").asText() + ":" + name;
        }

        /** The result of a sub-block, or null if that did not complete. */
        public <T> T subBlock(String name, Class<T> type) {
            for (JsonNode c : json.path("checkpoints")) {
                if (c.path("name").asText().equals(name)) {
                    return Json.read(mapper, c.path("output"), type, "sub-block " + name);
                }
            }
            return null;
        }
    }
}
