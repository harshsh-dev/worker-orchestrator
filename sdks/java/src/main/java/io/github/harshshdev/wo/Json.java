package io.github.harshshdev.wo;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

final class Json {
    private Json() {}

    /** What cannot be read now cannot be read the next time either, so this is fatal. */
    static <T> T read(ObjectMapper mapper, JsonNode node, Class<T> type, String what) {
        if (node == null || node.isMissingNode() || node.isNull() && type != JsonNode.class) {
            return null;
        }
        try {
            return mapper.treeToValue(node, type);
        } catch (JsonProcessingException | IllegalArgumentException e) {
            throw new FatalException(what + " is not a " + type.getSimpleName() + ": " + e.getMessage(), e);
        }
    }

    static JsonNode write(ObjectMapper mapper, Object value, String what) {
        try {
            return mapper.valueToTree(value);
        } catch (IllegalArgumentException e) {
            throw new FatalException(what + " cannot be written as JSON: " + e.getMessage(), e);
        }
    }
}
