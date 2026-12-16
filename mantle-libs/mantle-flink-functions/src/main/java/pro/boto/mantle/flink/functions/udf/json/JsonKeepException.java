package pro.boto.mantle.flink.functions.udf.json;

/**
 * Thrown by {@code JSON_KEEP} when the input cannot be safely processed: truncated/malformed JSON,
 * or a path whose shape contradicts the data.
 */
public class JsonKeepException extends RuntimeException {

    public JsonKeepException(String reason) {
        super("JSON_KEEP: " + reason);
    }

    public JsonKeepException(String reason, Throwable cause) {
        super("JSON_KEEP: " + reason, cause);
    }
}
