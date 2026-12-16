package pro.boto.mantle.flink.functions.udtf.jsonunnest;

/** Thrown when {@code JSON_UNNEST} receives malformed JSON or JSON that is not an array. */
public class JsonUnnestException extends RuntimeException {

    public JsonUnnestException(String message) {
        super(message);
    }

    public JsonUnnestException(String message, Throwable cause) {
        super(message, cause);
    }
}
