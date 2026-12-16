package pro.boto.mantle.flink.functions.udtf.jsonparse;

/** Thrown when {@code JSON_PARSE} cannot parse the input or convert a field. */
public class JsonParseException extends RuntimeException {

    public JsonParseException(String message) {
        super(message);
    }

    public JsonParseException(String message, Throwable cause) {
        super(message, cause);
    }
}
