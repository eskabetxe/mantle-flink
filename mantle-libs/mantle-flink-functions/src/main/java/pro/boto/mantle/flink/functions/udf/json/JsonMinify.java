package pro.boto.mantle.flink.functions.udf.json;

import org.apache.flink.table.annotation.DataTypeHint;
import org.apache.flink.table.functions.FunctionContext;
import org.apache.flink.table.functions.ScalarFunction;

/**
 * Removes unnecessary whitespace from a JSON string, optionally unstringifying nested JSON
 * objects/arrays contained in string values.
 *
 * <p>Null, empty or blank input returns {@code null}. If minification fails the original input is
 * returned unchanged.
 */
public class JsonMinify extends ScalarFunction {

    // Per-instance buffer — no ThreadLocal overhead, safe because Flink
    // guarantees single-threaded access per operator instance.
    private transient char[] buffer;

    @Override
    public void open(FunctionContext context) throws Exception {
        super.open(context);
        buffer = new char[8192];
    }

    @DataTypeHint("STRING")
    public String eval(String jsonString) {
        return eval(jsonString, true);
    }

    @DataTypeHint("STRING")
    public String eval(String jsonString, boolean unstringify) {
        try {
            if (jsonString == null || jsonString.isEmpty()) return null;

            // Inline trim — avoid allocating a new String when no trimming needed
            int start = 0;
            int end = jsonString.length();
            while (start < end && jsonString.charAt(start) <= ' ') start++;
            while (end > start && jsonString.charAt(end - 1) <= ' ') end--;

            int trimmedLen = end - start;
            if (trimmedLen == 0) return null;
            if (trimmedLen == 2) return jsonString.substring(start, end); // {}, []

            char firstChar = jsonString.charAt(start);
            if (firstChar != '{' && firstChar != '[' && firstChar != '"') {
                // Not a JSON structure, return as-is
                return (start == 0 && end == jsonString.length()) ? jsonString : jsonString.substring(start, end);
            }

            // Lazy init for direct invocation without Flink lifecycle (e.g., unit tests)
            if (buffer == null) buffer = new char[8192];

            int written = minify(jsonString, start, end, unstringify, 0);
            return new String(buffer, 0, written);

        } catch (RuntimeException e) {
            return jsonString;
        }
    }

    private int minify(String src, int srcStart, int srcEnd, boolean unstringify, int outStart) {
        int len = srcEnd - srcStart;
        int out = outStart;

        buffer = ensureCapacity(out + len);

        int i = srcStart;
        while (i < srcEnd) {
            char c = src.charAt(i);

            // Whitespace outside strings — skip
            if (c <= ' ' && (c == ' ' || c == '\t' || c == '\n' || c == '\r')) {
                i++;
                continue;
            }

            if (c == '"') {
                int strStart = i;
                i++; // past opening quote

                // Fast scan for closing quote
                while (i < srcEnd) {
                    char s = src.charAt(i);
                    if (s == '\\') {
                        i += 2;
                        continue;
                    }
                    if (s == '"') {
                        i++;
                        break;
                    }
                    i++;
                }

                // src[strStart..i) = complete quoted string token
                // BUG FIX: Removed 'hasEscapes' check to support unescaped arrays/objects like "[1, 2]"
                if (unstringify && (i - strStart > 2)) {
                    int contentStart = strStart + 1;
                    int contentEnd = i - 1;
                    char fc = firstContentChar(src, contentStart, contentEnd);

                    if (fc == '{' || fc == '[') {
                        // Unescape into buffer at current position, then recurse on it
                        int unescapedLen = unescapeInto(src, contentStart, contentEnd, out);

                        if (unescapedLen >= 2) {
                            // Trim the unescaped content in-place
                            int uStart = out;
                            int uEnd = out + unescapedLen;
                            while (uStart < uEnd && buffer[uStart] <= ' ') uStart++;
                            while (uEnd > uStart && buffer[uEnd - 1] <= ' ') uEnd--;

                            if (uEnd - uStart >= 2) {
                                // Copy trimmed content to a temp string for recursive minify
                                String unescaped = new String(buffer, uStart, uEnd - uStart);
                                out = minify(unescaped, 0, unescaped.length(), true, out);
                                buffer = ensureCapacity(out); // re-fetch after recursion
                                continue;
                            }
                        }
                    }
                }

                // Copy the full quoted token as-is (already minified — no whitespace in strings)
                int tokenLen = i - strStart;
                buffer = ensureCapacity(out + tokenLen);
                src.getChars(strStart, i, buffer, out);
                out += tokenLen;

            } else {
                buffer = ensureCapacity(out + 1);
                buffer[out++] = c;
                i++;
            }
        }

        return out;
    }

    private char[] ensureCapacity(int needed) {
        if (needed <= buffer.length) return buffer;
        char[] next = new char[Math.max(buffer.length * 2, needed + 1024)];
        System.arraycopy(buffer, 0, next, 0, buffer.length);
        buffer = next;
        return buffer;
    }

    private static char firstContentChar(String src, int start, int end) {
        for (int i = start; i < end; i++) {
            char c = src.charAt(i);
            if (c == '\\') return (i + 1 < end) ? src.charAt(i + 1) : 0;
            if (c > ' ') return c;
        }
        return 0;
    }

    private int unescapeInto(String src, int start, int end, int outStart) {
        int srcLen = end - start;
        buffer = ensureCapacity(outStart + srcLen);
        int out = outStart;

        for (int i = start; i < end; ) {
            char c = src.charAt(i++);
            if (c != '\\') {
                buffer[out++] = c;
                continue;
            }
            if (i >= end) break;
            char esc = src.charAt(i++);
            switch (esc) {
                case '"' -> buffer[out++] = '"';
                case '\\' -> buffer[out++] = '\\';
                case '/' -> buffer[out++] = '/';
                case 'n' -> buffer[out++] = '\n';
                case 'r' -> buffer[out++] = '\r';
                case 't' -> buffer[out++] = '\t';
                case 'b' -> buffer[out++] = '\b';
                case 'f' -> buffer[out++] = '\f';
                case 'u' -> {
                    if (i + 4 <= end) {
                        try {
                            buffer[out++] = (char) Integer.parseInt(src, i, i + 4, 16);
                        } catch (NumberFormatException ignored) {
                        }
                        i += 4;
                    }
                }
                default -> buffer[out++] = esc;
            }
        }
        return out - outStart;
    }
}
