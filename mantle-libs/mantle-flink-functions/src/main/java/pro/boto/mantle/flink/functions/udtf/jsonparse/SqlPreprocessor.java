package pro.boto.mantle.flink.functions.udtf.jsonparse;

import static pro.boto.mantle.flink.functions.udtf.jsonparse.JsonParseDefinition.FIELD_SEP;
import static pro.boto.mantle.flink.functions.udtf.jsonparse.JsonParseDefinition.JSON_PARSE_NAME;
import static pro.boto.mantle.flink.functions.udtf.jsonparse.JsonParseDefinition.TRIPLET_SEP;

import org.apache.flink.table.types.logical.utils.LogicalTypeParser;

import java.util.ArrayList;
import java.util.List;

/**
 * Rewrites the user-facing {@code JSON_PARSE(json, '$.path' AS name [RETURNING type], ...)} syntax
 * into the encoded config string understood by {@link JsonParseDefinition}.
 *
 * <p>The scan for call sites skips single-quoted strings, line comments and block comments, and
 * never matches when the keyword is glued to surrounding identifier characters — mentions such as a
 * {@code try_json_parse(...)} built-in or a spelled-out call in a comment or string literal are
 * copied through untouched.
 */
public class SqlPreprocessor {

    public static String process(String sql) {
        if (!containsIgnoreCase(sql, JSON_PARSE_NAME)) return sql;

        StringBuilder out = new StringBuilder(sql.length() + 64);
        int pos = 0;

        while (pos < sql.length()) {
            // nextCallSite appends everything up to the candidate (strings and comments copied
            // verbatim), so `out` always ends exactly at funcIdx (or the text is fully appended
            // and it returns -1).
            int funcIdx = nextCallSite(sql, pos, out);
            if (funcIdx == -1) {
                break;
            }

            // Find opening '(' after function name, skipping whitespace
            int afterName = funcIdx + JSON_PARSE_NAME.length();
            int openParen = skipWS(sql, afterName);
            if (openParen >= sql.length() || sql.charAt(openParen) != '(') {
                // Not a function call — copy as-is and continue scanning
                out.append(sql, funcIdx, openParen);
                pos = openParen;
                continue;
            }

            int closeParen = findMatchingParen(sql, openParen);
            if (closeParen == -1) {
                // Unmatched paren — copy as-is
                out.append(sql, funcIdx, sql.length());
                pos = sql.length();
                break;
            }
            String body = sql.substring(openParen + 1, closeParen);

            out.append(JSON_PARSE_NAME).append('(');
            processBody(body, out);
            out.append(')');
            pos = closeParen + 1;
        }

        return out.toString();
    }

    /**
     * Appends to {@code out} all text before the next candidate {@code JSON_PARSE} occurrence,
     * copying single-quoted strings, line comments and block comments verbatim so mentions inside
     * them are never treated as call sites, and skipping occurrences glued to identifier
     * characters (e.g. {@code try_json_parse}, {@code JSON_PARSEx}).
     *
     * @return the candidate index (with {@code out} ending exactly before it), or -1 when there is
     *     no candidate (with the whole remainder appended)
     */
    private static int nextCallSite(String sql, int from, StringBuilder out) {
        int i = from;
        int regionStart = from;
        int limit = sql.length() - JSON_PARSE_NAME.length();
        while (i < sql.length()) {
            char c = sql.charAt(i);
            if (c == '\'') {
                // Single-quoted string literal ('' escapes as quote doubling) — copy verbatim.
                int close = findCloseQuote(sql, i);
                out.append(sql, regionStart, close + 1);
                i = close + 1;
                regionStart = i;
                continue;
            }
            if (c == '-' && i + 1 < sql.length() && sql.charAt(i + 1) == '-') {
                // Line comment: anything up to the (exclusive) line terminator is copied as-is.
                int lineEnd = indexOfLineEnd(sql, i);
                out.append(sql, regionStart, lineEnd);
                i = lineEnd;
                regionStart = i;
                continue;
            }
            if (c == '/' && i + 1 < sql.length() && sql.charAt(i + 1) == '*') {
                // Block comment: anything up to and including the closing */ is copied as-is.
                int close = sql.indexOf("*/", i + 2);
                int end = close == -1 ? sql.length() : close + 2;
                out.append(sql, regionStart, end);
                i = end;
                regionStart = i;
                continue;
            }
            if (i <= limit
                    && equalsIgnoreCase(sql, i, JSON_PARSE_NAME)
                    && (i == 0 || !isIdentifierChar(sql.charAt(i - 1)))
                    && (i + JSON_PARSE_NAME.length() == sql.length()
                            || !isIdentifierChar(sql.charAt(i + JSON_PARSE_NAME.length())))) {
                out.append(sql, regionStart, i);
                return i;
            }
            i++;
        }
        out.append(sql, regionStart, sql.length());
        return -1;
    }

    private static boolean isIdentifierChar(char c) {
        return Character.isLetterOrDigit(c) || c == '_' || c == '$';
    }

    /** Index of the line terminator ({@code \n} or {@code \r}) searching from {@code from}, or the end of the text. */
    private static int indexOfLineEnd(String sql, int from) {
        for (int i = from; i < sql.length(); i++) {
            char c = sql.charAt(i);
            if (c == '\n' || c == '\r') return i;
        }
        return sql.length();
    }

    // ── Body processing ──

    private static void processBody(String body, StringBuilder out) {
        // Split json argument from field definitions at the first top-level comma
        int comma = findTopLevelComma(body);
        if (comma == -1) {
            out.append(body);
            return;
        }

        String jsonArg = body.substring(0, comma);
        String rest = body.substring(comma + 1).trim();

        // Detect whether rest uses '$.path' AS name syntax or is already encoded
        if (!isFieldDefSyntax(rest)) {
            out.append(body);
            return;
        }

        // Parse each field definition and encode as triplets. A trailing top-level argument
        // that is not a field definition is kept as the optional null_if_fails flag.
        List<String> parts = splitFields(rest);
        String flagExpr = null;
        if (parts.size() > 1 && !isFieldDefSyntax(parts.getLast().trim())) {
            flagExpr = parts.removeLast().trim();
        }
        List<String> fieldDefs = parts;
        out.append(jsonArg).append(", '");
        for (int i = 0; i < fieldDefs.size(); i++) {
            if (i > 0) out.append(TRIPLET_SEP);
            out.append(parseFieldDef(fieldDefs.get(i).trim()));
        }
        out.append('\'');
        if (flagExpr != null && !flagExpr.isEmpty()) {
            out.append(", ").append(flagExpr);
        }
    }

    /**
     * Returns true if rest looks like {@code '$.path' AS name ...} syntax
     * (as opposed to an already-encoded triplet string).
     */
    private static boolean isFieldDefSyntax(String rest) {
        if (!rest.startsWith("'")) return false;
        int closeQuote = findCloseQuote(rest, 0);
        String after = rest.substring(closeQuote + 1).trim();
        return after.length() >= 3
                && Character.toUpperCase(after.charAt(0)) == 'A'
                && Character.toUpperCase(after.charAt(1)) == 'S'
                && !Character.isLetterOrDigit(after.charAt(2));
    }

    /**
     * Parse a single field definition: {@code '$.path' AS name [RETURNING type]}
     * into the triplet format: {@code $.path|^|name|^|normalizedType}
     */
    private static String parseFieldDef(String field) {
        // Extract path between quotes
        int q1 = field.indexOf('\'');
        if (q1 == -1) return field;
        int q2 = findCloseQuote(field, q1);
        String path = field.substring(q1 + 1, q2);

        // Skip past "AS" and extract field name
        String afterPath = field.substring(q2 + 1).trim();
        int asIdx = indexOfIgnoreCase(afterPath, "AS", 0);
        if (asIdx == -1) return field;
        String afterAS = afterPath.substring(asIdx + 2).trim();

        int nameEnd = 0;
        while (nameEnd < afterAS.length() && isNameChar(afterAS.charAt(nameEnd))) nameEnd++;
        String name = afterAS.substring(0, nameEnd);

        // Extract optional RETURNING type (defaults to STRING)
        String afterName = afterAS.substring(nameEnd).trim();
        String type = "STRING";
        if (indexOfIgnoreCase(afterName, "RETURNING", 0) == 0) {
            type = afterName.substring("RETURNING".length()).trim();
        }

        return path + FIELD_SEP + name + FIELD_SEP + normalizeType(type);
    }

    // ── Nesting-aware helpers ──

    /** Find the closing ')' that matches the opening '(' at openIdx. Returns -1 if unmatched. */
    private static int findMatchingParen(String s, int openIdx) {
        int depth = 1;
        for (int i = openIdx + 1; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c == '\'') i = findCloseQuote(s, i);
            else if (c == '(') depth++;
            else if (c == ')' && --depth == 0) return i;
        }
        return -1;
    }

    /** Find the first comma not inside parentheses or quoted strings. */
    private static int findTopLevelComma(String s) {
        int depth = 0;
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c == '\'') i = findCloseQuote(s, i);
            else if (c == '(') depth++;
            else if (c == ')') depth--;
            else if (c == ',' && depth == 0) return i;
        }
        return -1;
    }

    /** Split field definitions by commas, respecting parentheses, angle brackets, and quotes. */
    private static List<String> splitFields(String s) {
        List<String> parts = new ArrayList<>();
        int start = 0, parenDepth = 0, angleDepth = 0;
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c == '\'') i = findCloseQuote(s, i);
            else if (c == '(') parenDepth++;
            else if (c == ')') parenDepth--;
            else if (c == '<') angleDepth++;
            else if (c == '>') angleDepth--;
            else if (c == ',' && parenDepth == 0 && angleDepth == 0) {
                parts.add(s.substring(start, i));
                start = i + 1;
            }
        }
        parts.add(s.substring(start));
        return parts;
    }

    /** Find the closing single-quote, handling escaped quotes (''). */
    private static int findCloseQuote(String s, int openIdx) {
        for (int i = openIdx + 1; i < s.length(); i++) {
            if (s.charAt(i) == '\'') {
                if (i + 1 < s.length() && s.charAt(i + 1) == '\'') i++;
                else return i;
            }
        }
        return s.length() - 1;
    }

    // ── String helpers ──

    /** Parse and normalize a Flink type string to its canonical serializable form. */
    private static String normalizeType(String raw) {
        try {
            return LogicalTypeParser.parse(raw, Thread.currentThread().getContextClassLoader())
                    .asSerializableString();
        } catch (Exception e) {
            return raw;
        }
    }

    private static boolean isNameChar(char c) {
        return Character.isLetterOrDigit(c) || c == '_';
    }

    private static int skipWS(String s, int from) {
        while (from < s.length() && Character.isWhitespace(s.charAt(from))) from++;
        return from;
    }

    private static boolean containsIgnoreCase(String text, String keyword) {
        return indexOfIgnoreCase(text, keyword, 0) != -1;
    }

    /** True when {@code text} starting at {@code from} matches {@code keyword}, ignoring case. */
    private static boolean equalsIgnoreCase(String text, int from, String keyword) {
        for (int j = 0; j < keyword.length(); j++) {
            if (Character.toUpperCase(text.charAt(from + j)) != Character.toUpperCase(keyword.charAt(j))) {
                return false;
            }
        }
        return true;
    }

    private static int indexOfIgnoreCase(String text, String keyword, int from) {
        int kLen = keyword.length();
        int limit = text.length() - kLen;
        for (int i = from; i <= limit; i++) {
            boolean match = true;
            for (int j = 0; j < kLen; j++) {
                if (Character.toUpperCase(text.charAt(i + j)) != Character.toUpperCase(keyword.charAt(j))) {
                    match = false;
                    break;
                }
            }
            if (match) return i;
        }
        return -1;
    }
}
