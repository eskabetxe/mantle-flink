package pro.boto.mantle.flink.functions.udf.json;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import org.apache.flink.table.annotation.DataTypeHint;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.catalog.DataTypeFactory;
import org.apache.flink.table.functions.FunctionContext;
import org.apache.flink.table.functions.FunctionDefinition;
import org.apache.flink.table.functions.ScalarFunction;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.inference.ArgumentCount;
import org.apache.flink.table.types.inference.ArgumentTypeStrategy;
import org.apache.flink.table.types.inference.CallContext;
import org.apache.flink.table.types.inference.ConstantArgumentCount;
import org.apache.flink.table.types.inference.InputTypeStrategies;
import org.apache.flink.table.types.inference.InputTypeStrategy;
import org.apache.flink.table.types.inference.Signature;
import org.apache.flink.table.types.inference.TypeInference;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.LogicalTypeFamily;
import org.apache.flink.table.types.logical.LogicalTypeRoot;

import java.io.IOException;
import java.io.StringWriter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * JSON_KEEP: returns the input JSON with only the kept paths retained.
 *
 * <p>Designed for very wide records that carry many fields when only a few are needed. It does a
 * single streaming pass over the source with Jackson, matching keys against a pre-built path trie
 * and emitting only the kept values minified. Kept scalar numeric values keep their original
 * textual representation; string content is preserved but escape sequences may be normalized.
 *
 * <p>Only leaf paths are valid: a path keeps a value only when it terminates at a scalar (e.g.
 * {@code $.a} keeps {@code a} when {@code a} is a number/string) or at an array (e.g.
 * {@code $.items} keeps the whole array). A path that terminates at an object fails closed rather
 * than yielding an empty container — name the fields explicitly with deeper paths ({@code $.a.b})
 * or an array wildcard ({@code $.items[*]}) instead.
 *
 * <p>A path whose shape contradicts the data fails closed rather than silently emitting an empty
 * value: descending past a scalar ({@code $.a.b} where {@code a} is a number), keying into an
 * array ({@code $.items.foo}), or applying a wildcard to an object ({@code $.items[*]} where
 * {@code items} is an object). An absent key on a shape-compatible container is simply a no-op.
 *
 * <p>Paths are passed as variadic STRING arguments: {@code JSON_KEEP(json, '$.a', '$.b')}. A
 * trailing BOOLEAN argument is interpreted as {@code null_if_fails}.
 *
 * <p>Malformed input throws unless {@code nullIfFails} is true, in which case it returns null. The
 * original (unfiltered) source is never returned.
 */
public class JsonKeep extends ScalarFunction {

    private transient TrieNode cachedTrie;
    private transient String[] cachedPaths;
    private transient JsonFactory factory;

    @Override
    public void open(FunctionContext context) throws Exception {
        super.open(context);
        factory = new JsonFactory();
    }

    @DataTypeHint("STRING")
    public String eval(String json, String... paths) {
        return evalPaths(json, paths, false);
    }

    /**
     * Variadic entry point that also accepts a trailing {@code null_if_fails} flag. Java varargs
     * cannot express an optional boolean after a STRING varargs parameter, so this overload is
     * selected by the planner when the last operand is BOOLEAN.
     */
    @DataTypeHint("STRING")
    public String eval(String json, Object... args) {
        if (args == null || args.length == 0) {
            throw new IllegalArgumentException("JSON_KEEP requires at least one non-blank path");
        }
        boolean nullIfFails = false;
        int pathCount = args.length;
        Object last = args[args.length - 1];
        if (last instanceof Boolean flag) {
            nullIfFails = flag;
            pathCount--;
        } else if (last == null) {
            // The planner only selects this overload when the last SQL operand is BOOLEAN, so a
            // null here is a null flag rather than a null path.
            pathCount--;
        }
        if (pathCount == 0) {
            throw new IllegalArgumentException("JSON_KEEP requires at least one non-blank path");
        }
        String[] paths = new String[pathCount];
        for (int i = 0; i < pathCount; i++) {
            if (!(args[i] instanceof String path)) {
                throw new IllegalArgumentException("JSON_KEEP path arguments must be STRING");
            }
            paths[i] = path;
        }
        return evalPaths(json, paths, nullIfFails);
    }

    /**
     * @param nullIfFails when true, malformed input returns null instead of throwing
     *     (a single bad record yields null rather than failing the job)
     */
    private String evalPaths(String json, String[] paths, boolean nullIfFails) {
        TrieNode root = getOrBuildTrie(paths);
        if (root.children.isEmpty() && root.arrayWildcard == null) {
            throw new IllegalArgumentException("JSON_KEEP requires at least one non-blank path");
        }
        if (json == null) return null;
        if (factory == null) factory = new JsonFactory();

        try {
            return filter(json, root);
        } catch (JsonKeepException e) {
            if (nullIfFails) return null;
            throw e;
        } catch (IOException e) {
            if (nullIfFails) return null;
            throw new JsonKeepException(e.getMessage(), e);
        }
    }

    @Override
    public TypeInference getTypeInference(DataTypeFactory typeFactory) {
        return TypeInference.newBuilder()
                .inputTypeStrategy(new KeepInputTypeStrategy())
                .outputTypeStrategy(callContext -> Optional.of(DataTypes.STRING()))
                .build();
    }

    /**
     * Input strategy for {@code JSON_KEEP(json, path [, path ...] [, null_if_fails])}: every
     * argument except the optional trailing BOOLEAN is a STRING path and at least one path is
     * required.
     */
    private static final class KeepInputTypeStrategy implements InputTypeStrategy {

        private static final ArgumentCount COUNT = ConstantArgumentCount.from(2);
        private static final ArgumentTypeStrategy STRING_ARG =
                InputTypeStrategies.logical(LogicalTypeFamily.CHARACTER_STRING);
        private static final ArgumentTypeStrategy BOOLEAN_ARG = InputTypeStrategies.logical(LogicalTypeRoot.BOOLEAN);

        @Override
        public ArgumentCount getArgumentCount() {
            return COUNT;
        }

        @Override
        public Optional<List<DataType>> inferInputTypes(CallContext callContext, boolean throwOnFailure) {
            List<DataType> args = callContext.getArgumentDataTypes();
            if (args.size() < 2) {
                return callContext.fail(throwOnFailure, "JSON_KEEP requires a JSON string and at least one path");
            }
            boolean hasFlag = args.size() >= 3 && isFlagType(args.getLast().getLogicalType());
            if (args.size() == 2 && isFlagType(args.get(1).getLogicalType())) {
                return callContext.fail(throwOnFailure, "JSON_KEEP requires at least one path before null_if_fails");
            }
            int pathEnd = hasFlag ? args.size() - 1 : args.size();
            List<DataType> inferred = new ArrayList<>(args.size());
            Optional<DataType> json = STRING_ARG.inferArgumentType(callContext, 0, throwOnFailure);
            if (json.isEmpty()) return Optional.empty();
            inferred.add(json.get());
            for (int i = 1; i < pathEnd; i++) {
                Optional<DataType> path = STRING_ARG.inferArgumentType(callContext, i, throwOnFailure);
                if (path.isEmpty()) return Optional.empty();
                inferred.add(path.get());
            }
            if (hasFlag) {
                Optional<DataType> flag = BOOLEAN_ARG.inferArgumentType(callContext, pathEnd, throwOnFailure);
                if (flag.isEmpty()) return Optional.empty();
                inferred.add(flag.get());
            }
            return Optional.of(inferred);
        }

        private static boolean isFlagType(LogicalType type) {
            LogicalTypeRoot root = type.getTypeRoot();
            return root == LogicalTypeRoot.BOOLEAN || root == LogicalTypeRoot.NULL;
        }

        @Override
        public List<Signature> getExpectedSignatures(FunctionDefinition definition) {
            return List.of(
                    Signature.of(Signature.Argument.of("json"), Signature.Argument.ofVarying("path")),
                    Signature.of(
                            Signature.Argument.of("json"),
                            Signature.Argument.ofVarying("path"),
                            Signature.Argument.of("null_if_fails")));
        }
    }

    private String filter(String json, TrieNode root) throws IOException {
        StringWriter out = new StringWriter();
        try (JsonParser parser = factory.createParser(json);
                JsonGenerator generator = factory.createGenerator(out)) {
            JsonToken first = parser.nextToken();
            // The top-level value must be an object or array — there is nothing for a path to
            // keep in an empty/whitespace document or a bare scalar. Fail closed rather than
            // echo the (unfiltered) source, which the keep filter must never do.
            if (first == null) throw new JsonKeepException("empty document");
            if (first != JsonToken.START_OBJECT && first != JsonToken.START_ARRAY) {
                throw new JsonKeepException("top-level value is not an object or array");
            }
            filterValue(parser, generator, root);
            if (parser.nextToken() != null) {
                throw new JsonKeepException("Unexpected trailing content after JSON value");
            }
        }
        return out.toString();
    }

    private TrieNode getOrBuildTrie(String[] paths) {
        if (paths == null) paths = new String[0];
        if (cachedTrie != null && Arrays.equals(paths, cachedPaths)) {
            return cachedTrie;
        }
        TrieNode root = new TrieNode();
        for (String p : paths) {
            if (p == null || p.isBlank()) {
                throw new IllegalArgumentException("JSON_KEEP paths must not be null or blank");
            }
            insertPath(root, p);
        }
        cachedTrie = root;
        cachedPaths = paths.clone();
        return root;
    }

    private static void insertPath(TrieNode root, String path) {
        int i = 0;
        int n = path.length();
        if (n > 0 && path.charAt(0) == '$') i = 1;
        TrieNode current = root;
        boolean lastWasWildcard = false;
        while (i < n) {
            char c = path.charAt(i);
            if (c == '.') {
                i++;
                continue;
            }
            if (c == '[') {
                i++;
                String bracketError = "JSON_KEEP path '" + path + "' uses an unsupported bracket segment; "
                        + "only quoted keys ([\"key\"]) and the array wildcard ([*]) are supported";
                if (i < n && (path.charAt(i) == '\'' || path.charAt(i) == '"')) {
                    char q = path.charAt(i++);
                    int s = i;
                    while (i < n && path.charAt(i) != q) i++;
                    // The closing quote and ']' are mandatory: a missing one ($['key or $['key')
                    // means the segment is malformed, not a real key — reject rather than guess.
                    if (i >= n) throw new IllegalArgumentException(bracketError);
                    String name = path.substring(s, i);
                    i++; // closing quote
                    if (i >= n || path.charAt(i) != ']') throw new IllegalArgumentException(bracketError);
                    i++; // ']'
                    current = current.children.computeIfAbsent(name, k -> new TrieNode());
                    lastWasWildcard = false;
                } else if (i + 1 < n && path.charAt(i) == '*' && path.charAt(i + 1) == ']') {
                    // Wildcard must be exactly [*]. Malformed forms such as [*foo], [1], or an
                    // unterminated [* miss this check and are rejected by the else branch.
                    if (current.arrayWildcard == null) current.arrayWildcard = new TrieNode();
                    current = current.arrayWildcard;
                    i += 2; // '*' and ']'
                    lastWasWildcard = true;
                } else {
                    throw new IllegalArgumentException(bracketError);
                }
                continue;
            }
            int s = i;
            while (i < n) {
                char ch = path.charAt(i);
                if (ch == '.' || ch == '[') break;
                i++;
            }
            String name = path.substring(s, i);
            if (!name.isEmpty()) {
                current = current.children.computeIfAbsent(name, k -> new TrieNode());
                lastWasWildcard = false;
            }
        }

        if (current != root && !lastWasWildcard) current.keepAll = true;
    }

    private void filterValue(JsonParser parser, JsonGenerator generator, TrieNode node) throws IOException {
        JsonToken token = parser.currentToken();
        if (token == JsonToken.START_OBJECT) {
            filterObject(parser, generator, node);
            return;
        }
        if (token == JsonToken.START_ARRAY) {
            filterArray(parser, generator, node);
            return;
        }
        // Scalar value. A terminal path (keepAll) keeps named scalars. Otherwise the path needed
        // to descend further (e.g. $.a.b.c) but the value is a scalar, so the structure can't
        // satisfy the path — fail closed (governed by nullIfFails) rather than emit a misleading
        // empty value. (A field that is simply ABSENT is handled in filterObject as a no-op; only
        // descending INTO a scalar reaches here.)
        if (!node.keepAll) throw new JsonKeepException("path descends into a scalar value");
        copyScalar(parser, generator);
    }

    private void filterObject(JsonParser parser, JsonGenerator generator, TrieNode node) throws IOException {
        // A path that terminates at an object is invalid — objects are not leaves.
        // The caller must name a field explicitly ($.a.b) rather than the parent ($.a).
        if (node.keepAll) {
            throw new JsonKeepException("path terminates at an object; specify a field explicitly");
        }
        // A wildcard-only node means the path targets array elements but the value is an
        // object — the path's shape can't be satisfied -> fail closed.
        if (node.children.isEmpty() && node.arrayWildcard != null) {
            throw new JsonKeepException("path applies an array wildcard to an object");
        }

        generator.writeStartObject();
        JsonToken token;
        while ((token = parser.nextToken()) == JsonToken.FIELD_NAME) {
            String name = parser.currentName();
            TrieNode child = node.children.get(name);
            parser.nextToken();
            if (child == null) {
                parser.skipChildren();
            } else {
                generator.writeFieldName(name);
                filterValue(parser, generator, child);
            }
        }
        if (token != JsonToken.END_OBJECT) {
            throw new JsonKeepException("expected a key in object");
        }
        generator.writeEndObject();
    }

    private void filterArray(JsonParser parser, JsonGenerator generator, TrieNode node) throws IOException {
        TrieNode elem = node.arrayWildcard;
        if (elem == null) {
            // No wildcard rule for this array. If the path terminated here ($.items), the array
            // is the value itself — copy it minified. Otherwise the path tried to descend with a
            // string key ($.items.foo), which can't address array elements -> fail closed.
            if (!node.keepAll && !node.children.isEmpty()) {
                throw new JsonKeepException("path descends into an array with a non-wildcard key");
            }
            copyValue(parser, generator);
            return;
        }

        generator.writeStartArray();
        JsonToken token;
        while ((token = parser.nextToken()) != JsonToken.END_ARRAY) {
            if (token == null) throw new JsonKeepException("unterminated array");
            filterValue(parser, generator, elem);
        }
        generator.writeEndArray();
    }

    /** Copies the full container/value at the parser's current token, minified. */
    private void copyValue(JsonParser parser, JsonGenerator generator) throws IOException {
        JsonToken token = parser.currentToken();
        if (token == JsonToken.START_OBJECT) {
            generator.writeStartObject();
            while (parser.nextToken() == JsonToken.FIELD_NAME) {
                generator.writeFieldName(parser.currentName());
                parser.nextToken();
                copyValue(parser, generator);
            }
            generator.writeEndObject();
        } else if (token == JsonToken.START_ARRAY) {
            generator.writeStartArray();
            JsonToken element;
            while ((element = parser.nextToken()) != JsonToken.END_ARRAY) {
                if (element == null) throw new JsonKeepException("unterminated array");
                copyValue(parser, generator);
            }
            generator.writeEndArray();
        } else {
            copyScalar(parser, generator);
        }
    }

    /** Copies a scalar value; numbers keep their original textual representation. */
    private static void copyScalar(JsonParser parser, JsonGenerator generator) throws IOException {
        switch (parser.currentToken()) {
            case VALUE_STRING -> generator.writeString(parser.getText());
            case VALUE_NUMBER_INT, VALUE_NUMBER_FLOAT -> generator.writeNumber(parser.getText());
            case VALUE_TRUE -> generator.writeBoolean(true);
            case VALUE_FALSE -> generator.writeBoolean(false);
            case VALUE_NULL -> generator.writeNull();
            default -> throw new JsonKeepException("expected a value");
        }
    }

    static final class TrieNode {
        final Map<String, TrieNode> children = new HashMap<>(4);
        TrieNode arrayWildcard;
        boolean keepAll;
    }
}
