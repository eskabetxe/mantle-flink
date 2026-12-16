package pro.boto.mantle.flink.functions.udtf.jsonparse;

import pro.boto.mantle.flink.functions.udf.temporal.TemporalConverters;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.table.catalog.DataTypeFactory;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.functions.FunctionContext;
import org.apache.flink.table.functions.SpecializedFunction;
import org.apache.flink.table.functions.TableFunction;
import org.apache.flink.table.functions.UserDefinedFunction;
import org.apache.flink.table.types.inference.TypeInference;
import org.apache.flink.table.types.logical.ArrayType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.LogicalTypeRoot;
import org.apache.flink.table.types.logical.MapType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.types.Row;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Period;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Runtime implementation of {@code JSON_PARSE}: extracts a caller-defined set of JSON paths into
 * typed columns.
 *
 * <p>Uses a streaming Jackson parser for scalar/array fields and falls back to a DOM parse when
 * {@code ROW} or {@code MAP} fields are requested.
 */
public class JsonParseExecutor extends TableFunction<Row> implements SpecializedFunction {

    private transient ObjectMapper mapper;
    private transient JsonFactory factory;
    private transient HashMap<String, String> stringPool;
    private transient String[] pathStack;
    // Reused across records: Flink's generated table-function collector consumes
    // each collected Row synchronously (it copies fields into its own buffer
    // before collect() returns) — verified by JsonParseSqlTest#multiRecordRowReuse
    // through the real TableEnvironment. Parsing writes directly into this Row
    // via setField. Do not retain collected Rows beyond the collect() call.
    private transient Row outRow;

    private final LogicalType[] fieldTypes;
    private final String[][] fieldPaths;
    private final Map<Integer, Map<String, List<Integer>>> depthIndex;
    private final boolean useStreaming;
    private final Set<String>[] validPrefixes;
    // Fields whose path is a prefix of another field's path — these cannot
    // be consumed at START_OBJECT because we'd skip over the deeper fields.
    private final boolean[] hasDescendants;

    public JsonParseExecutor() {
        this.fieldTypes = null;
        this.fieldPaths = null;
        this.depthIndex = null;
        this.useStreaming = false;
        this.validPrefixes = null;
        this.hasDescendants = null;
    }

    @SuppressWarnings("unchecked")
    public JsonParseExecutor(LogicalType[] fieldTypes, String[][] fieldPaths) {
        this.fieldTypes = fieldTypes;
        this.fieldPaths = fieldPaths;
        this.useStreaming = canStream(fieldTypes);

        if (useStreaming) {
            this.depthIndex = buildDepthIndex(fieldPaths);

            int maxDepth = 0;
            for (String[] path : fieldPaths) {
                maxDepth = Math.max(maxDepth, path.length);
            }
            this.validPrefixes = new Set[maxDepth];
            for (int d = 0; d < maxDepth; d++) {
                validPrefixes[d] = new HashSet<>();
                for (String[] path : fieldPaths) {
                    if (d < path.length) {
                        validPrefixes[d].add(path[d]);
                    }
                }
            }

            // Detect fields whose path is a strict prefix of another field's path.
            // e.g. "failureInfo" (len 2) is a prefix of "failureInfo.errorCode.code" (len 4)
            this.hasDescendants = new boolean[fieldPaths.length];
            for (int i = 0; i < fieldPaths.length; i++) {
                for (int j = 0; j < fieldPaths.length; j++) {
                    if (i == j) continue;
                    if (isPrefix(fieldPaths[i], fieldPaths[j])) {
                        hasDescendants[i] = true;
                        break;
                    }
                }
            }
        } else {
            this.depthIndex = null;
            this.validPrefixes = null;
            this.hasDescendants = null;
        }
    }

    /**
     * Returns true if 'shorter' is a strict prefix of 'longer'.
     * e.g. ["eventPayload","failureInfo"] is a prefix of
     *      ["eventPayload","failureInfo","errorCode","code"]
     */
    private static boolean isPrefix(String[] shorter, String[] longer) {
        if (shorter.length >= longer.length) return false;
        for (int i = 0; i < shorter.length; i++) {
            if (!shorter[i].equals(longer[i])) return false;
        }
        return true;
    }

    @Override
    public void open(FunctionContext context) throws Exception {
        super.open(context);
        initTransients();
    }

    private void initTransients() {
        if (this.mapper != null) return;
        this.mapper = new ObjectMapper();
        this.factory = this.mapper.getFactory();
        this.stringPool = new HashMap<>(64);
        this.pathStack = new String[64];
        this.outRow = Row.withPositions(fieldTypes == null ? 0 : fieldTypes.length);
        if (fieldPaths != null) {
            for (String[] path : fieldPaths) {
                for (String seg : path) {
                    stringPool.put(seg, seg);
                }
            }
        }
    }

    /**
     * Streaming is allowed for scalars, arrays of scalars, and STRING-typed fields
     * that may contain objects (serialized as JSON text).
     * ROW and MAP fields or arrays of complex non-STRING types force DOM fallback.
     */
    private static boolean canStream(LogicalType[] types) {
        for (LogicalType type : types) {
            LogicalTypeRoot r = type.getTypeRoot();
            if (r == LogicalTypeRoot.ROW || r == LogicalTypeRoot.MAP) return false;
            if (r == LogicalTypeRoot.ARRAY) {
                LogicalType elementType = ((ArrayType) type).getElementType();
                LogicalTypeRoot er = elementType.getTypeRoot();
                if (er == LogicalTypeRoot.ROW || er == LogicalTypeRoot.ARRAY) return false;
            }
        }
        return true;
    }

    private Map<Integer, Map<String, List<Integer>>> buildDepthIndex(String[][] paths) {
        Map<Integer, Map<String, List<Integer>>> index = new HashMap<>();
        for (int i = 0; i < paths.length; i++) {
            int depth = paths[i].length - 1;
            String leafName = paths[i][depth];
            index.computeIfAbsent(depth, k -> new HashMap<>())
                    .computeIfAbsent(leafName, k -> new ArrayList<>())
                    .add(i);
        }
        return index;
    }

    @Override
    public UserDefinedFunction specialize(SpecializedContext context) {
        var callContext = context.getCallContext();
        String config = callContext.getArgumentValue(1, String.class).orElse("");

        if (config.isEmpty()) {
            return new JsonParseExecutor(new LogicalType[0], new String[0][]);
        }

        String[] triplets = config.split(Pattern.quote(JsonParseDefinition.TRIPLET_SEP));
        LogicalType[] types = new LogicalType[triplets.length];
        String[][] paths = new String[triplets.length][];

        for (int i = 0; i < triplets.length; i++) {
            String[] parts = triplets[i].split(Pattern.quote(JsonParseDefinition.FIELD_SEP));
            String rawPath = parts.length > 0 ? parts[0] : "";
            String typeStr = parts.length > 2 ? parts[2].trim() : "STRING";

            String clean = rawPath.startsWith("$.")
                    ? rawPath.substring(2)
                    : rawPath.startsWith("$") ? rawPath.substring(1) : rawPath;

            paths[i] = clean.isEmpty() ? new String[0] : clean.split("\\.");
            types[i] = callContext.getDataTypeFactory().createDataType(typeStr).getLogicalType();
        }
        return new JsonParseExecutor(types, paths);
    }

    @Override
    public TypeInference getTypeInference(DataTypeFactory typeFactory) {
        return JsonParseDefinition.buildTypeInference();
    }

    // ── Public eval methods ──

    /**
     * The STRING entry point for SQL. Flink's internal {@link StringData} already
     * holds the value as UTF-8 bytes, so {@code toBytes()} feeds Jackson's byte
     * parser directly — no UTF-8 to UTF-16 decode and no char-based parsing
     * (same optimization as FLINK-40854 for PARSE_JSON).
     *
     * <p>The collected Row is reused across invocations; consumers must not
     * retain it beyond {@code collect}.
     */
    public void eval(StringData jsonValue, Object... args) {
        if (jsonValue == null || fieldTypes == null) return;
        initTransients();
        boolean nullIfFails = nullIfFails(args);
        try {
            byte[] jsonBytes = jsonValue.toBytes();
            Row result =
                    useStreaming ? evalStreamingBytes(jsonBytes, nullIfFails) : evalDomBytes(jsonBytes, nullIfFails);
            if (result != null) {
                collect(result);
            }
        } catch (Exception e) {
            handleFailure(nullIfFails, e);
        }
    }

    /**
     * Java-side convenience for STRING input. Deliberately single-arg (no varargs):
     * SQL codegen always invokes {@code eval} with 2 or 3 arguments, so it can only
     * dispatch to {@link #eval(StringData, Object...)} — the byte-path win of
     * StringData.toBytes() can never be silently bypassed.
     */
    public void eval(String jsonStr) {
        if (jsonStr == null || fieldTypes == null) return;
        initTransients();
        try {
            Row result = useStreaming ? evalStreaming(jsonStr, false) : evalDom(jsonStr, false);
            if (result != null) {
                collect(result);
            }
        } catch (Exception e) {
            throw new JsonParseException("Failed to parse JSON.", e);
        }
    }

    public void eval(byte[] jsonBytes, Object... args) {
        if (jsonBytes == null || fieldTypes == null) return;
        initTransients();
        boolean nullIfFails = nullIfFails(args);
        try {
            Row result =
                    useStreaming ? evalStreamingBytes(jsonBytes, nullIfFails) : evalDomBytes(jsonBytes, nullIfFails);
            if (result != null) {
                collect(result);
            }
        } catch (Exception e) {
            handleFailure(nullIfFails, e);
        }
    }

    private static boolean nullIfFails(Object[] args) {
        return args != null && args.length >= 2 && Boolean.TRUE.equals(args[args.length - 1]);
    }

    private void handleFailure(boolean nullIfFails, Exception e) {
        if (nullIfFails) {
            collect(resetOutRow());
        } else {
            throw new JsonParseException("Failed to parse JSON.", e);
        }
    }

    // ── Streaming entry points ──

    private Row evalStreaming(String jsonStr, boolean nullIfFails) throws IOException {
        final Row values = resetOutRow();
        int foundCount;
        try (JsonParser jp = this.factory.createParser(jsonStr)) {
            foundCount = streamParse(jp, values, nullIfFails);
        }
        return foundCount >= 0 ? values : null;
    }

    private Row evalStreamingBytes(byte[] jsonBytes, boolean nullIfFails) throws IOException {
        final Row values = resetOutRow();
        int foundCount;
        try (JsonParser jp = this.factory.createParser(jsonBytes)) {
            foundCount = streamParse(jp, values, nullIfFails);
        }
        return foundCount >= 0 ? values : null;
    }

    private Row resetOutRow() {
        final Row r = outRow;
        for (int i = 0, n = fieldTypes.length; i < n; i++) {
            r.setField(i, null);
        }
        return r;
    }

    /**
     * Shared streaming logic for both String and byte[] inputs.
     * Returns foundCount (>= 0) on success, -1 if root is not an object.
     */
    private int streamParse(JsonParser jp, Row values, boolean nullIfFails) throws IOException {
        if (jp.nextToken() != JsonToken.START_OBJECT) return -1;

        final int n = fieldTypes.length;
        int depth = 0;
        int foundCount = 0;

        JsonToken token;
        while ((token = jp.nextToken()) != null) {
            if (foundCount == n) break;

            switch (token) {
                case START_OBJECT -> {
                    int matchIdx = quickMatch(pathStack, depth);
                    if (matchIdx != -1 && values.getField(matchIdx) == null) {
                        if (!hasDescendants[matchIdx]) {
                            // Object is a target with no deeper fields — serialize it
                            values.setField(matchIdx, readTreeAsString(jp));
                            foundCount++;
                        } else {
                            // Object is a target AND has deeper fields inside it.
                            // Parse subtree as DOM, serialize for the parent field,
                            // then extract descendant fields from the same DOM node.
                            JsonNode subtree = mapper.readTree(jp);
                            values.setField(matchIdx, subtree.toString());
                            foundCount++;
                            foundCount += extractDescendants(subtree, matchIdx, values, nullIfFails);
                        }
                    } else if (depth > 0
                            && validPrefixes != null
                            && depth < validPrefixes.length
                            && !validPrefixes[depth].contains(pathStack[depth])) {
                        // No fields live under this key — skip subtree
                        jp.skipChildren();
                    } else {
                        depth++;
                    }
                }
                case END_OBJECT -> {
                    if (depth > 0) depth--;
                }
                case START_ARRAY -> {
                    int matchIdx = quickMatch(pathStack, depth);
                    if (matchIdx != -1 && values.getField(matchIdx) == null) {
                        if (fieldTypes[matchIdx].getTypeRoot() == LogicalTypeRoot.ARRAY) {
                            values.setField(
                                    matchIdx, readScalarArray(jp, (ArrayType) fieldTypes[matchIdx], nullIfFails));
                        } else {
                            // Array targeted as STRING — serialize it
                            values.setField(matchIdx, readTreeAsString(jp));
                        }
                        foundCount++;
                    } else {
                        jp.skipChildren();
                    }
                }
                case FIELD_NAME -> {
                    if (depth < pathStack.length) {
                        String raw = jp.currentName();
                        String pooled = stringPool.get(raw);
                        pathStack[depth] = pooled != null ? pooled : raw;
                    }
                }
                case VALUE_STRING, VALUE_NUMBER_INT, VALUE_NUMBER_FLOAT, VALUE_TRUE, VALUE_FALSE -> {
                    int matchIdx = quickMatch(pathStack, depth);
                    if (matchIdx != -1 && values.getField(matchIdx) == null) {
                        if (nullIfFails) {
                            try {
                                values.setField(matchIdx, readScalar(jp, fieldTypes[matchIdx]));
                            } catch (IOException | RuntimeException e) {
                                // A bad value only nulls the field it belongs to.
                                values.setField(matchIdx, null);
                            }
                        } else {
                            values.setField(matchIdx, readScalar(jp, fieldTypes[matchIdx]));
                        }
                        foundCount++;
                    }
                }
                case VALUE_NULL -> {
                    int matchIdx = quickMatch(pathStack, depth);
                    if (matchIdx != -1 && values.getField(matchIdx) == null) {
                        foundCount++;
                    }
                }
                default -> {}
            }
        }
        return foundCount;
    }

    // ── Streaming helpers ──

    /**
     * Read a JSON array using the streaming parser.
     * Scalar elements are read directly. Object/array elements within the array
     * are serialized to their JSON string representation (for ARRAY<STRING>).
     */
    private Object[] readScalarArray(JsonParser jp, ArrayType arrayType, boolean nullIfFails) throws IOException {
        LogicalType elementType = arrayType.getElementType();
        List<Object> elements = new ArrayList<>();
        boolean failed = false;
        JsonToken t;
        while ((t = jp.nextToken()) != JsonToken.END_ARRAY) {
            if (t == null) break;
            if (failed) {
                // Conversion already failed for this field; finish consuming the array.
                if (t == JsonToken.START_OBJECT || t == JsonToken.START_ARRAY) {
                    jp.skipChildren();
                }
                continue;
            }
            if (t == JsonToken.VALUE_NULL) {
                elements.add(null);
            } else if (t == JsonToken.START_OBJECT || t == JsonToken.START_ARRAY) {
                // Complex element — serialize to JSON string
                elements.add(readTreeAsString(jp));
            } else {
                try {
                    elements.add(readScalar(jp, elementType));
                } catch (IOException | RuntimeException e) {
                    if (!nullIfFails) throw e;
                    failed = true;
                    elements.clear();
                }
            }
        }
        return failed ? null : elements.toArray(new Object[0]);
    }

    private int quickMatch(String[] currentStack, int currentDepth) {
        if (currentDepth >= currentStack.length) return -1;
        Map<String, List<Integer>> depthMap = depthIndex.get(currentDepth);
        if (depthMap == null) return -1;

        List<Integer> candidateIndices = depthMap.get(currentStack[currentDepth]);
        if (candidateIndices == null) return -1;

        for (int idx : candidateIndices) {
            String[] targetPath = fieldPaths[idx];
            boolean isMatch = true;
            for (int i = 0; i < currentDepth; i++) {
                if (!targetPath[i].equals(currentStack[i])) {
                    isMatch = false;
                    break;
                }
            }
            if (isMatch) return idx;
        }
        return -1;
    }

    private Object readScalar(JsonParser jp, LogicalType type) throws IOException {
        return switch (type.getTypeRoot()) {
            case TINYINT -> jp.getByteValue();
            case SMALLINT -> jp.getShortValue();
            case INTEGER -> jp.getIntValue();
            case BIGINT -> jp.getLongValue();
            case FLOAT -> jp.getFloatValue();
            case DOUBLE -> jp.getDoubleValue();
            case DECIMAL -> jp.currentToken().isNumeric() ? jp.getDecimalValue() : new BigDecimal(jp.getText());
            case BOOLEAN -> jp.getBooleanValue();
            case DATE, TIME_WITHOUT_TIME_ZONE, TIMESTAMP_WITHOUT_TIME_ZONE, TIMESTAMP_WITH_LOCAL_TIME_ZONE -> jp
                                    .currentToken()
                            == JsonToken.VALUE_NUMBER_INT
                    ? temporalFromEpoch(type.getTypeRoot(), jp.getLongValue())
                    : temporalFromText(type.getTypeRoot(), jp.getText());
            case VARBINARY, BINARY -> jp.getText().getBytes(StandardCharsets.UTF_8);
            case INTERVAL_YEAR_MONTH -> (int) Period.parse(jp.getText()).toTotalMonths();
            case INTERVAL_DAY_TIME -> Duration.parse(jp.getText()).toMillis();
            default -> jp.getText();
        };
    }

    /**
     * Epoch-or-string temporal conversions shared with PARSE_TIMESTAMP/PARSE_DATE/PARSE_TIME, so
     * temporal columns need no extra UDF calls. Integral numbers are epochs (s/ms/µs/ns
     * auto-detected, epoch-days for DATE, micros past midnight for TIME per Debezium's MicroTime);
     * strings accept ISO-8601 with or without offset, space-separated variants, digit-string
     * epochs, and blank (null). Offset-less timestamps are interpreted as UTC.
     */
    private static Object temporalFromEpoch(LogicalTypeRoot root, long epoch) {
        return switch (root) {
            case DATE -> TemporalConverters.epochDayToLocalDate(epoch);
            case TIME_WITHOUT_TIME_ZONE -> TemporalConverters.microsToTime(epoch);
            case TIMESTAMP_WITHOUT_TIME_ZONE -> TemporalConverters.epochToLocalDateTime(
                    epoch, TemporalConverters.UTC_ZONE_ID);
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE -> TemporalConverters.epochToInstant(epoch);
            default -> throw new IllegalArgumentException("Not an epoch-capable temporal type: " + root);
        };
    }

    /**
     * Rejects integral JSON numbers outside the long range instead of wrapping them
     * (BigIntegerNode.longValue() silently truncates), mirroring the streaming path
     * where getLongValue() throws on the same input.
     */
    private static long epochLong(JsonNode node) {
        if (!node.canConvertToLong()) {
            throw new ArithmeticException("Epoch value " + node.asText() + " out of long range");
        }
        return node.longValue();
    }

    /**
     * Epoch numbers and temporal text convert as usual; everything else (objects,
     * arrays, booleans) would reach temporalFromText as JsonNode.asText()'s empty
     * string and land as a silent blank-input null, so it is rejected — the
     * streaming path and the pre-TemporalConverters DOM both failed on these too.
     */
    private static Object temporalFromNode(LogicalTypeRoot root, JsonNode node) {
        if (node.isIntegralNumber()) {
            return temporalFromEpoch(root, epochLong(node));
        }
        if (node.isTextual()) {
            return temporalFromText(root, node.asText());
        }
        throw new IllegalArgumentException("Cannot convert JSON " + node.getNodeType() + " to " + root);
    }

    private static Object temporalFromText(LogicalTypeRoot root, String text) {
        return switch (root) {
            case DATE -> TemporalConverters.stringToLocalDate(text);
            case TIME_WITHOUT_TIME_ZONE -> TemporalConverters.stringToTime(text);
            case TIMESTAMP_WITHOUT_TIME_ZONE -> TemporalConverters.stringToLocalDateTime(
                    text, TemporalConverters.UTC_ZONE_ID);
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE -> TemporalConverters.stringToInstant(text);
            default -> throw new IllegalArgumentException("Not an epoch-capable temporal type: " + root);
        };
    }

    /**
     * Read the current value (object or array) as a JSON string.
     * Parser is positioned at START_OBJECT or START_ARRAY.
     * Uses mapper.readTree(jp) which consumes the subtree and advances
     * the parser past the matching END_OBJECT/END_ARRAY.
     */
    private String readTreeAsString(JsonParser jp) throws IOException {
        return mapper.readTree(jp).toString();
    }

    /**
     * After consuming a subtree as a DOM node (because it was both a target field
     * and a parent of deeper fields), extract any descendant fields from the node.
     *
     * @param subtree   the parsed DOM subtree
     * @param parentIdx the index of the parent field in fieldPaths
     * @param values    output Row to populate
     * @return number of additional fields found
     */
    private int extractDescendants(JsonNode subtree, int parentIdx, Row values, boolean nullIfFails) {
        int found = 0;
        String[] parentPath = fieldPaths[parentIdx];
        int parentLen = parentPath.length;

        for (int i = 0; i < fieldPaths.length; i++) {
            if (i == parentIdx || values.getField(i) != null) continue;
            String[] candidatePath = fieldPaths[i];

            // Check if this field's path starts with the parent's path
            if (candidatePath.length <= parentLen) continue;
            boolean isChild = true;
            for (int d = 0; d < parentLen; d++) {
                if (!candidatePath[d].equals(parentPath[d])) {
                    isChild = false;
                    break;
                }
            }
            if (!isChild) continue;

            // Navigate from the subtree root using the remaining path segments
            JsonNode cur = subtree;
            for (int d = parentLen; d < candidatePath.length; d++) {
                if (cur == null || cur.isNull()) break;
                cur = cur.get(candidatePath[d]);
            }

            Object value;
            try {
                value = castRecursive(cur, fieldTypes[i]);
            } catch (RuntimeException e) {
                if (!nullIfFails) throw e;
                value = null;
            }
            values.setField(i, value);
            found++;
        }
        return found;
    }

    // ── DOM fallback (only used when ROW/MAP fields are present) ──

    private Row evalDom(String jsonStr, boolean nullIfFails) throws Exception {
        return buildRow(this.mapper.readTree(jsonStr), nullIfFails);
    }

    private Row evalDomBytes(byte[] jsonBytes, boolean nullIfFails) throws Exception {
        return buildRow(this.mapper.readTree(jsonBytes), nullIfFails);
    }

    private Row buildRow(JsonNode root, boolean nullIfFails) {
        final Row result = outRow; // every position is set below, no reset needed
        for (int i = 0; i < fieldTypes.length; i++) {
            Object value;
            try {
                value = extractNode(root, fieldPaths[i], fieldTypes[i]);
            } catch (RuntimeException e) {
                if (!nullIfFails) throw e;
                // A conversion failure only nulls the affected field.
                value = null;
            }
            result.setField(i, value);
        }
        return result;
    }

    private Object extractNode(JsonNode root, String[] path, LogicalType type) {
        JsonNode cur = root;
        for (String seg : path) {
            if (cur == null || cur.isNull()) return null;
            cur = cur.get(seg);
        }
        return castRecursive(cur, type);
    }

    /**
     * Recursively cast a JsonNode to the expected Java type.
     * Used by DOM fallback and by extractDescendants.
     */
    private Object castRecursive(JsonNode node, LogicalType type) {
        if (node == null || node.isNull()) return null;
        return switch (type.getTypeRoot()) {
            case TINYINT -> {
                requireNumber(node);
                int v = node.asInt();
                if (v < Byte.MIN_VALUE || v > Byte.MAX_VALUE)
                    throw new ArithmeticException("Value " + v + " out of TINYINT range");
                yield (byte) v;
            }
            case SMALLINT -> {
                requireNumber(node);
                int v = node.asInt();
                if (v < Short.MIN_VALUE || v > Short.MAX_VALUE)
                    throw new ArithmeticException("Value " + v + " out of SMALLINT range");
                yield (short) v;
            }
            case INTEGER -> {
                requireNumber(node);
                yield node.asInt();
            }
            case BIGINT -> {
                requireNumber(node);
                yield node.longValue();
            }
            case FLOAT -> (float) requireNumber(node).asDouble();
            case DOUBLE -> requireNumber(node).asDouble();
            case DECIMAL -> requireNumber(node).decimalValue();
            case BOOLEAN -> {
                if (!node.isBoolean()) {
                    throw new IllegalArgumentException("Cannot convert JSON " + node.getNodeType() + " to BOOLEAN");
                }
                yield node.asBoolean();
            }
            case DATE,
                    TIME_WITHOUT_TIME_ZONE,
                    TIMESTAMP_WITHOUT_TIME_ZONE,
                    TIMESTAMP_WITH_LOCAL_TIME_ZONE -> temporalFromNode(type.getTypeRoot(), node);
            case VARBINARY, BINARY -> node.asText().getBytes(StandardCharsets.UTF_8);
            case INTERVAL_YEAR_MONTH -> (int) Period.parse(node.asText()).toTotalMonths();
            case INTERVAL_DAY_TIME -> Duration.parse(node.asText()).toMillis();
            case VARCHAR, CHAR -> (node.isObject() || node.isArray()) ? node.toString() : node.asText();
            case ARRAY -> {
                LogicalType el = ((ArrayType) type).getElementType();
                Object[] arr = new Object[node.size()];
                for (int j = 0; j < node.size(); j++) arr[j] = castRecursive(node.get(j), el);
                yield arr;
            }
            case ROW -> {
                RowType rt = (RowType) type;
                Row row = Row.withPositions(rt.getFieldCount());
                List<String> names = rt.getFieldNames();
                for (int j = 0; j < rt.getFieldCount(); j++)
                    row.setField(j, castRecursive(node.get(names.get(j)), rt.getTypeAt(j)));
                yield row;
            }
            case MAP -> {
                MapType mapType = (MapType) type;
                LogicalType keyType = mapType.getKeyType();
                LogicalType valueType = mapType.getValueType();
                if (!node.isObject()) yield null;
                Map<Object, Object> map = new HashMap<>();
                Iterator<Map.Entry<String, JsonNode>> fields = node.fields();
                while (fields.hasNext()) {
                    Map.Entry<String, JsonNode> entry = fields.next();
                    Object key = parseKey(entry.getKey(), keyType);
                    map.put(key, castRecursive(entry.getValue(), valueType));
                }
                yield map;
            }
            default -> node.asText();
        };
    }

    private static JsonNode requireNumber(JsonNode node) {
        if (!node.isNumber()) {
            throw new IllegalArgumentException("Cannot convert JSON " + node.getNodeType() + " to a number");
        }
        return node;
    }

    /**
     * Convert a JSON object key (always a String) to the required type.
     */
    private static Object parseKey(String key, LogicalType keyType) {
        return switch (keyType.getTypeRoot()) {
            case TINYINT -> Byte.valueOf(key);
            case SMALLINT -> Short.valueOf(key);
            case INTEGER -> Integer.valueOf(key);
            case BIGINT -> Long.valueOf(key);
            case FLOAT -> Float.valueOf(key);
            case DOUBLE -> Double.valueOf(key);
            case DECIMAL -> new BigDecimal(key);
            case BOOLEAN -> Boolean.valueOf(key);
            case VARCHAR, CHAR -> key;
            default -> key;
        };
    }
}
