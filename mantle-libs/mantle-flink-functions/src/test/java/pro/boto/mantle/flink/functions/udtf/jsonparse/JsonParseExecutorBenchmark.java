package pro.boto.mantle.flink.functions.udtf.jsonparse;

import org.apache.flink.table.types.logical.*;

import java.util.Arrays;

/**
 * Streaming-parse benchmark for JSON_PARSE.
 *
 * <p>Parser bake-off (2026-10): Jackson streaming vs a hand-written dsl-json JsonReader
 * prototype of this hot path (scalars + string arrays + subtree skipping, dynamic field
 * config — no generated readers possible). Result on these payload shapes (byte[] input):
 * dsl-json ~tie on flat/wide, up to 1.5x on tiny nested, but 1.4x SLOWER on the realistic
 * trino-shaped 37-field payload (1.72 µs Jackson vs 2.44 µs dsl-json). Below the agreed
 * ≥15–20% consistent-win migration bar → keep Jackson. Re-spike only if payload profiles
 * change to tiny/nested-dominated or a static-schema fast path is ever added.
 *
 * <p>Field-name matching bake-off (2026-10): allocation-free name matching (binary search
 * of length/lex-sorted canonical names over Jackson's getTextCharacters() view, no
 * currentName() String per field) measured 10–35% SLOWER on trino-37 and wide-50 shapes
 * (data-dependent branches beat intrinsified String hash+equals); name String allocation
 * is not the hot cost. Rejected — kept currentName() + stringPool interning.
 *
 * <p>fastjson2 bake-off, re-run vs the FINAL optimized executor (2026-10, byte[] input,
 * best-of-5): fastjson2 ~1.25–1.26x on trino-37 (the realistic shape), 1.4–2.1x on
 * tiny/deep shapes (parser setup dominated), numbers stable across runs. trino-37 sits at
 * the edge of the ≥15–20% bar, but the spike is NOT feature-parity: no temporal columns,
 * no object/array→STRING serialization, no prefix-target (hasDescendants) objects, no DOM
 * fallback — the production semantics that remain to be ported would consume the margin,
 * and fastjson2's deserialization security history adds supply-chain review cost for a
 * ~20% parse-time slice of the job. Verdict: keep Jackson. Re-spike only if a static-schema
 * generated-reader path is ever built (both libs then win big; comparison moot).
 */
public class JsonParseExecutorBenchmark {

    private static final int WARMUP_ITERATIONS = 10_000;
    private static final int MEASURE_ITERATIONS = 1_000_000;

    static final String FLAT_JSON = "{\"eventId\":\"abc-123\",\"userId\":42,\"score\":9.81,\"active\":true}";

    static final String NESTED_JSON = "{\"eventId\":\"abc-123\",\"metadata\":{\"source\":\"web\",\"version\":1},"
            + "\"groups\":[\"admin\",\"user\",\"moderator\"]}";

    static final String DEEP_JSON = "{\"a\":{\"b\":{\"c\":{\"d\":{\"value\":\"found\"}}}}}";

    static final String WIDE_JSON;

    static {
        StringBuilder sb = new StringBuilder("{");
        for (int i = 0; i < 50; i++) {
            if (i > 0) sb.append(",");
            sb.append("\"field").append(i).append("\":\"value").append(i).append("\"");
        }
        WIDE_JSON = sb.append("}").toString();
    }

    // Realistic Trino query-completed event shape
    static final String TRINO_JSON;

    static {
        TRINO_JSON = "{\"eventMetadata\":{\"APP_ID\":\"trino-prod\"},"
                + "\"eventPayload\":{\"context\":{\"user\":\"alice\","
                + "\"groups\":[\"eng\",\"admin\",\"data-platform\"],"
                + "\"catalog\":\"hive\",\"clientTags\":[\"scheduled\",\"etl\"],"
                + "\"clientCapabilities\":[\"PATH\",\"COLUMN_REFERENCE\"],"
                + "\"enabledRoles\":[\"analyst\"],"
                + "\"originalRoles\":[\"analyst\",\"reader\"],"
                + "\"originalUser\":\"alice\",\"principal\":\"alice@company.com\","
                + "\"remoteClientAddress\":\"10.0.1.42\","
                + "\"userAgent\":\"trino-cli/400\","
                + "\"source\":\"trino-cli\",\"timezone\":\"UTC\","
                + "\"serverAddress\":\"trino.internal:8080\","
                + "\"serverVersion\":\"400\",\"environment\":\"production\","
                + "\"queryType\":\"SELECT\",\"retryPolicy\":\"NONE\","
                + "\"resourceGroupId\":[\"global\",\"adhoc\"],"
                + "\"sessionProperties\":\"{}\",\"resourceEstimates\":\"{}\"},"
                + "\"metadata\":{\"queryId\":\"20250101_120000_00001_abcde\","
                + "\"transactionId\":\"tx-abc-123\","
                + "\"query\":\"SELECT * FROM my_table WHERE dt = '2025-01-01'\","
                + "\"queryState\":\"FINISHED\","
                + "\"tables\":[\"hive.db.my_table\"],"
                + "\"routines\":[],\"uri\":\"https://trino.internal/query/1\","
                + "\"plan\":\"- Output ...\",\"jsonPlan\":\"{}\"},"
                + "\"createTime\":\"2025-01-01T12:00:00Z\","
                + "\"executionStartTime\":\"2025-01-01T12:00:01Z\","
                + "\"endTime\":\"2025-01-01T12:00:05Z\","
                + "\"statistics\":\"{\\\"cpuTime\\\":\\\"5s\\\"}\","
                + "\"ioMetadata\":\"{}\","
                + "\"failureInfo\":null,"
                + "\"warnings\":[]}}";
    }

    // ISO shapes the legacy strict parsers accept (no trailing 'Z' for TIMESTAMP fields)
    static final String TS_ISO_JSON = "{\"createdAt\":\"2025-03-06T21:32:35.123\","
            + "\"updatedAt\":\"2025-03-06T21:32:35.123Z\",\"eventDate\":\"2025-03-06\",\"name\":\"abc\"}";

    // Epoch shapes only timestamp_from/date_from could handle before inlining
    static final String TS_EPOCH_JSON =
            "{\"createdAt\":1741296755," + "\"updatedAt\":1741296755123176,\"eventDate\":20158,\"name\":\"abc\"}";

    static final String SQL_SIMPLE =
            "SELECT * FROM LATERAL TABLE(JSON_PARSE(col, '$.eventId' AS id, '$.userId' AS uid RETURNING INT))";
    static final String SQL_COMPLEX =
            "SELECT * FROM LATERAL TABLE(JSON_PARSE(col, '$.eventId' AS id, '$.metadata.source' AS src, "
                    + "'$.metadata.version' AS ver RETURNING INT, '$.groups' AS tags RETURNING ARRAY<STRING>, "
                    + "'$.metadata' AS meta RETURNING ROW<source STRING, version INT>))";
    static final String SQL_MULTI =
            "SELECT T1.x, T2.y FROM t, LATERAL TABLE(JSON_PARSE(a, '$.x' AS x)) AS T1, LATERAL TABLE(JSON_PARSE(b, '$.y' AS y RETURNING INT)) AS T2";
    static final String SQL_NOOP = "SELECT * FROM my_table WHERE x = 1";

    @SuppressWarnings("unused")
    static volatile Object sink;

    public static void main(String[] args) throws Exception {
        System.out.println("=".repeat(80));
        System.out.println("  Benchmark  (warm-up " + WARMUP_ITERATIONS + ", measure " + MEASURE_ITERATIONS + ")");
        System.out.println("=".repeat(80));

        // ── Flat scalars (streaming) ──
        JsonParseExecutor flatStreaming = buildExecutor(
                new String[] {"$.eventId", "$.userId", "$.score", "$.active"},
                new LogicalType[] {varchar(), bigInt(), doubleT(), bool()});

        // ── Wide JSON: early vs late fields (streaming) ──
        JsonParseExecutor wideEarly = buildExecutor(
                new String[] {"$.field0", "$.field1", "$.field2", "$.field3"},
                new LogicalType[] {varchar(), varchar(), varchar(), varchar()});

        JsonParseExecutor wideWorst = buildExecutor(
                new String[] {"$.field46", "$.field47", "$.field48", "$.field49"},
                new LogicalType[] {varchar(), varchar(), varchar(), varchar()});

        // ── Nested scalars (now streaming with optimizations) ──
        JsonParseExecutor nestedStreaming = buildExecutor(
                new String[] {"$.eventId", "$.metadata.source", "$.metadata.version"},
                new LogicalType[] {varchar(), varchar(), bigInt()});

        // ── Nested with arrays (streaming with array support) ──
        JsonParseExecutor nestedWithArrays = buildExecutor(
                new String[] {"$.eventId", "$.metadata.source", "$.metadata.version", "$.groups"},
                new LogicalType[] {varchar(), varchar(), bigInt(), arrayOf(varchar())});

        // ── Deep path (streaming) ──
        JsonParseExecutor deepStreaming =
                buildExecutor(new String[] {"$.a.b.c.d.value"}, new LogicalType[] {varchar()});

        // ── ROW type forces DOM fallback ──
        JsonParseExecutor nestedDom =
                buildExecutor(new String[] {"$.metadata"}, new LogicalType[] {rowOf(varchar(), bigInt())});

        // ── Timestamps: ISO (streaming) ──
        JsonParseExecutor tsIso = buildExecutor(
                new String[] {"$.createdAt", "$.updatedAt", "$.eventDate", "$.name"},
                new LogicalType[] {new TimestampType(6), new LocalZonedTimestampType(6), new DateType(), varchar()});

        // ── Timestamps: epoch (streaming; pre-change this threw JsonParseException) ──
        JsonParseExecutor tsEpoch = buildExecutor(
                new String[] {"$.createdAt", "$.updatedAt", "$.eventDate", "$.name"},
                new LogicalType[] {new TimestampType(6), new LocalZonedTimestampType(6), new DateType(), varchar()});

        // ── Trino-shaped: 30+ fields, mixed scalars + arrays (streaming) ──
        JsonParseExecutor trinoStreaming = buildExecutor(
                new String[] {
                    "$.eventMetadata.APP_ID",
                    "$.eventPayload.context.user",
                    "$.eventPayload.context.groups",
                    "$.eventPayload.context.catalog",
                    "$.eventPayload.context.clientTags",
                    "$.eventPayload.context.clientCapabilities",
                    "$.eventPayload.context.enabledRoles",
                    "$.eventPayload.context.originalRoles",
                    "$.eventPayload.context.originalUser",
                    "$.eventPayload.context.principal",
                    "$.eventPayload.context.remoteClientAddress",
                    "$.eventPayload.context.userAgent",
                    "$.eventPayload.context.source",
                    "$.eventPayload.context.timezone",
                    "$.eventPayload.context.serverAddress",
                    "$.eventPayload.context.serverVersion",
                    "$.eventPayload.context.environment",
                    "$.eventPayload.context.queryType",
                    "$.eventPayload.context.retryPolicy",
                    "$.eventPayload.context.resourceGroupId",
                    "$.eventPayload.context.sessionProperties",
                    "$.eventPayload.context.resourceEstimates",
                    "$.eventPayload.metadata.queryId",
                    "$.eventPayload.metadata.transactionId",
                    "$.eventPayload.metadata.query",
                    "$.eventPayload.metadata.queryState",
                    "$.eventPayload.metadata.tables",
                    "$.eventPayload.metadata.routines",
                    "$.eventPayload.metadata.uri",
                    "$.eventPayload.metadata.plan",
                    "$.eventPayload.metadata.jsonPlan",
                    "$.eventPayload.createTime",
                    "$.eventPayload.executionStartTime",
                    "$.eventPayload.endTime",
                    "$.eventPayload.statistics",
                    "$.eventPayload.ioMetadata",
                    "$.eventPayload.warnings"
                },
                new LogicalType[] {
                    varchar(),
                    varchar(),
                    arrayOf(varchar()),
                    varchar(),
                    arrayOf(varchar()),
                    arrayOf(varchar()),
                    arrayOf(varchar()),
                    arrayOf(varchar()),
                    varchar(),
                    varchar(),
                    varchar(),
                    varchar(),
                    varchar(),
                    varchar(),
                    varchar(),
                    varchar(),
                    varchar(),
                    varchar(),
                    varchar(),
                    arrayOf(varchar()),
                    varchar(),
                    varchar(),
                    varchar(),
                    varchar(),
                    varchar(),
                    varchar(),
                    arrayOf(varchar()),
                    arrayOf(varchar()),
                    varchar(),
                    varchar(),
                    varchar(),
                    varchar(),
                    varchar(),
                    varchar(),
                    varchar(),
                    varchar(),
                    arrayOf(varchar())
                });

        printSection("JsonParseExecutor — eval()");
        // For TableFunctions, eval() returns void; the shared test-support collector stores the
        // last emitted row in JsonParseExecutorTestSupport.lastRow (volatile write keeps the JIT
        // from eliding the call).
        run("flat  4 fields              [STREAM]", () -> flatStreaming.eval(FLAT_JSON));
        run("wide  4/50 early            [STREAM]", () -> wideEarly.eval(WIDE_JSON));
        run("wide  4/50 worst            [STREAM]", () -> wideWorst.eval(WIDE_JSON));
        run("nested 3 scalars            [STREAM]", () -> nestedStreaming.eval(NESTED_JSON));
        run("nested 3 scalars + 1 array  [STREAM]", () -> nestedWithArrays.eval(NESTED_JSON));
        run("deep 4 levels               [STREAM]", () -> deepStreaming.eval(DEEP_JSON));
        run("nested ROW type             [DOM]", () -> nestedDom.eval(NESTED_JSON));
        run("trino 37 fields mixed       [STREAM]", () -> trinoStreaming.eval(TRINO_JSON));
        run("timestamps ISO ts/ltz/date  [STREAM]", () -> tsIso.eval(TS_ISO_JSON));
        run("timestamps epoch ts/ltz/date[STREAM]", () -> {
            try {
                tsEpoch.eval(TS_EPOCH_JSON);
            } catch (Exception e) {
                // pre-change: epoch inputs threw; counted here for comparison
            }
        });
        run("null  input", () -> flatStreaming.eval((String) null));
        run("malformed JSON", () -> {
            try {
                flatStreaming.eval("{bad");
            } catch (Exception expected) {
                // throwing path is part of what we measure
            }
        });

        printSection("SqlPreprocessor — process()");
        // process() still returns String, so we directly assign to sink
        run("simple  SQL (2 triplets)", () -> sink = SqlPreprocessor.process(SQL_SIMPLE));
        run("complex SQL (5 triplets)", () -> sink = SqlPreprocessor.process(SQL_COMPLEX));
        run("multi-call SQL", () -> sink = SqlPreprocessor.process(SQL_MULTI));
        run("no-op SQL", () -> sink = SqlPreprocessor.process(SQL_NOOP));

        System.out.println("\n" + "=".repeat(80));
    }

    static void run(String name, Runnable op) {
        for (int i = 0; i < WARMUP_ITERATIONS; i++) op.run();
        long[] nanos = new long[MEASURE_ITERATIONS];
        for (int i = 0; i < MEASURE_ITERATIONS; i++) {
            long t = System.nanoTime();
            op.run();
            nanos[i] = System.nanoTime() - t;
        }
        printStats(name, nanos);
    }

    static void printSection(String title) {
        System.out.println("\n  ── " + title);
        System.out.printf("  %-42s  %9s  %8s  %8s  %8s  %8s%n", "", "ops/ms", "mean µs", "p50 µs", "p95 µs", "p99 µs");
        System.out.println("  " + "-".repeat(76));
    }

    static void printStats(String name, long[] nanos) {
        Arrays.sort(nanos);
        long sum = 0;
        for (long n : nanos) sum += n;
        System.out.printf(
                "  %-42s  %9.1f  %8.2f  %8.2f  %8.2f  %8.2f%n",
                name,
                nanos.length / (sum / 1_000_000.0),
                sum / (double) nanos.length / 1_000.0,
                nanos[(int) (nanos.length * 0.50)] / 1_000.0,
                nanos[(int) (nanos.length * 0.95)] / 1_000.0,
                nanos[(int) (nanos.length * 0.99)] / 1_000.0);
    }

    /**
     * Builds an executor ready to call eval() without Flink's open() lifecycle; emitted rows land
     * in {@link JsonParseExecutorTestSupport#lastRow}.
     */
    static JsonParseExecutor buildExecutor(String[] rawPaths, LogicalType[] types) throws Exception {
        return JsonParseExecutorTestSupport.buildExecutor(rawPaths, types);
    }

    static LogicalType varchar() {
        return new VarCharType(Integer.MAX_VALUE);
    }

    static LogicalType bigInt() {
        return new BigIntType();
    }

    static LogicalType doubleT() {
        return new DoubleType();
    }

    static LogicalType bool() {
        return new BooleanType();
    }

    static LogicalType arrayOf(LogicalType elementType) {
        return new ArrayType(elementType);
    }

    static LogicalType rowOf(LogicalType... fieldTypes) {
        RowType.RowField[] fields = new RowType.RowField[fieldTypes.length];
        for (int i = 0; i < fieldTypes.length; i++) {
            fields[i] = new RowType.RowField("f" + i, fieldTypes[i]);
        }
        return new RowType(Arrays.asList(fields));
    }
}
