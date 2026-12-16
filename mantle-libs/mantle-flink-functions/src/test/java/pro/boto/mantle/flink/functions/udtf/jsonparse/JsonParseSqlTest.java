package pro.boto.mantle.flink.functions.udtf.jsonparse;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

class JsonParseSqlTest {

    private TableEnvironment tEnv;

    @BeforeEach
    void setUp() {
        TableEnvironment base = TableEnvironment.create(
                EnvironmentSettings.newInstance().inBatchMode().build());

        // Single call — loads module, returns pre-processing wrapper
        tEnv = new JsonParseModule().register(base);
    }

    // ── Helpers ───────────────────────────────────────────────────────────────

    /** Execute SQL (pre-processed automatically) and return the top-level emitted Row. */
    private Row query(String sql) throws Exception {
        try (CloseableIterator<Row> it = tEnv.sqlQuery(sql).execute().collect()) {
            assertThat(it.hasNext()).as("Expected at least one row").isTrue();
            // TableFunctions flatten fields directly into the row, no "root" wrapper needed
            return it.next();
        }
    }

    // =========================================================================
    // Original tests (mapped to TABLE mode)
    // =========================================================================

    @Test
    @DisplayName("Object value extracted as STRING")
    void objectAsString() throws Exception {
        String json = "{\"stats\":{\"cpuTime\":0,\"failedCpuTime\":0}}";
        Row row = query(String.format("SELECT * FROM TABLE(JSON_PARSE('%s', '$.stats' AS stats))", json));
        assertThat(row.getField("stats")).isEqualTo("{\"cpuTime\":0,\"failedCpuTime\":0}");
    }

    @Test
    @DisplayName("Parent object + deeper scalar fields from same subtree")
    void parentAndDescendantFields() throws Exception {
        String json = "{\"info\":{\"errorCode\":{\"code\":47,\"name\":\"NOT_FOUND\",\"type\":\"USER_ERROR\"}}}";
        Row row = query(String.format(
                """
                SELECT * FROM TABLE(JSON_PARSE('%s',
                    '$.info' AS info,
                    '$.info.errorCode.code' AS code,
                    '$.info.errorCode.name' AS err_name,
                    '$.info.errorCode.type' AS err_type
                ))
                """,
                json));

        assertThat(row.getField("info"))
                .isEqualTo("{\"errorCode\":{\"code\":47,\"name\":\"NOT_FOUND\",\"type\":\"USER_ERROR\"}}");
        assertThat(row.getField("code")).isEqualTo("47");
        assertThat(row.getField("err_name")).isEqualTo("NOT_FOUND");
        assertThat(row.getField("err_type")).isEqualTo("USER_ERROR");
    }

    @Test
    @DisplayName("Parent null object — descendants also null")
    void parentNullDescendantsNull() throws Exception {
        Row row = query(
                """
                SELECT * FROM TABLE(JSON_PARSE('{"info":null}',
                    '$.info' AS info,
                    '$.info.code' AS code
                ))
                """);

        assertThat(row.getField("info")).isNull();
        assertThat(row.getField("code")).isNull();
    }

    @Test
    @DisplayName("ARRAY<STRING> with object elements serialized")
    void arrayOfObjectsAsStrings() throws Exception {
        String json = "{\"routines\":[{\"routine\":\"version\",\"auth\":\"svc\"}]}";
        Row row = query(String.format(
                "SELECT * FROM TABLE(JSON_PARSE('%s', '$.routines' AS routines RETURNING ARRAY<STRING>))", json));
        Object[] routines = (Object[]) row.getField("routines");
        assertThat(routines).hasSize(1);
        assertThat(routines[0].toString()).contains("\"routine\":\"version\"");
    }

    @Test
    @DisplayName("Empty object as STRING")
    void emptyObjectAsString() throws Exception {
        Row row = query("SELECT * FROM TABLE(JSON_PARSE('{\"est\":{}}', '$.est' AS est))");
        assertThat(row.getField("est")).isEqualTo("{}");
    }

    @Test
    @DisplayName("Array value extracted as STRING (not ARRAY type)")
    void arrayAsString() throws Exception {
        String json = "{\"inputs\":[\"a\",\"b\"]}";
        Row row = query(String.format("SELECT * FROM TABLE(JSON_PARSE('%s', '$.inputs' AS inputs))", json));
        assertThat(row.getField("inputs")).isEqualTo("[\"a\",\"b\"]");
    }

    @Test
    @DisplayName("Complex JSON: flat + nested object + array fields")
    void testComplexJsonParsing() throws Exception {
        String json =
                "{\"eventId\":\"abc-123\",\"metadata\":{\"source\":\"web\",\"version\":1},\"groups\":[\"admin\",\"user\"]}";
        Row row = query(String.format(
                """
                SELECT * FROM TABLE(JSON_PARSE('%s',
                    '$.eventId' AS id,
                    '$.metadata.source' AS src,
                    '$.metadata.version' AS v RETURNING INT,
                    '$.groups' AS tags RETURNING ARRAY<STRING>
                ))
                """,
                json));

        assertThat(row.getField("id")).isEqualTo("abc-123");
        assertThat(row.getField("src")).isEqualTo("web");
        assertThat(row.getField("v")).isEqualTo(1);
        assertThat((String[]) row.getField("tags")).containsExactly("admin", "user");
    }

    @Test
    @DisplayName("Nested ROW via preprocessor syntax")
    void testNestedRowParsing() throws Exception {
        String json = "{\"metadata\":{\"source\":\"web\",\"version\":2}}";
        Row row = query(String.format(
                """
                SELECT * FROM TABLE(JSON_PARSE('%s',
                    '$.metadata' AS meta RETURNING ROW<source STRING, version INT>
                ))
                """,
                json));

        Row meta = (Row) row.getField("meta");
        assertThat(meta.getField("source")).isEqualTo("web");
        assertThat(meta.getField("version")).isEqualTo(2);
    }

    @Test
    @DisplayName("Nested ROW via raw triplet literals (no preprocessor needed)")
    void testNestedRowParsingWithTriplets() throws Exception {
        String json = "{\"metadata\":{\"source\":\"web\",\"version\":2}}";
        try (CloseableIterator<Row> it = tEnv.sqlQuery(String.format(
                        """
                SELECT * FROM TABLE(JSON_PARSE('%s',
                    '$.metadata|^|meta|^|ROW<source STRING, version INT>'
                ))
                """,
                        json))
                .execute()
                .collect()) {

            assertThat(it.hasNext()).isTrue();
            Row row = it.next();
            Row meta = (Row) row.getField("meta");
            assertThat(meta.getField("source")).isEqualTo("web");
            assertThat(meta.getField("version")).isEqualTo(2);
        }
    }

    // =========================================================================
    // Scalar types
    // =========================================================================

    @Nested
    @DisplayName("Scalar type extraction")
    class ScalarTypes {

        @Test
        @DisplayName("STRING (default, no RETURNING)")
        void string() throws Exception {
            Row row = query("SELECT * FROM TABLE(JSON_PARSE('{\"name\":\"Alice\"}', '$.name' AS name))");
            assertThat(row.getField("name")).isEqualTo("Alice");
        }

        @Test
        @DisplayName("TINYINT")
        void tinyint() throws Exception {
            Row row = query("SELECT * FROM TABLE(JSON_PARSE('{\"val\":42}', '$.val' AS val RETURNING TINYINT))");
            assertThat(row.getField("val")).isEqualTo((byte) 42);
        }

        @Test
        @DisplayName("SMALLINT")
        void smallint() throws Exception {
            Row row = query("SELECT * FROM TABLE(JSON_PARSE('{\"val\":300}', '$.val' AS val RETURNING SMALLINT))");
            assertThat(row.getField("val")).isEqualTo((short) 300);
        }

        @Test
        @DisplayName("INT")
        void intType() throws Exception {
            Row row = query("SELECT * FROM TABLE(JSON_PARSE('{\"age\":30}', '$.age' AS age RETURNING INT))");
            assertThat(row.getField("age")).isEqualTo(30);
        }

        @Test
        @DisplayName("BIGINT")
        void bigint() throws Exception {
            Row row = query("SELECT * FROM TABLE(JSON_PARSE('{\"ts\":1700000000000}', '$.ts' AS ts RETURNING BIGINT))");
            assertThat(row.getField("ts")).isEqualTo(1700000000000L);
        }

        @Test
        @DisplayName("FLOAT")
        void floatType() throws Exception {
            Row row = query("SELECT * FROM TABLE(JSON_PARSE('{\"val\":3.14}', '$.val' AS val RETURNING FLOAT))");
            assertThat((Float) row.getField("val")).isCloseTo(3.14f, org.assertj.core.data.Offset.offset(0.001f));
        }

        @Test
        @DisplayName("DOUBLE")
        void doubleType() throws Exception {
            Row row = query("SELECT * FROM TABLE(JSON_PARSE('{\"score\":9.81}', '$.score' AS score RETURNING DOUBLE))");
            assertThat((Double) row.getField("score")).isCloseTo(9.81, org.assertj.core.data.Offset.offset(0.0001));
        }

        @Test
        @DisplayName("BOOLEAN")
        void booleanType() throws Exception {
            Row row = query(
                    "SELECT * FROM TABLE(JSON_PARSE('{\"active\":true}', '$.active' AS active RETURNING BOOLEAN))");
            assertThat(row.getField("active")).isEqualTo(true);
        }

        @Test
        @DisplayName("CHAR(n)")
        void charType() throws Exception {
            Row row = query("SELECT * FROM TABLE(JSON_PARSE('{\"code\":\"AB\"}', '$.code' AS code RETURNING CHAR(5)))");
            assertThat(row.getField("code").toString().trim()).isEqualTo("AB");
        }

        @Test
        @DisplayName("VARCHAR(n)")
        void varcharType() throws Exception {
            Row row = query(
                    "SELECT * FROM TABLE(JSON_PARSE('{\"name\":\"Alice\"}', '$.name' AS name RETURNING VARCHAR(50)))");
            assertThat(row.getField("name")).isEqualTo("Alice");
        }
    }

    // =========================================================================
    // Null / missing
    // =========================================================================

    @Nested
    @DisplayName("Null and missing field handling")
    class NullHandling {

        @Test
        @DisplayName("Explicit JSON null → Java null")
        void explicitNull() throws Exception {
            Row row = query("SELECT * FROM TABLE(JSON_PARSE('{\"name\":null}', '$.name' AS name))");
            assertThat(row.getField("name")).isNull();
        }

        @Test
        @DisplayName("Missing key → Java null")
        void missingKey() throws Exception {
            Row row = query("SELECT * FROM TABLE(JSON_PARSE('{\"other\":\"value\"}', '$.missing' AS missing))");
            assertThat(row.getField("missing")).isNull();
        }

        @Test
        @DisplayName("Malformed JSON → throws unless null_if_fails")
        void malformedJson() throws Exception {
            // null_if_fails defaults to false, so malformed input must fail the statement.
            assertThatThrownBy(() -> {
                        try (CloseableIterator<Row> it = tEnv.sqlQuery(
                                        """
                                SELECT * FROM TABLE(JSON_PARSE('{bad json', '$.x' AS x))
                                """)
                                .execute()
                                .collect()) {
                            while (it.hasNext()) {
                                it.next();
                            }
                        }
                    })
                    .isInstanceOf(Exception.class) // Usually TableException or RuntimeException
                    .hasStackTraceContaining("Failed to parse JSON.");
        }
    }

    // =========================================================================
    // Nested structures
    // =========================================================================

    @Nested
    @DisplayName("Nested structures")
    class NestedStructures {

        @Test
        @DisplayName("Deeply nested path (3 levels)")
        void deeplyNested() throws Exception {
            Row row = query("SELECT * FROM TABLE(JSON_PARSE('{\"a\":{\"b\":{\"c\":\"deep\"}}}', '$.a.b.c' AS deep))");
            assertThat(row.getField("deep")).isEqualTo("deep");
        }

        @Test
        @DisplayName("ARRAY<INT>")
        void arrayOfInts() throws Exception {
            Row row =
                    query("SELECT * FROM TABLE(JSON_PARSE('{\"ids\":[1,2,3]}', '$.ids' AS ids RETURNING ARRAY<INT>))");
            assertThat((Object[]) row.getField("ids")).containsExactly(1, 2, 3);
        }

        @Test
        @DisplayName("ROW with mixed types")
        void rowWithMixedTypes() throws Exception {
            String json = "{\"info\":{\"name\":\"Bob\",\"score\":42,\"active\":false}}";
            Row row = query(String.format(
                    """
                    SELECT * FROM TABLE(JSON_PARSE('%s',
                        '$.info' AS info RETURNING ROW<name STRING, score INT, active BOOLEAN>
                    ))
                    """,
                    json));
            Row info = (Row) row.getField("info");
            assertThat(info.getField("name")).isEqualTo("Bob");
            assertThat(info.getField("score")).isEqualTo(42);
            assertThat(info.getField("active")).isEqualTo(false);
        }

        @Test
        @DisplayName("Multiple fields in one call")
        void multipleFieldsSingleCall() throws Exception {
            Row row = query(
                    "SELECT * FROM TABLE(JSON_PARSE('{\"a\":\"A\",\"b\":1,\"c\":true}', '$.a' AS fa, '$.b' AS fb RETURNING INT, '$.c' AS fc RETURNING BOOLEAN))");
            assertThat(row.getField("fa")).isEqualTo("A");
            assertThat(row.getField("fb")).isEqualTo(1);
            assertThat(row.getField("fc")).isEqualTo(true);
        }
    }

    // =========================================================================
    // Streaming array support
    // =========================================================================

    @Nested
    @DisplayName("Streaming array extraction")
    class StreamingArrays {

        @Test
        @DisplayName("ARRAY<STRING> alongside scalar fields (streaming path)")
        void arrayWithScalars() throws Exception {
            String json = "{\"name\":\"Alice\",\"tags\":[\"a\",\"b\",\"c\"],\"age\":30}";
            Row row = query(String.format(
                    """
                    SELECT * FROM TABLE(JSON_PARSE('%s',
                        '$.name' AS name,
                        '$.tags' AS tags RETURNING ARRAY<STRING>,
                        '$.age' AS age RETURNING INT
                    ))
                    """,
                    json));

            assertThat(row.getField("name")).isEqualTo("Alice");
            assertThat((Object[]) row.getField("tags")).containsExactly("a", "b", "c");
            assertThat(row.getField("age")).isEqualTo(30);
        }

        @Test
        @DisplayName("ARRAY<INT> streaming")
        void arrayOfIntsStreaming() throws Exception {
            Row row = query(
                    "SELECT * FROM TABLE(JSON_PARSE('{\"ids\":[10,20,30]}', '$.ids' AS ids RETURNING ARRAY<INT>))");
            assertThat((Object[]) row.getField("ids")).containsExactly(10, 20, 30);
        }

        @Test
        @DisplayName("ARRAY<BOOLEAN> streaming")
        void arrayOfBooleans() throws Exception {
            Row row = query(
                    "SELECT * FROM TABLE(JSON_PARSE('{\"flags\":[true,false,true]}', '$.flags' AS flags RETURNING ARRAY<BOOLEAN>))");
            assertThat((Object[]) row.getField("flags")).containsExactly(true, false, true);
        }

        @Test
        @DisplayName("Empty array → empty Object[]")
        void emptyArray() throws Exception {
            Row row = query(
                    "SELECT * FROM TABLE(JSON_PARSE('{\"items\":[]}', '$.items' AS items RETURNING ARRAY<STRING>))");
            assertThat((Object[]) row.getField("items")).isEmpty();
        }

        @Test
        @DisplayName("Array with null elements")
        void arrayWithNulls() throws Exception {
            Row row = query(
                    "SELECT * FROM TABLE(JSON_PARSE('{\"vals\":[\"a\",null,\"c\"]}', '$.vals' AS vals RETURNING ARRAY<STRING>))");
            Object[] vals = (Object[]) row.getField("vals");
            assertThat(vals).hasSize(3);
            assertThat(vals[0]).isEqualTo("a");
            assertThat(vals[1]).isNull();
            assertThat(vals[2]).isEqualTo("c");
        }

        @Test
        @DisplayName("Nested path to array (e.g. $.context.groups)")
        void nestedArray() throws Exception {
            String json = "{\"context\":{\"groups\":[\"admin\",\"user\"],\"name\":\"test\"}}";
            Row row = query(String.format(
                    """
                    SELECT * FROM TABLE(JSON_PARSE('%s',
                        '$.context.groups' AS groups RETURNING ARRAY<STRING>,
                        '$.context.name' AS name
                    ))
                    """,
                    json));

            assertThat((Object[]) row.getField("groups")).containsExactly("admin", "user");
            assertThat(row.getField("name")).isEqualTo("test");
        }

        @Test
        @DisplayName("Multiple arrays in one call")
        void multipleArrays() throws Exception {
            String json = "{\"tags\":[\"x\",\"y\"],\"ids\":[1,2],\"name\":\"z\"}";
            Row row = query(String.format(
                    """
                    SELECT * FROM TABLE(JSON_PARSE('%s',
                        '$.tags' AS tags RETURNING ARRAY<STRING>,
                        '$.ids' AS ids RETURNING ARRAY<INT>,
                        '$.name' AS name
                    ))
                    """,
                    json));

            assertThat((Object[]) row.getField("tags")).containsExactly("x", "y");
            assertThat((Object[]) row.getField("ids")).containsExactly(1, 2);
            assertThat(row.getField("name")).isEqualTo("z");
        }

        @Test
        @DisplayName("Missing array field → null")
        void missingArray() throws Exception {
            Row row =
                    query("SELECT * FROM TABLE(JSON_PARSE('{\"other\":1}', '$.tags' AS tags RETURNING ARRAY<STRING>))");
            assertThat(row.getField("tags")).isNull();
        }
    }

    // =========================================================================
    // Subtree skipping (verifies irrelevant subtrees don't interfere)
    // =========================================================================

    @Nested
    @DisplayName("Subtree skipping correctness")
    class SubtreeSkipping {

        @Test
        @DisplayName("Large irrelevant subtree doesn't affect extraction")
        void irrelevantSubtreeSkipped() throws Exception {
            String json = "{\"target\":\"found\",\"noise\":{\"a\":{\"b\":{\"c\":{\"d\":\"deep\"}}},\"x\":1,\"y\":2}}";
            Row row = query(String.format("SELECT * FROM TABLE(JSON_PARSE('%s', '$.target' AS target))", json));
            assertThat(row.getField("target")).isEqualTo("found");
        }

        @Test
        @DisplayName("Same field name at different depths — picks correct one")
        void sameNameDifferentDepths() throws Exception {
            String json = "{\"name\":\"root-name\",\"info\":{\"name\":\"nested-name\"}}";
            Row row = query(String.format(
                    """
                    SELECT * FROM TABLE(JSON_PARSE('%s',
                        '$.name' AS root_name,
                        '$.info.name' AS nested_name
                    ))
                    """,
                    json));

            assertThat(row.getField("root_name")).isEqualTo("root-name");
            assertThat(row.getField("nested_name")).isEqualTo("nested-name");
        }

        @Test
        @DisplayName("Field after skipped subtree is still found")
        void fieldAfterSkippedSubtree() throws Exception {
            String json = "{\"skip_me\":{\"lots\":\"of\",\"nested\":{\"stuff\":true}},\"want\":\"this\"}";
            Row row = query(String.format("SELECT * FROM TABLE(JSON_PARSE('%s', '$.want' AS want))", json));
            assertThat(row.getField("want")).isEqualTo("this");
        }

        @Test
        @DisplayName("Sibling objects — only relevant subtree entered")
        void siblingObjects() throws Exception {
            String json = "{\"a\":{\"x\":\"ax\"},\"b\":{\"x\":\"bx\"},\"c\":{\"x\":\"cx\"}}";
            Row row = query(String.format("SELECT * FROM TABLE(JSON_PARSE('%s', '$.b.x' AS bx))", json));
            assertThat(row.getField("bx")).isEqualTo("bx");
        }
    }

    // =========================================================================
    // Wide field count (mirrors real Trino use case)
    // =========================================================================

    @Nested
    @DisplayName("Wide extraction (many fields)")
    class WideExtraction {

        @Test
        @DisplayName("20 scalar fields extracted in one call")
        void twentyFields() throws Exception {
            StringBuilder jsonBuilder = new StringBuilder("{");
            StringBuilder sqlFields = new StringBuilder();
            for (int i = 0; i < 20; i++) {
                if (i > 0) {
                    jsonBuilder.append(",");
                    sqlFields.append(",\n");
                }
                jsonBuilder.append("\"f").append(i).append("\":\"v").append(i).append("\"");
                sqlFields.append("'$.f").append(i).append("' AS f").append(i);
            }
            jsonBuilder.append("}");

            String sql = String.format("SELECT * FROM TABLE(JSON_PARSE('%s',\n%s\n))", jsonBuilder, sqlFields);
            Row row = query(sql);

            for (int i = 0; i < 20; i++) {
                assertThat(row.getField("f" + i)).as("field f%d", i).isEqualTo("v" + i);
            }
        }

        @Test
        @DisplayName("Mixed scalars + arrays + nested paths (mini Trino shape)")
        void miniTrinoShape() throws Exception {
            String json = "{\"eventMetadata\":{\"APP_ID\":\"trino\"},"
                    + "\"eventPayload\":{\"context\":{\"user\":\"alice\","
                    + "\"groups\":[\"eng\",\"admin\"],\"catalog\":\"hive\","
                    + "\"clientTags\":[\"tag1\"]},"
                    + "\"metadata\":{\"queryId\":\"q-123\","
                    + "\"queryState\":\"FINISHED\","
                    + "\"tables\":[\"t1\",\"t2\"]},"
                    + "\"endTime\":\"2025-01-01T00:00:00Z\"}}";

            Row row = query(String.format(
                    """
                    SELECT * FROM TABLE(JSON_PARSE('%s',
                        '$.eventMetadata.APP_ID' AS app_id,
                        '$.eventPayload.context.user' AS context_user,
                        '$.eventPayload.context.groups' AS context_groups RETURNING ARRAY<STRING>,
                        '$.eventPayload.context.catalog' AS catalog,
                        '$.eventPayload.context.clientTags' AS client_tags RETURNING ARRAY<STRING>,
                        '$.eventPayload.metadata.queryId' AS query_id,
                        '$.eventPayload.metadata.queryState' AS query_state,
                        '$.eventPayload.metadata.tables' AS metadata_tables RETURNING ARRAY<STRING>,
                        '$.eventPayload.endTime' AS end_time
                    ))
                    """,
                    json));

            assertThat(row.getField("app_id")).isEqualTo("trino");
            assertThat(row.getField("context_user")).isEqualTo("alice");
            assertThat((Object[]) row.getField("context_groups")).containsExactly("eng", "admin");
            assertThat(row.getField("catalog")).isEqualTo("hive");
            assertThat((Object[]) row.getField("client_tags")).containsExactly("tag1");
            assertThat(row.getField("query_id")).isEqualTo("q-123");
            assertThat(row.getField("query_state")).isEqualTo("FINISHED");
            assertThat((Object[]) row.getField("metadata_tables")).containsExactly("t1", "t2");
            assertThat(row.getField("end_time")).isEqualTo("2025-01-01T00:00:00Z");
        }
    }

    // =========================================================================
    // Edge cases & robustness
    // =========================================================================

    @Nested
    @DisplayName("Edge cases")
    class EdgeCases {

        @Test
        @DisplayName("JSON with unicode characters")
        void unicodeValues() throws Exception {
            String json = "{\"name\":\"José García\",\"emoji\":\"\\u2603\"}";
            Row row = query(String.format(
                    """
                    SELECT * FROM TABLE(JSON_PARSE('%s',
                        '$.name' AS name,
                        '$.emoji' AS emoji
                    ))
                    """,
                    json));

            assertThat(row.getField("name")).isEqualTo("José García");
            assertThat(row.getField("emoji")).isEqualTo("☃");
        }

        @Test
        @DisplayName("Numeric string not coerced when type is STRING")
        void numericAsString() throws Exception {
            Row row = query("SELECT * FROM TABLE(JSON_PARSE('{\"code\":\"404\"}', '$.code' AS code))");
            assertThat(row.getField("code")).isEqualTo("404");
        }

        @Test
        @DisplayName("Number extracted as STRING when no RETURNING clause")
        void numberAsDefaultString() throws Exception {
            Row row = query("SELECT * FROM TABLE(JSON_PARSE('{\"num\":42}', '$.num' AS num))");
            assertThat(row.getField("num")).isEqualTo("42");
        }

        @Test
        @DisplayName("Very long string value")
        void longStringValue() throws Exception {
            String longVal = "x".repeat(10_000);
            String json = "{\"big\":\"" + longVal + "\"}";
            Row row = query(String.format("SELECT * FROM TABLE(JSON_PARSE('%s', '$.big' AS big))", json));
            assertThat(row.getField("big")).isEqualTo(longVal);
        }

        @Test
        @DisplayName("Empty JSON object → all fields null")
        void emptyObject() throws Exception {
            Row row = query("SELECT * FROM TABLE(JSON_PARSE('{}', '$.a' AS a, '$.b' AS b RETURNING INT))");
            assertThat(row.getField("a")).isNull();
            assertThat(row.getField("b")).isNull();
        }

        @Test
        @DisplayName("Null JSON input → 0 rows emitted")
        void nullInput() throws Exception {
            try (CloseableIterator<Row> it = tEnv.sqlQuery(
                            "SELECT * FROM TABLE(JSON_PARSE(CAST(NULL AS STRING), '$.x' AS x))")
                    .execute()
                    .collect()) {
                // TableFunction avoids calling collect() on null input
                assertThat(it.hasNext()).isFalse();
            }
        }

        @Test
        @DisplayName("Malformed JSON with null_if_fails=true → row of nulls")
        void malformedJsonNullIfFails() throws Exception {
            Row row = query("SELECT * FROM TABLE(JSON_PARSE('{bad json', '$.x' AS x RETURNING INT, '$.y' AS y, true))");
            assertThat(row.getField("x")).isNull();
            assertThat(row.getField("y")).isNull();
        }

        @Test
        @DisplayName("Malformed JSON with null_if_fails=false → throws")
        void malformedJsonWithFalseFlag() {
            assertThatThrownBy(() -> query("SELECT * FROM TABLE(JSON_PARSE('{bad json', '$.x' AS x, false))"))
                    .isInstanceOf(Exception.class)
                    .hasStackTraceContaining("Failed to parse JSON.");
        }

        @Test
        @DisplayName("Conversion error with null_if_fails=true → only failed field is null")
        void conversionErrorNullIfFails() throws Exception {
            Row row = query(
                    """
                    SELECT * FROM TABLE(JSON_PARSE('{"x":"not-a-number","y":"ok"}',
                        '$.x' AS x RETURNING INT, '$.y' AS y, true))
                    """);
            assertThat(row.getField("x")).isNull();
            assertThat(row.getField("y")).isEqualTo("ok");
        }

        @Test
        @DisplayName("Conversion error with null_if_fails=false → throws")
        void conversionErrorWithFalseFlag() {
            assertThatThrownBy(
                            () -> query(
                                    "SELECT * FROM TABLE(JSON_PARSE('{\"x\":\"not-a-number\"}', '$.x' AS x RETURNING INT, false))"))
                    .isInstanceOf(Exception.class)
                    .hasStackTraceContaining("Failed to parse JSON.");
        }

        @Test
        @DisplayName("Array conversion error with null_if_fails=true → array null, siblings kept")
        void arrayConversionErrorNullIfFails() throws Exception {
            Row row = query(
                    """
                    SELECT * FROM TABLE(JSON_PARSE('{"arr":[1,"bad",2],"y":"ok"}',
                        '$.arr' AS arr RETURNING ARRAY<INT>, '$.y' AS y, true))
                    """);
            assertThat(row.getField("arr")).isNull();
            assertThat(row.getField("y")).isEqualTo("ok");
        }

        @Test
        @DisplayName("DOM fallback conversion error nulls only the failed field")
        void domFallbackConversionErrorNullIfFails() throws Exception {
            Row row = query(
                    """
                    SELECT * FROM TABLE(JSON_PARSE('{"x":"bad","y":"ok","m":{"a":1}}',
                        '$.x' AS x RETURNING INT,
                        '$.y' AS y,
                        '$.m' AS m RETURNING MAP<STRING, INT>,
                        true))
                    """);
            assertThat(row.getField("x")).isNull();
            assertThat(row.getField("y")).isEqualTo("ok");
            Map<?, ?> map = (Map<?, ?>) row.getField("m");
            assertThat(map.get("a")).isEqualTo(1);
        }

        @Test
        @DisplayName("Descendant conversion error nulls only the failed field")
        void descendantConversionErrorNullIfFails() throws Exception {
            Row row = query(
                    """
                    SELECT * FROM TABLE(JSON_PARSE('{"info":{"code":"bad","name":"N"}}',
                        '$.info' AS info,
                        '$.info.code' AS code RETURNING INT,
                        '$.info.name' AS name,
                        true))
                    """);
            assertThat(row.getField("info")).isEqualTo("{\"code\":\"bad\",\"name\":\"N\"}");
            assertThat(row.getField("code")).isNull();
            assertThat(row.getField("name")).isEqualTo("N");
        }

        @Test
        @DisplayName("Dynamic null_if_fails column is evaluated per row")
        void dynamicNullIfFailsColumn() throws Exception {
            List<Row> rows = new ArrayList<>();
            try (CloseableIterator<Row> it = tEnv.sqlQuery(
                            """
                            SELECT p, x FROM (VALUES ('{bad json', true), ('{\"x\":1}', false))
                                AS t(p, flag), LATERAL TABLE(JSON_PARSE(p, '$.x' AS x RETURNING INT, flag))
                            """)
                    .execute()
                    .collect()) {
                while (it.hasNext()) rows.add(it.next());
            }
            assertThat(rows).hasSize(2);
            assertThat(rows).extracting(r -> r.getField("x")).containsExactlyInAnyOrder(null, 1);
        }

        @Test
        @DisplayName("Deeply nested target with irrelevant siblings at each level")
        void deepWithSiblings() throws Exception {
            String json = "{\"a\":{\"noise1\":1,\"b\":{\"noise2\":2,\"c\":{\"noise3\":3,\"target\":\"found\"}}}}";
            Row row = query(String.format("SELECT * FROM TABLE(JSON_PARSE('%s', '$.a.b.c.target' AS target))", json));
            assertThat(row.getField("target")).isEqualTo("found");
        }

        @Test
        @DisplayName("Early termination — fields before target in JSON are found")
        void earlyTermination() throws Exception {
            StringBuilder jsonBuilder = new StringBuilder("{\"target\":\"hit\"");
            for (int i = 0; i < 100; i++) {
                jsonBuilder.append(",\"pad").append(i).append("\":\"x\"");
            }
            jsonBuilder.append("}");

            Row row = query(String.format("SELECT * FROM TABLE(JSON_PARSE('%s', '$.target' AS target))", jsonBuilder));
            assertThat(row.getField("target")).isEqualTo("hit");
        }

        @Test
        @DisplayName("Target fields at end of JSON are still found")
        void fieldsAtEnd() throws Exception {
            StringBuilder jsonBuilder = new StringBuilder("{");
            for (int i = 0; i < 50; i++) {
                jsonBuilder.append("\"pad").append(i).append("\":\"x\",");
            }
            jsonBuilder.append("\"target\":\"found\"}");

            Row row = query(String.format("SELECT * FROM TABLE(JSON_PARSE('%s', '$.target' AS target))", jsonBuilder));
            assertThat(row.getField("target")).isEqualTo("found");
        }

        @Test
        @DisplayName("Boolean false is not confused with null")
        void booleanFalseNotNull() throws Exception {
            Row row = query("SELECT * FROM TABLE(JSON_PARSE('{\"flag\":false}', '$.flag' AS flag RETURNING BOOLEAN))");
            assertThat(row.getField("flag")).isNotNull();
            assertThat(row.getField("flag")).isEqualTo(false);
        }

        @Test
        @DisplayName("Integer zero is not confused with null")
        void intZeroNotNull() throws Exception {
            Row row = query("SELECT * FROM TABLE(JSON_PARSE('{\"count\":0}', '$.count' AS count RETURNING INT))");
            assertThat(row.getField("count")).isNotNull();
            assertThat(row.getField("count")).isEqualTo(0);
        }
    }

    // =========================================================================
    // SqlPreprocessor edge cases
    // =========================================================================

    @Nested
    @DisplayName("SqlPreprocessor edge cases")
    class PreProcessorEdgeCases {

        @Test
        @DisplayName("Case-insensitive function name matching")
        void caseInsensitive() throws Exception {
            Row row = query("SELECT * FROM TABLE(json_parse('{\"x\":1}', '$.x' AS x RETURNING INT))");
            assertThat(row.getField("x")).isEqualTo(1);
        }

        // Pure string-transformation cases live in SqlPreprocessorTest; this nested class keeps
        // only the preprocessor behaviour that must be asserted end-to-end through
        // the pipeline's real SQL execution.
    }

    @Nested
    @DisplayName("DECIMAL type extraction")
    class DecimalTypes {
        @Test
        @DisplayName("DECIMAL extraction")
        void decimalExtraction() throws Exception {
            String json = "{\"load\":10.3995391296169973}";
            Row row = query(
                    String.format("SELECT * FROM TABLE(JSON_PARSE('%s', '$.load' AS load RETURNING DECIMAL))", json));
            BigDecimal load = row.getFieldAs("load");
            assertThat(load).isEqualByComparingTo(new BigDecimal("10"));
        }

        @Test
        @DisplayName("DECIMAL(p,s) extraction")
        void decimalWithPrecisionAndScaleExtraction() throws Exception {
            String json = "{\"load\":0.3995391296169973}";
            Row row = query(String.format(
                    "SELECT * FROM TABLE(JSON_PARSE('%s', '$.load' AS load RETURNING DECIMAL(20, 18)))", json));
            BigDecimal load = row.getFieldAs("load");
            assertThat(load).isEqualByComparingTo(new BigDecimal("0.3995391296169973"));
        }

        @Test
        @DisplayName("DECIMAL(p,s) extraction with cut")
        void decimalWithPrecisionAndScaleExtractionWithCut() throws Exception {
            String json = "{\"load\":0.3995391296169973}";
            Row row = query(String.format(
                    "SELECT * FROM TABLE(JSON_PARSE('%s', '$.load' AS load RETURNING DECIMAL(11, 10)))", json));
            BigDecimal load = row.getFieldAs("load");
            assertThat(load).isEqualByComparingTo(new BigDecimal("0.3995391296"));
        }

        @Test
        @DisplayName("DECIMAL(p,s) extraction with round")
        void decimalWithPrecisionAndScaleExtractionWithRound() throws Exception {
            String json = "{\"load\":0.3995391296169973}";
            Row row = query(String.format(
                    "SELECT * FROM TABLE(JSON_PARSE('%s', '$.load' AS load RETURNING DECIMAL(11, 9)))", json));
            BigDecimal load = row.getFieldAs("load");
            assertThat(load).isEqualByComparingTo(new BigDecimal("0.399539130"));
        }

        @Test
        @DisplayName("DECIMAL(p,s) extraction simple value")
        void decimalWithPrecisionAndScaleExtractionSimpleValue() throws Exception {
            String json = "{\"load\":0.0}";
            Row row = query(String.format(
                    "SELECT * FROM TABLE(JSON_PARSE('%s', '$.load' AS load RETURNING DECIMAL(10, 5)))", json));
            BigDecimal load = row.getFieldAs("load");
            assertThat(load).isEqualByComparingTo(new BigDecimal("0.0"));
        }
    }

    // =========================================================================
    // Date and time types
    // =========================================================================

    @Nested
    @DisplayName("Date and time type extraction")
    class DateTimeTypes {

        @Test
        @DisplayName("DATE")
        void dateType() throws Exception {
            Row row = query("SELECT * FROM TABLE(JSON_PARSE('{\"d\":\"2024-06-15\"}', '$.d' AS d RETURNING DATE))");
            assertThat(row.getField("d")).isEqualTo(LocalDate.of(2024, 6, 15));
        }

        @Test
        @DisplayName("TIME")
        void timeType() throws Exception {
            Row row = query("SELECT * FROM TABLE(JSON_PARSE('{\"t\":\"10:15:30\"}', '$.t' AS t RETURNING TIME))");
            assertThat(row.getField("t")).isEqualTo(LocalTime.of(10, 15, 30));
        }

        @Test
        @DisplayName("TIME from numeric micros past midnight (Debezium MicroTime)")
        void timeNumericMicrosType() throws Exception {
            Row row = query("SELECT * FROM TABLE(JSON_PARSE('{\"t\":49140000000}', '$.t' AS t RETURNING TIME))");
            assertThat(row.getField("t")).isEqualTo(LocalTime.of(13, 39));
        }

        @Test
        @DisplayName("TIMESTAMP")
        void timestampType() throws Exception {
            Row row = query(
                    "SELECT * FROM TABLE(JSON_PARSE('{\"ts\":\"2024-06-15T10:15:30\"}', '$.ts' AS ts RETURNING TIMESTAMP))");
            assertThat(row.getField("ts")).isEqualTo(LocalDateTime.of(2024, 6, 15, 10, 15, 30));
        }

        @Test
        @DisplayName("TIMESTAMP_LTZ")
        void timestampLtzType() throws Exception {
            Row row = query(
                    "SELECT * FROM TABLE(JSON_PARSE('{\"ts\":\"2024-06-15T10:15:30Z\"}', '$.ts' AS ts RETURNING TIMESTAMP_LTZ))");
            assertThat(row.getField("ts")).isEqualTo(Instant.parse("2024-06-15T10:15:30Z"));
        }
    }

    // =========================================================================
    // Binary types
    // =========================================================================

    @Nested
    @DisplayName("Binary type extraction")
    class BinaryTypes {

        @Test
        @DisplayName("BYTES from string value")
        void bytesType() throws Exception {
            Row row = query("SELECT * FROM TABLE(JSON_PARSE('{\"b\":\"hello\"}', '$.b' AS b RETURNING BYTES))");
            assertThat((byte[]) row.getField("b")).isEqualTo("hello".getBytes(StandardCharsets.UTF_8));
        }

        @Test
        @DisplayName("BINARY(n) from string value")
        void binaryType() throws Exception {
            Row row = query("SELECT * FROM TABLE(JSON_PARSE('{\"b\":\"hi\"}', '$.b' AS b RETURNING BINARY(10)))");
            byte[] result = (byte[]) row.getField("b");
            assertThat(result).startsWith("hi".getBytes(StandardCharsets.UTF_8));
        }

        @Test
        @DisplayName("VARBINARY(n) from string value")
        void varbinaryType() throws Exception {
            Row row = query("SELECT * FROM TABLE(JSON_PARSE('{\"b\":\"test\"}', '$.b' AS b RETURNING VARBINARY(100)))");
            assertThat((byte[]) row.getField("b")).isEqualTo("test".getBytes(StandardCharsets.UTF_8));
        }
    }

    // =========================================================================
    // MAP type extractions
    // =========================================================================

    @Nested
    @DisplayName("MAP type extraction")
    class MapTypes {

        @Test
        @DisplayName("MAP<STRING, INT> extraction")
        void mapStringIntExtraction() throws Exception {
            String json = "{\"scores\":{\"alice\":10,\"bob\":20}}";
            Row row = query(String.format(
                    "SELECT * FROM TABLE(JSON_PARSE('%s', '$.scores' AS scores RETURNING MAP<STRING, INT>))", json));
            @SuppressWarnings("unchecked")
            Map<String, Integer> scores = (Map<String, Integer>) row.getField("scores");
            assertThat(scores).containsEntry("alice", 10).containsEntry("bob", 20);
        }

        @Test
        @DisplayName("MAP<INT, STRING> extraction")
        void mapIntStringExtraction() throws Exception {
            String json = "{\"labels\":{\"1\":\"foo\",\"2\":\"bar\"}}";
            Row row = query(String.format(
                    "SELECT * FROM TABLE(JSON_PARSE('%s', '$.labels' AS labels RETURNING MAP<INT, STRING>))", json));
            @SuppressWarnings("unchecked")
            Map<Integer, String> labels = (Map<Integer, String>) row.getField("labels");
            assertThat(labels).containsEntry(1, "foo").containsEntry(2, "bar");
        }

        @Test
        @DisplayName("MAP<BOOLEAN, INT> extraction")
        void mapBooleanIntExtraction() throws Exception {
            String json = "{\"flags\":{\"true\":1,\"false\":0}}";
            Row row = query(String.format(
                    "SELECT * FROM TABLE(JSON_PARSE('%s', '$.flags' AS flags RETURNING MAP<BOOLEAN, INT>))", json));
            @SuppressWarnings("unchecked")
            Map<Boolean, Integer> flags = (Map<Boolean, Integer>) row.getField("flags");
            assertThat(flags).containsEntry(true, 1).containsEntry(false, 0);
        }
    }

    // =========================================================================
    // Cross-record behavior and DOM-path hardening
    // =========================================================================

    @Test
    @DisplayName("Multiple records through one executor keep distinct values (Row reuse)")
    void multiRecordRowReuse() throws Exception {
        // JsonParseExecutor collects a single reused Row instance per invocation;
        // the generated table-function collector must copy each row synchronously,
        // otherwise consecutive records alias and values silently corrupt.
        String sql = "SELECT s.i, p.v FROM (VALUES (1, '{\"v\":111}'), (2, '{\"v\":222}'), (3, '{\"v\":333}'))"
                + " AS s(i, payload), LATERAL TABLE(JSON_PARSE(s.payload, '$.v' AS v RETURNING INT)) AS p";
        List<String> pairs = new ArrayList<>();
        try (CloseableIterator<Row> it = tEnv.sqlQuery(sql).execute().collect()) {
            while (it.hasNext()) {
                Row r = it.next();
                pairs.add(r.getField("i") + ":" + r.getField("v"));
            }
        }
        assertThat(pairs).containsExactly("1:111", "2:222", "3:333");
    }

    @Test
    @DisplayName("DOM path rejects epoch numbers outside the long range (no silent wrap)")
    void domEpochOutOfRangeRejected() {
        // The ROW field forces the DOM path; the epoch number exceeds long, where
        // BigIntegerNode.longValue() would wrap to 0 -> 1970-01-01. Must throw instead,
        // like the streaming path does via getLongValue().
        String json = "{\"meta\":{\"a\":1},\"d\":18446744073709551616}";
        assertThatThrownBy(() -> query(String.format(
                        "SELECT * FROM TABLE(JSON_PARSE('%s',"
                                + " '$.meta' AS meta RETURNING ROW<a INT>, '$.d' AS d RETURNING DATE))",
                        json)))
                .hasStackTraceContaining("out of long range");
    }

    @Test
    @DisplayName("DOM path rejects non-textual, non-integral temporal nodes (no silent null)")
    void domTemporalContainerRejected() {
        // The ROW field forces the DOM path; the TIMESTAMP value is an object, whose
        // JsonNode.asText() is "" and would land as a blank-input null where the
        // streaming path (and main's DOM) fail the conversion instead.
        String json = "{\"meta\":{\"a\":1},\"t\":{}}";
        assertThatThrownBy(() -> query(String.format(
                        "SELECT * FROM TABLE(JSON_PARSE('%s',"
                                + " '$.meta' AS meta RETURNING ROW<a INT>, '$.t' AS t RETURNING TIMESTAMP(6)))",
                        json)))
                .hasStackTraceContaining("Cannot convert JSON OBJECT");
    }
}
