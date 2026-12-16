package pro.boto.mantle.flink.functions.udtf.jsonparse;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import pro.boto.mantle.flink.functions.udf.temporal.ParseDate;
import pro.boto.mantle.flink.functions.udf.temporal.ParseTimestamp;

import org.apache.flink.table.types.logical.ArrayType;
import org.apache.flink.table.types.logical.DateType;
import org.apache.flink.table.types.logical.LocalZonedTimestampType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimeType;
import org.apache.flink.table.types.logical.TimestampType;
import org.apache.flink.table.types.logical.VarCharType;
import org.apache.flink.types.Row;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;

/**
 * Temporal field handling in JSON_PARSE: epoch/ISO semantics must match the
 * PARSE_TIMESTAMP / PARSE_DATE / PARSE_TIME UDFs so that no extra UDF call is needed.
 */
class JsonParseExecutorTemporalTest {

    private static final LogicalType STRING = new VarCharType(Integer.MAX_VALUE);
    private static final LogicalType TS = new TimestampType(6);
    private static final LogicalType TS_LTZ = new LocalZonedTimestampType(6);
    private static final LogicalType DATE = new DateType();
    private static final LogicalType TIME = new TimeType();

    private static final ParseTimestamp PARSE_TIMESTAMP = new ParseTimestamp();
    private static final ParseDate PARSE_DATE = new ParseDate();

    @BeforeEach
    void clearSink() {
        JsonParseExecutorTestSupport.clearSink();
    }

    // ── TIMESTAMP (streaming) ──

    @Test
    void timestampEpochUnitsMatchParseTimestamp() throws Exception {
        JsonParseExecutor exec = JsonParseExecutorTestSupport.buildExecutor(
                new String[] {"$.a", "$.b", "$.c", "$.d"}, new LogicalType[] {TS, TS, TS, TS});
        exec.eval("{\"a\":1741296755,\"b\":1741296755123,\"c\":1741296755123176,\"d\":1741296755123176543}");
        Row row = JsonParseExecutorTestSupport.takeRow();
        assertThat(row.getField(0)).isEqualTo(PARSE_TIMESTAMP.eval(1741296755L));
        assertThat(row.getField(1)).isEqualTo(PARSE_TIMESTAMP.eval(1741296755123L));
        assertThat(row.getField(2)).isEqualTo(PARSE_TIMESTAMP.eval(1741296755123176L));
        assertThat(row.getField(3)).isEqualTo(PARSE_TIMESTAMP.eval(1741296755123176543L));
    }

    @Test
    void timestampEpochDigitStringMatchesParseTimestamp() throws Exception {
        JsonParseExecutor exec =
                JsonParseExecutorTestSupport.buildExecutor(new String[] {"$.t"}, new LogicalType[] {TS});
        exec.eval("{\"t\":\"1741296755123\"}");
        assertThat(JsonParseExecutorTestSupport.takeRow().getField(0)).isEqualTo(PARSE_TIMESTAMP.eval("1741296755123"));
    }

    @Test
    void timestampIsoVariantsMatchParseTimestamp() throws Exception {
        JsonParseExecutor exec = JsonParseExecutorTestSupport.buildExecutor(
                new String[] {"$.a", "$.b", "$.c", "$.d", "$.e"}, new LogicalType[] {TS, TS, TS, TS, TS});
        exec.eval("{\"a\":\"2025-03-06T21:32:35.123\","
                + "\"b\":\"2025-03-06T21:32:35.123Z\","
                + "\"c\":\"2025-04-23T08:57:18.501331+02:00\","
                + "\"d\":\"2025-12-08T05:35:00.000+0000\","
                + "\"e\":\"2025-03-06 21:32:35.123\"}");
        Row row = JsonParseExecutorTestSupport.takeRow();
        assertThat(row.getField(0)).isEqualTo(LocalDateTime.of(2025, 3, 6, 21, 32, 35, 123000000));
        assertThat(row.getField(1)).isEqualTo(PARSE_TIMESTAMP.eval("2025-03-06T21:32:35.123Z"));
        assertThat(row.getField(2)).isEqualTo(PARSE_TIMESTAMP.eval("2025-04-23T08:57:18.501331+02:00"));
        assertThat(row.getField(3)).isEqualTo(PARSE_TIMESTAMP.eval("2025-12-08T05:35:00.000+0000"));
        assertThat(row.getField(4)).isEqualTo(PARSE_TIMESTAMP.eval("2025-03-06 21:32:35.123"));
    }

    @Test
    void timestampTrailingZNowAccepted() throws Exception {
        // pre-change this threw: LocalDateTime.parse cannot handle the trailing 'Z'
        JsonParseExecutor exec =
                JsonParseExecutorTestSupport.buildExecutor(new String[] {"$.t"}, new LogicalType[] {TS});
        exec.eval("{\"t\":\"2024-06-15T10:15:30Z\"}");
        assertThat(JsonParseExecutorTestSupport.takeRow().getField(0))
                .isEqualTo(LocalDateTime.of(2024, 6, 15, 10, 15, 30));
    }

    @Test
    void timestampBlankIsNull() throws Exception {
        JsonParseExecutor exec =
                JsonParseExecutorTestSupport.buildExecutor(new String[] {"$.t"}, new LogicalType[] {TS});
        exec.eval("{\"t\":\"  \"}");
        assertThat(JsonParseExecutorTestSupport.takeRow().getField(0)).isNull();
    }

    @Test
    void timestampGarbageThrows() throws Exception {
        JsonParseExecutor exec =
                JsonParseExecutorTestSupport.buildExecutor(new String[] {"$.t"}, new LogicalType[] {TS});
        assertThatThrownBy(() -> exec.eval("{\"t\":\"not-a-date\"}")).isInstanceOf(JsonParseException.class);
    }

    @Test
    void timestampEpochTooSmallThrows() throws Exception {
        JsonParseExecutor exec =
                JsonParseExecutorTestSupport.buildExecutor(new String[] {"$.t"}, new LogicalType[] {TS});
        assertThatThrownBy(() -> exec.eval("{\"t\":123}")).isInstanceOf(JsonParseException.class);
    }

    // ── TIMESTAMP_LTZ (streaming) ──

    @Test
    void timestampLtzEpochAndIsoYieldInstant() throws Exception {
        JsonParseExecutor exec = JsonParseExecutorTestSupport.buildExecutor(
                new String[] {"$.a", "$.b", "$.c", "$.d"}, new LogicalType[] {TS_LTZ, TS_LTZ, TS_LTZ, TS_LTZ});
        exec.eval("{\"a\":1741296755123,"
                + "\"b\":\"1741296755123\","
                + "\"c\":\"2024-06-15T10:15:30Z\","
                + "\"d\":\"2024-06-15T12:15:30+02:00\"}");
        Row row = JsonParseExecutorTestSupport.takeRow();
        Instant expected = Instant.ofEpochMilli(1741296755123L);
        assertThat(row.getField(0)).isEqualTo(expected);
        assertThat(row.getField(1)).isEqualTo(expected);
        assertThat(row.getField(2)).isEqualTo(Instant.parse("2024-06-15T10:15:30Z"));
        assertThat(row.getField(3)).isEqualTo(Instant.parse("2024-06-15T10:15:30Z"));
    }

    @Test
    void timestampLtzOffsetlessReadAsUtc() throws Exception {
        JsonParseExecutor exec =
                JsonParseExecutorTestSupport.buildExecutor(new String[] {"$.t"}, new LogicalType[] {TS_LTZ});
        exec.eval("{\"t\":\"2024-06-15 10:15:30\"}");
        assertThat(JsonParseExecutorTestSupport.takeRow().getField(0)).isEqualTo(Instant.parse("2024-06-15T10:15:30Z"));
    }

    // ── DATE (streaming) ──

    @Test
    void dateEpochDaysAndIsoMatchParseDate() throws Exception {
        JsonParseExecutor exec = JsonParseExecutorTestSupport.buildExecutor(
                new String[] {"$.a", "$.b", "$.c"}, new LogicalType[] {DATE, DATE, DATE});
        exec.eval("{\"a\":20565,\"b\":\"2026-04-22\",\"c\":\"  \"}");
        Row row = JsonParseExecutorTestSupport.takeRow();
        assertThat(row.getField(0)).isEqualTo(PARSE_DATE.eval(20565));
        assertThat(row.getField(1)).isEqualTo(LocalDate.of(2026, 4, 22));
        assertThat(row.getField(2)).isNull();
    }

    @Test
    void timeStaysStrictParse() throws Exception {
        JsonParseExecutor exec =
                JsonParseExecutorTestSupport.buildExecutor(new String[] {"$.t"}, new LogicalType[] {TIME});
        exec.eval("{\"t\":\"10:15:30\"}");
        assertThat(JsonParseExecutorTestSupport.takeRow().getField(0)).isEqualTo(LocalTime.of(10, 15, 30));
    }

    @Test
    void timeNumericAndDigitStringAreMicrosPastMidnight() throws Exception {
        // Debezium emits TIME columns as micros past midnight (io.debezium.time.MicroTime)
        JsonParseExecutor exec = JsonParseExecutorTestSupport.buildExecutor(
                new String[] {"$.a", "$.b", "$.c"}, new LogicalType[] {TIME, TIME, TIME});
        exec.eval("{\"a\":49140000000,\"b\":14400000000,\"c\":\"56940000000\"}");
        Row row = JsonParseExecutorTestSupport.takeRow();
        assertThat(row.getField(0)).isEqualTo(LocalTime.of(13, 39));
        assertThat(row.getField(1)).isEqualTo(LocalTime.of(4, 0));
        assertThat(row.getField(2)).isEqualTo(LocalTime.of(15, 49));
    }

    @Test
    void timeOutOfRangeThrows() throws Exception {
        JsonParseExecutor exec =
                JsonParseExecutorTestSupport.buildExecutor(new String[] {"$.t"}, new LogicalType[] {TIME});
        assertThatThrownBy(() -> exec.eval("{\"t\":86400000000}")).isInstanceOf(JsonParseException.class);
    }

    // ── arrays of timestamps (streaming) ──

    @Test
    void arrayTimestampsMixedEpochAndIso() throws Exception {
        JsonParseExecutor exec = JsonParseExecutorTestSupport.buildExecutor(
                new String[] {"$.ts"}, new LogicalType[] {new ArrayType(TS)});
        exec.eval("{\"ts\":[1741296755,\"2025-03-06T21:32:35\",\"  \",null]}");
        Object[] arr = (Object[]) JsonParseExecutorTestSupport.takeRow().getField(0);
        assertThat(arr)
                .containsExactly(
                        PARSE_TIMESTAMP.eval(1741296755L), LocalDateTime.of(2025, 3, 6, 21, 32, 35), null, null);
    }

    // ── DOM fallback path (ROW field forces DOM) ──

    @Test
    void domPathHandlesEpochAndIso() throws Exception {
        RowType rowType = RowType.of(new LogicalType[] {STRING}, new String[] {"k"});
        JsonParseExecutor exec = JsonParseExecutorTestSupport.buildExecutor(
                new String[] {"$.meta", "$.t", "$.tsl", "$.d"}, new LogicalType[] {rowType, TS, TS_LTZ, DATE});
        exec.eval("{\"meta\":{\"k\":\"v\"},\"t\":1741296755123,\"tsl\":\"2024-06-15T10:15:30Z\",\"d\":\"2026-04-22\"}");
        Row row = JsonParseExecutorTestSupport.takeRow();
        assertThat(((Row) row.getField(0)).getField(0)).isEqualTo("v");
        assertThat(row.getField(1)).isEqualTo(PARSE_TIMESTAMP.eval(1741296755123L));
        assertThat(row.getField(2)).isEqualTo(Instant.parse("2024-06-15T10:15:30Z"));
        assertThat(row.getField(3)).isEqualTo(LocalDate.of(2026, 4, 22));
    }

    @Test
    void domPathHandlesTimeMicrosAndIso() throws Exception {
        RowType rowType = RowType.of(new LogicalType[] {STRING}, new String[] {"k"});
        JsonParseExecutor exec = JsonParseExecutorTestSupport.buildExecutor(
                new String[] {"$.meta", "$.t1", "$.t2"}, new LogicalType[] {rowType, TIME, TIME});
        exec.eval("{\"meta\":{\"k\":\"v\"},\"t1\":49140000000,\"t2\":\"15:49:00\"}");
        Row row = JsonParseExecutorTestSupport.takeRow();
        assertThat(((Row) row.getField(0)).getField(0)).isEqualTo("v");
        assertThat(row.getField(1)).isEqualTo(LocalTime.of(13, 39));
        assertThat(row.getField(2)).isEqualTo(LocalTime.of(15, 49));
    }

    // ── descendants (parent object + deeper timestamp fields) ──

    @Test
    void descendantTimestampsUseSameSemantics() throws Exception {
        JsonParseExecutor exec = JsonParseExecutorTestSupport.buildExecutor(
                new String[] {"$.info", "$.info.createdAt", "$.info.endEpoch"}, new LogicalType[] {STRING, TS, TS});
        exec.eval("{\"info\":{\"createdAt\":\"2025-03-06 21:32:35\",\"endEpoch\":1741296755,\"x\":1}}");
        Row row = JsonParseExecutorTestSupport.takeRow();
        assertThat(row.getField(0))
                .isEqualTo("{\"createdAt\":\"2025-03-06 21:32:35\",\"endEpoch\":1741296755,\"x\":1}");
        assertThat(row.getField(1)).isEqualTo(PARSE_TIMESTAMP.eval("2025-03-06 21:32:35"));
        assertThat(row.getField(2)).isEqualTo(PARSE_TIMESTAMP.eval(1741296755L));
    }
}
