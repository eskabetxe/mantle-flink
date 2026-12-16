package pro.boto.mantle.flink.functions.udtf.jsonparse;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.apache.flink.table.types.logical.ArrayType;
import org.apache.flink.table.types.logical.BooleanType;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.MapType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.VarCharType;
import org.apache.flink.types.Row;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Map;

class JsonParseExecutorTest {
    private static final LogicalType STRING = new VarCharType(Integer.MAX_VALUE);
    private static final LogicalType INT = new IntType();
    private static final LogicalType BOOL = new BooleanType();
    private static final LogicalType ARRAY_STRING = new ArrayType(STRING);
    private static final LogicalType ROW_META =
            RowType.of(new LogicalType[] {STRING, INT}, new String[] {"source", "version"});

    @BeforeEach
    void clearSink() {
        JsonParseExecutorTestSupport.clearSink();
    }

    @Test
    void extractsScalarFields() throws Exception {
        JsonParseExecutor exec = JsonParseExecutorTestSupport.buildExecutor(
                new String[] {"$.id", "$.active"}, new LogicalType[] {STRING, BOOL});
        exec.eval("{\"id\":\"abc\",\"active\":true}");
        Row row = JsonParseExecutorTestSupport.takeRow();
        assertThat(row.getField(0)).isEqualTo("abc");
        assertThat(row.getField(1)).isEqualTo(true);
    }

    @Test
    void extractsArrayOfStrings() throws Exception {
        JsonParseExecutor exec =
                JsonParseExecutorTestSupport.buildExecutor(new String[] {"$.tags"}, new LogicalType[] {ARRAY_STRING});
        exec.eval("{\"tags\":[\"a\",\"b\"]}");
        Row row = JsonParseExecutorTestSupport.takeRow();
        assertThat((Object[]) row.getField(0)).containsExactly("a", "b");
    }

    @Test
    void extractsNestedRow() throws Exception {
        JsonParseExecutor exec =
                JsonParseExecutorTestSupport.buildExecutor(new String[] {"$.meta"}, new LogicalType[] {ROW_META});
        exec.eval("{\"meta\":{\"source\":\"web\",\"version\":2}}");
        Row row = JsonParseExecutorTestSupport.takeRow();
        Row meta = (Row) row.getField(0);
        assertThat(meta.getField(0)).isEqualTo("web");
        assertThat(meta.getField(1)).isEqualTo(2);
    }

    @Test
    void handlesNullsAndMissingFields() throws Exception {
        JsonParseExecutor exec = JsonParseExecutorTestSupport.buildExecutor(
                new String[] {"$.foo", "$.bar"}, new LogicalType[] {STRING, INT});
        exec.eval("{\"foo\":null}");
        Row row = JsonParseExecutorTestSupport.takeRow();
        assertThat(row.getField(0)).isNull();
        assertThat(row.getField(1)).isNull();
    }

    @Test
    void throwsOnMalformedJson() throws Exception {
        JsonParseExecutor exec =
                JsonParseExecutorTestSupport.buildExecutor(new String[] {"$.id"}, new LogicalType[] {STRING});
        assertThatThrownBy(() -> exec.eval("{id:123"))
                .isInstanceOf(JsonParseException.class)
                .hasMessageContaining("Failed to parse JSON");
    }

    @Test
    void extractsMapWithIntKeys() throws Exception {
        LogicalType mapType = new MapType(new IntType(), new VarCharType(Integer.MAX_VALUE));
        JsonParseExecutor exec =
                JsonParseExecutorTestSupport.buildExecutor(new String[] {"$.map"}, new LogicalType[] {mapType});
        exec.eval("{\"map\":{\"1\":\"a\",\"2\":\"b\"}}");
        Row row = JsonParseExecutorTestSupport.takeRow();
        Map<Integer, String> map = (Map<Integer, String>) row.getField(0);
        assertThat(map).containsEntry(1, "a").containsEntry(2, "b");
    }

    @Test
    void extractsMapWithBooleanKeys() throws Exception {
        LogicalType mapType = new MapType(new BooleanType(), new IntType());
        JsonParseExecutor exec =
                JsonParseExecutorTestSupport.buildExecutor(new String[] {"$.map"}, new LogicalType[] {mapType});
        exec.eval("{\"map\":{\"true\":1,\"false\":0}}");
        Row row = JsonParseExecutorTestSupport.takeRow();
        Map<Boolean, Integer> map = (Map<Boolean, Integer>) row.getField(0);
        assertThat(map).containsEntry(true, 1).containsEntry(false, 0);
    }

    @Test
    void extractsMapWithStringKeysAndIntValues() throws Exception {
        LogicalType mapType = new MapType(new VarCharType(Integer.MAX_VALUE), new IntType());
        JsonParseExecutor exec =
                JsonParseExecutorTestSupport.buildExecutor(new String[] {"$.map"}, new LogicalType[] {mapType});
        exec.eval("{\"map\":{\"foo\":1,\"bar\":2}}");
        Row row = JsonParseExecutorTestSupport.takeRow();
        Map<String, Integer> map = (Map<String, Integer>) row.getField(0);
        assertThat(map).containsEntry("foo", 1).containsEntry("bar", 2);
    }
}
