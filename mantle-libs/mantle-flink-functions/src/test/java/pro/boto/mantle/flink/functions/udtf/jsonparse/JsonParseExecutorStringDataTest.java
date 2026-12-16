package pro.boto.mantle.flink.functions.udtf.jsonparse;

import static org.assertj.core.api.Assertions.assertThat;

import org.apache.flink.table.data.StringData;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.MapType;
import org.apache.flink.table.types.logical.VarCharType;
import org.apache.flink.types.Row;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;

/**
 * Guards the StringData dispatch (FLINK-40854-style optimization): SQL STRING
 * arguments must reach the UDTF as internal StringData (raw UTF-8 bytes), never
 * as an external String decoded per record.
 */
class JsonParseExecutorStringDataTest {

    private static final VarCharType STRING = new VarCharType(Integer.MAX_VALUE);

    private static Row evalVia(JsonParseExecutor exec, Object input) throws Exception {
        JsonParseExecutorTestSupport.clearSink();
        if (input instanceof StringData sd) {
            exec.eval(sd);
        } else {
            exec.eval((String) input);
        }
        return JsonParseExecutorTestSupport.takeRow();
    }

    @Test
    @DisplayName("eval(StringData) yields the same row as eval(String) — streaming path")
    void stringDataMatchesString() throws Exception {
        String json = "{\"id\":\"abc\",\"meta\":{\"source\":\"web\",\"n\":2},\"tags\":[\"a\",\"b\"]}";
        LogicalType bigInt = new BigIntType();
        JsonParseExecutor viaString = JsonParseExecutorTestSupport.buildExecutor(
                new String[] {"$.id", "$.meta.source", "$.meta.n"}, new LogicalType[] {STRING, STRING, bigInt});
        Row fromString = evalVia(viaString, json);

        JsonParseExecutor viaStringData = JsonParseExecutorTestSupport.buildExecutor(
                new String[] {"$.id", "$.meta.source", "$.meta.n"}, new LogicalType[] {STRING, STRING, bigInt});
        Row fromStringData = evalVia(viaStringData, StringData.fromString(json));

        assertThat(fromStringData).isEqualTo(fromString);
        assertThat(fromStringData.getField(0)).isEqualTo("abc");
    }

    @Test
    @DisplayName("eval(StringData) drives the DOM fallback path identically")
    void stringDataDomPath() throws Exception {
        String json = "{\"map\":{\"1\":\"a\",\"2\":\"b\"}}";
        LogicalType mapType = new MapType(STRING, STRING);
        JsonParseExecutor exec =
                JsonParseExecutorTestSupport.buildExecutor(new String[] {"$.map"}, new LogicalType[] {mapType});
        Row row = evalVia(exec, StringData.fromString(json));
        assertThat(row.getField(0)).isNotNull();
    }

    @Test
    @DisplayName("no SQL-dispatchable eval(String, ...) overload may exist")
    void noExternalStringEvalOverload() {
        List<String> offenders = new ArrayList<>();
        for (Method m : JsonParseExecutor.class.getMethods()) {
            if (!m.getName().equals("eval")) continue;
            Class<?>[] p = m.getParameterTypes();
            // eval(String, ...) with Flink-dispatchable arity (>1 or varargs) would
            // let codegen pick the external String path and silently re-add the
            // per-record UTF-8 decode.
            if (p.length > 0 && p[0] == String.class && (p.length > 1 || m.isVarArgs())) {
                offenders.add(m.toString());
            }
        }
        assertThat(offenders)
                .as("SQL STRING args must dispatch to eval(StringData, Object...) "
                        + "(see JsonParseDefinition.JsonParseInputTypeStrategy bridgedTo)")
                .isEmpty();
    }
}
