package pro.boto.mantle.flink.functions.udtf.jsonparse;

import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.types.Row;
import org.apache.flink.util.Collector;

import java.lang.reflect.Constructor;
import java.lang.reflect.Method;

/**
 * Shared helper for driving {@link JsonParseExecutor} in plain unit tests, without Flink's runtime
 * lifecycle: builds an executor via reflection, injects a collector that stores the row emitted by
 * the last {@code eval(...)} call in {@link #lastRow} (a volatile write that also keeps the JIT
 * from eliding the call), and initializes transient fields via {@code initTransients()}.
 */
final class JsonParseExecutorTestSupport {

    /** The row emitted by the last {@code eval(...)} call across all executors. */
    static volatile Row lastRow;

    private JsonParseExecutorTestSupport() {}

    static void clearSink() {
        lastRow = null;
    }

    /** The row emitted by the last {@code eval(...)} call, or null if none was emitted. */
    static Row takeRow() {
        return lastRow;
    }

    /**
     * Builds an executor for the given paths and types, with a row-storing collector and
     * initialized transients.
     */
    static JsonParseExecutor buildExecutor(String[] rawPaths, LogicalType[] types) throws Exception {
        String[][] paths = new String[rawPaths.length][];
        for (int i = 0; i < rawPaths.length; i++) {
            String p = rawPaths[i];
            String c = p.startsWith("$.") ? p.substring(2) : p.startsWith("$") ? p.substring(1) : p;
            paths[i] = c.isEmpty() ? new String[0] : c.split("\\.");
        }

        Constructor<JsonParseExecutor> ctor =
                JsonParseExecutor.class.getDeclaredConstructor(LogicalType[].class, String[][].class);
        ctor.setAccessible(true);
        JsonParseExecutor executor = ctor.newInstance(types, paths);

        executor.setCollector(new Collector<Row>() {
            @Override
            public void collect(Row record) {
                lastRow = record;
            }

            @Override
            public void close() {}
        });

        // Initialize transient fields (mapper, factory, stringPool, outRow)
        // via initTransients(), safe to call outside Flink's lifecycle.
        Method init = JsonParseExecutor.class.getDeclaredMethod("initTransients");
        init.setAccessible(true);
        init.invoke(executor);

        return executor;
    }
}
