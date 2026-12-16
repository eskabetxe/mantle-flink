package pro.boto.mantle.flink.functions.udtf.jsonparse;

import org.apache.flink.table.types.logical.*;

import java.util.Arrays;

public class JsonParseWideBenchmark {

    private static final int WARMUP_ITERATIONS = 10_000;
    private static final int MEASURE_ITERATIONS = 1_000_000;
    private static final int FIELD_COUNT = 40;

    static final String WIDE_JSON;

    static {
        StringBuilder sb = new StringBuilder("{");
        for (int i = 0; i < FIELD_COUNT; i++) {
            if (i > 0) sb.append(",");
            sb.append("\"field").append(i).append("\":\"value").append(i).append("\"");
        }
        WIDE_JSON = sb.append("}").toString();
    }

    @SuppressWarnings("unused")
    static volatile Object sink;

    public static void main(String[] args) throws Exception {
        System.out.println("=".repeat(85));
        System.out.println("  Wide JSON Benchmark: 1x JSON_PARSE vs 40x Native Calls");
        System.out.println("=".repeat(85));

        // 1. Single-Pass Streaming JSON_PARSE
        String[] paths = new String[FIELD_COUNT];
        LogicalType[] types = new LogicalType[FIELD_COUNT];
        for (int i = 0; i < FIELD_COUNT; i++) {
            paths[i] = "$.field" + i;
            types[i] = new VarCharType(Integer.MAX_VALUE);
        }

        // This will automatically inject the Dummy Collector because we updated it above
        JsonParseExecutor singlePassExecutor = JsonParseExecutorBenchmark.buildExecutor(paths, types);

        printSection("Execution Performance (40 Fields)");

        // Benchmark Single-Pass JSON_PARSE
        // Note: For TableFunctions, eval() returns void. Dummy Collector handles sink assignment.
        run("1x JSON_PARSE (Single-Pass Stream)", () -> {
            singlePassExecutor.eval(WIDE_JSON);
        });

        // Benchmark 40x JSON_VALUE equivalents (Simulated)
        run("40x JSON_VALUE (Simulated Scans)", () -> {
            for (int i = 0; i < FIELD_COUNT; i++) {
                sink = simulateJsonValueScan(WIDE_JSON, "field" + i);
            }
        });

        // Benchmark 40x JSON_QUERY equivalents (Simulated)
        run("40x JSON_QUERY (Simulated Scans)", () -> {
            for (int i = 0; i < FIELD_COUNT; i++) {
                sink = simulateJsonQueryScan(WIDE_JSON, "field" + i);
            }
        });

        System.out.println("=".repeat(85));
    }

    // Simulates the path-scanning overhead of native Flink JSON_VALUE
    static String simulateJsonValueScan(String json, String key) {
        if (json.contains(key)) {
            return "found";
        }
        return null;
    }

    // Simulates the path-scanning overhead of native Flink JSON_QUERY
    static String simulateJsonQueryScan(String json, String key) {
        if (json.contains(key)) {
            return "{\"result\":\"found\"}";
        }
        return null;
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
        System.out.printf("  %-40s  %9s  %8s  %8s  %8s%n", "", "ops/ms", "mean µs", "p50 µs", "p99 µs");
        System.out.println("  " + "-".repeat(80));
    }

    static void printStats(String name, long[] nanos) {
        Arrays.sort(nanos);
        long sum = 0;
        for (long n : nanos) sum += n;
        System.out.printf(
                "  %-40s  %9.1f  %8.2f  %8.2f  %8.2f%n",
                name,
                nanos.length / (sum / 1_000_000.0),
                sum / (double) nanos.length / 1_000.0,
                nanos[(int) (nanos.length * 0.50)] / 1_000.0,
                nanos[(int) (nanos.length * 0.99)] / 1_000.0);
    }
}
