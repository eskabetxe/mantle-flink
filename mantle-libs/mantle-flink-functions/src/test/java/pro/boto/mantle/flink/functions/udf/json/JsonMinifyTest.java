package pro.boto.mantle.flink.functions.udf.json;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.IntStream;

class JsonMinifyTest {

    private static final int NUM_RECORDS = 1_000_000; // 1M records

    private static JsonMinify udf;

    private void testUdf(String input, String expected, Boolean unstringify) {
        String result = udf.eval(input, unstringify);
        assertThat(result).isEqualTo(expected);
    }

    @BeforeEach
    void tearUp() throws Exception {
        udf = new JsonMinify();
        udf.open(null);
    }

    @AfterEach
    void tearDown() throws Exception {
        udf.close();
    }

    @Test
    void testEmptyJson() {
        String input = "{ }";
        String expected = "{}";
        testUdf(input, expected, true);
    }

    @Test
    void testNormalJson() {
        String input = "{\"name\": \"John\", \"age\": 30, \"city\": \"New York\"}";
        String expected = "{\"name\":\"John\",\"age\":30,\"city\":\"New York\"}";
        testUdf(input, expected, true);
    }

    @Test
    void testStringifyJson() {
        String input = "{\"data\": \"{\\\"nested\\\": \\\"value\\\"}\"}";
        String expected = "{\"data\":{\"nested\":\"value\"}}";
        testUdf(input, expected, true);
    }

    @Test
    void testStringifyJsonWithoutUnstringify() {
        String input = "{\"data\": \"{\\\"nested\\\": \\\"value\\\"}\"}";
        String expected = "{\"data\":\"{\\\"nested\\\": \\\"value\\\"}\"}";
        testUdf(input, expected, false);
    }

    @Test
    void testStringifyJsonWithEmptySpaces() {
        String input = "{\"data\": \"  {\\\"nested\\\": \\\"value\\\"}  \"}";
        String expected = "{\"data\":{\"nested\":\"value\"}}";
        testUdf(input, expected, true);
    }

    @Test
    @Disabled("This is a benchmark test, run it manually")
    void benchmark() {
        runBenchmark(true, true, 3);
        runBenchmark(false, true, 3);
        runBenchmark(true, false, 3);
    }

    private void runBenchmark(boolean unstringify, boolean withStringify, int maxDurationInSeconds) {
        List<String> dataset = new ArrayList<>(NUM_RECORDS);
        IntStream.range(0, NUM_RECORDS).forEach(i -> dataset.add(generateJson(100, withStringify)));

        // Warmup (JIT optimization)
        IntStream.range(0, 10_000).forEach(i -> udf.eval(dataset.get(i), unstringify));

        // Benchmark
        long start = System.nanoTime();
        dataset.forEach(json -> udf.eval(json, unstringify));
        long duration = System.nanoTime() - start;

        var seconds = duration / 1e9;
        System.out.printf(
                "udf(unstringify=%b, withStringify=%b) took: %.2f seconds%n", unstringify, withStringify, seconds);
        assertThat(seconds).isLessThan(Duration.ofSeconds(maxDurationInSeconds).toSeconds());
    }

    private static String generateJson(int deep_levels, boolean withStringify) {
        // generate synthetic nested JSON with embedded stringified JSON
        StringBuilder sb = new StringBuilder("{\"root\":");
        for (int i = 0; i < deep_levels; i++) {
            sb.append("{\"level").append(i).append("\":");
        }

        if (withStringify) {
            sb.append("\"{\\\"deep\\\":123}\"");
        } else {
            sb.append("{\"deep\":123}");
        }

        for (int i = 0; i < deep_levels; i++) {
            sb.append("}");
        }
        sb.append("}");

        return sb.toString();
    }
}
