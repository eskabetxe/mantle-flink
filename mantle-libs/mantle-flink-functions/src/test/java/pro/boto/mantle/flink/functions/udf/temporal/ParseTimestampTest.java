package pro.boto.mantle.flink.functions.udf.temporal;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;

class ParseTimestampTest {

    ParseTimestamp timestampFrom = new ParseTimestamp();

    @Test
    void testFromLong() {
        assertThat(timestampFrom.eval((Long) null)).isNull();
        assertThat(timestampFrom.eval(1741296755L)).isEqualTo(LocalDateTime.of(2025, 3, 6, 21, 32, 35));
        assertThat(timestampFrom.eval(1741296755123L)).isEqualTo(LocalDateTime.of(2025, 3, 6, 21, 32, 35, 123000000));
        assertThat(timestampFrom.eval(1741296755123176L))
                .isEqualTo(LocalDateTime.of(2025, 3, 6, 21, 32, 35, 123176000));
        assertThat(timestampFrom.eval(1741296755123176543L))
                .isEqualTo(LocalDateTime.of(2025, 3, 6, 21, 32, 35, 123176543));
    }

    @Test
    void testFromLongWithZone() {
        assertThat(timestampFrom.eval((Long) null, "America/New_York")).isNull();
        assertThat(timestampFrom.eval(1741296755123L, "America/New_York"))
                .isEqualTo(LocalDateTime.of(2025, 3, 6, 16, 32, 35, 123000000));
    }

    @Test
    void testFromDouble() {
        assertThat(timestampFrom.eval((Double) null)).isNull();
        assertThat(timestampFrom.eval(1741296755123D)).isEqualTo(LocalDateTime.of(2025, 3, 6, 21, 32, 35, 123000000));
    }

    @Test
    void testFromDoubleWithZone() {
        assertThat(timestampFrom.eval((Double) null, "America/New_York")).isNull();
        assertThat(timestampFrom.eval(1741296755123D, "America/New_York"))
                .isEqualTo(LocalDateTime.of(2025, 3, 6, 16, 32, 35, 123000000));
    }

    @Test
    void testFromString() {
        assertThat(timestampFrom.eval((String) null)).isNull();
        assertThat(timestampFrom.eval(" ")).isNull();
        assertThat(timestampFrom.eval("2025-03-06T21:32:35.123Z"))
                .isEqualTo(LocalDateTime.of(2025, 3, 6, 21, 32, 35, 123000000));

        assertThat(timestampFrom.eval("2025-04-23T08:57:18.501331+00:00"))
                .isEqualTo(LocalDateTime.of(2025, 4, 23, 8, 57, 18, 501331000));
        assertThat(timestampFrom.eval("2025-04-23T08:57:18.501331+02:00"))
                .isEqualTo(LocalDateTime.of(2025, 4, 23, 6, 57, 18, 501331000));
        assertThat(timestampFrom.eval("2025-04-23T08:57:18.501331"))
                .isEqualTo(LocalDateTime.of(2025, 4, 23, 8, 57, 18, 501331000));
        assertThat(timestampFrom.eval("2025-04-23 08:57:18.501331"))
                .isEqualTo(LocalDateTime.of(2025, 4, 23, 8, 57, 18, 501331000));
    }

    @Test
    void testFromStringWithZone() {
        assertThat(timestampFrom.eval((String) null, "America/New_York")).isNull();
        assertThat(timestampFrom.eval(" ", "America/New_York")).isNull();
        assertThat(timestampFrom.eval("2025-03-06T21:32:35.123Z", "America/New_York"))
                .isEqualTo(LocalDateTime.of(2025, 3, 6, 16, 32, 35, 123000000));
        assertThat(timestampFrom.eval("2025-03-06 21:32:35.123", "America/New_York"))
                .isEqualTo(LocalDateTime.of(2025, 3, 6, 16, 32, 35, 123000000));
        assertThat(timestampFrom.eval("2025-12-08T05:35:00.000+0000"))
                .isEqualTo(LocalDateTime.of(2025, 12, 8, 5, 35, 0, 0));
    }

    @Test
    void testFromStringWithDifferentPrecision() {
        assertThat(timestampFrom.eval("2025-03-06T21:32:35.1Z"))
                .isEqualTo(LocalDateTime.of(2025, 3, 6, 21, 32, 35, 100000000));

        assertThat(timestampFrom.eval("2025-03-06T21:32:35Z")).isEqualTo(LocalDateTime.of(2025, 3, 6, 21, 32, 35));
        assertThat(timestampFrom.eval("2025-03-06 21:32:35")).isEqualTo(LocalDateTime.of(2025, 3, 6, 21, 32, 35));
        assertThat(timestampFrom.eval("2025-03-06 21:32:35.0Z")).isEqualTo(LocalDateTime.of(2025, 3, 6, 21, 32, 35));
    }

    @Test
    void testFailingToNull() {
        assertThat(timestampFrom.eval("2025-03-06T21:32:3", true)).isNull();
        assertThat(timestampFrom.eval("any text", true)).isNull();
        assertThat(timestampFrom.eval(10_000_000L, true)).isNull();
    }
}
