package pro.boto.mantle.flink.functions.udf.temporal;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

import java.time.LocalDate;

class ParseDateTest {
    ParseDate dateFrom = new ParseDate();

    @Test
    void testFromInt() {
        assertThat(dateFrom.eval((Long) null)).isNull();
        assertThat(dateFrom.eval(20565)).isEqualTo(LocalDate.of(2026, 4, 22));
    }

    @Test
    void testFromLong() {
        assertThat(dateFrom.eval((Integer) null)).isNull();
        assertThat(dateFrom.eval(20565L)).isEqualTo(LocalDate.of(2026, 4, 22));
    }

    @Test
    void testFromString() {
        assertThat(dateFrom.eval((String) null)).isNull();
        assertThat(dateFrom.eval("")).isNull();
        assertThat(dateFrom.eval("2026-04-22")).isEqualTo(LocalDate.of(2026, 4, 22));
    }
}
