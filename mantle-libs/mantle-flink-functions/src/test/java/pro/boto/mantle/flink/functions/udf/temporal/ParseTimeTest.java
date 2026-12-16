package pro.boto.mantle.flink.functions.udf.temporal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

import java.time.LocalTime;
import java.time.format.DateTimeParseException;

class ParseTimeTest {

    private final ParseTime parseTime = new ParseTime();

    @Test
    void testFromMicros() {
        assertThat(parseTime.eval((Long) null)).isNull();
        assertThat(parseTime.eval(0)).isEqualTo(LocalTime.MIDNIGHT);
        assertThat(parseTime.eval(49_140_000_000L)).isEqualTo(LocalTime.of(13, 39));
        assertThat(parseTime.eval(49_140_123_456L)).isEqualTo(LocalTime.of(13, 39, 0, 123_456_000));
    }

    @Test
    void testFromString() {
        assertThat(parseTime.eval((String) null)).isNull();
        assertThat(parseTime.eval(" ")).isNull();
        assertThat(parseTime.eval("10:15:30")).isEqualTo(LocalTime.of(10, 15, 30));
        assertThat(parseTime.eval("49140000000")).isEqualTo(LocalTime.of(13, 39));
    }

    @Test
    void rejectsOutOfRangeMicros() {
        assertThatThrownBy(() -> parseTime.eval(-1)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> parseTime.eval(86_400_000_000L)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> parseTime.eval("86400000000")).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void rejectsInvalidIsoTime() {
        assertThatThrownBy(() -> parseTime.eval("25:00:00")).isInstanceOf(DateTimeParseException.class);
    }

    @Test
    void rejectsUnsupportedType() {
        assertThatThrownBy(() -> parseTime.eval(Boolean.TRUE))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Unsupported type");
    }
}
