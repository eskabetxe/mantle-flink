package pro.boto.mantle.flink.functions.udf.temporal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;

/**
 * Fast (strict) ISO path must agree with the lenient fallback formatter for every accepted shape.
 */
class TemporalConvertersTest {

    private static final String[] ISO_WITH_OFFSET = {
        "2025-03-06T21:32:35Z",
        "2025-03-06T21:32:35.123Z",
        "2025-03-06T21:32:35.123456789Z",
        "2025-04-23T08:57:18.501331+00:00",
        "2025-04-23T08:57:18.501331+02:00",
        "2025-04-23T08:57:18.501331-05:00",
    };

    private static final String[] ISO_LOCAL = {
        "2025-03-06T21:32:35", "2025-03-06T21:32:35.123", "2025-03-06T21:32:35.123456",
    };

    private static final String[] LENIENT_ONLY = {
        "2025-12-08T05:35:00.000+0000", // +HHmm offset
        "2025-03-06 21:32:35", // space-separated
        "2025-03-06 21:32:35.123",
        "2025-03-06 21:32:35.123+02:00",
        "2025-03-06 21:32:35.123+0200",
    };

    @Test
    void parseOffsetDateTimeAgreesAcrossPaths() {
        for (String s : ISO_WITH_OFFSET) {
            assertThat(TemporalConverters.parseOffsetDateTime(s))
                    .describedAs(s)
                    .isEqualTo(TemporalConverters.parseOffsetDateTimeLenient(s));
        }
        for (String s : ISO_LOCAL) {
            assertThat(TemporalConverters.parseOffsetDateTime(s))
                    .describedAs(s)
                    .isEqualTo(OffsetDateTime.of(LocalDateTime.parse(s), ZoneOffset.UTC));
            assertThat(TemporalConverters.parseOffsetDateTime(s))
                    .describedAs(s)
                    .isEqualTo(TemporalConverters.parseOffsetDateTimeLenient(s));
        }
        for (String s : LENIENT_ONLY) {
            assertThat(TemporalConverters.parseOffsetDateTime(s))
                    .describedAs(s)
                    .isEqualTo(TemporalConverters.parseOffsetDateTimeLenient(s));
        }
    }

    @Test
    void stringToInstantVariants() {
        assertThat(TemporalConverters.stringToInstant("1741296755123")).isEqualTo(Instant.ofEpochMilli(1741296755123L));
        assertThat(TemporalConverters.stringToInstant("2024-06-15T10:15:30Z"))
                .isEqualTo(Instant.parse("2024-06-15T10:15:30Z"));
        assertThat(TemporalConverters.stringToInstant("2024-06-15 10:15:30"))
                .isEqualTo(Instant.parse("2024-06-15T10:15:30Z"));
        assertThat(TemporalConverters.stringToInstant("")).isNull();
        assertThat(TemporalConverters.stringToInstant("  ")).isNull();
    }

    @Test
    void leapSecondStringsKeepInstantParseBehavior() {
        // TIMESTAMP_LTZ parsed via Instant.parse before TemporalConverters existed;
        // ISO_INSTANT accepts second 60 (leap seconds, clamped to :59) while every
        // ISO_LOCAL_DATE_TIME-based path rejects it — that acceptance must survive.
        Instant leapSecond = Instant.parse("2016-12-31T23:59:60Z");
        assertThat(leapSecond).isEqualTo(Instant.parse("2016-12-31T23:59:59Z"));
        assertThat(TemporalConverters.stringToInstant("2016-12-31T23:59:60Z")).isEqualTo(leapSecond);
        assertThat(TemporalConverters.parseOffsetDateTime("2016-12-31T23:59:60Z")
                        .toInstant())
                .isEqualTo(leapSecond);
    }

    @Test
    void parseOffsetDateTimeRejectsEmptyInput() {
        // Public entry point: empty input must surface as DateTimeParseException,
        // not StringIndexOutOfBoundsException from the fast-path charAt.
        assertThatThrownBy(() -> TemporalConverters.parseOffsetDateTime("")).isInstanceOf(DateTimeParseException.class);
        assertThat(TemporalConverters.stringToInstant("")).isNull(); // blank guard stays in entry points
    }

    @Test
    void stringToLocalDateTimeZoneConversion() {
        assertThat(TemporalConverters.stringToLocalDateTime("2025-04-23T08:57:18.501331+02:00", "UTC"))
                .isEqualTo(LocalDateTime.of(2025, 4, 23, 6, 57, 18, 501331000));
        assertThat(TemporalConverters.stringToLocalDateTime("2025-04-23T08:57:18.501331", "UTC"))
                .isEqualTo(LocalDateTime.of(2025, 4, 23, 8, 57, 18, 501331000));
        assertThat(TemporalConverters.stringToLocalDateTime("2025-04-23T08:57:18Z", "America/New_York"))
                .isEqualTo(LocalDateTime.of(2025, 4, 23, 4, 57, 18));
        assertThat(TemporalConverters.stringToLocalDateTime(" ", "UTC")).isNull();
    }

    @Test
    void epochBoundaries() {
        assertThat(TemporalConverters.epochToInstant(999_999_999L).toEpochMilli())
                .isEqualTo(999_999_999_000L);
        assertThat(TemporalConverters.epochToInstant(1_000_000_000_000L).toEpochMilli())
                .isEqualTo(1_000_000_000_000L);
        assertThatThrownBy(() -> TemporalConverters.epochToInstant(99_999_999L))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void dateConversion() {
        assertThat(TemporalConverters.stringToLocalDate("2026-04-22")).isEqualTo(LocalDate.of(2026, 4, 22));
        assertThat(TemporalConverters.stringToLocalDate("20565")).isEqualTo(LocalDate.of(2026, 4, 22));
        assertThat(TemporalConverters.stringToLocalDate("")).isNull();
        assertThat(TemporalConverters.epochDayToLocalDate(20565)).isEqualTo(LocalDate.of(2026, 4, 22));
    }

    @Test
    void timeConversion() {
        assertThat(TemporalConverters.microsToTime(0)).isEqualTo(LocalTime.MIDNIGHT);
        assertThat(TemporalConverters.microsToTime(14_400_000_000L)).isEqualTo(LocalTime.of(4, 0));
        assertThat(TemporalConverters.microsToTime(49_140_000_000L)).isEqualTo(LocalTime.of(13, 39));
        assertThat(TemporalConverters.microsToTime(86_399_999_999L)).isEqualTo(LocalTime.of(23, 59, 59, 999_999_000));
        assertThat(TemporalConverters.stringToTime("10:15:30")).isEqualTo(LocalTime.of(10, 15, 30));
        assertThat(TemporalConverters.stringToTime("49140000000")).isEqualTo(LocalTime.of(13, 39));
        assertThat(TemporalConverters.stringToTime(" ")).isNull();
    }

    @Test
    void timeOutOfRangeThrows() {
        assertThatThrownBy(() -> TemporalConverters.microsToTime(-1)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> TemporalConverters.microsToTime(86_400_000_000L))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> TemporalConverters.stringToTime("86400000000"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> TemporalConverters.stringToTime("25:00:00"))
                .isInstanceOf(DateTimeParseException.class);
    }

    @Test
    void isAllDigits() {
        assertThat(TemporalConverters.isAllDigits("123")).isTrue();
        assertThat(TemporalConverters.isAllDigits("")).isFalse();
        assertThat(TemporalConverters.isAllDigits("12a")).isFalse();
        assertThat(TemporalConverters.isAllDigits("-1")).isFalse();
    }
}
