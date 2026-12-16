package pro.boto.mantle.flink.functions.udf.temporal;

import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.format.DateTimeParseException;
import java.time.temporal.TemporalAccessor;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Shared parsing/conversion primitives for epoch-or-string temporal values.
 *
 * <p>Single source of truth for the semantics used by {@code PARSE_TIMESTAMP}, {@code PARSE_DATE}
 * and {@code PARSE_TIME}, and inlined by {@code JSON_PARSE} so that temporal columns need no extra
 * UDF calls.
 *
 * <ul>
 *   <li>Numeric epochs are auto-detected as seconds, milliseconds, microseconds or nanoseconds.
 *   <li>Digit-only strings are treated as epochs.
 *   <li>Other strings are parsed as ISO-8601 (with optional offset, or space-separated variant);
 *       values without an offset are interpreted as UTC.
 *   <li>TIME values are micros past midnight (Debezium MicroTime) when numeric or digit-only, and
 *       strict ISO-8601 local times otherwise.
 * </ul>
 */
public final class TemporalConverters {

    public static final String UTC_ZONE_ID = "UTC";

    /** Microseconds in a day; the exclusive upper bound for a time-of-day value. */
    private static final long MICROS_PER_DAY = 86_400_000_000L;

    private static final DateTimeFormatter OFFSET_DATE_TIME_PARSER = new DateTimeFormatterBuilder()
            .appendOptional(new DateTimeFormatterBuilder()
                    .append(DateTimeFormatter.ISO_LOCAL_DATE_TIME)
                    .optionalStart()
                    .appendOffsetId()
                    .optionalEnd()
                    .optionalStart()
                    .appendOffset("+HHmm", "Z")
                    .optionalEnd()
                    .toFormatter())
            .appendOptional(new DateTimeFormatterBuilder()
                    .append(DateTimeFormatter.ISO_LOCAL_DATE)
                    .appendLiteral(' ')
                    .append(DateTimeFormatter.ISO_LOCAL_TIME)
                    .optionalStart()
                    .appendOffsetId()
                    .optionalEnd()
                    .optionalStart()
                    .appendOffset("+HHmm", "Z")
                    .optionalEnd()
                    .toFormatter())
            .toFormatter();

    private static final Map<String, ZoneId> ZONE_CACHE = new ConcurrentHashMap<>();

    private TemporalConverters() {}

    public static ZoneId zone(String zoneId) {
        if (zoneId == null || zoneId.isBlank()) {
            throw new IllegalArgumentException("Zone id must not be null or blank");
        }
        return ZONE_CACHE.computeIfAbsent(zoneId, ZoneId::of);
    }

    /**
     * Converts an epoch in seconds/millis/micros/nanos (auto-detected) to an {@link Instant}.
     *
     * @throws IllegalArgumentException if the value is too small to be a plausible epoch
     */
    public static Instant epochToInstant(long epoch) {
        if (epoch < 100_000_000L) {
            throw new IllegalArgumentException("Invalid epoch: " + epoch);
        } else if (epoch < 1_000_000_000_000L) {
            return Instant.ofEpochSecond(epoch);
        } else if (epoch < 1_000_000_000_000_000L) {
            return Instant.ofEpochMilli(epoch);
        } else if (epoch < 1_000_000_000_000_000_000L) {
            return Instant.ofEpochSecond(epoch / 1_000_000, epoch % 1_000_000 * 1000);
        } else {
            return Instant.ofEpochSecond(epoch / 1_000_000_000, epoch % 1_000_000_000);
        }
    }

    /**
     * Parses an ISO-8601 timestamp string; values without an offset are interpreted as UTC.
     *
     * @throws DateTimeParseException if the string cannot be parsed
     * @throws NullPointerException if {@code time} is null
     */
    public static OffsetDateTime parseOffsetDateTime(String time) {
        // Strict fast paths first: the lenient parseBest formatter below costs ~3x more.
        final int len = time.length();
        if (len == 0) {
            return parseOffsetDateTimeLenient(time); // throws DateTimeParseException for empty input
        }
        final char last = time.charAt(len - 1);
        try {
            if (last == 'Z' || last == 'z') {
                return LocalDateTime.parse(time.substring(0, len - 1)).atOffset(ZoneOffset.UTC);
            }
            if (hasOffsetMarker(time, len)) {
                return OffsetDateTime.parse(time);
            }
            if (time.indexOf('T') >= 0) {
                return LocalDateTime.parse(time).atOffset(ZoneOffset.UTC);
            }
        } catch (DateTimeParseException rejectedByStrict) {
            // ISO_INSTANT accepts leap-second strings (second 60, clamped to :59) that every
            // ISO_LOCAL_DATE_TIME-based path rejects; TIMESTAMP_LTZ parsed via Instant.parse
            // before this class existed, so keep accepting those before going lenient.
            try {
                return Instant.parse(time).atOffset(ZoneOffset.UTC);
            } catch (DateTimeParseException alsoRejected) {
                // fall through to the lenient formatter (+HHmm offsets, space-separated dates, ...)
            }
        }
        return parseOffsetDateTimeLenient(time);
    }

    /** Lenient ISO parse without fast paths; kept for equivalence testing and exotic formats. */
    static OffsetDateTime parseOffsetDateTimeLenient(String time) {
        final TemporalAccessor parsed =
                OFFSET_DATE_TIME_PARSER.parseBest(time, OffsetDateTime::from, LocalDateTime::from);
        if (parsed instanceof OffsetDateTime offsetDateTime) {
            return offsetDateTime;
        }
        return ((LocalDateTime) parsed).atZone(zone(UTC_ZONE_ID)).toOffsetDateTime();
    }

    /** True if a '+' or '-' beyond the date part suggests a trailing UTC offset. */
    private static boolean hasOffsetMarker(String time, int len) {
        for (int i = len - 1; i > 10; i--) {
            char c = time.charAt(i);
            if (c == '+' || c == '-') {
                return true;
            }
        }
        return false;
    }

    /** Epoch (auto-detected units) to a {@link LocalDateTime} in the given zone. */
    public static LocalDateTime epochToLocalDateTime(long epoch, String zoneId) {
        return LocalDateTime.ofInstant(epochToInstant(epoch), zone(zoneId));
    }

    /**
     * Epoch-or-string to a {@link LocalDateTime} in the given zone. Digit-only strings are treated
     * as epochs; blank returns null; offset-less strings are read as UTC then converted.
     */
    public static LocalDateTime stringToLocalDateTime(String time, String zoneId) {
        if (isBlank(time)) {
            return null;
        }
        if (isAllDigits(time)) {
            return epochToLocalDateTime(Long.parseLong(time), zoneId);
        }
        OffsetDateTime parsed = parseOffsetDateTime(time);
        if (UTC_ZONE_ID.equals(zoneId) && parsed.getOffset().equals(ZoneOffset.UTC)) {
            return parsed.toLocalDateTime();
        }
        return parsed.atZoneSameInstant(zone(zoneId)).toLocalDateTime();
    }

    /**
     * Epoch-or-string to an {@link Instant} (the external class for TIMESTAMP_LTZ). Digit-only
     * strings are treated as epochs; blank returns null; offset-less strings are read as UTC.
     */
    public static Instant stringToInstant(String time) {
        if (isBlank(time)) {
            return null;
        }
        if (isAllDigits(time)) {
            return epochToInstant(Long.parseLong(time));
        }
        return parseOffsetDateTime(time).toInstant();
    }

    /** Epoch days to a {@link LocalDate}. */
    public static LocalDate epochDayToLocalDate(long epochDay) {
        return LocalDate.ofEpochDay(epochDay);
    }

    /** ISO date string to a {@link LocalDate}; blank returns null. */
    public static LocalDate stringToLocalDate(String date) {
        if (isBlank(date)) {
            return null;
        }
        if (isAllDigits(date)) {
            return LocalDate.ofEpochDay(Long.parseLong(date));
        }
        return LocalDate.parse(date);
    }

    /**
     * Micros past midnight to a {@link LocalTime} (Debezium MicroTime representation).
     *
     * @throws IllegalArgumentException if the value is outside {@code [0, 86_400_000_000)}
     */
    public static LocalTime microsToTime(long micros) {
        if (micros < 0 || micros >= MICROS_PER_DAY) {
            throw new IllegalArgumentException("Time value " + micros + " not in [0, " + MICROS_PER_DAY + ") micros");
        }
        return LocalTime.ofNanoOfDay(micros * 1_000);
    }

    /**
     * Micros-or-string to a {@link LocalTime}. Digit-only strings are treated as micros past
     * midnight; blank returns null; other strings are parsed as strict ISO-8601 local times.
     */
    public static LocalTime stringToTime(String time) {
        if (isBlank(time)) {
            return null;
        }
        if (isAllDigits(time)) {
            return microsToTime(Long.parseLong(time));
        }
        return LocalTime.parse(time);
    }

    static boolean isAllDigits(String s) {
        for (int i = 0; i < s.length(); i++) {
            if (!Character.isDigit(s.charAt(i))) {
                return false;
            }
        }
        return !s.isEmpty();
    }

    private static boolean isBlank(String s) {
        return s == null || s.isBlank();
    }
}
