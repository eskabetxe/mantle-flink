package pro.boto.mantle.flink.functions.udf.temporal;

import pro.boto.mantle.flink.functions.udf.UdfInputTypeStrategy;

import org.apache.flink.table.annotation.DataTypeHint;
import org.apache.flink.table.catalog.DataTypeFactory;
import org.apache.flink.table.functions.ScalarFunction;
import org.apache.flink.table.types.inference.Signature;
import org.apache.flink.table.types.inference.TypeInference;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;

/**
 * Converts an epoch (seconds/millis/micros/nanos, auto-detected) or an ISO-8601 timestamp string
 * to a {@code TIMESTAMP(6)}.
 *
 * <p>Optional arguments allow converting to a time zone and opting into returning {@code null}
 * instead of throwing on parse failures.
 */
public class ParseTimestamp extends ScalarFunction {

    private static final Logger LOG = LoggerFactory.getLogger(ParseTimestamp.class);

    /**
     * Converts an epoch (seconds/millis/micros/nanos, auto-detected) or an ISO-8601 timestamp
     * string to a {@link LocalDateTime} in UTC.
     *
     * @param epochOrTime the epoch number or ISO-8601 time string
     * @return the corresponding LocalDateTime in UTC, or null if the input is null
     */
    @DataTypeHint("TIMESTAMP(6)")
    public LocalDateTime eval(Object epochOrTime) {
        return convert(epochOrTime, TemporalConverters.UTC_ZONE_ID, false);
    }

    /**
     * Converts an epoch or ISO-8601 timestamp string to a {@link LocalDateTime}.
     *
     * @param epochOrTime the epoch number or ISO-8601 time string
     * @param zoneIdOrNullIfFails a zone ID (STRING) or a nullIfFails flag (BOOLEAN)
     * @return the corresponding LocalDateTime, or null if the input is null
     */
    @DataTypeHint("TIMESTAMP(6)")
    public LocalDateTime eval(Object epochOrTime, Object zoneIdOrNullIfFails) {
        if (zoneIdOrNullIfFails == null) {
            return convert(epochOrTime, TemporalConverters.UTC_ZONE_ID, false);
        }
        if (zoneIdOrNullIfFails instanceof Boolean nullIfFails) {
            return convert(epochOrTime, TemporalConverters.UTC_ZONE_ID, nullIfFails);
        }
        if (zoneIdOrNullIfFails instanceof String zoneId) {
            return convert(epochOrTime, zoneId, false);
        }
        throw new IllegalArgumentException(
                "Second argument must be a zone ID (STRING) or a nullIfFails flag (BOOLEAN), got: "
                        + zoneIdOrNullIfFails.getClass().getName());
    }

    /**
     * Converts an epoch or ISO-8601 timestamp string to a {@link LocalDateTime} in the specified
     * time zone.
     *
     * @param epochOrTime the epoch number or ISO-8601 time string
     * @param zoneId the time zone ID (STRING)
     * @param nullIfFails return null instead of throwing when parsing fails (BOOLEAN)
     * @return the corresponding LocalDateTime in the specified time zone, or null if the input is
     *     null
     */
    @DataTypeHint("TIMESTAMP(6)")
    public LocalDateTime eval(Object epochOrTime, Object zoneId, Object nullIfFails) {
        String effectiveZone = zoneId == null ? TemporalConverters.UTC_ZONE_ID : (String) zoneId;
        boolean effectiveNullIfFails = Boolean.TRUE.equals(nullIfFails);
        return convert(epochOrTime, effectiveZone, effectiveNullIfFails);
    }

    private LocalDateTime convert(Object epochOrTime, String zoneId, boolean nullIfFails) {
        if (epochOrTime == null) {
            return null;
        }

        try {
            if (epochOrTime instanceof Number number) {
                return TemporalConverters.epochToLocalDateTime(number.longValue(), zoneId);
            } else if (epochOrTime instanceof String time) {
                return TemporalConverters.stringToLocalDateTime(time, zoneId);
            } else {
                throw new IllegalArgumentException(
                        "Unsupported type: " + epochOrTime.getClass().getName());
            }
        } catch (Exception e) {
            if (nullIfFails) {
                LOG.warn("Failed to parse '{}' with zone '{}': {}", epochOrTime, zoneId, e.getMessage());
                return null;
            }
            throw e;
        }
    }

    @Override
    public TypeInference getTypeInference(DataTypeFactory typeFactory) {
        return TypeInference.newBuilder()
                .inputTypeStrategy(new UdfInputTypeStrategy(List.of(
                        Signature.of(Signature.Argument.of("epoch_or_time")),
                        Signature.of(
                                Signature.Argument.of("epoch_or_time"),
                                Signature.Argument.of("zone_id_or_null_if_fails")),
                        Signature.of(
                                Signature.Argument.of("epoch_or_time"),
                                Signature.Argument.of("zone_id"),
                                Signature.Argument.of("null_if_fails")))))
                .outputTypeStrategy(callContext -> Optional.of(typeFactory.createDataType("TIMESTAMP(6)")))
                .build();
    }
}
