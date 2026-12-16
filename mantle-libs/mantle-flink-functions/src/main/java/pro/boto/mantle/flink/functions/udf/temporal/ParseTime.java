package pro.boto.mantle.flink.functions.udf.temporal;

import pro.boto.mantle.flink.functions.udf.UdfInputTypeStrategy;

import org.apache.flink.table.annotation.DataTypeHint;
import org.apache.flink.table.catalog.DataTypeFactory;
import org.apache.flink.table.functions.ScalarFunction;
import org.apache.flink.table.types.inference.Signature;
import org.apache.flink.table.types.inference.TypeInference;

import java.time.LocalTime;
import java.util.List;
import java.util.Optional;

/**
 * Converts epoch microseconds past midnight (Debezium MicroTime) or an ISO time string to a
 * {@code TIME(3)}.
 *
 * <p>Null or blank input returns null; digit-only strings are treated as microseconds past
 * midnight; values outside {@code [0, 86_400_000_000)} microseconds are rejected.
 */
public class ParseTime extends ScalarFunction {

    /**
     * Converts epoch microseconds past midnight (INTEGER/BIGINT) or an ISO time STRING to a
     * LocalTime. Exposed as a single {@code eval(Object)} so Flink's code generator has exactly one
     * method per arity to resolve (no overload ambiguity).
     *
     * @param timeOrMicros the microseconds past midnight or ISO time
     * @return the corresponding LocalTime, or null if the input is null or blank
     */
    @DataTypeHint("TIME(3)")
    public LocalTime eval(Object timeOrMicros) {
        if (timeOrMicros == null) {
            return null;
        }
        if (timeOrMicros instanceof Number number) {
            return TemporalConverters.microsToTime(number.longValue());
        } else if (timeOrMicros instanceof String time) {
            return TemporalConverters.stringToTime(time);
        }
        throw new IllegalArgumentException(
                "Unsupported type: " + timeOrMicros.getClass().getName());
    }

    @Override
    public TypeInference getTypeInference(DataTypeFactory typeFactory) {
        return TypeInference.newBuilder()
                .inputTypeStrategy(
                        new UdfInputTypeStrategy(List.of(Signature.of(Signature.Argument.of("time_or_micros")))))
                .outputTypeStrategy(callContext -> Optional.of(typeFactory.createDataType("TIME(3)")))
                .build();
    }
}
