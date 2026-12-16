package pro.boto.mantle.flink.functions.udf.temporal;

import pro.boto.mantle.flink.functions.udf.UdfInputTypeStrategy;

import org.apache.flink.table.annotation.DataTypeHint;
import org.apache.flink.table.catalog.DataTypeFactory;
import org.apache.flink.table.functions.ScalarFunction;
import org.apache.flink.table.types.inference.Signature;
import org.apache.flink.table.types.inference.TypeInference;

import java.time.LocalDate;
import java.util.List;
import java.util.Optional;

/**
 * Converts an epoch in days or an ISO date string to a {@code DATE}.
 *
 * <p>Null inputs return null; digit-only strings are treated as epoch days.
 */
public class ParseDate extends ScalarFunction {

    /**
     * Converts an epoch in days (INTEGER/BIGINT) or an ISO date STRING to a LocalDate. Exposed as a
     * single {@code eval(Object)} so Flink's code generator has exactly one method per arity to
     * resolve (no overload ambiguity).
     *
     * @param epochOrDate the epoch days or ISO date
     * @return the corresponding LocalDate
     */
    @DataTypeHint("DATE")
    public LocalDate eval(Object epochOrDate) {
        if (epochOrDate == null) {
            return null;
        }
        if (epochOrDate instanceof Number number) {
            return TemporalConverters.epochDayToLocalDate(number.longValue());
        } else if (epochOrDate instanceof String date) {
            return TemporalConverters.stringToLocalDate(date);
        }
        throw new IllegalArgumentException(
                "Unsupported type: " + epochOrDate.getClass().getName());
    }

    @Override
    public TypeInference getTypeInference(DataTypeFactory typeFactory) {
        return TypeInference.newBuilder()
                .inputTypeStrategy(
                        new UdfInputTypeStrategy(List.of(Signature.of(Signature.Argument.of("epoch_or_date")))))
                .outputTypeStrategy(callContext -> Optional.of(typeFactory.createDataType("DATE")))
                .build();
    }
}
