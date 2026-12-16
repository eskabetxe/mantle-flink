package pro.boto.mantle.flink.functions.udf;

import org.apache.flink.table.functions.FunctionDefinition;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.inference.ArgumentCount;
import org.apache.flink.table.types.inference.CallContext;
import org.apache.flink.table.types.inference.InputTypeStrategy;
import org.apache.flink.table.types.inference.Signature;

import java.util.List;
import java.util.Optional;

/** {@link InputTypeStrategy} built from a fixed list of accepted signatures. */
public record UdfInputTypeStrategy(List<Signature> signatures, int minCount, int maxCount)
        implements InputTypeStrategy {

    public UdfInputTypeStrategy(List<Signature> signatures) {
        this(
                signatures,
                signatures.stream().mapToInt(s -> s.getArguments().size()).min().orElse(0),
                signatures.stream().mapToInt(s -> s.getArguments().size()).max().orElse(0));
    }

    @Override
    public ArgumentCount getArgumentCount() {
        return new ArgumentCount() {
            @Override
            public boolean isValidCount(int count) {
                return count >= minCount && count <= maxCount;
            }

            @Override
            public Optional<Integer> getMinCount() {
                return Optional.of(minCount);
            }

            @Override
            public Optional<Integer> getMaxCount() {
                return Optional.of(maxCount);
            }
        };
    }

    @Override
    public Optional<List<DataType>> inferInputTypes(CallContext callContext, boolean throwOnFailure) {
        return Optional.of(callContext.getArgumentDataTypes());
    }

    @Override
    public List<Signature> getExpectedSignatures(FunctionDefinition definition) {
        return signatures;
    }
}
