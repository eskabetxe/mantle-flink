package pro.boto.mantle.flink.functions.udtf.jsonparse;

import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.functions.FunctionDefinition;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.inference.ArgumentCount;
import org.apache.flink.table.types.inference.CallContext;
import org.apache.flink.table.types.inference.InputTypeStrategies;
import org.apache.flink.table.types.inference.InputTypeStrategy;
import org.apache.flink.table.types.inference.Signature;
import org.apache.flink.table.types.inference.TypeInference;
import org.apache.flink.table.types.logical.LogicalTypeRoot;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.regex.Pattern;

/** Definitions and type inference helpers for the {@code JSON_PARSE} table function. */
public class JsonParseDefinition {
    private JsonParseDefinition() {}

    public static final String JSON_PARSE_NAME = "JSON_PARSE";
    static final String FIELD_SEP = "|^|";
    static final String TRIPLET_SEP = ";~;";

    static TypeInference buildTypeInference() {
        return TypeInference.newBuilder()
                .inputTypeStrategy(new JsonParseInputTypeStrategy())
                .outputTypeStrategy(JsonParseDefinition::inferOutputType)
                .build();
    }

    private static Optional<DataType> inferOutputType(CallContext callContext) {
        if (!callContext.isArgumentLiteral(1) || callContext.isArgumentNull(1)) {
            return Optional.of(DataTypes.ROW());
        }

        String config = callContext.getArgumentValue(1, String.class).orElse("");
        if (config.isEmpty()) return Optional.of(DataTypes.ROW());

        String[] triplets = config.split(Pattern.quote(TRIPLET_SEP));
        List<DataTypes.Field> fields = new ArrayList<>(triplets.length);

        for (int i = 0; i < triplets.length; i++) {
            String[] parts = triplets[i].split(Pattern.quote(FIELD_SEP));
            String name = parts.length > 1 ? parts[1].trim() : "f" + i;
            String type = parts.length > 2 ? parts[2].trim() : "STRING";
            fields.add(DataTypes.FIELD(name, callContext.getDataTypeFactory().createDataType(type)));
        }
        return Optional.of(DataTypes.ROW(fields.toArray(new DataTypes.Field[0])));
    }

    static class JsonParseInputTypeStrategy implements InputTypeStrategy {
        @Override
        public ArgumentCount getArgumentCount() {
            return new ArgumentCount() {
                @Override
                public boolean isValidCount(int count) {
                    return count == 2 || count == 3;
                }

                @Override
                public Optional<Integer> getMinCount() {
                    return Optional.of(2);
                }

                @Override
                public Optional<Integer> getMaxCount() {
                    return Optional.of(3);
                }
            };
        }

        @Override
        public Optional<List<DataType>> inferInputTypes(CallContext callContext, boolean throwOnFailure) {
            List<DataType> args = callContext.getArgumentDataTypes();
            if (args.isEmpty()) {
                return Optional.of(args);
            }
            List<DataType> out = new ArrayList<>(args);
            // Declare the payload argument as bridged to Flink's internal StringData so the
            // planner calls eval(StringData, …) with the UTF-8 bytes unchanged, instead of
            // generating a StringData.toString() decode per record (FLINK-40854-style win).
            LogicalTypeRoot root = args.getFirst().getLogicalType().getTypeRoot();
            if (root == LogicalTypeRoot.CHAR || root == LogicalTypeRoot.VARCHAR) {
                out.set(0, out.getFirst().bridgedTo(StringData.class));
            }
            if (args.size() == 3) {
                Optional<DataType> flag = InputTypeStrategies.logical(LogicalTypeRoot.BOOLEAN)
                        .inferArgumentType(callContext, 2, throwOnFailure);
                if (flag.isEmpty()) {
                    return Optional.empty();
                }
                out.set(2, flag.get());
            }
            return Optional.of(out);
        }

        @Override
        public List<Signature> getExpectedSignatures(FunctionDefinition definition) {
            return List.of(
                    Signature.of(Signature.Argument.of("json"), Signature.Argument.of("encoded_config")),
                    Signature.of(
                            Signature.Argument.of("json"),
                            Signature.Argument.of("encoded_config"),
                            Signature.Argument.of("null_if_fails")));
        }
    }
}
