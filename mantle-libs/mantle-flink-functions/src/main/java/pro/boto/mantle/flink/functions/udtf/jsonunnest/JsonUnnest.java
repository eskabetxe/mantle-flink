package pro.boto.mantle.flink.functions.udtf.jsonunnest;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.catalog.DataTypeFactory;
import org.apache.flink.table.functions.TableFunction;
import org.apache.flink.table.types.inference.TypeInference;
import org.apache.flink.table.types.inference.TypeStrategies;

/**
 * Unnests a JSON array string into rows, emitting each element as a JSON string.
 *
 * <p>Null or blank input emits no rows. Non-array or malformed JSON input fails with a
 * {@link JsonUnnestException}.
 */
public class JsonUnnest extends TableFunction<String> {

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    /**
     * Evaluates the given JSON array string and emits each element as a separate string.
     *
     * @param jsonArray the JSON array string to be processed
     * @throws JsonUnnestException if the input is not valid JSON or is not a JSON array
     */
    public void eval(String jsonArray) {
        if (jsonArray == null || jsonArray.isBlank()) {
            return;
        }
        try {
            JsonNode arrayNode = OBJECT_MAPPER.readTree(jsonArray);
            if (arrayNode == null || !arrayNode.isArray()) {
                throw new JsonUnnestException("Expected a JSON array");
            }
            for (JsonNode jsonNode : arrayNode) {
                collect(jsonNode.toString());
            }
        } catch (JsonUnnestException e) {
            throw e;
        } catch (Exception e) {
            throw new JsonUnnestException("Failed to parse JSON array.", e);
        }
    }

    /**
     * Provides type inference for the output type of the function.
     *
     * @param typeFactory the data type factory
     * @return the type inference for the output type
     */
    @Override
    public TypeInference getTypeInference(DataTypeFactory typeFactory) {
        return TypeInference.newBuilder()
                .outputTypeStrategy(TypeStrategies.explicit(DataTypes.STRING()))
                .build();
    }
}
