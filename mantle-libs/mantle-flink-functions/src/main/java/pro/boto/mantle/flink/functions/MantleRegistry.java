package pro.boto.mantle.flink.functions;

import pro.boto.mantle.flink.functions.udf.json.JsonKeep;
import pro.boto.mantle.flink.functions.udf.json.JsonMinify;
import pro.boto.mantle.flink.functions.udf.temporal.ParseDate;
import pro.boto.mantle.flink.functions.udf.temporal.ParseTime;
import pro.boto.mantle.flink.functions.udf.temporal.ParseTimestamp;
import pro.boto.mantle.flink.functions.udtf.jsonparse.JsonParseModule;
import pro.boto.mantle.flink.functions.udtf.jsonunnest.JsonUnnest;

import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.functions.UserDefinedFunction;

import java.util.List;
import java.util.Map;

/**
 * Registry of the SQL functions and modules provided by this library.
 *
 * <p>Use {@link #register(TableEnvironment)} to register every scalar and table function under its
 * conventional SQL name and load all modules (currently {@code JSON_PARSE}). The {@link
 * #FUNCTIONS} and {@link #MODULES} mappings are also exposed for environment-specific
 * wiring.
 */
public final class MantleRegistry {

    /** Conventional SQL names mapped to the function implementations. */
    public static final Map<String, Class<? extends UserDefinedFunction>> FUNCTIONS = Map.of(
            "PARSE_TIMESTAMP", ParseTimestamp.class,
            "PARSE_DATE", ParseDate.class,
            "PARSE_TIME", ParseTime.class,
            "JSON_UNNEST", JsonUnnest.class,
            "JSON_MINIFY", JsonMinify.class,
            "JSON_KEEP", JsonKeep.class);

    /** Built-in function modules that must be loaded into the {@code TableEnvironment}. */
    public static final List<ModuleRegistrar> MODULES = List.of(new JsonParseModule());

    /**
     * Registers all functions and loads all modules on the given environment.
     *
     * @param tableEnvironment the environment to configure
     * @param <T> the concrete environment type
     * @return the environment to use for subsequent calls; this may be a wrapper around the input
     */
    public static <T extends TableEnvironment> T register(T tableEnvironment) {
        FUNCTIONS.forEach(tableEnvironment::createTemporarySystemFunction);
        T current = tableEnvironment;
        for (ModuleRegistrar module : MODULES) {
            current = module.register(current);
        }
        return current;
    }

    private MantleRegistry() {}
}
