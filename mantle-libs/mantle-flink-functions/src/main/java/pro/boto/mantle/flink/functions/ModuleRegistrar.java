package pro.boto.mantle.flink.functions;

import org.apache.flink.table.api.TableEnvironment;

import java.io.Serializable;

/** Loads a Flink function module into a {@link TableEnvironment} and returns the ready-to-use environment. */
@FunctionalInterface
public interface ModuleRegistrar extends Serializable {

    /**
     * Registers the module on the given environment.
     *
     * @param tableEnvironment the environment to configure
     * @param <T> the concrete environment type
     * @return the environment to use for subsequent calls (may be a wrapper around the input)
     */
    <T extends TableEnvironment> T register(T tableEnvironment);
}
