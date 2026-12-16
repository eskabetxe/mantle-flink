package pro.boto.mantle.flink.functions.udtf.jsonparse;

import pro.boto.mantle.flink.functions.ModuleRegistrar;

import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.functions.FunctionDefinition;
import org.apache.flink.table.module.Module;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.Collections;
import java.util.HashSet;
import java.util.Optional;
import java.util.Set;

/**
 * Flink {@link Module} exposing {@code JSON_PARSE}, plus a {@link ModuleRegistrar} that wraps the
 * {@link TableEnvironment} so SQL statements are pre-processed before execution.
 */
public class JsonParseModule implements Module, ModuleRegistrar {

    /** Module name under which this module is loaded into the {@code TableEnvironment}. */
    public static final String MODULE_NAME = "json_parse";

    @Override
    public Set<String> listFunctions() {
        return Collections.singleton(JsonParseDefinition.JSON_PARSE_NAME);
    }

    @Override
    public Optional<FunctionDefinition> getFunctionDefinition(String name) {
        if (JsonParseDefinition.JSON_PARSE_NAME.equalsIgnoreCase(name)) {
            return Optional.of(new JsonParseExecutor());
        }
        return Optional.empty();
    }

    /**
     * Loads this module into {@code tableEnvironment} and returns a dynamic proxy wrapper that
     * transparently pre-processes SQL before delegating to the original environment.
     * * Because this uses a dynamic proxy, the returned object will implement ALL interfaces
     * of the original tableEnvironment (including StreamTableEnvironment).
     *
     * @param tableEnvironment the base TableEnvironment to wrap
     * @return a proxy matching the original interfaces — use this reference for all subsequent calls
     */
    @Override
    public <T extends TableEnvironment> T register(T tableEnvironment) {
        tableEnvironment.loadModule(MODULE_NAME, this);

        // 1. Gather all interfaces implemented by the original tableEnvironment
        Set<Class<?>> interfaces = new HashSet<>();
        Class<?> clazz = tableEnvironment.getClass();
        while (clazz != null) {
            for (Class<?> iface : clazz.getInterfaces()) {
                interfaces.add(iface);
                addSuperInterfaces(iface, interfaces);
            }
            clazz = clazz.getSuperclass();
        }

        // 2. Create and return the dynamic proxy
        return (T) Proxy.newProxyInstance(
                tableEnvironment.getClass().getClassLoader(),
                interfaces.toArray(new Class<?>[0]),
                new SqlPreprocessingInterceptor(tableEnvironment));
    }

    // Helper to ensure we get a complete interface tree
    private static void addSuperInterfaces(Class<?> iface, Set<Class<?>> interfaces) {
        for (Class<?> superIface : iface.getInterfaces()) {
            if (interfaces.add(superIface)) {
                addSuperInterfaces(superIface, interfaces);
            }
        }
    }

    /**
     * Intercepts methods called on the TableEnvironment proxy.
     */
    private static class SqlPreprocessingInterceptor implements InvocationHandler {
        private final TableEnvironment target;

        public SqlPreprocessingInterceptor(TableEnvironment target) {
            this.target = target;
        }

        @Override
        public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
            try {
                // If it's a method taking a SQL string as the first argument, intercept it
                if (args != null && args.length > 0 && args[0] instanceof String) {
                    String methodName = method.getName();

                    if (methodName.equals("sqlQuery")
                            || methodName.equals("executeSql")
                            || methodName.equals("explainSql")
                            || methodName.equals("compilePlanSql")) {

                        // Transparently run the pre-processor
                        args[0] = SqlPreprocessor.process((String) args[0]);
                    }
                }

                // Delegate to the actual Flink TableEnvironment
                return method.invoke(target, args);

            } catch (InvocationTargetException e) {
                // Unwrap the exception so users see the actual Flink error, not a Reflection error
                throw e.getCause() != null ? e.getCause() : e;
            }
        }
    }
}
