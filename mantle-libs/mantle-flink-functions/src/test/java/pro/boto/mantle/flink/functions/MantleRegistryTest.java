package pro.boto.mantle.flink.functions;

import static org.assertj.core.api.Assertions.assertThat;

import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.types.Row;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class MantleRegistryTest {

    @Test
    @DisplayName("register() registers every function and loads the JSON_PARSE module")
    void registersAllFunctionsAndModules() throws Exception {
        TableEnvironment env = MantleRegistry.register(TableEnvironment.create(
                EnvironmentSettings.newInstance().inBatchMode().build()));

        assertThat(queryFirst(env, "SELECT JSON_MINIFY('{ \"a\": 1 }')")).isEqualTo("{\"a\":1}");
        assertThat(queryFirst(env, "SELECT JSON_KEEP('{\"a\":1,\"b\":2}', '$.a')"))
                .isEqualTo("{\"a\":1}");
        assertThat(queryFirst(env, "SELECT * FROM TABLE(JSON_UNNEST('[1,2]'))")).isEqualTo("1");
        assertThat(queryFirst(env, "SELECT PARSE_DATE('2026-04-22')")).isNotNull();
        assertThat(queryFirst(env, "SELECT PARSE_TIME('10:15:30')")).isNotNull();
        assertThat(queryFirst(env, "SELECT PARSE_TIMESTAMP('2023-10-27T10:00:00Z')"))
                .isNotNull();
        assertThat(queryFirst(env, "SELECT * FROM TABLE(JSON_PARSE('{\"id\":1}', '$.id' AS id RETURNING BIGINT))"))
                .isEqualTo(1L);
    }

    private static Object queryFirst(TableEnvironment env, String sql) throws Exception {
        try (var it = env.sqlQuery(sql).execute().collect()) {
            assertThat(it.hasNext()).isTrue();
            Row row = it.next();
            return row.getField(0);
        }
    }
}
