package pro.boto.mantle.flink.functions.udf.json;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class JsonKeepSqlTest {

    private TableEnvironment tEnv;

    @BeforeEach
    void setUp() {
        tEnv = TableEnvironment.create(
                EnvironmentSettings.newInstance().inBatchMode().build());
        tEnv.createTemporarySystemFunction("JSON_KEEP", new JsonKeep());
    }

    private Row querySingleRow(String sql) throws Exception {
        try (CloseableIterator<Row> it = tEnv.sqlQuery(sql).execute().collect()) {
            assertThat(it.hasNext()).isTrue();
            return it.next();
        }
    }

    @Test
    void keepsVarargsPaths() throws Exception {
        Row row = querySingleRow("SELECT JSON_KEEP('{\"a\":1,\"b\":2,\"c\":3}', '$.a', '$.c') AS kept");
        assertThat(row.getField("kept")).isEqualTo("{\"a\":1,\"c\":3}");
    }

    @Test
    void trailingBooleanIsNullIfFails() throws Exception {
        Row row = querySingleRow("SELECT JSON_KEEP('not json', '$.a', true) AS kept");
        assertThat(row.getField("kept")).isNull();
    }

    @Test
    void nullableBooleanFlagDefaultsToFalse() throws Exception {
        Row row = querySingleRow("SELECT JSON_KEEP(j, '$.a', f) AS kept "
                + "FROM (VALUES ('{\"a\":1,\"b\":2}', CAST(NULL AS BOOLEAN))) AS t(j, f)");
        assertThat(row.getField("kept")).isEqualTo("{\"a\":1}");
    }

    @Test
    void requiresAtLeastOnePath() {
        assertThatThrownBy(() -> querySingleRow("SELECT JSON_KEEP('{\"a\":1}') AS kept"))
                .isInstanceOf(Exception.class)
                .hasMessageContaining("No match found for function signature JSON_KEEP")
                .hasMessageContaining("JSON_KEEP(json, path...)");
    }

    @Test
    void booleanFlagMustFollowAPath() {
        assertThatThrownBy(() -> querySingleRow("SELECT JSON_KEEP('{\"a\":1}', true) AS kept"))
                .isInstanceOf(Exception.class)
                .hasMessageContaining("Invalid function call")
                .hasStackTraceContaining("JSON_KEEP requires at least one path before null_if_fails");
    }
}
