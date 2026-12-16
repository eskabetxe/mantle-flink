package pro.boto.mantle.flink.functions.udf.temporal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class ParseTimestampSqlTest {

    private TableEnvironment tEnv;

    @BeforeEach
    void setUp() {
        tEnv = TableEnvironment.create(
                EnvironmentSettings.newInstance().inBatchMode().build());
        tEnv.createTemporarySystemFunction("PARSE_TIMESTAMP", new ParseTimestamp());
    }

    private Row querySingleRow(String sql) throws Exception {
        try (CloseableIterator<Row> it = tEnv.sqlQuery(sql).execute().collect()) {
            assertThat(it.hasNext()).isTrue();
            return it.next();
        }
    }

    @Test
    void shouldTreatSecondBooleanArgumentAsNullIfFails() throws Exception {
        Row row = querySingleRow("SELECT PARSE_TIMESTAMP('2025-03-06T21:32:3', true) AS ts");
        assertThat(row.getField("ts")).isNull();
    }

    @Test
    void shouldReturnNullWhenUsingExplicitZoneAndNullIfFails() throws Exception {
        Row row = querySingleRow("SELECT PARSE_TIMESTAMP('2025-03-06T21:32:3', 'UTC', TRUE) AS ts");
        assertThat(row.getField("ts")).isNull();
    }

    @Test
    void shouldThrowWhenNullIfFailsIsFalse() {
        assertThatThrownBy(() ->
                        querySingleRow("SELECT PARSE_TIMESTAMP(SUBSTRING('2025-03-06T21:32:3', 1, 23), FALSE) AS ts"))
                .isInstanceOf(Exception.class)
                .hasStackTraceContaining("Text '2025-03-06T21:32:3' could not be parsed");
    }
}
