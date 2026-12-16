package pro.boto.mantle.flink.functions.udf.temporal;

import static org.assertj.core.api.Assertions.assertThat;

import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.LocalTime;

class ParseTimeSqlTest {

    private TableEnvironment tEnv;

    @BeforeEach
    void setUp() {
        tEnv = TableEnvironment.create(
                EnvironmentSettings.newInstance().inBatchMode().build());
        tEnv.createTemporarySystemFunction("PARSE_TIME", new ParseTime());
    }

    private Row querySingleRow(String sql) throws Exception {
        try (CloseableIterator<Row> it = tEnv.sqlQuery(sql).execute().collect()) {
            assertThat(it.hasNext()).isTrue();
            return it.next();
        }
    }

    @Test
    void parsesMicrosAndIsoInSql() throws Exception {
        Row row = querySingleRow("SELECT PARSE_TIME(49140123456) AS micros, PARSE_TIME('10:15:30') AS iso");
        assertThat(row.getField("micros")).isEqualTo(LocalTime.of(13, 39, 0, 123_000_000));
        assertThat(row.getField("iso")).isEqualTo(LocalTime.of(10, 15, 30));
    }
}
