package pro.boto.mantle.flink.functions.udtf.jsonparse;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class SqlPreprocessorTest {

    @Test
    @DisplayName("Multiple JSON_PARSE calls in same query")
    void multipleCallsSameQuery() {
        String processed = SqlPreprocessor.process(
                "SELECT JSON_PARSE(a, '$.x' AS x) as r1, JSON_PARSE(b, '$.y' AS y) as r2 FROM t");
        assertThat(processed).contains("'$.x|^|x|^|VARCHAR(2147483647)'");
        assertThat(processed).contains("'$.y|^|y|^|VARCHAR(2147483647)'");
    }

    @Test
    @DisplayName("ARRAY<STRING> type preserved correctly")
    void arrayType() {
        String processed = SqlPreprocessor.process(
                "SELECT JSON_PARSE(col, '$.tags' AS tags RETURNING ARRAY<STRING>) as root FROM t");
        assertThat(processed).contains("'$.tags|^|tags|^|ARRAY<VARCHAR(2147483647)>'");
    }

    @Test
    @DisplayName("ROW<...> type with angle brackets preserved")
    void rowType() {
        String processed = SqlPreprocessor.process(
                "SELECT JSON_PARSE(col, '$.info' AS info RETURNING ROW<name STRING, age INT>) as root FROM t");
        assertThat(processed).contains("'$.info|^|info|^|ROW<`name` VARCHAR(2147483647), `age` INT>'");
    }

    @Test
    @DisplayName("Single field with no RETURNING (default STRING)")
    void singleFieldDefaultType() {
        String processed = SqlPreprocessor.process("SELECT * FROM t, LATERAL TABLE(JSON_PARSE(col, '$.name' AS name))");
        assertThat(processed).contains("'$.name|^|name|^|VARCHAR(2147483647)'");
    }

    @Test
    @DisplayName("RETURNING with nested generics: ROW<tags ARRAY<STRING>>")
    void nestedGenerics() {
        String processed = SqlPreprocessor.process(
                "SELECT * FROM t, LATERAL TABLE(JSON_PARSE(col, '$.data' AS data RETURNING ROW<tags ARRAY<STRING>, count INT>))");
        assertThat(processed).contains("ROW<`tags` ARRAY<VARCHAR(2147483647)>, `count` INT>");
    }

    @Test
    @DisplayName("DECIMAL(p,s) parenthesized type preserved correctly")
    void decimalType() {
        String processed = SqlPreprocessor.process(
                "SELECT * FROM t, LATERAL TABLE(JSON_PARSE(col, '$.val' AS val RETURNING DECIMAL(10, 2)))");
        assertThat(processed).contains("'$.val|^|val|^|DECIMAL(10, 2)'");
    }

    @Test
    @DisplayName("INTERVAL multi-word type normalized correctly")
    void intervalType() {
        String processed = SqlPreprocessor.process(
                "SELECT * FROM t, LATERAL TABLE(JSON_PARSE(col, '$.dur' AS dur RETURNING INTERVAL DAY TO SECOND))");
        assertThat(processed).contains("'$.dur|^|dur|^|INTERVAL DAY(2) TO SECOND(6)'");
    }

    @Test
    @DisplayName("Trailing null_if_fails flag is preserved after encoded config")
    void trailingNullIfFailsFlag() {
        String processed = SqlPreprocessor.process("SELECT JSON_PARSE(col, '$.x' AS x, true) as root FROM t");
        assertThat(processed).contains("JSON_PARSE(col, '$.x|^|x|^|VARCHAR(2147483647)', true)");
    }

    @Test
    @DisplayName("Trailing null_if_fails expression with multiple fields")
    void trailingNullIfFailsExpression() {
        String processed = SqlPreprocessor.process(
                "SELECT JSON_PARSE(col, '$.x' AS x, '$.y' AS y RETURNING INT, flag) as root FROM t");
        assertThat(processed).contains("'$.x|^|x|^|VARCHAR(2147483647);~;$.y|^|y|^|INT', flag)");
    }

    @Test
    @DisplayName("No JSON_PARSE → identical String object returned (fast path)")
    void noOpReturnsSameObject() {
        String sql = "SELECT * FROM my_table WHERE x = 1";
        assertThat(SqlPreprocessor.process(sql)).isSameAs(sql); // reference equality
    }

    @Test
    @DisplayName("Consecutive calls do not bleed state")
    void noStateBleed() {
        // Run two different transforms sequentially on same thread
        String r1 = SqlPreprocessor.process("SELECT JSON_PARSE(a, '$.x' AS x RETURNING INT) as root FROM t");
        String r2 = SqlPreprocessor.process("SELECT JSON_PARSE(b, '$.y' AS y RETURNING BOOLEAN) as root FROM t");
        assertThat(r1).contains("'$.x|^|x|^|INT'").doesNotContain("'$.y|^|y|^|BOOLEAN'");
        assertThat(r2).contains("'$.y|^|y|^|BOOLEAN'").doesNotContain("'$.x|^|x|^|INT'");
    }

    @Test
    @DisplayName("JSON_PARSE mentioned in a comment is left untouched")
    void ignoresCommentMentions() {
        assertThat(SqlPreprocessor.process("SELECT a FROM t /* JSON_PARSE(a, '$.x' AS x) is called here */"))
                .isEqualTo("SELECT a FROM t /* JSON_PARSE(a, '$.x' AS x) is called here */");
        assertThat(SqlPreprocessor.process("SELECT a FROM t\n-- JSON_PARSE(a, '$.x' AS x)\n"))
                .isEqualTo("SELECT a FROM t\n-- JSON_PARSE(a, '$.x' AS x)\n");
    }

    @Test
    @DisplayName("JSON_PARSE mentioned in a string literal is left untouched")
    void ignoresStringLiteralMentions() {
        assertThat(SqlPreprocessor.process("SELECT 'JSON_PARSE(a, ''$.x'' AS x)' AS c FROM t"))
                .isEqualTo("SELECT 'JSON_PARSE(a, ''$.x'' AS x)' AS c FROM t");
    }

    @Test
    @DisplayName("JSON_PARSE inside identifiers is not rewritten")
    void ignoresIdentifierGluedMentions() {
        // Presto/Trino-style built-in mentioned by name must not be treated as a call site
        assertThat(SqlPreprocessor.process("SELECT try_json_parse(a) FROM t"))
                .isEqualTo("SELECT try_json_parse(a) FROM t");
        assertThat(SqlPreprocessor.process("SELECT JSON_PARSEx(a) FROM t")).isEqualTo("SELECT JSON_PARSEx(a) FROM t");
        assertThat(SqlPreprocessor.process("SELECT my_json_parse(a) FROM t"))
                .isEqualTo("SELECT my_json_parse(a) FROM t");
    }

    @Test
    @DisplayName("A real call is still rewritten after a comment mention")
    void rewritesRealCallAfterCommentMention() {
        String processed =
                SqlPreprocessor.process("SELECT JSON_PARSE(a, '$.x' AS x) /* JSON_PARSE(b, '$.y' AS y) */ FROM t");
        assertThat(processed).contains("'$.x|^|x|^|VARCHAR(2147483647)'");
        assertThat(processed).doesNotContain("'$.y|^|y'");
        assertThat(processed).contains("/* JSON_PARSE(b, '$.y' AS y) */");
    }
}
