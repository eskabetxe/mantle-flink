package pro.boto.mantle.flink.functions.udtf.jsonunnest;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.flink.api.common.functions.util.ListCollector;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

class JsonUnnestTest {

    private final List<String> rows = new ArrayList<>();
    private final JsonUnnest function = new JsonUnnest();

    JsonUnnestTest() {
        function.setCollector(new ListCollector<>(rows));
    }

    @Test
    void emitsEachElementAsAJsonString() {
        function.eval("[1, \"a\", {\"id\":2}, [3]]");

        assertEquals(List.of("1", "\"a\"", "{\"id\":2}", "[3]"), rows);
    }

    @Test
    void emitsNothingForNullOrBlankInput() {
        function.eval(null);
        function.eval("");
        function.eval("   ");

        assertTrue(rows.isEmpty());
    }

    @Test
    void rejectsNonArrayJson() {
        assertThrows(JsonUnnestException.class, () -> function.eval("{\"id\":1}"));
        assertThrows(JsonUnnestException.class, () -> function.eval("\"scalar\""));
    }

    @Test
    void rejectsMalformedJson() {
        assertThrows(JsonUnnestException.class, () -> function.eval("[1,"));
    }
}
