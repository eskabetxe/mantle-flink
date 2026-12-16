package pro.boto.mantle.flink.functions.udf.json;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class JsonKeepTest {

    private static JsonKeep udf;

    @BeforeEach
    void setUp() throws Exception {
        udf = new JsonKeep();
        udf.open(null);
    }

    @AfterEach
    void tearDown() throws Exception {
        udf.close();
    }

    @Test
    void keepsTopLevelFields() {
        String input = "{\"a\":1,\"b\":2,\"c\":3}";
        assertThat(udf.eval(input, new String[] {"$.a", "$.c"})).isEqualTo("{\"a\":1,\"c\":3}");
    }

    @Test
    void keepsNestedField() {
        String input = "{\"a\":{\"b\":1,\"c\":2},\"d\":3}";
        assertThat(udf.eval(input, new String[] {"$.a.b"})).isEqualTo("{\"a\":{\"b\":1}}");
    }

    @Test
    void parentObjectPathThrows() {
        // $.a on an object is invalid — objects are not leaves; use $.a.b instead.
        String input = "{\"a\":{\"b\":1,\"c\":2},\"d\":3}";
        assertThatThrownBy(() -> udf.eval(input, new String[] {"$.a"}))
                .isInstanceOf(RuntimeException.class)
                .isNotInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void childPathKeepsOnlyNamedField() {
        // $.a.b keeps only b, not the sibling c.
        String input = "{\"a\":{\"b\":1,\"c\":2}}";
        assertThat(udf.eval(input, new String[] {"$.a.b"})).isEqualTo("{\"a\":{\"b\":1}}");
    }

    @Test
    void arrayWildcard() {
        String input = "{\"items\":[{\"id\":1,\"x\":9},{\"id\":2,\"x\":8}]}";
        assertThat(udf.eval(input, new String[] {"$.items[*].id"})).isEqualTo("{\"items\":[{\"id\":1},{\"id\":2}]}");
    }

    @Test
    void arrayLeafKeptAsIs() {
        // $.items terminates at the array — the array is the value, copy it as-is.
        String input = "{\"items\":[1,2,3],\"other\":42}";
        assertThat(udf.eval(input, new String[] {"$.items"})).isEqualTo("{\"items\":[1,2,3]}");
    }

    @Test
    void wildcardOnScalarArrayThrows() {
        String input = "{\"items\":[1,2,3],\"other\":42}";
        assertThatThrownBy(() -> udf.eval(input, new String[] {"$.items[*]"}))
                .isInstanceOf(RuntimeException.class)
                .isNotInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void descendingIntoArrayWithKeyThrows() {
        // $.items.foo navigates into items but uses a string key (no [*]) — a key can't address
        // array elements, so the path can't be satisfied. Fails closed like the scalar case.
        assertThatThrownBy(() -> udf.eval("{\"items\":[1,2,3]}", new String[] {"$.items.foo"}))
                .isInstanceOf(RuntimeException.class)
                .isNotInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void descendingIntoArrayWithKeyNullWhenNullIfFails() {
        // Same mismatch, but opted into fail-closed -> null instead of throwing.
        assertThat(udf.eval("{\"items\":[1,2,3]}", "$.items.foo", true)).isNull();
    }

    @Test
    void wildcardOnObjectThrows() {
        // $.items[*] expects an array, but items is an object — a wildcard can't address object
        // keys, so the path can't be satisfied. Mirror of the key-into-array case.
        assertThatThrownBy(() -> udf.eval("{\"items\":{\"a\":1}}", new String[] {"$.items[*]"}))
                .isInstanceOf(RuntimeException.class)
                .isNotInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void wildcardOnObjectNullWhenNullIfFails() {
        // Same mismatch, but opted into fail-closed -> null instead of throwing.
        assertThat(udf.eval("{\"items\":{\"a\":1}}", "$.items[*]", true)).isNull();
    }

    @Test
    void bracketedPathSyntax() {
        String input = "{\"weird key\":{\"x\":1,\"y\":2}}";
        assertThat(udf.eval(input, new String[] {"$['weird key'].x"})).isEqualTo("{\"weird key\":{\"x\":1}}");
    }

    @Test
    void unterminatedQuotedKeyPathThrows() {
        assertThatThrownBy(() -> udf.eval("{\"key\":1}", new String[] {"$['key"}))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void quotedKeyMissingClosingBracketPathThrows() {
        assertThatThrownBy(() -> udf.eval("{\"key\":1}", new String[] {"$['key'"}))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void paddedWildcardPathThrows() {
        assertThatThrownBy(() -> udf.eval("{\"items\":[1,2]}", new String[] {"$.items[*foo]"}))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void unterminatedWildcardPathThrows() {
        assertThatThrownBy(() -> udf.eval("{\"items\":[1,2]}", new String[] {"$.items[*"}))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void numericArrayIndexPathThrows() {
        assertThatThrownBy(() -> udf.eval("{\"items\":[1,2,3]}", new String[] {"$.items[0].id"}))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void invalidStringEscapeThrows() {
        // "\q" is not a legal JSON escape -> malformed input fails closed.
        assertThatThrownBy(() -> udf.eval("{\"a\":\"\\q\"}", new String[] {"$.a"}))
                .isInstanceOf(RuntimeException.class)
                .isNotInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void invalidStringEscapeInUnkeptFieldThrows() {
        // Malformed content in a discarded field is still malformed input -> fails closed.
        assertThatThrownBy(() -> udf.eval("{\"a\":1,\"b\":\"\\q\"}", new String[] {"$.a"}))
                .isInstanceOf(RuntimeException.class)
                .isNotInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void invalidNumberLiteralThrows() {
        // 1e is not a complete JSON number -> would otherwise be emitted verbatim as invalid JSON.
        assertThatThrownBy(() -> udf.eval("{\"a\":1e}", new String[] {"$.a"}))
                .isInstanceOf(RuntimeException.class)
                .isNotInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void invalidKeywordLiteralThrows() {
        // tru is not true/false/null -> fails closed instead of being copied through.
        assertThatThrownBy(() -> udf.eval("{\"a\":tru}", new String[] {"$.a"}))
                .isInstanceOf(RuntimeException.class)
                .isNotInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void validNumberFormatsKept() {
        String input = "{\"a\":-1.5e10,\"b\":0,\"c\":true,\"d\":null}";
        assertThat(udf.eval(input, new String[] {"$.a", "$.b", "$.c", "$.d"}))
                .isEqualTo("{\"a\":-1.5e10,\"b\":0,\"c\":true,\"d\":null}");
    }

    @Test
    void minifiesKeptValues() {
        String input = "{ \"a\" : { \"b\" : 1 , \"c\" : 2 } }";
        assertThat(udf.eval(input, new String[] {"$.a.b", "$.a.c"})).isEqualTo("{\"a\":{\"b\":1,\"c\":2}}");
    }

    @Test
    void preservesStringContents() {
        String input = "{\"a\":\"hello world\",\"b\":\"drop\"}";
        assertThat(udf.eval(input, new String[] {"$.a"})).isEqualTo("{\"a\":\"hello world\"}");
    }

    @Test
    void preservesEscapedQuotesInValues() {
        String input = "{\"a\":\"he said \\\"hi\\\"\",\"b\":1}";
        assertThat(udf.eval(input, new String[] {"$.a"})).isEqualTo("{\"a\":\"he said \\\"hi\\\"\"}");
    }

    @Test
    void unmatchedPathsAreNoOps() {
        String input = "{\"a\":1,\"b\":2}";
        assertThat(udf.eval(input, new String[] {"$.nope", "$.a"})).isEqualTo("{\"a\":1}");
    }

    @Test
    void blankPathThrows() {
        assertThatThrownBy(() -> udf.eval("{\"a\":1,\"b\":2}", new String[] {"$.a", "   "}))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void nullPathsThrows() {
        // No paths configured -> the function was used incorrectly.
        assertThatThrownBy(() -> udf.eval("{\"a\":1}", null)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void emptyPathListThrows() {
        assertThatThrownBy(() -> udf.eval("{\"a\":1}", new String[] {})).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void allBlankPathsThrow() {
        // Every entry is blank/null -> nothing to keep -> misconfiguration.
        assertThatThrownBy(() -> udf.eval("{\"a\":1,\"b\":2}", new String[] {"", "   ", null}))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void pathValidationFiresEvenWhenJsonNull() {
        // Path validation runs before the null-json short-circuit, so a misconfigured
        // call fails regardless of the row value.
        assertThatThrownBy(() -> udf.eval(null, new String[] {})).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void rootPathThrows() {
        // '$' names no column -> ignored, leaving an empty keep set -> misconfiguration.
        assertThatThrownBy(() -> udf.eval("{\"a\":1,\"b\":{\"c\":2}}", new String[] {"$"}))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void nullJsonReturnsNull() {
        // Valid paths -> null input propagates to null output.
        assertThat(udf.eval(null, new String[] {"$.a"})).isNull();
    }

    @Test
    void topLevelScalarThrows() {
        // A bare scalar has no fields to keep, and echoing it would leak unfiltered source.
        assertThatThrownBy(() -> udf.eval("\"secret\"", new String[] {"$.a"}))
                .isInstanceOf(RuntimeException.class)
                .isNotInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> udf.eval("42", new String[] {"$.a"}))
                .isInstanceOf(RuntimeException.class)
                .isNotInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void topLevelScalarNullWhenNullIfFails() {
        assertThat(udf.eval("\"secret\"", "$.a", true)).isNull();
    }

    @Test
    void emptyDocumentThrows() {
        // Empty / whitespace-only input is not a JSON object or array.
        assertThatThrownBy(() -> udf.eval("", new String[] {"$.a"}))
                .isInstanceOf(RuntimeException.class)
                .isNotInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> udf.eval("   \n", new String[] {"$.a"}))
                .isInstanceOf(RuntimeException.class)
                .isNotInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void emptyDocumentNullWhenNullIfFails() {
        assertThat(udf.eval("", "$.a", true)).isNull();
    }

    @Test
    void missingCommaBetweenMembersThrows() {
        assertThatThrownBy(() -> udf.eval("{\"a\":1 \"b\":2}", new String[] {"$.a"}))
                .isInstanceOf(RuntimeException.class)
                .isNotInstanceOf(IllegalArgumentException.class);
        assertThat(udf.eval("{\"a\":1 \"b\":2}", "$.a", true)).isNull();
    }

    @Test
    void allFieldsFilteredOut() {
        String input = "{\"a\":1,\"b\":2}";
        assertThat(udf.eval(input, new String[] {"$.none"})).isEqualTo("{}");
    }

    @Test
    void descendingIntoScalarThrowsByDefault() {
        // $.a.b needs a to be an object, but a is a scalar -> the path can't be satisfied.
        assertThatThrownBy(() -> udf.eval("{\"a\":\"secret\",\"d\":1}", new String[] {"$.a.b"}))
                .isInstanceOf(RuntimeException.class)
                .isNotInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void deepDescendIntoScalarThrows() {
        // $.a.b.c on {"a":{"b":1}} -> b is a scalar, so .c can't descend -> fail.
        assertThatThrownBy(() -> udf.eval("{\"a\":{\"b\":1}}", new String[] {"$.a.b.c"}))
                .isInstanceOf(RuntimeException.class)
                .isNotInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void descendingIntoScalarNullWhenNullIfFails() {
        // Same mismatch, but opted into fail-closed -> null instead of throwing.
        assertThat(udf.eval("{\"a\":{\"b\":1}}", "$.a.b.c", true)).isNull();
    }

    @Test
    void validUnicodeEscapeInKeyMatches() {
        String input = "{\"caf\\u00e9\":1,\"other\":2}";
        assertThat(udf.eval(input, new String[] {"$.café"})).isEqualTo("{\"café\":1}");
    }

    @Test
    void topLevelArrayWithWildcard() {
        String input = "[{\"a\":1,\"b\":2},{\"a\":3,\"b\":4}]";
        assertThat(udf.eval(input, new String[] {"$[*].a"})).isEqualTo("[{\"a\":1},{\"a\":3}]");
    }

    @Test
    void trailingWhitespaceIsAccepted() {
        // Whitespace after the document is fine.
        assertThat(udf.eval("{\"a\":1}  \n", new String[] {"$.a"})).isEqualTo("{\"a\":1}");
    }

    @Test
    void missingCommaBetweenObjectMembersThrows() {
        // {"a":1 "b":2} is not valid JSON — a separator is required between members.
        assertThatThrownBy(() -> udf.eval("{\"a\":1 \"b\":2}", new String[] {"$.a", "$.b"}))
                .isInstanceOf(RuntimeException.class)
                .isNotInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void missingCommaBetweenArrayElementsThrows() {
        // [1 2] is not valid JSON — elements must be comma-separated.
        assertThatThrownBy(() -> udf.eval("{\"items\":[1 2]}", new String[] {"$.items[*]"}))
                .isInstanceOf(RuntimeException.class)
                .isNotInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void trailingCommaInArrayThrows() {
        assertThatThrownBy(() -> udf.eval("{\"items\":[1,2,]}", new String[] {"$.items[*]"}))
                .isInstanceOf(RuntimeException.class)
                .isNotInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void doubledCommaInArrayThrows() {
        assertThatThrownBy(() -> udf.eval("{\"items\":[1,,2]}", new String[] {"$.items[*]"}))
                .isInstanceOf(RuntimeException.class)
                .isNotInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void trailingCommaInObjectThrows() {
        assertThatThrownBy(() -> udf.eval("{\"a\":1,}", new String[] {"$.a"}))
                .isInstanceOf(RuntimeException.class)
                .isNotInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void emptyArrayIsKept() {
        assertThat(udf.eval("{\"a\":{},\"b\":[]}", new String[] {"$.b"})).isEqualTo("{\"b\":[]}");
    }

    @Test
    void emptyObjectThrows() {
        // An empty object is still an object — not a leaf.
        assertThatThrownBy(() -> udf.eval("{\"a\":{}}", new String[] {"$.a"}))
                .isInstanceOf(RuntimeException.class)
                .isNotInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void missingCommaNullWhenNullIfFails() {
        assertThat(udf.eval("{\"items\":[1 2]}", "$.items[*]", true)).isNull();
    }

    @Test
    void malformedThrowsByDefault() {
        // Default (2-arg / nullIfFails=false): malformed input fails loudly, never echoes the source.
        assertThatThrownBy(() -> udf.eval("{\"a\":1,\"b\":2", new String[] {"$.a"}))
                .isInstanceOf(RuntimeException.class)
                .isNotInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void malformedThrowsWhenNullIfFailsFalse() {
        assertThatThrownBy(() -> udf.eval("{\"a\":1,\"b\":2", "$.a", false)).isInstanceOf(RuntimeException.class);
    }

    @Test
    void truncatedObjectNullWhenNullIfFails() {
        assertThat(udf.eval("{\"a\":1,\"b\":2", "$.a", true)).isNull();
    }

    @Test
    void truncatedArrayNullWhenNullIfFails() {
        assertThat(udf.eval("{\"items\":[{\"id\":1},{\"id\":2}", "$.items[*].id", true))
                .isNull();
    }

    @Test
    void trailingGarbageNullWhenNullIfFails() {
        // Only whitespace may follow the top-level value; anything else -> malformed.
        assertThat(udf.eval("{\"a\":1}garbage", "$.a", true)).isNull();
    }

    @Test
    void trailingCommaNullWhenNullIfFails() {
        assertThat(udf.eval("{\"a\":1},", "$.a", true)).isNull();
    }

    @Test
    void unexpectedTokenInObjectNullWhenNullIfFails() {
        assertThat(udf.eval("{\"a\":1 x}", "$.a", true)).isNull();
    }

    @Test
    void truncatedDiscardedValueNullWhenNullIfFails() {
        // The truncated container is a NON-kept value (skipped path) -> still null.
        assertThat(udf.eval("{\"a\":1,\"b\":[1,2", "$.a", true)).isNull();
    }

    @Test
    void truncatedNestedObjectNullWhenNullIfFails() {
        // A truncated object under a kept path -> null.
        assertThat(udf.eval("{\"a\":{\"b\":1,\"c\":2", "$.a.b", true)).isNull();
    }

    @Test
    void truncatedNestedArrayNullWhenNullIfFails() {
        assertThat(udf.eval("{\"a\":[1,2,3", "$.a[*]", true)).isNull();
    }

    @Test
    void unterminatedStringValueNullWhenNullIfFails() {
        // A kept value whose string is cut off (no closing quote) -> malformed -> null.
        assertThat(udf.eval("{\"a\":\"hello", "$.a", true)).isNull();
    }

    @Test
    void danglingBackslashInStringNullWhenNullIfFails() {
        // A string ending in a lone backslash overruns the input -> malformed -> null.
        assertThat(udf.eval("{\"a\":\"x\\", "$.a", true)).isNull();
    }

    @Test
    void invalidUnicodeEscapeInKeyNullWhenNullIfFails() {
        // \\uZZZZ in a key is not valid hex -> malformed -> null, not a NumberFormatException.
        assertThat(udf.eval("{\"a\\uZZZZ\":1}", "$.a", true)).isNull();
    }

    @Test
    void truncatedUnicodeEscapeInKeyNullWhenNullIfFails() {
        // \\u12 has fewer than four hex digits before the key ends -> malformed -> null.
        assertThat(udf.eval("{\"a\\u12\":1}", "$.a", true)).isNull();
    }

    @Test
    void wideRecordKeepsOnlyRequestedFields() {
        StringBuilder sb = new StringBuilder("{");
        for (int i = 0; i < 900; i++) {
            if (i > 0) sb.append(',');
            sb.append('"').append("f").append(i).append('"').append(':').append(i);
        }
        sb.append('}');
        String input = sb.toString();

        String[] paths = new String[10];
        StringBuilder expected = new StringBuilder("{");
        for (int i = 0; i < 10; i++) {
            int idx = i * 90;
            paths[i] = "$.f" + idx;
            if (i > 0) expected.append(',');
            expected.append('"').append("f").append(idx).append('"').append(':').append(idx);
        }
        expected.append('}');

        assertThat(udf.eval(input, paths)).isEqualTo(expected.toString());
    }

    @Test
    void keepsUserProfileFields() {
        String input =
                """
                {
                  "user_id": 12345,
                  "first_name": "Jane",
                  "last_name": "Doe",
                  "email": "jane.doe@example.com",
                  "phone": "+1-555-0199",
                  "date_of_birth": "1990-03-15",
                  "address": {
                    "street": "123 Main St",
                    "city": "New York",
                    "state": "NY",
                    "zip": "10001",
                    "country": "US"
                  },
                  "membership": {
                    "plan": "premium",
                    "start_date": "2024-01-01",
                    "payment_method": {
                      "type": "credit_card",
                      "last_four": "4242",
                      "expiry": "12/26"
                    }
                  },
                  "preferences": {
                    "language": "en",
                    "notifications": true
                  },
                  "login_history": [
                    {"timestamp": "2026-05-20T10:00:00Z", "ip": "192.168.1.1"},
                    {"timestamp": "2026-05-21T14:30:00Z", "ip": "10.0.0.5"}
                  ]
                }
                """;

        String[] keep = {
            "$.user_id",
            "$.first_name",
            "$.last_name",
            "$.address.city",
            "$.address.country",
            "$.membership.plan",
            "$.preferences.language",
            "$.preferences.notifications",
            "$.login_history[*].timestamp"
        };

        String result = udf.eval(input, keep);

        assertThat(result)
                .isEqualTo(
                        """
                        {"user_id":12345,\
                        "first_name":"Jane",\
                        "last_name":"Doe",\
                        "address":{"city":"New York","country":"US"},\
                        "membership":{"plan":"premium"},\
                        "preferences":{"language":"en","notifications":true},\
                        "login_history":[{"timestamp":"2026-05-20T10:00:00Z"},{"timestamp":"2026-05-21T14:30:00Z"}]}\
                        """);
    }
}
