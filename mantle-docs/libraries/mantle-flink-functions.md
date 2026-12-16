# Mantle Flink Functions

User-defined functions (UDF and UDTF) for the Apache Flink SQL and Table API.

## Compatibility

Built and tested against **Apache Flink 2.3.0** (the `2.x` line). Later `2.x` minors are expected
to work but are not exercised by the build; patch releases that break binary compatibility will be
declared here.

Flink itself is a `provided` dependency of this library: the functions are loaded by the Flink
runtime, so the version on the cluster wins and no Flink classes are bundled. Declare Flink as
`provided` in your own project too, and align its artifact versions with `mantle-flink-bom` (see
[the BOM](../tools/flink-bom.md)). How to declare *this* artifact is a separate choice — see
[Dependency](#dependency).

## Dependency

How you declare `mantle-flink-functions` depends on how the job is packaged.

**Bundled in the job jar (recommended).** Keep the default `compile` scope so the shade or assembly
plugin packages the functions into the job jar. Flink itself stays `provided`, which the BOM already
takes care of, so no Flink classes are bundled:

```xml
<dependency>
    <groupId>pro.boto.mantle</groupId>
    <artifactId>mantle-flink-functions</artifactId>
    <version>0.1.0</version> <!-- replace with the current release -->
</dependency>
```

**Installed on the cluster classpath.** If the jar is copied into `$FLINK_HOME/lib` (or is
otherwise already on the cluster classpath) instead of being bundled, declare it `provided` so it is
not packaged a second time:

```xml
<dependency>
    <groupId>pro.boto.mantle</groupId>
    <artifactId>mantle-flink-functions</artifactId>
    <version>0.1.0</version> <!-- replace with the current release -->
    <scope>provided</scope>
</dependency>
```

The one combination that does not work is a `provided` library expected inside a shaded job jar:
shade and assembly omit `provided` dependencies, so the job fails at startup with
`ClassNotFoundException`.

The library has compile-scope dependencies on `jackson-core` and `jackson-databind` (used by the
JSON functions), and a `provided` dependency on `slf4j-api`
(provided by the Flink runtime). A shade/assembly plugin that packages the library will pull the
compile-scope dependencies into the job jar too.

The jar, sources and javadoc are published together, so IDEs can navigate into the sources.

## Usage

Register everything in one call with `MantleRegistry.register`: it registers every scalar and
table function under its conventional SQL name and loads the JSON_PARSE module (returning a
`TableEnvironment` wrapper, so keep using the returned reference):

```java
import pro.boto.mantle.flink.functions.MantleRegistry;

TableEnvironment env = MantleRegistry.register(
        TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build()));

Row row = env.sqlQuery("""
        SELECT * FROM TABLE(JSON_PARSE('{"id": 1, "name": "Alice"}',
            '$.id' AS id RETURNING BIGINT,
            '$.name' AS name RETURNING STRING))
        """).execute().collect().next();
```

`MantleRegistry.FUNCTIONS` and `MantleRegistry.MODULES` are also exposed for
environment-specific wiring, and individual functions can be registered manually:

```sql
CREATE FUNCTION json_keep AS 'pro.boto.mantle.flink.functions.udf.json.JsonKeep';
```

`JSON_PARSE` is a built-in function exposed by a Flink module, and its SQL syntax is rewritten by a
`TableEnvironment` wrapper. If you only need that module, load it with `JsonParseModule.register`
and keep using the returned environment so the pre-processing runs:

```java
TableEnvironment env = new JsonParseModule().register(
        TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build()));
```

For the Table API, instantiate the classes directly and use `call`/`joinLateral` as usual.

## Functions

### `JSON_MINIFY` (UDF)

Removes unnecessary whitespace from a JSON string to reduce its size. Optionally unstringifies
nested JSON strings so an embedded JSON document becomes an inline object/array.

```sql
JSON_MINIFY(json_string, [unstringify])
```

| Argument | Type | Default | Meaning |
|---|---|---|---|
| `json_string` | `STRING` | — | JSON string to minify. |
| `unstringify` | `BOOLEAN` | `true` | When true, minify nested JSON objects/arrays stored inside string values. |

Returns `STRING`. `null`, empty or blank input returns `null`; if minification fails the original
input is returned unchanged.

```sql
SELECT JSON_MINIFY('{ "name": "John", "age": 30 }');
-- '{"name":"John","age":30}'

SELECT JSON_MINIFY('{"data": "{\\"nested\\": \\"value\\"}"}');
-- '{"data":{"nested":"value"}}'

SELECT JSON_MINIFY('{"data": "{\\"nested\\": \\"value\\"}"}', false);
-- '{"data":"{\\"nested\\":\\"value\\"}"}'
```

### `JSON_UNNEST` (UDTF)

Unnests a JSON array into rows; each element becomes a row with a single `STRING` column holding
the element serialized as JSON.

```sql
JSON_UNNEST(json_array_string)
```

`null` or blank input emits no rows. Non-array JSON or malformed JSON throws
`JsonUnnestException`.

```sql
SELECT * FROM TABLE(JSON_UNNEST('[1,2,3]'));
-- '1', '2', '3'

SELECT * FROM TABLE(JSON_UNNEST('[{"id":1},{"id":2}]'));
-- '{"id":1}', '{"id":2}'
```

### `JSON_PARSE` (UDTF)

Parses a JSON object string into a row with a schema declared in the call. It reads the JSON once
and extracts all requested fields, including nested paths, avoiding repeated `JSON_VALUE` calls.

```sql
JSON_PARSE(json_string, <json_path> AS <field_name> [RETURNING <type>], ...)
JSON_PARSE(json_string, <json_path> AS <field_name> [RETURNING <type>], ..., null_if_fails)
```

| Argument | Meaning |
|---|---|
| `json_string` | JSON string to parse. |
| `<json_path>` | Dot path to the field (for example `$.id`, `$.metadata.source`). Array indices and wildcards are not supported in paths. |
| `AS <field_name>` | Output column name. |
| `RETURNING <type>` | Optional SQL type; defaults to `STRING`. Supports scalar types, `ARRAY<...>`, `ROW<...>` and `MAP<...>`. Temporal types accept epoch numbers and ISO-8601 text with the same semantics as `PARSE_TIMESTAMP`/`PARSE_DATE`/`PARSE_TIME` (`TIME` accepts micros past midnight, e.g. Debezium `MicroTime`, or ISO local time). |
| `null_if_fails` | Optional trailing `BOOLEAN` (default `false`). When `true`, malformed JSON emits a single row with all requested fields `null`, and a field conversion failure sets only that field to `null` instead of throwing. |

Requires the `JsonParseModule` to be loaded (see [Usage](#usage)). `null` input emits no rows; a path
that is absent in an otherwise valid object yields `null` for that field; a field whose JSON value
cannot be converted to its requested type sets only that field to `null` when `null_if_fails` is
`true` (otherwise it throws). Malformed JSON throws `JsonParseException` unless `null_if_fails` is
`true`, in which case a single all-null row is emitted. Objects and arrays returned as `STRING` are
serialized back to JSON text.

```sql
SELECT * FROM TABLE(JSON_PARSE('{"id": 1, "name": "Alice"}',
    '$.id' AS id RETURNING BIGINT,
    '$.name' AS name RETURNING STRING));
-- | id | name  |
-- |  1 | Alice |

SELECT * FROM TABLE(JSON_PARSE('{"info": null}',
    '$.info' AS info, '$.info.code' AS code));
-- | info | code |
-- | null | null |

SELECT * FROM TABLE(JSON_PARSE('not json', '$.id' AS id RETURNING BIGINT, true));
-- | id   |
-- | null |

SELECT * FROM TABLE(JSON_PARSE('{"id":"bad","name":"Alice"}',
    '$.id' AS id RETURNING BIGINT, '$.name' AS name, true));
-- | id   | name  |
-- | null | Alice |
```

### `JSON_KEEP` (UDF)

Returns the input JSON with only the selected leaf paths retained. Designed for very wide records
that carry many fields when only a few are needed.

```sql
JSON_KEEP(json_string, <path>[, <path> ...])
JSON_KEEP(json_string, <path>[, <path> ...], null_if_fails)
```

Supported path syntax:

- dot notation: `$.a.b`
- quoted key: `$["key"]` or `$['key']`
- array wildcard: `$.items[*]`
- leading `$` is optional
- indices (`[0]`), filters and recursive descent (`..`) are not supported

Each path must terminate at a scalar (leaf) or at an array value; a path terminating at an object,
or whose shape contradicts the data, fails closed with `JsonKeepException` rather than
emitting an empty value (or returns `null` when `null_if_fails` is `true`). Kept numeric
scalars keep their original textual representation and string content is preserved (string escape
sequences are normalized); kept containers are emitted minified. The original unfiltered source is
never returned.

| Argument | Type | Default | Meaning |
|---|---|---|---|
| `json_string` | `STRING` | — | JSON object or array string to filter. |
| `path` | `STRING` (variadic) | — | One or more paths to keep; at least one non-blank path is required. |
| `null_if_fails` | `BOOLEAN` | `false` | Optional trailing flag: return `null` instead of throwing on malformed input or an unsatisfiable path. |

`null` JSON returns `null` (after path validation). An absent key on a shape-compatible container is
a no-op.

```sql
SELECT JSON_KEEP('{"a":1,"b":2,"c":3}', '$.a', '$.c');
-- {"a":1,"c":3}

SELECT JSON_KEEP('{"items":[{"id":1,"x":9},{"id":2,"x":8}]}', '$.items[*].id');
-- {"items":[{"id":1},{"id":2}]}

SELECT JSON_KEEP('not json', '$.a', true);
-- null
```

### `PARSE_TIMESTAMP` (UDF)

Converts an epoch or ISO-8601 timestamp string to `TIMESTAMP(6)`. Unlike BigQuery's
`PARSE_TIMESTAMP(format, value)`, there is no format-string argument: input is either an epoch
number or ISO-8601 text, and the epoch unit is auto-detected.

```sql
PARSE_TIMESTAMP(epoch_or_time)
PARSE_TIMESTAMP(epoch_or_time, zone_id)
PARSE_TIMESTAMP(epoch_or_time, null_if_fails)
PARSE_TIMESTAMP(epoch_or_time, zone_id, null_if_fails)
```

- Numeric epochs are auto-detected as seconds, milliseconds, microseconds or nanoseconds; epochs
  smaller than `100000000` are rejected as implausible.
- Digit-only strings are treated as epochs.
- Other strings are parsed as ISO-8601, including optional offsets, `+HHmm` offsets and
  space-separated date/time; values without an offset are interpreted as UTC.
- `zone_id` (STRING, default `'UTC'`) converts the result into that zone.
- `null_if_fails` (BOOLEAN, default `false`) returns `null` instead of throwing on parse failure.

```sql
SELECT PARSE_TIMESTAMP(1672531200000);
-- '2023-01-01 00:00:00.000000'

SELECT PARSE_TIMESTAMP(1672531200000, 'America/New_York');
-- '2022-12-31 19:00:00.000000'

SELECT PARSE_TIMESTAMP('2023-10-27T10:00:00Z', 'America/Sao_Paulo');
-- '2023-10-27 07:00:00.000000'
```

### `PARSE_DATE` (UDF)

Converts an epoch in days or an ISO date string to `DATE`. No format-string argument is accepted.

```sql
PARSE_DATE(epoch_days_or_iso_date)
```

`null` or blank input returns `null`; digit-only strings are treated as epoch days.

```sql
SELECT PARSE_DATE(20565);            -- 2026-04-22
SELECT PARSE_DATE('2026-04-22');     -- 2026-04-22
```

### `PARSE_TIME` (UDF)

Converts epoch microseconds past midnight (Debezium `MicroTime`) or an ISO time string to
`TIME(3)`. Flink's planner supports `TIME` precision only up to 3 (milliseconds), so finer
sub-millisecond components are truncated.

```sql
PARSE_TIME(time_or_micros)
```

- Numeric input and digit-only strings are treated as microseconds past midnight, valid in
  `[0, 86_400_000_000)` (out-of-range values throw `IllegalArgumentException`).
- Other strings are parsed as ISO-8601 local times (for example `10:15:30`).
- `null` or blank input returns `null`.

```sql
SELECT PARSE_TIME(49140000000);      -- 13:39:00
SELECT PARSE_TIME('49140000000');    -- 13:39:00
SELECT PARSE_TIME('10:15:30');       -- 10:15:30
```

## Development

```sh
mvn -pl mantle-libs/mantle-flink-functions test
```

Most tests are unit tests: `TableFunction.setCollector` is fed with a collector so each test can
assert on the emitted rows directly — Flink's `ListCollector` for row-by-row assertions, or a small
`Collector` storing the last row where a test calls `eval` once (see `JsonParseExecutorTestSupport`).
SQL-level tests (`MantleRegistryTest`, `JSON_PARSE`, `JSON_KEEP`, and the temporal `*SqlTest`
classes) use a local batch-mode `TableEnvironment` (test-scope `flink-table-planner` and
`flink-clients` dependencies), which runs in-process without starting a Flink cluster. Keep new
functions testable this way; anything that needs a cluster belongs in an integration test module.
