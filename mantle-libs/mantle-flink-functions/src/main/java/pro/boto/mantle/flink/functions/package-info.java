/**
 * User-defined functions for the Apache Flink SQL and Table API.
 *
 * <p>Includes scalar functions under {@code udf.*} (temporal conversion, JSON minification and
 * filtering) and table functions under {@code udtf.*} ({@code JSON_UNNEST} and the {@code JSON_PARSE}
 * module). {@link pro.boto.mantle.flink.functions.MantleRegistry} maps the conventional SQL names
 * to their implementation classes.
 *
 * <p>The classes here are built and tested against Apache Flink 2.3.0 (the {@code 2.x} line) and
 * depend on Flink in {@code provided} scope: the runtime on the cluster supplies Flink itself, so
 * consumers should align their Flink artifact versions with {@code mantle-flink-bom}.
 *
 * <p>See {@code mantle-docs/libraries/mantle-flink-functions.md} for the full compatibility
 * statement.
 */
package pro.boto.mantle.flink.functions;
