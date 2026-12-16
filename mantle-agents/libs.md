# Libraries — agent context

Read this before changing anything under `mantle-libs/`.

## Layout

```
mantle-libs/                        # aggregator: parent, module list, sources+javadoc plugins
  mantle-flink-functions/           # pro.boto.mantle:mantle-flink-functions
    src/main/java/pro/boto/mantle/flink/functions/
      MantleRegistry.java           # SQL-name -> implementation catalogue + register(env)
      ModuleRegistrar.java          # interface for modules that register/wrap the env
      udf/                          # scalar functions; json/, temporal/; shared UdfInputTypeStrategy
      udtf/                         # table functions; jsonparse/ (module), jsonunnest/
    src/test/java/pro/boto/mantle/flink/functions/
```

The reactor parent is `pro.boto.mantle:mantle-parent` at the repository root. It declares the
dependency management for Flink, Jackson, SLF4J, AssertJ and JUnit, the surefire version, the
flatten plugin (needed to publish `${revision}`) and the Central publishing plugin.

Flatten must keep `<updatePomFile>true</updatePomFile>`: for `pom` packaging the plugin defaults to
keeping the original POM, which would install and deploy parents whose version is still
`${revision}`. Consumers then fail to resolve the modules that inherit them. Verify with
`mvn -q install` and check that the installed POM contains no `${revision}` placeholder.

## Dependency policy

- Flink artifacts are `provided`. The runtime supplies them; bundling them breaks jobs on a
  cluster and bloats the jar.
- Consumer scope for a Mantle library is not the same decision: `compile` when the job jar shades
  it, `provided` only when the jar is installed on the cluster classpath. Documented in
  `mantle-docs/libraries/mantle-flink-functions.md`; keep that wording accurate when adding a
  library.
- Versions come from the root `pom.xml`; never repeat a version in a module POM.
- `maven-source-plugin` and `maven-javadoc-plugin` are configured in `mantle-libs/pom.xml`, not in
  the root, so only published libraries attach sources and javadoc.
- The `release` profile in the root enables `maven-gpg-plugin`. `mvn verify` must pass without it;
  only `-Prelease` deployments sign.

## Testing

- Unit tests only, no `MiniCluster` and no cluster. A `TableFunction` is tested by feeding it a
  collector and asserting on what it collected: `setCollector(new ListCollector<>(rows))` for
  row-by-row assertions, or the shared `JsonParseExecutorTestSupport` (builds the executor, stores
  the last emitted row) when a test calls `eval` once.
- SQL-level tests (type inference, function modules such as `JSON_PARSE`) may use a local
  batch-mode `TableEnvironment` with the test-scope `flink-table-planner_${scala.binary.version}`
  and `flink-clients` dependencies; it runs in-process without starting a cluster.
- `org.apache.flink.util.Collector` has two abstract methods and cannot be a lambda; that is why
  `ListCollector` (or a small anonymous `Collector`) is used.
- JUnit 6 requires surefire 3.x, which the parent sets. Newer tests use AssertJ
  (`org.assertj:assertj-core`, test scope) alongside JUnit assertions.

## Style

Spotless runs `palantir-java-format`, removes unused imports, orders imports
`pro.boto, <others>, java, javax`, trims trailing whitespace and ends files with a newline. Run
`mvn -q spotless:apply`; do not hand-format against the rules.

Javadoc is published, so public classes and methods need it. Use `{@code ...}` for literals and
`<pre>{@code ...}</pre>` for examples.

## Adding a function

1. Add the class under `pro.boto.mantle.flink.functions` (`udf/` or `udtf/`), named to match its
   SQL name (`JSON_KEEP` -> `JsonKeep`).
2. Register ordinary UDF/UDTF classes in `MantleRegistry.FUNCTIONS`; a function that needs a Flink
   `Module`/`BuiltInFunctionDefinition` or SQL preprocessing is exposed by a `ModuleRegistrar`
   listed in `MantleRegistry.MODULES` (see [`design.md`](design.md)).
3. Null-safe behaviour and argument validation belong in the function; SQL callers cannot rely on
   the planner to guard them.
4. Add tests that cover `null`, empty input and boundary values; SQL-level tests use a local batch
   `TableEnvironment`, as in `MantleRegistryTest` and the `*SqlTest` classes.
5. Document the signature and behaviour in `mantle-docs/libraries/mantle-flink-functions.md`.

## Adding a library module

1. New directory under `mantle-libs/`, `<parent>` = `pro.boto.mantle:mantle-libs`, version
   `${revision}`.
2. Add it to `mantle-libs/pom.xml` `<modules>`.
3. Add dependency management entries in the root `pom.xml` if the artifact should be consumable
   without an explicit version.
4. Add a docs page under `mantle-docs/libraries/` and link it from `mantle-docs/index.md`.

## Compatibility policy

The build targets Flink 2.3.0 (`flink.version` in the root POM). The docs state that later 2.x
minors are expected to work but are untested. If `flink.version` changes, update:

- `mantle-docs/libraries/mantle-flink-functions.md` (Compatibility section),
- `package-info.java` in the functions package,
- this file, if the testing approach changes.

Never put the Flink version into an artifactId or a library version; consumers align through
`mantle-flink-bom`.
