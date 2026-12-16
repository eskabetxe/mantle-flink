# AGENTS.md

Guidance for coding agents (OpenCode, Codex, Claude Code, …) working in this repository. Read this
file first: it holds the rules that apply everywhere. Area-specific context lives in
`mantle-agents/` and is linked at the bottom.

## What this repository is

Mantle is a public umbrella project around Apache Flink: reusable libraries, plus standalone
release tooling for Flink artifacts. There is no application here and no deployment code.

| Path | Role |
|---|---|
| `mantle-libs/` | Maven reactor with the published libraries. |
| `mantle-libs/mantle-flink-functions/` | UDF/UDTF implementations for the Flink SQL and Table API. |
| `mantle-tools/` | Standalone Python/bash release tooling. **Not** a Maven module. |
| `mantle-docs/` | User-facing documentation. Source of truth for behaviour. |
| `mantle-agents/` | These context files. |

## Rules that must not be broken

1. **Artifact naming**: `mantle-<engine>-<capability>`, e.g. `mantle-flink-functions`. The engine
   goes in the artifactId; the groupId stays `pro.boto.mantle`. No Flink version in artifactIds or
   library versions.
2. **Two version axes**: libraries use their own semver via `${revision}`; `mantle-flink-bom` is
   versioned by the Flink release (`2.3.0`) with an optional numeric revision (`2.3.0.1`) because
   Maven Central releases are immutable.
3. **Flink is `provided`** in libraries, with the version managed by the reactor parent
   (`flink.version`). Never bundle or shade Flink into a library.
4. **`mantle-tools/` stays outside the reactor.** Its scripts follow Flink releases, not the
   libraries' version, and they need network access.
5. **Generated files are never committed**: `mantle-tools/flink-bom/pom.xml`, `*.tgz`,
   `mantle-tools/flink-bom/flink-*/`, `mantle-tools/pyflink-docker/Dockerfile`, `target/`,
   `.flattened-pom.xml`. They are all gitignored; if one shows up in `git status`, delete it.
6. **Docs move with code.** Any change to behaviour, usage, coordinates, release steps or
   compatibility goes into `mantle-docs/` in the same change. Do not add module-level READMEs;
   `mantle-docs/` is the only documentation layer.
7. **Formatting is enforced** by Spotless at the `validate` phase. Run `mvn -q spotless:apply`
   before `mvn verify`.

## Commands

```sh
mvn verify                                        # compile, test, spotless check, jar/sources/javadoc
mvn -q spotless:apply                             # fix formatting
mvn -pl mantle-libs/mantle-flink-functions test   # one module
./mantle-tools/release.sh 2.3.0 17                # BOM + Docker image for one Flink release
```

Java 21 and Maven 3.9+ are required. Python 3 and Docker are only needed for `mantle-tools/`.

## Conventions worth knowing

- `mvn verify` must stay runnable offline after the first build: no module may download Flink
  distributions. That is why the BOM generator is a script.
- Tests do not start a Flink cluster. For `TableFunction`, feed it a collector and assert on what
  it collected — Flink's `ListCollector` for row-by-row assertions, or a small `Collector` storing
  the last row when a test calls `eval` once (see `JsonParseExecutorTestSupport`); a local
  batch-mode `TableEnvironment` is allowed for SQL-level tests.
- `org.apache.flink.util.Collector` is not a functional interface; use
  `org.apache.flink.api.common.functions.util.ListCollector` in tests.
- The generated BOM keeps the external parent `pro.boto:boto:1.0.0` on purpose. Read the comment in
  `mantle-tools/flink-bom/pom-generator.py` before changing it.
- Do not bump `flink.version` casually: it is the line the libraries compile and test against.
  Changing it means re-running the test suite and updating the compatibility statement in
  `mantle-docs/libraries/mantle-flink-functions.md`.

## Area context

| Area | Read before touching |
|---|---|
| `mantle-libs/` | [`mantle-agents/libs.md`](mantle-agents/libs.md) |
| `mantle-tools/` | [`mantle-agents/tools.md`](mantle-agents/tools.md) |
| `mantle-docs/` | [`mantle-agents/docs.md`](mantle-agents/docs.md) |
| Cross-cutting design decisions | [`mantle-agents/design.md`](mantle-agents/design.md) |
