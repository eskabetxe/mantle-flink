# Design decisions — agent context

Cross-cutting decisions that shape module boundaries and published coordinates. Read this before
changing the reactor layout, adding a module, or touching release coordinates.

The public contract (what consumers see) is in `mantle-docs/artifacts.md`. This file holds the
rationale; keep the two in sync when a rule changes.

## Naming rule

`mantle-<engine>-<capability>`, for example `mantle-flink-functions`:

- Engine (`flink`) goes in the artifactId, never the groupId. The groupId stays `pro.boto.mantle` so
  a second engine would not need a new groupId.
- Capability is functional (`functions`, `bom`, `connectors`). Thematic names are acceptable for
  directories and tool/role groups, never for published artifactIds.
- No Flink version in an artifactId or a library version.

Enforced by review, not by the build: nothing validates coordinates automatically.

## Function catalogue and modules

- `MantleRegistry` is a static catalogue only: maps SQL names to UDF/UDTF classes
  (`FUNCTIONS`), lists `ModuleRegistrar`s (`MODULES`), and offers `register(TableEnvironment)`.
  It does not implement Flink's `Module`.
- Ordinary UDF/UDTFs register directly with `createTemporarySystemFunction`; they never implement
  `Module`. A Flink `Module` is only needed for functions exposed as a built-in function definition
  with custom call syntax/type inference (currently `JSON_PARSE`).
- `ModuleRegistrar` is the library contract for loading a module and returning the usable
  environment (it may wrap the environment, e.g. for SQL preprocessing). `JsonParseModule`
  implements Flink `Module` + `ModuleRegistrar` and stays JSON_PARSE-specific in
  `udtf.jsonparse`. Load modules under a module name (`json_parse`), not a function name.
- Public runtime failures use specific `<Feature>Exception` classes where failure is part of the
  contract (`JsonParseException`, `JsonUnnestException`, `JsonKeepException`); invalid
  arguments/config use standard `IllegalArgumentException`; internal control-flow exceptions stay
  package-private. Do not add a catch-all `MantleFunctionException` or one exception per UDF.

## Two version axes

| What | Version | Bumped when |
|---|---|---|
| `mantle-libs/*` | `${revision}` — the library's own semver | The library changes |
| `mantle-flink-bom` | Flink release + numeric revision | Flink releases, or the BOM is rebuilt |

Never couple them: a Flink patch must not force a library release, and a library change must not
force a BOM release.

## Why `mantle-tools/` is outside the reactor

- The BOM generator downloads the Flink source and binary distributions (~45 MB) and inspects them.
  A build module doing that would make `mvn verify` slow and network-bound.
- The tools follow the Apache Flink release cycle; the reactor follows the libraries' version.
- Keeping them separate means a Flink release never requires touching the reactor, and vice versa.

Do not add `mantle-tools/` to `<modules>`, and do not make the reactor depend on it.

## Why the BOM keeps `pro.boto:boto:1.0.0` as parent

- The BOM is released with an immutable version (`2.3.0`, `2.3.0.1`) and must be buildable from the
  published tree alone. It cannot inherit `mantle-parent`, whose version is `${revision}`
  (`1-SNAPSHOT`).
- `pro.boto:boto:1.0.0` is published and immutable on Maven Central
  ([proboto-pom](https://github.com/eskabetxe/proboto-pom)), so the generated POM is reproducible.
- It contributes `distributionManagement`, the Central publishing plugin and the `release` profile
  with GPG signing. Inlining that into a parentless POM would mean manually mirroring every future
  publishing change.

The decision is recorded in `PUBLISHING_PARENT` inside `mantle-tools/flink-bom/pom-generator.py`.
Changing it means changing the release model first.

## Flatten plugin

`<updatePomFile>true</updatePomFile>` is mandatory. For `pom` packaging the flatten plugin defaults
to keeping the original POM, which installs and deploys parents whose version is still
`${revision}`; consumers then cannot resolve the modules that inherit them. Verify with
`mvn -q install` and grep the installed POMs for `${revision}`.
