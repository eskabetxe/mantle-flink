# Artifacts and versions

Everything Mantle publishes lives under the `pro.boto.mantle` groupId and follows
`mantle-<engine>-<capability>`: the engine (`flink` today) is part of the artifactId, and the
capability is the functional name of the artifact.

| Artifact | What it provides | Version follows |
|---|---|---|
| `mantle-flink-functions` | UDF and UDTF implementations for the Flink SQL and Table API. | The library's own semantic version (`0.1.0`, `0.2.0`, …). |
| `mantle-flink-bom` | Dependency management for Apache Flink artifacts, with the modules the runtime provides marked `provided`. | The Apache Flink release (`2.3.0`), plus an optional numeric revision (`2.3.0.1`). |

## Library versions

A library version says when *the library* changed, not which Flink version it targets. The Flink
line a release was built and tested against is stated in that library's documentation — for the
functions, [Flink 2.3.0](libraries/mantle-flink-functions.md).

A Flink patch release does not force a library release, and a library release does not force a new
BOM.

## BOM versions

The BOM is versioned by the Flink release it describes: import `2.3.0` to align every Flink
artifact to 2.3.0. If a BOM must be rebuilt for the same Flink release — a generator fix, or a
module added to it — a numeric revision is appended (`2.3.0.1`, `2.3.0.2`, …), because Maven
Central releases are immutable and an existing version is never replaced.

See [the BOM page](tools/flink-bom.md) for the import snippet and the generator, and
[releasing](releasing.md) for how versions are published.
