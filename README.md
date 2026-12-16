# Mantle

Mantle is a platform around Apache Flink: a home for the libraries and tooling that grow around it.
It publishes reusable Flink libraries to Maven Central and generates the release artifacts that
follow each Flink version.

| Path | What it holds |
|---|---|
| `mantle-agents/` | Context files for coding agents. |
| `mantle-docs/` | Documentation. |
| `mantle-libs/` | Reusable libraries. Maven reactor. |
| `mantle-tools/` | Release tooling for the Flink BOM and PyFlink Docker image. |

## Build

```sh
mvn verify
```

Requires Java 21 and Maven 3.9+.

## Release

Libraries follow the normal Maven lifecycle: `mvn deploy` for snapshots, and
`mvn -Prelease -Drevision=0.1.0 deploy` for a release version. The BOM and the PyFlink image follow
Apache Flink releases:

```sh
./mantle-tools/release.sh 2.3.0 17
```

## Documentation

Start at [mantle-docs/index.md](mantle-docs/index.md) for the layout, naming and versioning rules,
library reference, tooling and the full release process.

The docs are plain Markdown with relative links, so they read correctly on GitHub. GitHub Pages is
the intended publishing target; the site generator and workflow are not decided yet.
