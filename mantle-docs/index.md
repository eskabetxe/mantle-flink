# Mantle

Mantle is a platform around Apache Flink: a home for the libraries, tools and infrastructure that
grow around it.

Start here:

- **[Getting started](getting-started.md)** — build, test and add a module.
- **[Artifacts and versions](artifacts.md)** — the coordinates Mantle publishes and how library and
  BOM versions relate.
- **[Libraries](libraries/mantle-flink-functions.md)** — reusable Flink code published to Maven
  Central.
- **[Flink BOM](tools/flink-bom.md)** — `mantle-flink-bom`, the dependency BOM for Apache Flink.
- **[PyFlink image](tools/pyflink-docker.md)** — the Docker image generator.
- **[Releasing](releasing.md)** — how to publish libraries, the BOM and the Docker image.

## Repository map

| Path | What it holds |
|---|---|
| `mantle-libs/` | Reusable libraries published to Maven Central. Maven reactor. |
| `mantle-libs/mantle-flink-functions/` | UDF and UDTF implementations for the Flink SQL and Table API. |
| `mantle-tools/` | Release and operational tooling. Not part of the Maven reactor. |
| `mantle-tools/flink-bom/` | Generator for `mantle-flink-bom`, the Flink dependency BOM. |
| `mantle-tools/pyflink-docker/` | Generator for the PyFlink Docker image. |
| `mantle-docs/` | This documentation. |
| `mantle-agents/` | Context files for coding agents working on each area. |

## At a glance

```sh
mvn verify                                        # build and test everything in the reactor
./mantle-tools/release.sh 2.3.0 17                # release the BOM and PyFlink image for Flink 2.3.0
```

Requires Java 21 and Maven 3.9+ for the libraries; Python 3 and Docker for the tools.

## Documentation

The docs are plain Markdown with relative links, so they read correctly on GitHub and can be
served by any static site generator. GitHub Pages is the intended publishing target; the generator
and workflow are not decided yet, so no site build is wired in.
