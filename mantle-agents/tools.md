# Tools — agent context

Read this before changing anything under `mantle-tools/`.

## Layout

```
mantle-tools/
  flink-bom/pom-generator.py            # generates flink-bom/pom.xml (mantle-flink-bom)
  pyflink-docker/dockerfile-generator.py # generates pyflink-docker/Dockerfile
  release.sh                            # orchestrates both generators + publishing
```

These are standalone scripts. They are **not** Maven modules and must never be added to the
reactor: they download Apache Flink distributions and follow the Flink release cycle, not the
libraries' version.

## BOM generator

`flink-bom/pom-generator.py <flink-version> [bom-revision]`

- Downloads `flink-<v>-src.tgz` and `flink-<v>-bin-scala_2.12.tgz` from `dlcdn.apache.org`,
  falling back to `archive.apache.org`.
- Verifies `.sha512` checksums before extracting.
- Walks the source POMs from the root seed module, resolving `${...}` properties, to find the real
  artifact set.
- Reads the binary distribution to mark artifacts the runtime provides as `provided`, and adds
  `-tests` jar entries where the module publishes a test jar.
- Writes `flink-bom/pom.xml` (gitignored) and cleans up downloads and extracted trees.

Version rules: `2.3.0` for the first BOM of a Flink release, `2.3.0.1` for rebuilds. The revision
is numeric-only and validated.

**Parent decision**: the generated POM keeps `pro.boto:boto:1.0.0` as its parent, through the
`PUBLISHING_PARENT` constants and their comment. A released BOM cannot inherit the reactor parent
(`${revision}`/SNAPSHOT), and the published parent keeps the BOM reproducible. Do not switch it to
`mantle-parent` without changing the release model first. Full rationale in
[`design.md`](design.md).

## Dockerfile generator

`pyflink-docker/dockerfile-generator.py -f <flink-version> -j <java-version>`

- Writes `Dockerfile` next to the script, so `pyflink-docker/` is always the Docker build context.
- Extends `flink:<version>-java<java>`, installs `apache-flink==<version>`, then purges the
  toolchain **in the same layer** and drops back to the `flink` user.
- Validates that `-f` and `-j` are present; keep it that way instead of emitting `None` tags.

## release.sh

`release.sh <flink-version> <java-version> [docker-repo]`

Runs: generate BOM → `mvn -f flink-bom/pom.xml -Prelease clean deploy` → generate Dockerfile →
`docker build`/`docker push`. `BOM_REVISION` (optional, numeric) switches the BOM version to
`<flink>.<revision>`.

- The `-Prelease` profile activates GPG signing from the BOM's parent; without it Central rejects a
  release deployment.
- The array expansion `("${FLINK_VERSION}" ${BOM_REVISION:+"${BOM_REVISION}"})` is intentional: it
  omits the argument entirely when the variable is unset or empty.
- Keep the script `bash` and `set -euo pipefail`; it is invoked as `./release.sh` and from CI-less
  environments.

## Rules

- Keep both generators idempotent: running them twice must produce the same output and leave no
  leftovers.
- Never commit generated artifacts (`pom.xml`, `Dockerfile`, `*.tgz`, `flink-*/`).
- Document user-facing behaviour changes in `mantle-docs/tools/` and release-flow changes in
  `mantle-docs/releasing.md`.
- Validate with `bash -n release.sh` and
  `python3 -m py_compile flink-bom/pom-generator.py pyflink-docker/dockerfile-generator.py`.
