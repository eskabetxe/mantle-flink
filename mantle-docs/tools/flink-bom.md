# Flink BOM

`mantle-flink-bom` is a Maven BOM (`pro.boto.mantle:mantle-flink-bom`) that lets downstream
projects align every `org.apache.flink` artifact to a single version, while marking the artifacts
that the Flink runtime already provides.

```xml
<dependencyManagement>
    <dependencies>
        <dependency>
            <groupId>pro.boto.mantle</groupId>
            <artifactId>mantle-flink-bom</artifactId>
            <version>2.3.0</version>
            <type>pom</type>
            <scope>import</scope>
        </dependency>
    </dependencies>
</dependencyManagement>
```

## Why it is generated

Hand-maintaining a Flink BOM does not work: the module list changes between releases, and which
modules the runtime provides is not obvious from a single POM. `pom-generator.py` derives it from
the release itself:

1. Downloads the source and the Scala 2.12 binary distribution of the requested Flink version.
   `dlcdn.apache.org` is tried first; `archive.apache.org` is the fallback for versions no longer
   on the CDN.
2. Checks the published `.sha512` files before using the archives.
3. Walks the source tree's POMs from the root module to find the real artifact set, resolving
   `${...}` properties along the way.
4. Inspects the binary distribution to decide which artifacts the runtime ships, and marks those
   `provided` in the BOM.
5. Adds `-tests` jar entries for modules that publish a test jar.
6. Writes `mantle-tools/flink-bom/pom.xml` and removes the downloaded archives and extracted
   trees.

The generated `pom.xml` is gitignored: it is an output, not source. Regenerate it whenever you
need it.

## Versioning

The BOM version is the Flink version, with an optional numeric revision:

| Flink | BOM version | When |
|---|---|---|
| 2.3.0 | `2.3.0` | First BOM for that Flink release. |
| 2.3.0 | `2.3.0.1` | Rebuilt after a generator fix, or extended for the same release. |

Maven Central releases are immutable, hence the revision. See
[artifacts and versions](../artifacts.md) for the reasoning.

## Usage

Generate a BOM for the current Flink release:

```sh
cd mantle-tools/flink-bom
python3 pom-generator.py 2.3.0
```

Rebuild an already released version under a new revision:

```sh
python3 pom-generator.py 2.3.0 1    # writes version 2.3.0.1
```

Publish it from the repository root (the `release` profile signs the artifacts, which Central
requires for release versions):

```sh
mvn -f mantle-tools/flink-bom/pom.xml -Prelease clean deploy
```

`release.sh` does both steps and the Docker image in one go; see [releasing](../releasing.md).

## Parent POM

The generated POM declares `pro.boto:boto:1.0.0` as its parent for the `distributionManagement`
and Central publishing plugin configuration. That parent is published and immutable on Maven
Central, which keeps the generated BOM reproducible; it is not `mantle-parent`, because a released
BOM cannot inherit a `${revision}`/SNAPSHOT parent. The decision and its rationale are recorded in
`PUBLISHING_PARENT` inside the generator.
