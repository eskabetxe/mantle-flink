# Releasing

Mantle publishes on two independent tracks. Libraries follow their own semantic versions; the BOM
and the PyFlink image follow Apache Flink releases.

## Libraries

The reactor parent uses CI-friendly versions: the version is `${revision}`, set to `1-SNAPSHOT`
by default.

Snapshots:

```sh
mvn deploy
```

Release versions need signing. Activate the `release` profile, which enables
`maven-gpg-plugin` (the sources and javadoc jars are always attached):

```sh
mvn -Prelease -Drevision=0.1.0 deploy
```

Deployment goes to the Sonatype Central Portal. `autoPublish` is `false`, so the deployment is
staged and must be published manually in the portal after the upload finishes.

## BOM and PyFlink image

`mantle-tools/release.sh` releases both for one Flink version:

```sh
./mantle-tools/release.sh <flink-version> <java-version> [docker-repo]
```

| Argument | Meaning |
|---|---|
| `flink-version` | Apache Flink release, e.g. `2.3.0`. |
| `java-version` | Java tag of the base image, e.g. `17`. |
| `docker-repo` | Docker Hub repository. Defaults to `proboto/pyflink`. |

Example:

```sh
./mantle-tools/release.sh 2.3.0 17
```

The script runs, in order:

1. `flink-bom/pom-generator.py 2.3.0` — regenerates `flink-bom/pom.xml`.
2. `mvn -f flink-bom/pom.xml -Prelease clean deploy` — publishes `mantle-flink-bom:2.3.0` and
   signs it through the parent's `release` profile.
3. `pyflink-docker/dockerfile-generator.py -f 2.3.0 -j 17` — regenerates the Dockerfile.
4. `docker build` / `docker push` — publishes `proboto/pyflink:2.3.0-java17`.

### Rebuilding an already released Flink version

Maven Central releases are immutable, so a BOM is never overwritten. Publish a new revision:

```sh
BOM_REVISION=1 ./mantle-tools/release.sh 2.3.0 17
```

This publishes `mantle-flink-bom:2.3.0.1` and pushes the Docker image with the same
`2.3.0-java17` tag. The revision must be numeric.

## Prerequisites

- Maven Central credentials in `~/.m2/settings.xml` under the `central` server id.
- A GPG key configured for `maven-gpg-plugin` (needed for release versions, not snapshots).
- Docker Hub login with push access to the target repository.
- Python 3, Maven and Docker on `PATH`.

## What gets published where

| Artifact | Repository |
|---|---|
| `pro.boto.mantle:mantle-*` libraries | Maven Central (`pro.boto.mantle` groupId). |
| `pro.boto.mantle:mantle-flink-bom` | Maven Central. |
| `proboto/pyflink` (or `docker-repo`) | Docker Hub. |

The BOM is not published from the reactor; it is generated and deployed on its own, because it is
versioned by the Flink release rather than by the libraries' version.
