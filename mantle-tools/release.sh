#!/usr/bin/env bash
set -euo pipefail

usage() {
    cat <<EOF
Usage: $(basename "$0") <flink-version> <java-version> [docker-repo]

  flink-version   Apache Flink version to release, e.g. 2.3.0
  java-version    Java version tag for the base flink image, e.g. 17
  docker-repo     Docker Hub repository to push to (default: proboto/pyflink)

Environment:
  BOM_REVISION    Optional numeric revision appended to the BOM version when an
                  already released Flink version is rebuilt (e.g. 1 -> 2.3.0.1).
                  Maven Central releases are immutable, so a rebuild needs a new
                  revision.

Runs, in order:
  1. flink-bom/pom-generator.py   -> generates flink-bom/pom.xml
  2. mvn deploy                   -> publishes mantle-flink-bom to Maven Central
  3. pyflink-docker/dockerfile-generator.py -> generates pyflink-docker/Dockerfile
  4. docker build/push            -> publishes the image to Docker Hub

Prerequisites:
  - Maven Central credentials configured in ~/.m2/settings.xml (server id "central")
  - Already authenticated with Docker Hub (docker login)
EOF
    exit 1
}

[ $# -lt 2 ] && usage

FLINK_VERSION="$1"
JAVA_VERSION="$2"
DOCKER_REPO="${3:-proboto/pyflink}"
DOCKER_TAG="${DOCKER_REPO}:${FLINK_VERSION}-java${JAVA_VERSION}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
FLINK_BOM_DIR="${SCRIPT_DIR}/flink-bom"
PYFLINK_DOCKER_DIR="${SCRIPT_DIR}/pyflink-docker"

echo "==> Releasing Flink ${FLINK_VERSION} (java${JAVA_VERSION})"

echo "==> [1/4] Generating flink-bom pom.xml"
# The generator treats the revision as optional, so simply omit it when unset.
BOM_ARGS=("${FLINK_VERSION}" ${BOM_REVISION:+"${BOM_REVISION}"})
(cd "${FLINK_BOM_DIR}" && python3 pom-generator.py "${BOM_ARGS[@]}")

echo "==> [2/4] Deploying mantle-flink-bom to Maven Central"
mvn -f "${FLINK_BOM_DIR}/pom.xml" -Prelease clean deploy

echo "==> [3/4] Generating pyflink-docker Dockerfile"
(cd "${PYFLINK_DOCKER_DIR}" && python3 dockerfile-generator.py -f "${FLINK_VERSION}" -j "${JAVA_VERSION}")

echo "==> [4/4] Building and pushing ${DOCKER_TAG}"
docker build -t "${DOCKER_TAG}" "${PYFLINK_DOCKER_DIR}"
docker push "${DOCKER_TAG}"

echo "✨ Release complete: flink-bom ${FLINK_VERSION} deployed, ${DOCKER_TAG} pushed"
