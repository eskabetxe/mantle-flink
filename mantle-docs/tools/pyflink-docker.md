# PyFlink Docker image

`dockerfile-generator.py` writes a `Dockerfile` that extends the official
`flink:<version>-java<version>` image with PyFlink installed, so jobs can submit Python UDFs and
Python table jobs without a separate build step.

## What the image does

1. Starts from `flink:<flink-version>-java<java-version>`.
2. Switches to `root` to install `python3`, `pip`, headers and a compiler, and makes `python`
   point at `python3`.
3. Installs `apache-flink==<flink-version>` from PyPI.
4. Purges the compiler and headers in the same layer, so they are not part of the pushed image.
5. Switches back to the unprivileged `flink` user.

Purging inside the same `RUN` matters: doing it in a later layer would keep the toolchain in the
image.

## Usage

```sh
cd mantle-tools/pyflink-docker
python3 dockerfile-generator.py -f 2.3.0 -j 17
docker build -t proboto/pyflink:2.3.0-java17 .
```

`-f` is the Flink version (it must have a matching `apache-flink` release on PyPI) and `-j` is the
Java tag of the base image (it must exist on Docker Hub for that Flink version).

## Build context

The generator always writes `Dockerfile` **next to the script**, not into the caller's working
directory. `mantle-tools/pyflink-docker/` is therefore always the Docker build context, no matter
where the generator was invoked from.

The generated `Dockerfile` is gitignored: it is an output, not source.

## Tagging

`release.sh` tags the image `<docker-repo>:<flink-version>-java<java-version>`, for example
`proboto/pyflink:2.3.0-java17`, and pushes it to Docker Hub. See [releasing](../releasing.md).
