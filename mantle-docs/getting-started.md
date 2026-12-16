# Getting started

## Requirements

| Tool | Version | Needed for |
|---|---|---|
| JDK | 21 | Building the libraries (the parent sets `release=21`). |
| Maven | 3.9+ | Building and releasing. |
| Python | 3 | Running the generators in `mantle-tools/`. |
| Docker | any recent | Building and pushing the PyFlink image. |

No module in the Maven reactor needs a Flink distribution, a cluster, Docker or Python: the
generators under `mantle-tools/` are standalone scripts.

## Build and test

From the repository root:

```sh
mvn verify
```

This compiles every module in the reactor, runs the unit tests, checks formatting with Spotless,
and produces the jar, sources and javadoc artifacts.

Useful variants:

```sh
mvn -q spotless:apply          # fix formatting instead of failing the check
mvn -pl mantle-libs/mantle-flink-functions test    # single module
mvn clean verify               # from scratch
```

Spotless runs at the `validate` phase as a `check`, so a formatting violation fails the build
before compilation. Run `mvn -q spotless:apply` after editing Java sources.

## Repository layout

The root `pom.xml` is the reactor parent (`pro.boto.mantle:mantle-parent`). It is a `pom` module
that only aggregates:

```
mantle-parent
└── mantle-libs
    └── mantle-flink-functions
```

`mantle-tools/` is deliberately outside the reactor: its scripts follow Apache Flink releases,
not the libraries' release cycle.

## Adding a library

1. Create the module under `mantle-libs/` with its own `pom.xml`, `<parent>` set to
   `pro.boto.mantle:mantle-libs` and version `${revision}`.
2. Add the module to `mantle-libs/pom.xml` under `<modules>`.
3. Declare Flink dependencies as `provided` and let the parent manage their versions.
4. Add the artifact to the dependency management in the root `pom.xml` if other modules should
   be able to use it without repeating the version.
5. Document it under `mantle-docs/libraries/` and add a context file under `mantle-agents/` if it
   needs area-specific guidance.

Naming and versioning rules are in [artifacts and versions](artifacts.md).
