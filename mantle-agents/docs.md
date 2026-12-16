# Docs — agent context

Read this before changing anything under `mantle-docs/` or `mantle-agents/`.

## Layout

```
mantle-docs/
  index.md                         # landing page: what Mantle is, repository map, links
  getting-started.md               # requirements, build/test, adding a library
  artifacts.md                     # published coordinates, library vs BOM versions
  libraries/mantle-flink-functions.md
  tools/flink-bom.md
  tools/pyflink-docker.md
  releasing.md
```

`mantle-docs/` is the **only** user-facing documentation layer. Do not add module-level READMEs:
the root `README.md` is a short landing page and everything else lives here.

## Rules

- **Relative links only**, written as `path/to/page.md`: a page under
  `mantle-docs/libraries/` reaches a tools page as `../tools/flink-bom.md`. Never link to a
  directory without a file, because GitHub and static site generators resolve them differently.
- Every page starts with a single `# Title` matching the file's purpose, then prose in the present
  tense. Use tables for options and matrices, fenced blocks with a language for commands and SQL.
- Commands must be copy-pasteable from the repository root unless the page says otherwise, and must
  match the real flags in `pom.xml`, `release.sh` and the generators.
- Do not hardcode volatile counts or version lists that change every release. State the rule
  (for example "versioned by the Flink release") instead of enumerating outputs.
- Every new page must be linked from `index.md` and, when it belongs to a section, from its
  section page.

## Keeping docs up to date

Update docs in the same change as the code:

| Code change | Doc page |
|---|---|
| Function behaviour, signature, compatibility | `libraries/mantle-flink-functions.md` |
| New library module | new page under `libraries/` + `index.md` + `getting-started.md` if the layout changes |
| BOM generator behaviour, versioning | `tools/flink-bom.md`, `artifacts.md` |
| Dockerfile generator, image contents, tag scheme | `tools/pyflink-docker.md` |
| Release commands, profiles, prerequisites | `releasing.md` |
| Naming, coordinates, version axes | `artifacts.md` (public contract), `mantle-agents/design.md` (rationale) |
| Reactor boundaries, BOM parent, flatten | `mantle-agents/design.md` |

The agent context files (`mantle-agents/*.md`) describe the same behaviour for coding agents. When
you change a convention, update both.

## Publishing

The Markdown is intentionally generator-agnostic: it renders on GitHub as-is and can be fed to
MkDocs, Jekyll or any other static site generator. GitHub Pages is the intended target, but the
generator and workflow are **not decided yet**. Do not add a Pages workflow or a `mkdocs.yml`
without an explicit decision; if one is added, update `index.md` and this file.

## Agent files

`AGENTS.md` at the repository root is the entry point: it holds the shared rules and links here.
Each area has one context file:

- `mantle-agents/libs.md` — reactor, dependencies, testing, compatibility
- `mantle-agents/tools.md` — generators, release script, generated artifacts
- `mantle-agents/design.md` — naming, version axes, reactor boundaries, BOM parent, flatten
- `mantle-agents/docs.md` — this file

Keep them short and factual. They are instructions for agents, not user documentation: if a
sentence would help a user, it belongs in `mantle-docs/` instead. Rationale ("why the BOM has an
external parent") stays here; the contract itself ("BOM versions look like this") stays in
`mantle-docs/`.
