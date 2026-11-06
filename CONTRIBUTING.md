# Contributing to `radis-sync`

## Where to contribute

The five public repos — `radis-spec`, `radis`, `radis-edge`, `radis-check`,
`radis-sync` — are the contribution surface. File issues and open pull
requests there, against the repo whose question matches your change (see
each repo's README for which repo owns what — the "RADIS ecosystem" table
near the top of every one of them). If your change belongs in a different
repo than this one, that table is where to find it. You never need access
to the private integration monorepo to contribute; it doesn't exist from a
contributor's point of view.

## How a contribution lands

**The public repository you open a PR against is canonical.** Once CI and
review pass, the PR merges there and is done. Access to the private
integration monorepo is never part of the contribution path.

The maintainer periodically imports the public repositories into a private
integration tree to exercise the whole stack together. That tree is a test
laboratory and history archive, not an authority that can delay, rewrite, or
supersede a merged public change. Work originating in the integration tree
returns to the public repositories through ordinary reviewed commits before
it becomes part of a public release.

Before the repositories first become public, they are necessarily prepared
from that integration tree. This is a launch transition, not the
community-maintenance model.

## Before opening a PR

Run the repo's own gates locally first — for the Rust repos, that
generally means:

```console
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

Check the repo's own README or CI workflow for anything additional (a
conformance suite, a collapse/admission invariant, etc.) — CI runs it
either way, but catching it locally is faster for everyone.

## Changing the spec

`radis-spec`'s delivery profile is normative prose; it doesn't change by
drive-by PR. Open an issue or start a Discussion on `radis-spec` first.
See [`radis-spec`'s `docs/GOVERNANCE.md`](https://github.com/openradis/radis-spec/blob/main/docs/GOVERNANCE.md) for the full policy — in short, a spec change
needs a public issue/Discussion, a dated Changes entry, and updated or
added conformance artifacts in the same change; a normative change also
needs an executable test.
