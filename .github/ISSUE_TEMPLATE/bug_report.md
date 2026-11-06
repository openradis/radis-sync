---
name: Bug report
about: Something in a RADIS repo doesn't behave the way it's documented to
title: ""
labels: bug
---

**Which repo / component?**
`radis-spec` / `radis` (radis-core, radis-http, radis-tower) /
`radis-edge` / `radis-check` / `radis-sync` — and, if you know it, which
file or module.

**What happened**

**What you expected**

**How to reproduce**
Steps, request/response bytes, or a minimal `Cargo.toml` snippet —
whatever gets someone else to the same behavior fastest.

**If this is a consumer-behavior bug** (something about how a cache
handles staleness, invalidation, `Vary`, admission, etc.), please either:

- cite the closest scenario in `conformance/behavior/` (a `bhv-NN` id) and
  say how your case differs, or
- reproduce it as a `radis-check` run (`cargo run -p radis-check --
  consumer <URL> ...`) and paste the output.

This is the fastest way to turn a report into a fix: a scenario the
maintainer can run beats a description of what you saw.

**Environment**
Rust version / crate version / OS, if relevant.
