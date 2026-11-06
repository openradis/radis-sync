# radis-sync fuzzing

`configuration` exercises TOML deserialization and every validating bound,
URL, credential, and cross-field check. Request fields are parsed by
`radis-http` directly, so `crates/radis-http/fuzz/structured_fields` is also
the sync request-input target rather than a copied parser harness.

The commands below require the SDK dependencies in this repository’s manifest
to be available. This source projection does not supply a final standalone
fuzz lockfile: resolve and record that graph after those dependencies are
published, alongside the toolchain and corpus. No campaign result is claimed
by the presence of these targets.

```console
cargo +nightly-2026-09-07 install cargo-fuzz --version 0.13.2 --locked
cd /path/to/radis-sync
cargo +nightly-2026-09-07 fuzz run configuration -- -runs=10000 -max_len=65536
```

For a campaign, use `-max_total_time`, `-timeout=10`, and
`-print_final_stats=1`, retain the raw log, and record the corpus commit,
nightly toolchain, host, executions, coverage, crashes, OOMs, and timeouts.
