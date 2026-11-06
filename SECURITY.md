# Security policy

## Reporting a vulnerability

Report suspected security issues privately to **security@openradis.org**.
Please do not open a public issue for a suspected vulnerability until
it has been triaged.

Include what you'd include for any good bug report: which repo and
component, the version or commit, reproduction steps, and the impact you
believe it has. If the issue involves a request against a running
`radis-edge` or `radis-check` instance, a raw request/response capture is
more useful than a paraphrase.

## Scope

This policy covers the five public RADIS repositories:

- `openradis/radis-spec` — the delivery profile and conformance vectors
- `openradis/radis` — `radis-core`, `radis-http`, `radis-tower`
- `openradis/radis-edge` — the reference edge
- `openradis/radis-check` — the consumer conformance checker
- `openradis/radis-sync` — cross-edge invalidation propagation

## Response expectations

RADIS is a community project maintained on a best-effort basis, not a
funded security team with an SLA. Reports are triaged as promptly as
possible; expect an acknowledgement, not a guaranteed turnaround time.
There is no bug bounty program.

If a report turns out to affect a dependency rather than RADIS itself
(for example, something upstream in Pingora), we'll help route it to the
right place rather than closing it silently.
