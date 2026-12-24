# Security policy

This is a public, personal development repository. Report suspected
vulnerabilities privately to the repository owner. Do not include credentials,
exchange secrets, private account responses or production databases in issues,
pull requests, logs, or artifacts.

CI operates using public dependencies and isolated tests, with a read-only
workflow token. It must not use production or demo exchange credentials and
must never deploy or place orders. An independently reviewed green CI run is
required by project policy before merging; live validation and deployment are
separate operations. The main branch requires pull requests and CI checks.

Dependency security updates are reviewed individually; do not auto-merge
dependency changes, alter trading behavior, or weaken checks just to pass CI.

## Temporary dependency exception

Pillow 13.0.0: CVE-2026-137940 ([GHSA-rr9w-vmjp-9cg9](https://github.com/advisories/GHSA-rr9w-vmjp-9cg9)).
The full audit still reports this advisory. The merge gate tolerates only this
specific CVE on Pillow 13.0.0 until **2027-01-03 00:00 UTC**. No fixed release is
available as of 2026-12-24. The affected ImageMath operation is not directly used
by tracked application code; this reduces apparent exposure but does not prove
unreachability. Track the upstream fix and remove the exception when a patched
release is available. All other findings and audit errors still fail the gate.
