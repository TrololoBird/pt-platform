# Security policy

This is a private, personal development repository. Report suspected
vulnerabilities privately to the repository owner. Do not include credentials,
exchange secrets, private account responses or production databases in issues,
pull requests, logs, or artifacts.

CI operates using public dependencies and isolated tests, with a read-only
workflow token. It must not use production or demo exchange credentials and
must never deploy or place orders. An independently reviewed green CI run is
required by project policy before merging; live validation and deployment are
separate operations. GitHub Free does not enforce protected branches on a
private repository, so this policy is procedural until branch protection is
available.

Dependency security updates are reviewed individually; do not auto-merge
dependency changes, alter trading behavior, or weaken checks just to pass CI.
