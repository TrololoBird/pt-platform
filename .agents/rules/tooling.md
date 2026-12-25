---
trigger: always_on
description: "PT Platform unified tooling, verification, review, and evidence-reporting protocol"
---

# PT Platform — Tooling & Verification Protocol

Applies to all agent sessions in `/opt/pt-platform` alongside `AGENTS.md` (without duplicating its architecture, SQLite, or pre-commit rules).

## 1. Library & API Contracts (`Context7`)
- Before changing library calls or external API integrations, inspect the pinned version in `uv.lock` and the installed package source in `.venv/`.
- Verify current signatures and behavior via `context7_context7` (`resolve-library-id` -> `query-docs`) passing the pinned version when applicable. Never pass secrets or proprietary code in queries.

## 2. Call-Graph & Impact Tracing (`Graphify`)
- Before editing existing functions or public symbols, trace callers, callees, and dependent modules.
- Use `graphify_graphify` (`graphify_callers`, `graphify_impact`, `graphify_trace`, `graphify_file_neighbors`, `graphify_tests_for`) when the repository is connected and indexed; otherwise use local `rg` / AST inspection. Always read the target line ranges in local files before editing.

## 3. Defect & Change Workflow (`Superpowers`)
- Follow `systematic-debugging`, `test-driven-development`, and `verification-before-completion`:
  1. Reproduce the defect with a minimal deterministic test or live observation.
  2. Identify the root cause across caller/callee boundaries.
  3. Write or update a failing regression test first.
  4. Implement the minimal fix.
  5. Re-run the full relevant verification suite after the final edit.

## 4. Complex Math, Races & Contradictions (`Boost` / Adversarial Review)
- For non-trivial indicator math, concurrency/async races, state-machine transitions, or conflicting requirements, run an independent adversarial review before accepting the fix.
- Invoke `/boost` (or the `Boost` plugin if installed) or an independent fresh-context reviewer subagent (`egm-design`, `egm-codebase-details`, `egm-zoom-out`, or isolated `research`/`self` subagent) tasked specifically with trying to falsify the solution, find counterexamples, or break causality/invariants.

## 5. UI Verification (`Chrome DevTools` + `Playwright`)
- For any change to `pt_platform/delivery/static/**` or delivery UI endpoints, verify the live rendered page (via `chrome-devtools` MCP / `browser` subagent, and the isolated Node + `playwright-core` harness `npm --prefix tools/browser-audit run audit`):
  - Real candles, chart overlays/primitives, interactive state, network requests, WebSocket updates, console errors, and memory/DOM stability.
  - Both desktop and mobile viewports.
- Cross-check displayed UI values against the HTTP API responses and read-only SQLite (`mode=ro`, `PRAGMA query_only=ON`).

## 6. Frontend Standards (`Modern Web Guidance`)
- Before editing HTML, CSS, or client-side JS, consult `modern-web-guidance` (`npx -y modern-web-guidance@latest search` and `retrieve`) for Baseline-safe web platform patterns, while keeping `AGENTS.md` constraints (no external CDNs, `escapeHtml` everywhere).

## 7. Code Review & Static Analysis (`CodeRabbit` + `SonarQube`)
- **CodeRabbit**: Review the `git diff` prior to opening or updating a PR (`coderabbit_coderabbit` MCP and/or `code-reviewer` / `autofix` subagents when CodeRabbit CLI and repository installation are available).
- **SonarQube**: Inspect and address every relevant finding from `SonarCloud Code Analysis` (or `sonarqube` skills/MCP when `sonarqube-cli` is configured). Never suppress genuine bugs and never distort correct causal/trading mathematics merely to satisfy an analyzer heuristic.

## 8. GitHub & Branch Protection (`GitHub`)
- Before pushing, creating a PR, or merging, inspect `HEAD`, open PRs, Issues, GitHub Actions runs, and `CodeQL` results via `gh`.
- Merge only after real required status checks pass (`Python and JS quality`, `Workflow syntax and secret scanning`, `Dependency vulnerability audit`, `SonarCloud Code Analysis`, `CodeQL`). Never bypass `main` branch protection.

## 9. Research & Evidence Separation (`Scientific Literature`, `Parallel`, `Tavily`)
- For external research or literature/methodology checks, use `parallel_parallel-search`, `tavily_tavily`, or `scientific-literature` skills as appropriate.
- Explicitly separate verified evidence (with sources), hypotheses, and recommendations.

## 10. Reporting & Operational Safety
- **Evidence-only reporting**: Every technical report must list the specific tools and commands actually invoked and their observed outputs — never list installed plugin names as if they were executed.
- **Data & runtime hygiene**: Never add dependencies to production Python runtime (`[project.dependencies]`). Never send secrets, tokens, `.env` contents, or SQLite database data to external MCP/web services.
- **Execution freeze**: Do not modify frozen `pt_platform/execution/**` or start `pt-executor` unless the user explicitly authorizes an execution-layer task.
