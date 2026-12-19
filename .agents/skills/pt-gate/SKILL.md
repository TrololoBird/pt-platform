---
name: pt-gate
description: Run the full Prizrak Trade Platform quality, invariant, and architecture gate before committing or completing a stage.
---

# PT Platform Quality Gate

Run all checks from `/opt/pt-platform`:

1. **Static typing, lint, syntax, tests, git hygiene:**
   ```bash
   cd /opt/pt-platform
   .venv/bin/pyright
   .venv/bin/ruff check .
   .venv/bin/python -m compileall -q -x '/\.venv(/|$)' .
   .venv/bin/pytest -q
   git diff --check
   ```
   All commands must exit `0` (`pyright` = 0 errors).

2. **Architecture & blacklist audit:**
   - Review cohesion. Guidelines are ~900–1000 lines per subsystem and ~50–80 per function. Avoid artificial *_helper.py splits and mixins.
   - Verify zero forbidden imports (`pandas`, `polars`, `numba`, `httpx`, `requests`, `ParquetRecorder`) in `pt_platform/`:
     ```bash
     ! rg -n '\b(import|from)\s+(pandas|polars|numba|httpx|requests)\b|ParquetRecorder' pt_platform/
     ```
   - Verify `indicators/` performs zero network/disk I/O (`sqlite3`, `aiohttp`, `open(`).

3. **Report:** Summarize pass/fail of each check concisely with exact counts.
