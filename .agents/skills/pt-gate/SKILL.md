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
   - Verify no `.py` file under `pt_platform/` exceeds **450 lines**:
     ```bash
     find pt_platform -name '*.py' -exec wc -l {} + 2>/dev/null | awk '$1 > 450 && $2 != "total" {print "OVER_LIMIT:", $0; err=1} END {exit err}'
     ```
   - Verify zero forbidden imports (`pandas`, `polars`, `numba`, `httpx`, `requests`, `ParquetRecorder`) in `pt_platform/`:
     ```bash
     ! rg -n '\b(import|from)\s+(pandas|polars|numba|httpx|requests)\b|ParquetRecorder' pt_platform/
     ```
   - Verify `indicators/` performs zero network/disk I/O (`sqlite3`, `aiohttp`, `open(`).

3. **Report:** Summarize pass/fail of each check concisely with exact counts.
