#!/usr/bin/env bash
# Install wheel-only locked dependencies; build only the explicitly pinned CCXT archive.
set -euo pipefail
uv lock --check
d=$(mktemp -d)
trap 'rm -rf -- "$d"' EXIT
uv export --locked --all-groups --no-emit-package ccxt --no-emit-project -o "$d/requirements.txt"
if [[ ! -x .venv/bin/python ]]; then uv venv; fi
python="$PWD/.venv/bin/python"
uv pip sync --python "$python" --require-hashes --no-build "$d/requirements.txt"
readarray -t spec < <("$python" - <<'PY'
import re
import tomllib

with open("uv.lock", "rb") as file:
    lock = tomllib.load(file)
package = next(item for item in lock["package"] if item["name"] == "ccxt")
url = package["source"]["url"]
digest = package["sdist"]["hash"]
if not re.fullmatch(r"https://github\.com/ccxt/ccxt/archive/[0-9a-f]{40}\.tar\.gz", url):
    raise SystemExit("CCXT source must be an immutable official commit archive")
if not re.fullmatch(r"sha256:[0-9a-f]{64}", digest):
    raise SystemExit("CCXT archive hash is missing")
print(url)
print(digest.split(":", 1)[1])
print(package["version"])
PY
)
[[ ${#spec[@]} == 3 ]]
curl --fail --silent --show-error --location --proto '=https' --proto-redir '=https' --tlsv1.2 "${spec[0]}" -o "$d/ccxt.tar.gz"
printf '%s  %s\n' "${spec[1]}" "$d/ccxt.tar.gz" | sha256sum -c -
mkdir "$d/source" "$d/wheels"
tar -xzf "$d/ccxt.tar.gz" -C "$d/source" --strip-components=1
# CCXT pins setuptools 83.0.0 upstream; 84.1.0 fixes GHSA-xmj3-9gf7-h52w.
# Independent build comparison verified all 726 package files and Requires-Dist unchanged.
uv build --wheel --no-build-isolation --no-sources --python "$python" --out-dir "$d/wheels" "$d/source"
uv pip install --python "$python" --no-deps --no-index --no-build "$d"/wheels/*.whl
uv pip check --python "$python"
"$python" -c 'import importlib.metadata,sys; assert importlib.metadata.version("ccxt") == sys.argv[1]' "${spec[2]}"
