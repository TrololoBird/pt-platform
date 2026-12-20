"""Read service descriptor modes and sample local health sequentially."""

import asyncio
import math
from collections import Counter
from pathlib import Path
from time import perf_counter

import aiohttp

from pt_platform.core.json_codec import loads

fds = Counter()
for fd in Path("/proc").glob("[0-9]*/fd/*"):
    try:
        path = fd.readlink()
        if path.parent != Path.cwd() / "data" or path.suffix != ".db":
            continue
        flags = (fd.parents[1] / "fdinfo" / fd.name).read_text().split("flags:")[1].split()[0]
        fds[(fd.parents[1].name, path.name, int(flags, 8) & 3)] += 1
    except FileNotFoundError, ProcessLookupError:
        continue
print(fds)


async def health():
    times = []
    async with aiohttp.ClientSession() as session:
        for _ in range(100):
            start = perf_counter()
            async with session.get("http://127.0.0.1:8765/api/health") as response:
                response.raise_for_status()
                report = loads(await response.read())
            assert report["status"] == "ok"
            times.append(1000 * (perf_counter() - start))
            await asyncio.sleep(0.03)
        print(len(times), "p95 ms", sorted(times)[math.ceil(0.95 * len(times)) - 1])
        print(report["db_modes"], report["collector"])


asyncio.run(health())
