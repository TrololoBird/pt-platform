"""Run from project root with PYTHONPATH=. .venv/bin/python audit/forensics/study.py."""

import csv
import sqlite3
from collections import defaultdict
from pathlib import Path
from statistics import mean, median

import numpy as np

from pt_platform.core.json_codec import loads
from pt_platform.core.types import TF_MS
from pt_platform.indicators.common import OHLCVArrays, atr_wilder
from pt_platform.indicators.liquidity_detector import compute_liquidity_detector
from pt_platform.indicators.peak_dump import compute_peak_dump

out = Path(__file__).parent
db = sqlite3.connect("file:data/market.db?mode=ro", uri=True)
db.row_factory = sqlite3.Row
q = db.execute
q("pragma query_only=on")
q("begin")
day = 86400000


def save(name, rows):
    rows = list(rows)
    if rows:
        with (out / (name + ".csv")).open("w") as f:
            w = csv.DictWriter(f, rows[0], lineterminator="\n")
            w.writeheader()
            for r in rows:
                w.writerow({k: round(v, 8) if isinstance(v, float) else v for k, v in r.items()})


def groups(rows, *keys):
    d = defaultdict(list)
    for r in rows:
        d[tuple(r[k] for k in keys)].append(r)
    return d.items()


def avg(a, k, fn=mean):
    x = [r[k] for r in a if r[k] is not None]
    return fn(x) if x else None


def pct(x, n):
    return 100 * x / n if n else None


def bars(s, t):
    a = np.array(
        q(
            """select open_ts,open,high,low,close,volume,quote_volume,
    taker_buy_quote_volume from candles where symbol=? and tf=? order by open_ts""",
            (s, t),
        ).fetchall()
    ).T
    return OHLCVArrays(a[0].astype("int64"), *a[1:])


def liquidity(s, v):
    if s.split("/")[0] in ("BTC", "ETH", "SOL", "BNB"):
        return "major"
    if v is None:
        return "unknown"
    return "100M+" if v >= 1e8 else "25-100M" if v >= 25e6 else "<25M"


def daily(d, t):
    i = int(d.open_ts.searchsorted(t - day, side="right"))
    v = d.quote_volume[max(0, i - 14) : i]
    return float(np.median(v)) if len(v) >= 7 else None


def context(a, d, atr, t):
    i = int(a.open_ts.searchsorted(t - 900000, side="right"))
    v = daily(d, t)
    full = i >= 96 and a.open_ts[i - 1] - a.open_ts[i - 96] == 95 * 900000
    vol = sum(a.quote_volume[i - 96 : i]) if full else None
    ch = (a.close[i - 1] / a.open[i - 96] - 1) * 100 if full else None
    return dict(
        median_daily_vol_usdt=v,
        vol24=vol,
        spike=vol / v if v and vol else None,
        price_change_24h=ch,
        atr_pct_15m=100 * atr[i - 1] / a.close[i - 1] if i >= 14 else None,
    )


def metrics(a):
    f = [r for r in a if r["filled_at_ms"]]
    c = [r for r in f if r["resolved_at_ms"]]
    rs = [r["result_r"] for r in c]
    loss = -sum(min(0, x) for x in rs)
    return dict(
        n=len(a),
        filled=len(f),
        closed=len(c),
        fill_pct=pct(len(f), len(a)),
        wr=pct(sum(x > 0 for x in rs), len(c)),
        total_r=sum(rs),
        pf=sum(max(x, 0) for x in rs) / loss if loss else None,
        avg_mfe_r=avg(f, "mfe_r"),
        avg_mae_r=avg(f, "mae_r"),
        long_r=sum(r["result_r"] for r in c if r["direction"] == "LONG"),
        short_r=sum(r["result_r"] for r in c if r["direction"] == "SHORT"),
        median_daily_vol_usdt=avg(a, "median_daily_vol_usdt", median),
        atr_pct_15m=avg(a, "atr_pct_15m", median),
        conflicts=sum(r["same_bar_conflict"] for r in c),
        five=sum(r["source"] == "5m" for r in c),
        five_conflicts=sum(r["same_bar_conflict"] for r in c if r["source"] == "5m"),
        stop_pct=avg(f, "stop_pct"),
        rr=avg(f, "planned_net_rr"),
        distance_pct=avg(a, "distance_pct"),
        distance_atr=avg(a, "distance_atr"),
        fixed1=sum(abs(r["stop_pct"] - 1) < 1e-6 for r in a),
    )


plans = [
    dict(r)
    for r in q("""select o.*,datetime(o.created_at_ms/1000,'unixepoch') created_at,
p.meta_json,p.strategy_bar_ts from signal_outcomes o join trade_plans p using(plan_id)""")
]
instruments = {r["symbol"]: r for r in q("select * from instruments")}
alts = []
events = []
for s, ins in instruments.items():
    if not ins["is_active"]:
        continue
    d = bars(s, "1d")
    a = bars(s, "15m")
    atr = atr_wilder(a.high, a.low, a.close)
    changes = 100 * (d.close[-14:] / d.open[-14:] - 1)
    ranges = 100 * (d.high[-14:] / d.low[-14:] - 1)
    tick = ins["tick_size"]
    alts.append(
        dict(
            symbol=s,
            vst=ins["tradable_on_bingx_vst"],
            pump=max(changes),
            dump=min(changes),
            range_max=max(ranges),
            range_med=median(ranges),
            tick_pct=100 * tick / a.close[-1],
            ticks1=0.01 * a.close[-1] / tick,
            **context(a, d, atr, a.open_ts[-1] + 900000),
        )
    )
    for r in plans:
        if r["symbol"] != s:
            continue
        m = loads(r.pop("meta_json"))
        t = r["created_at_ms"]
        e = r["entry_price"]
        diff = abs(e - r["sl_price"])
        stop = 100 * diff / e
        r.update(context(a, d, atr, t))
        j = int(a.open_ts.searchsorted(t - 900000, side="right")) - 1
        close = m.get("decision_close") or a.close[j]
        av = r["atr_pct_15m"]
        r.update(
            cohort="profile_2026" if m.get("policy_version") == "profile-2026" else "legacy",
            liquidity=liquidity(s, r["median_daily_vol_usdt"]),
            stop_pct=stop,
            ticks=diff / tick,
            tick_group="<5" if diff / tick < 4.999999 else ">=5",
            stop="<1" if stop < 0.999999 else "1-2" if stop < 2 else "2-4" if stop <= 4 else ">4",
            volatility="unknown"
            if not av
            else "<0.5"
            if av < 0.5
            else "0.5-1"
            if av < 1
            else "1-2"
            if av < 2
            else ">=2",
            distance_pct=100 * abs(close - e) / close,
            distance_atr=abs(close - e) / atr[j] if j >= 13 else None,
            fill="filled" if r["filled_at_ms"] else r["status"],
            source=None,
            hours_to_resolve=None,
            entry_spike=None,
            entry_vol=None,
            entry_change=None,
            trap=None,
        )
        if r["filled_at_ms"]:
            r["source"] = "5m" if r["filled_at_ms"] - r["filled_bar_ts"] == 299999 else r["tf"]
            if r["resolved_at_ms"]:
                r["hours_to_resolve"] = (r["resolved_at_ms"] - t) / 36e5
            x = context(a, d, atr, r["filled_bar_ts"])
            v = x["spike"]
            r.update(
                entry_spike=v,
                entry_vol=x["vol24"],
                entry_change=x["price_change_24h"],
                trap=int(
                    3 <= v <= 20
                    and x["price_change_24h"] > 0
                    and x["median_daily_vol_usdt"] < 25e6 <= x["vol24"]
                )
                if v
                else None,
            )
    for tf, b in [("15m", a), ("1h", bars(s, "1h"))]:
        for ev in compute_peak_dump(b).events:
            i = ev.bar_idx
            cl = liquidity(s, daily(d, ev.open_ts + TF_MS[tf]))
            sign = 1 if ev.side == "DUMP" else -1
            for n in (6, 12, 24):
                if i + n >= len(b) or b.open_ts[i + n] - ev.open_ts != n * TF_MS[tf]:
                    continue
                z = slice(i + 1, i + n + 1)
                good, bad = (b.high[z], b.low[z]) if sign == 1 else (b.low[z], b.high[z])
                g = 100 * sign * (good / b.close[i] - 1)
                h = -100 * sign * (bad / b.close[i] - 1)
                first = next((j + 1 for j, x in enumerate(g) if x >= 1), n)
                events.append(
                    dict(
                        symbol=s,
                        tf=tf,
                        ts=ev.open_ts,
                        grade=ev.grade,
                        side=ev.side,
                        liquidity=cl,
                        n=n,
                        mfe=max(0, max(g)),
                        mae=max(0, max(h)),
                        before1=max(0, max(h[:first])),
                    )
                )
save("plans", plans)
save("four_hours", [r for r in plans if r["tf"] == "4h" and r["filled_at_ms"]])
save("universe", alts)
save("events", events)
save("scanner", map(dict, q("select * from scanner_peak_dump where tf in ('15m','1h')")))
stats = []
tops = []
scenarios = []
dist = []
concentration = []


def exit_path(r):
    s = r["symbol"]
    start, end = r["filled_bar_ts"], r["resolved_at_ms"]
    first = q("select min(open_ts) from candles where symbol=? and tf='5m'", (s,)).fetchone()[0]
    path = []
    while start <= end:
        tf = "5m" if start >= first else r["tf"]
        row = q(
            "select close_ts,high,low,close from candles where symbol=? and tf=? and open_ts=?",
            (s, tf, start),
        ).fetchone()
        if not row or row[0] > end:
            return []
        path.append(tuple(row))
        start = row[0] + 1
    return path


def scenario(r, k):
    e, sl, tp = r["entry_price"], r["sl_price"], r["tp_price"]
    sign = 1 if r["direction"] == "LONG" else -1
    risk = abs(e - sl) + e * 0.0004 + sl * 0.0005

    def net(p):
        return (sign * (p - e) - e * 0.0004 - p * 0.0005) / risk

    target = r["tp1_price"] if k == "TP1" else e + sign * k * risk
    if target is None or net(target) <= 0 or sign * (target - tp) >= 0:
        return r["result_r"], r["resolved_at_ms"]
    be = e * (sign + 0.0004) / (sign - 0.0005)
    hit = False
    for i, (ts, h, low, c) in enumerate(paths[r["plan_id"]]):
        good, bad = (h, low) if sign == 1 else (low, h)
        if i == 0:
            good = c
        if sign * (bad - (be if hit else sl)) <= 0:
            return (0.5 * net(target) if hit else -1), ts
        if sign * (good - target) >= 0:
            hit = True
        if sign * (good - tp) >= 0:
            return 0.5 * (net(target) + net(tp)), ts
    return (0.5 * (net(target) + r["result_r"]) if hit else r["result_r"]), r["resolved_at_ms"]


paths = {r["plan_id"]: exit_path(r) for r in plans if r["filled_at_ms"] and r["resolved_at_ms"]}
for cohort in ("all", "legacy", "profile_2026"):
    subset = [r for r in plans if cohort == "all" or r["cohort"] == cohort]
    for dims in [
        (),
        ("tf",),
        ("direction",),
        ("structure_type",),
        ("liquidity",),
        ("volatility",),
        ("stop",),
        ("tick_group",),
        ("direction", "tp_source"),
        ("direction", "structure_type"),
        ("fill",),
        ("fill", "tf", "direction"),
        ("direction", "trap"),
        ("direction", "liquidity"),
        ("tf", "volatility"),
        ("strategy",),
        ("status",),
    ]:
        for keys, rows in groups(subset, *dims):
            stats.append(
                dict(
                    cohort=cohort,
                    dimension="/".join(dims),
                    key="/".join(map(str, keys)),
                    **metrics(rows),
                )
            )
    ranked = sorted(
        [dict(cohort=cohort, symbol=s, **metrics(rows)) for (s,), rows in groups(subset, "symbol")],
        key=lambda x: x["total_r"],
    )
    tops.extend(
        [r for r in ranked if r["total_r"] < 0][:15]
        + [r for r in reversed(ranked) if r["total_r"] > 0][:15]
    )
    closed = [r for r in subset if r["filled_at_ms"] and r["resolved_at_ms"]]
    for side in ("SHORT", "LONG"):
        for status in ("all", "HIT_SL"):
            rows = [r for r in closed if r["direction"] == side and status in ("all", r["status"])]
            dist.append(
                dict(
                    cohort=cohort,
                    side=side,
                    status=status,
                    n=len(rows),
                    traps=sum(r["trap"] or 0 for r in rows),
                    missing=sum(r["trap"] is None for r in rows),
                    **{
                        str(k): pct(sum(r["mfe_r"] >= k for r in rows), len(rows))
                        for k in (1, 1.5, 2, 2.5)
                    },
                )
            )
    for name in ("all", "SHORT", "LONG", "15m", "30m", "1h", "4h"):
        rows = [r for r in closed if name in ("all", r["tf"], r["direction"])]
        if not rows:
            continue
        if name in ("SHORT", "4h"):
            for field, reverse in [("atr_pct_15m", True), ("median_daily_vol_usdt", False)]:
                syms = sorted(
                    [
                        (avg(a, field, median), s)
                        for (s,), a in groups(rows, "symbol")
                        if avg(a, field, median) is not None
                    ],
                    reverse=reverse,
                )[:10]
                pick = [r for r in rows if r["symbol"] in dict((s, v) for v, s in syms)]
                concentration.append(
                    dict(
                        cohort=cohort,
                        name=name,
                        field=field,
                        symbols=" ".join(s for _, s in syms),
                        share=pct(metrics(pick)["total_r"], metrics(rows)["total_r"]),
                        **metrics(pick),
                    )
                )
        valid = [r for r in rows if paths[r["plan_id"]]]
        for k in ("observed", "matched", "TP1", 1, 1.5, 2):
            sample = rows if k == "observed" else valid
            vals = sorted(
                [
                    (r["result_r"], r["resolved_at_ms"])
                    if k in ("observed", "matched")
                    else scenario(r, k)
                    for r in sample
                ],
                key=lambda z: z[1],
            )
            balance = peak = dd = loss = 0
            for x, _ in vals:
                balance += x
                peak = max(balance, peak)
                dd = max(dd, peak - balance)
                loss += max(-x, 0)
            scenarios.append(
                dict(
                    cohort=cohort,
                    name=name,
                    scheme=k,
                    n=len(vals),
                    tp1=sum(r["tp1_price"] is not None for r in sample),
                    native=sum(
                        r["filled_bar_ts"]
                        < q(
                            "select min(open_ts) from candles where symbol=? and tf='5m'",
                            (r["symbol"],),
                        ).fetchone()[0]
                        for r in sample
                    ),
                    wr=pct(sum(x > 0 for x, _ in vals), len(vals)),
                    total=balance,
                    pf=(balance + loss) / loss if loss else None,
                    avg=balance / len(vals) if vals else None,
                    drawdown=dd,
                )
            )
for name, rows in [
    ("stats", stats),
    ("tops", tops),
    ("exits", scenarios),
    ("mfe", dist),
    ("concentration", concentration),
]:
    save(name, rows)
chosen = {"SKYAI/USDT:USDT": "SKYAI"}
for key in ("pump", "dump"):
    for r in sorted(alts, key=lambda r: r[key], reverse=key == "pump"):
        chosen.setdefault(r["symbol"], key)
        if list(chosen.values()).count(key) == 5:
            break
for r in tops[:3]:
    chosen.setdefault(r["symbol"], "loss")
for group in ["SHORT", "4h"]:
    worst = sorted(
        [
            (metrics(rows)["total_r"], s)
            for (s,), rows in groups(
                [r for r in plans if group in (r["direction"], r["tf"])], "symbol"
            )
        ]
    )[:3]
    for _, s in worst:
        chosen.setdefault(s, group)
save("alts", [dict(selection=chosen[r["symbol"]], **r) for r in alts if r["symbol"] in chosen])
save(
    "traces",
    (
        dict(r)
        for s in chosen
        for r in q(
            """select symbol,tf,bar_close_ts,verdict,plan_id,reasons_json
            from decision_traces where symbol=? and market='futures'""",
            (s,),
        )
    ),
)
zones = []
for s in chosen:
    for tf in ("15m", "1h", "4h"):
        b = bars(s, tf)
        for z in compute_liquidity_detector(b, symbol=s, tf=tf).zones:
            i = z.confirmed_idx
            zones.append(
                dict(
                    symbol=s,
                    tf=tf,
                    ts=z.confirmed_ts,
                    kind=z.kind,
                    construct=z.construct,
                    state=z.state,
                    poc=z.poc,
                    top=z.top,
                    bottom=z.bottom,
                    length=z.end_idx - z.start_idx + 1,
                    move24bars=100 * (b.close[i] / b.open[max(i - 23, 0)] - 1),
                )
            )
save("zones", zones)
summary = []
for dim in ("liquidity", "symbol"):
    data = events if dim == "liquidity" else [r for r in events if r["symbol"] in chosen]
    for (group, tf, grade, side, n), rows in groups(data, dim, "tf", "grade", "side", "n"):
        symbols = list(groups(rows, "symbol"))
        summary.append(
            dict(
                group=group,
                tf=tf,
                grade=grade,
                side=side,
                n=n,
                count=len(rows),
                coins=len(symbols),
                **{
                    f"hit{k}": pct(sum(r["mfe"] >= k for r in rows), len(rows))
                    for k in (1, 2, 3, 5)
                },
                **{
                    f"coins{k}": pct(
                        sum(any(r["mfe"] >= k for r in a) for _, a in symbols), len(symbols)
                    )
                    for k in (1, 2, 3, 5)
                },
                mfe=avg(rows, "mfe"),
                med_mfe=avg(rows, "mfe", median),
                mae=avg(rows, "mae"),
                med_mae=avg(rows, "mae", median),
                before1=avg(rows, "before1"),
                max_before1=max(r["before1"] for r in rows),
            )
        )
save("peak", summary)
db.close()
