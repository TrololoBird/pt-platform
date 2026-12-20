from pathlib import Path

from playwright.sync_api import sync_playwright

out = Path("audit/screenshots_alts")
url = "http://127.0.0.1:8765"
with sync_playwright() as pw:
    b = pw.chromium.launch(args=["--no-sandbox", "--disable-dev-shm-usage"])
    for w, h in [(1366, 768), (390, 844)]:
        p = b.new_page(viewport=dict(width=w, height=h), locale="ru-RU")
        p.set_default_timeout(9000)
        errors = []
        p.on("pageerror", lambda e, errors=errors: errors.append(str(e)))
        p.on(
            "console", lambda m, errors=errors: errors.append(m.text) if m.type == "error" else None
        )

        def shot(name, p=p, w=w):
            p.wait_for_timeout(450)
            diff = p.evaluate("document.documentElement.scrollWidth-innerWidth")
            print(
                name,
                w,
                diff,
                p.locator("#chart-title").text_content(),
                p.locator("#decision-bar-ts").text_content(),
                flush=True,
            )
            assert diff <= 0
            p.screenshot(path=out / f"{name}-{w}.png")

        p.goto(url)
        p.wait_for_function(
            "document.querySelector('#decision-bar-ts').textContent.includes('UTC')"
        )
        if w == 1366:
            rr = p.locator(".signal-rr").first
            rr.wait_for()
            print(
                "RR",
                rr.text_content(),
                rr.bounding_box(),
                rr.evaluate("e=>e.scrollWidth<=e.clientWidth"),
            )
            shot("signals")
            p.locator("[data-market=spot1d]").click()
            p.wait_for_timeout(950)
            shot("spot")
            p.locator("[data-market=futures]").click()
        for symbol, tf in [
            ("SKYAI", "15m"),
            ("SKYAI", "4h"),
            ("AT", "15m"),
            ("JELLYJELLY", "15m"),
            ("DOGE", "15m"),
        ]:
            search = p.locator("#symbol-search")
            search.fill(symbol + "USDT")
            search.press("Enter")
            p.wait_for_timeout(350)
            p.locator(f'.tf-btn[data-tf="{tf}"]').click()
            p.wait_for_function(
                """x=>document.querySelector('#chart-title').textContent.includes(x)
       && document.querySelector('#decision-bar-ts').textContent.includes('UTC')""",
                arg=symbol + "USDT · " + tf,
            )
            for layer in ("liquidity", "disbalance", "peak_dump"):
                checkbox = p.locator("#layer-" + layer)
                if not checkbox.is_checked():
                    checkbox.evaluate("e=>e.click()")
                assert checkbox.is_checked()
            p.wait_for_timeout(850)
            p.evaluate("window.scrollTo(0,0)")
            shot(symbol + "-" + tf)
            for key in (
                "market-state-body",
                "decision-verdict",
                "decision-reasons",
                "nearest-zones-list",
            ):
                print(key, p.locator("#" + key).text_content().strip()[:520])
        p.locator("[data-tab=stats]" if w > 400 else "[data-mnav=trades]").click()
        for cohort in ("profile_2026", "legacy", "all"):
            sel = p.locator("#stats-controls [name=cohort]")
            if cohort != "profile_2026":
                sel.select_option(cohort)
            assert sel.input_value() == cohort
            p.locator(".stats-items [data-item]").first.wait_for()
            assert p.locator(".stats-groups table").count() == 7
            sel.scroll_into_view_if_needed()
            shot("stats-" + cohort)
            print(p.locator(".stats-detail").inner_text())
            p.locator(".stats-groups table").nth(4).scroll_into_view_if_needed()
            shot("tops-" + cohort)
        print("errors", errors, flush=True)
        assert not errors
        p.close()
    b.close()
