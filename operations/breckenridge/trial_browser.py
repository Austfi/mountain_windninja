"""Check the deployed trial page, or run offline with --card path/to/scorecard.json."""

import argparse
import json
import os
from datetime import datetime
from pathlib import Path
from urllib.parse import urlsplit

from playwright.sync_api import expect, sync_playwright

LIVE = "https://austfi.github.io/breckenridge-wind/trial.html"
VIEWER = Path(__file__).resolve().parent / "viewer"
MODELS = {"mass", "hrrr80", "rrfs80", "momentum", "hrrr", "nbm"}
SITES = ["CABP6", "CABP8", "CAHSB"]
METRICS = {
    "speed": ("MAE", "mae_mph"),
    "direction": ("Direction MAE", "direction_mae_deg"),
    "events": ("Hits", "hit"),
}


def load(page, url, card):
    if card is not None:
        if not url:
            url = "https://local.test/trial.html"
            for name in ("trial.html", "trial.js"):
                page.route(
                    f"**/{name}*",
                    lambda route: route.fulfill(
                        path=VIEWER / Path(urlsplit(route.request.url).path).name
                    ),
                )
        page.route(
            "**/scorecard.json*",
            lambda route: route.fulfill(
                json=card, headers={"Access-Control-Allow-Origin": "*"}
            ),
        )
    responses = []
    page.on(
        "response",
        lambda r: (
            responses.append(r)
            if r.ok and urlsplit(r.url).path.endswith("/scorecard.json")
            else None
        ),
    )
    result = page.goto(url or LIVE, wait_until="domcontentloaded")
    assert result and result.ok, f"Failed to load {page.url}"
    expect(page.locator("#trial")).to_be_visible(timeout=25000)
    assert responses, "No scorecard loaded"
    # Use the actual response rendered by this tab, including a possible API fallback.
    data = responses[-1].json()
    assert data["coverage"]["issued"] > 0 and data["coverage"]["cycles"] > 0
    assert data["pairs"] and data["last_issue"]["published_at"]
    for row in data["pairs"]:
        assert row["kind"] == "forecast"
        assert datetime.fromisoformat(row["published_at"]) < datetime.fromisoformat(
            row["valid_time"]
        )
        assert MODELS <= row.keys()
    return data


def check_issued(page, data, site):
    sites = SITES if site == "all" else [site]
    valid = page.locator("#valid")
    expect(valid).to_be_enabled()
    valid.select_option(index=0)
    expect(page.locator("#prev")).to_be_disabled()
    if valid.locator("option").count() > 1:
        first = valid.input_value()
        page.locator("#next").click()
        assert valid.input_value() != first
        page.locator("#prev").click()
        assert valid.input_value() == first
    hour = valid.input_value()
    pairs = {r["station"]: r for r in data["pairs"] if r["valid_time"] == hour}
    expect(page.locator("#values")).to_be_visible()
    expect(page.locator("#observed td")).to_have_count(len(sites))
    expect(page.locator("#cycle")).to_contain_text(
        "Lead " + str(pairs[sites[0]]["lead"]) + " h"
    )
    rows = page.locator("#issued tr").evaluate_all(
        """rows => rows.map(r => [r.dataset.model, [...r.querySelectorAll('td')].map(
                  e => [Number(e.firstChild.data), e.querySelector('small')?.textContent])])"""
    )
    assert len(rows) == 6 and {key for key, _ in rows} == MODELS, rows
    for key, values in rows:
        for station, (speed, bearing) in zip(sites, values, strict=True):
            field = pairs[station][key]
            assert abs(speed - field["mph"]) <= 0.051, (key, field, values)
            degrees = field["from_deg_true"]
            expected = (
                f"{int(degrees + 0.5) % 360}°"
                if field["mph"] > 0 and degrees is not None
                else "—"
            )
            assert bearing == expected, (key, field, bearing)


def check_filters(page, groups):
    options = {"overall": groups["overall"], "clean": groups["clean"]}
    for kind in ("lead", "speed", "direction"):
        options.update(
            {f"{kind}:{key}": score for key, score in groups["by_" + kind].items()}
        )
    group = page.locator("#group")
    assert (
        set(group.locator("option").evaluate_all("a=>a.map(o=>o.value)"))
        == options.keys()
    )
    for metric, (label, field) in METRICS.items():
        page.locator("#metric").select_option(metric)
        expect(page.locator("#measure th").nth(1)).to_have_text(label)
        for value, score in options.items():
            group.select_option(value)
            count, rows, overflow = page.evaluate("""() => [
              document.querySelector('#counts').textContent,
              [...document.querySelectorAll('#scores tr')].map(r =>
                [r.dataset.model, r.querySelector('td').textContent]),
              document.documentElement.scrollWidth - innerWidth
            ]""")
            assert overflow <= 1, (metric, value, overflow)
            assert count.split()[0] == f"{score['n']:,}", (value, count)
            assert len(rows) == 6 and {key for key, _ in rows} == MODELS, rows
            for key, text in rows:
                expected = score["models"][key][field]
                if not score["n"] or expected is None:
                    assert text == "—", (key, value, text)
                else:
                    assert abs(float(text.rstrip("°")) - expected) <= 0.051, (
                        key,
                        text,
                        expected,
                    )
    group.select_option("overall")
    page.locator("#metric").select_option("speed")


def check(page, args, card, width):
    errors = []
    page.on("pageerror", lambda error: errors.append(str(error)))
    data = load(page, args.url, card)
    n = data["scores"]["all"]["overall"]["n"]
    issued = data["coverage"]["issued"]
    expect(page.locator("#issuedCount")).to_have_text(f"{issued:,}")
    expect(page.locator("#matched")).to_have_text(f"{n:,}")
    if not n:
        expect(page.locator("#explanation")).to_contain_text("No matches")
    for site in ["all", *SITES]:
        if site != "all":
            status = data["stations"][site]["status"]
            expect(
                page.locator(f'#freshness [data-station="{site}"]')
            ).to_have_attribute("data-status", status)
        page.locator("#station").select_option(site)
        check_issued(page, data, site)
        check_filters(page, data["scores"][site])
    page.locator("#station").select_option("all")
    page.locator("summary").click()
    assert page.evaluate("document.documentElement.scrollWidth <= innerWidth + 1")
    assert not errors, errors
    if args.screenshots:
        args.screenshots.mkdir(parents=True, exist_ok=True)
        page.screenshot(path=args.screenshots / f"trial-{width}.png", full_page=True)
    print(
        f"PASS {width}px, {issued} issued station-hours, {n} matched, six model rows",
        flush=True,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", help=f"Alternate page URL. Default {LIVE}")
    parser.add_argument(
        "--card",
        type=Path,
        help="Use this local report and the branch viewer unless --url is set",
    )
    parser.add_argument("--screenshots", type=Path)
    args = parser.parse_args()
    card = json.loads(args.card.read_text()) if args.card else None
    with sync_playwright() as runner:
        browser = runner.chromium.launch(
            executable_path=os.getenv("CHROMIUM_EXECUTABLE")
        )
        for width, height in ((320, 660), (390, 844), (1366, 900)):
            page = browser.new_page(
                viewport={"width": width, "height": height},
                is_mobile=width < 600,
                has_touch=width < 600,
                timezone_id="UTC",
            )
            try:
                check(page, args, card, width)
            finally:
                page.close()
        browser.close()


if __name__ == "__main__":
    main()
