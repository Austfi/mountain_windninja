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
ALL_MODELS = MODELS | {"hrrr80_50", "hrrr_profile"}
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
    for row in data.get("experimental_pairs", []):
        assert row["kind"] == "forecast" and row["selected_experimental"]
        assert ALL_MODELS <= row.keys()
        assert (
            datetime.fromisoformat(row["published_at"])
            <= datetime.fromisoformat(row["experimental_published_at"])
            < datetime.fromisoformat(row["valid_time"])
        )
    return data


def check_issued(page, recent, site):
    sites = SITES if site == "all" else [site]
    valid = page.locator("#valid")
    if not recent:
        expect(valid).to_be_disabled()
        expect(page.locator("#values")).to_be_hidden()
        return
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
    pairs = {r["station"]: r for r in recent if r["valid_time"] == hour}
    expect(page.locator("#values")).to_be_visible()
    expect(page.locator("#observed td")).to_have_count(len(sites))
    expect(page.locator("#cycle")).to_contain_text(
        "Lead " + str(pairs[sites[0]]["lead"]) + " h"
    )
    rows = page.locator("#issued tr").evaluate_all(
        """rows => rows.map(r => [r.dataset.model, [...r.querySelectorAll('td')].map(
                  e => [Number(e.firstChild.data), e.querySelector('small')?.textContent])])"""
    )
    expected_models = ALL_MODELS.intersection(pairs[sites[0]])
    assert (
        len(rows) == len(expected_models)
        and {key for key, _ in rows} == expected_models
    ), rows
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


def check_filters(page, groups, models):
    options = {
        ("overall", "", ""): groups["overall"],
        ("clean", "", ""): groups["clean"],
    }
    for lead, score in groups["by_lead"].items():
        options[("lead:" + lead, "", "")] = score
    for speed, score in groups["by_speed"].items():
        options[("overall", speed, "")] = score
    for direction, score in groups["by_direction"].items():
        options[("overall", "", direction)] = score
    for speed, sectors in groups.get("by_speed_direction", {}).items():
        for direction, score in sectors.items():
            options[("overall", speed, direction)] = score

    # Exercise every speed × sector cell and every metric. Batch the control
    # events to avoid thousands of network round trips on the live page.
    for metric, (label, field) in METRICS.items():
        page.locator("#metric").select_option(metric)
        expect(page.locator("#measure th").nth(1)).to_have_text(label)
        results = page.evaluate(
            """options => {
          function change(id, v) {
            const field = document.getElementById(id);
            field.value = v;
            if (field.value !== v) throw new Error(id + ' missing ' + v);
            field.dispatchEvent(new Event('change', {bubbles: true}));
          }
          return options.map(([sample, speed, compass]) => {
            change('group', sample);
            if (sample === 'overall') {
              change('speedBand', speed);
              change('sector', compass);
            }
            return [
              document.querySelector('#counts').textContent,
              [...document.querySelectorAll('#scores tr')].map(r =>
                [r.dataset.model, r.querySelector('td').textContent]),
              document.documentElement.scrollWidth - innerWidth
            ];
          });
        }""",
            list(options),
        )
        for (value, score), (count, rows, overflow) in zip(
            options.items(), results, strict=True
        ):
            assert overflow <= 1, (metric, value, overflow)
            assert count.split()[0] == f"{score['n']:,}", (value, count)
            assert len(rows) == len(models) and {key for key, _ in rows} == models, rows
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
    page.locator("#group").select_option("overall")
    page.locator("#speedBand").select_option("")
    page.locator("#sector").select_option("")
    page.locator("#metric").select_option("speed")


def check(page, args, card, width):
    errors = []
    page.on("pageerror", lambda error: errors.append(str(error)))
    data = load(page, args.url, card)
    has_expanded = "experimental" in data["scores"]
    default = bool(data.get("experimental_coverage", {}).get("issued"))
    if args.require_experiments:
        assert default, "No eligible eight-model forecasts on this report"
    if has_expanded:
        expect(page.locator("#expanded" if default else "#original")).to_have_attribute(
            "aria-pressed", "true"
        )
        expect(page.locator("#regimes")).to_have_attribute(
            "href",
            "https://raw.githubusercontent.com/Austfi/mountain_windninja/breck-wind-trial/regimes.csv",
        )
    else:
        expect(page.locator("#cohorts")).to_be_hidden()
    for expanded in [not default, default] if has_expanded else [False]:
        if has_expanded:
            page.locator("#expanded" if expanded else "#original").click()
        scores = data["scores"]["experimental"] if expanded else data["scores"]
        n = scores["all"]["overall"]["n"]
        prefix = "experimental_" if expanded else ""
        issued = data[prefix + "coverage"]["issued"]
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
            check_issued(page, data[prefix + "pairs"], site)
            check_filters(page, scores[site], ALL_MODELS if expanded else MODELS)
        page.locator("#station").select_option("all")
    page.locator("summary").click()
    assert page.evaluate("document.documentElement.scrollWidth <= innerWidth + 1")
    assert not errors, errors
    if args.screenshots:
        args.screenshots.mkdir(parents=True, exist_ok=True)
        page.screenshot(path=args.screenshots / f"trial-{width}.png", full_page=True)
    print(
        f"PASS {width}px, {issued} issued station-hours, {n} matched, {'six and eight model views' if has_expanded else 'legacy six model view'}",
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
    parser.add_argument(
        "--require-experiments",
        action="store_true",
        help="Require at least one complete eight-way issue",
    )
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
