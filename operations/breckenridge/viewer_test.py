"""Smoke-test a served Mountain Wind site with its real latest.json in Chromium."""

import argparse
import json
import math
import os
import re
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Thread
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo

from playwright.sync_api import expect, sync_playwright


@contextmanager
def serve(target, data_dir):
    if urlsplit(target).scheme in ("https", "http"):
        if data_dir:
            raise ValueError("--data only applies to a local viewer directory")
        yield target
        return
    root = Path(target).resolve()
    if not (root / "index.html").is_file():
        raise FileNotFoundError(root / "index.html")
    if data_dir:
        if not (data_dir / "latest.json").is_file():
            raise FileNotFoundError(data_dir / "latest.json")
        # Swap only the data URL in memory, leaving all deployed files untouched.
        js, edits = re.subn(
            r"(?m)^const FORECAST_URL = [^;]+;",
            "const FORECAST_URL = './data/latest.json';",
            (root / "wind.js").read_text(),
        )
        assert edits == 1, "Cannot identify the forecast URL for --data"
        source = js.encode()
        scores, edits = re.subn(
            r"(?m)^const SCORE_URL = [^;]+;",
            "const SCORE_URL = './data/scorecard.json';",
            (root / "scores.js").read_text(),
        )
        assert edits == 1, "Cannot identify the verification URL"
        scripts = {"/wind.js": source, "/scores.js": scores.encode()}

    class Handler(SimpleHTTPRequestHandler):
        def __init__(self, *args):
            super().__init__(*args, directory=str(root))

        def do_GET(self):
            if self.path == "/favicon.ico":
                self.send_response(204)
                self.end_headers()
                return
            if data_dir and urlsplit(self.path).path in scripts:
                source = scripts[urlsplit(self.path).path]
                self.send_response(200)
                self.send_header("Content-Type", "text/javascript")
                self.send_header("Content-Length", str(len(source)))
                self.end_headers()
                self.wfile.write(source)
                return
            if data_dir and self.path.startswith("/data/"):
                self.directory = str(data_dir.resolve())
                self.path = self.path[len("/data") :]
            super().do_GET()

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        worker = Thread(target=server.serve_forever, daemon=True)
        worker.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}/"
        finally:
            server.shutdown()
            worker.join()


def check_view(page, url, mobile, screenshots):
    label = "mobile" if mobile else "desktop"
    errors = []
    page.on("pageerror", lambda exc: errors.append(str(exc)))
    page.on(
        "console",
        lambda msg: (
            errors.append(msg.text)
            if msg.type == "error"
            and not msg.location.get("url", "").endswith("/favicon.ico")
            and not (
                "Failed to load resource" in msg.text
                and urlsplit(msg.location.get("url", "")).path.endswith(("/latest.json", "/scorecard.json", "/summary.json"))
            )
            else None
        ),
    )
    page.set_default_timeout(20_000)
    loc = page.locator

    def activate(target, **options):
        if mobile:
            target.tap(**options)
        else:
            target.click(**options)

    with page.expect_response(
        lambda r: r.ok and urlsplit(r.url).path.endswith("/latest.json")
    ) as result:
        response = page.goto(url, wait_until="domcontentloaded")
        assert response and response.ok, f"Cannot load {url}: {response}"
    assert result.value.ok, f"Forecast returned HTTP {result.value.status}"
    data = result.value.json()
    hours = data["hours"]
    cycle = datetime.fromisoformat(data["cycle"])
    assert hours and data["wind_units"] == "m/s"
    for hour in hours:
        assert datetime.fromisoformat(hour["valid_time"]) == cycle + timedelta(
            hours=hour["lead"]
        )
        for field in ("u", "v"):
            assert len(hour[field]) == data["width"] * data["height"]
            assert all(map(math.isfinite, hour[field]))

    page.wait_for_selector("#forecast:visible, #retry:visible")
    assert loc("#forecast").is_visible(), (loc("#loading").inner_text(), errors)
    expect(loc("#loading")).to_be_hidden()
    assert data["windninja_version"] == "4.0.0"
    expect(loc("#model-version")).to_contain_text(data["windninja_version"])
    expect(loc("a.particles")).to_have_attribute(
        "href", "https://austfi.github.io/breckenridge-wind/particles/"
    )
    for name in ("valid", "date", "cycle", "generated", "place", "coords", "bearing"):
        expect(loc("#" + name)).to_have_text(re.compile(r"\S"))
    expect(loc("#speed")).to_have_text(re.compile(r"^\d+(\.\d+)?$"))
    expect(loc("#step")).to_have_attribute("max", str(len(hours) - 1))
    expect(loc("#series button")).to_have_count(len(hours))
    canvas = loc("#map")
    expect(canvas).to_be_visible()
    page.wait_for_function("""() => {
        const c = document.querySelector('#map');
        if (!c.width || !c.height) return false;
        const ctx = c.getContext('2d');
        const colors = new Set();
        for (let i = 1; i < 20; i++) {
            const p = ctx.getImageData(c.width*i/20, c.height/2, 1, 1).data;
            if (p[3]) colors.add(p.join());
        }
        return colors.size >= 3;
    }""")
    assert page.evaluate("document.documentElement.scrollWidth <= innerWidth + 1"), (
        label + " overflows"
    )
    if screenshots:
        page.screenshot(path=screenshots / f"{label}.png", full_page=True)

    if len(hours) > 1:
        activate(loc("#series button").first)
        expect(loc("#step")).to_have_value("0")
        before = loc("#valid").inner_text()
        activate(loc("#next"))
        expect(loc("#step")).to_have_value("1")
        expect(loc("#valid")).not_to_have_text(before)
        activate(loc("#prev"))
        expect(loc("#valid")).to_have_text(before)

    hour = hours[0]
    valid = datetime.fromisoformat(hour["valid_time"]).astimezone(
        ZoneInfo("America/Denver")
    )
    expect(loc("#valid")).to_contain_text(valid.strftime("%I:%M %p %Z").lstrip("0"))

    # Inspect a cell away from labels and independently check the displayed units.
    point = loc("#coords").inner_text()
    box = canvas.bounding_box()
    col, row = data["width"] // 5, data["height"] // 4
    activate(
        canvas,
        position={
            "x": (col + 0.5) * box["width"] / data["width"],
            "y": (row + 0.5) * box["height"] / data["height"],
        },
    )
    expect(loc("#coords")).not_to_have_text(point)
    i = row * data["width"] + col
    u, v = hour["u"][i], hour["v"][i]
    mph = math.hypot(u, v) / 0.44704
    assert abs(float(loc("#speed").inner_text()) - mph) < 0.051, (
        mph,
        loc("#speed").inner_text(),
    )
    if mph >= 0.05:
        bearing = float(re.search(r"(\d+)°", loc("#bearing").inner_text())[1])
        assert (
            abs((bearing - math.degrees(math.atan2(-u, -v)) + 180) % 360 - 180) <= 0.501
        )
    expect(loc("#stationTable")).to_be_visible(timeout=24000)
    expect(loc("#stationRows tr")).to_have_count(3)
    expect(loc("#stationTime")).to_have_attribute("datetime", hour["valid_time"])
    row = loc('#stationRows tr[data-station="CABP6"]')
    activate(row.locator("button"))
    expect(loc("#place")).to_have_text("Peak 6 station")
    expect(row.locator("button")).to_have_attribute("aria-pressed", "true")
    for n in (0, 1):
        if n:
            activate(loc("#next"))
        expect(loc("#stationTime")).to_have_attribute("datetime", hours[n]["valid_time"])
        peak = 2841  # Verified station cell on the fixed Breckenridge grid.
        expected = math.hypot(hours[n]["u"][peak], hours[n]["v"][peak]) / 0.44704
        shown = float(row.locator('td[data-model="mass"] strong').inner_text())
        assert abs(shown - expected) <= 0.056
        assert abs(float(loc("#speed").inner_text()) - expected) <= 0.051
    activate(loc("#prev"))
    site = loc("#sites button").filter(has_text="Peak 6")
    activate(site)
    expect(loc("#place")).to_have_text(site.inner_text())
    with page.expect_response(
        lambda r: r.ok and urlsplit(r.url).path.endswith("/momentum/latest.json")
    ) as alt:
        activate(loc("#momentum"))
    other = alt.value.json()
    assert other["solver"] == "momentum" and other["vegetation"] == "landfire_2025"
    assert data["cycle"] == other["cycle"] and data["generated_at"] == other["generated_at"]
    assert data["hours"][0]["u"] != other["hours"][0]["u"]
    expect(loc("#momentum")).to_have_attribute("aria-pressed", "true", timeout=15000)
    expect(loc("#solver")).to_have_text("momentum")
    expect(loc("#stationTable")).to_have_attribute("data-solver", "momentum")
    expected = math.hypot(other["hours"][0]["u"][2841], other["hours"][0]["v"][2841]) / 0.44704
    assert abs(float(row.locator('td[data-model="momentum"] strong').inner_text()) - expected) <= 0.056
    expect(loc("#valid")).to_have_text(before)
    expect(loc("a.particles")).to_have_attribute("href", re.compile("solver=momentum$"))
    if screenshots:
        page.screenshot(path=screenshots / f"{label}-momentum.png", full_page=True)
    activate(loc("#mass"))
    expect(loc("#mass")).to_have_attribute("aria-pressed", "true", timeout=15000)
    expect(loc("#solver")).to_have_text("mass conservation")
    assert not errors, errors
    print(
        json.dumps(
            dict(
                view=label,
                tested_at=datetime.now(UTC).isoformat(),
                cycle=data["cycle"],
                solver_version=data["windninja_version"],
                generated_at=data["generated_at"],
                valid_start=hours[0]["valid_time"],
                valid_end=hours[-1]["valid_time"],
                hours=len(hours),
                state=loc("#state").inner_text(),
                selected_time=loc("#valid").inner_text(),
                site=loc("#place").inner_text(),
                mph=loc("#speed").inner_text(),
                bearing=loc("#bearing").inner_text(),
            )
        )
    )

    with page.expect_response(
        lambda r: r.ok and urlsplit(r.url).path.endswith("/scorecard.json")
    ) as score:
        activate(loc("a.verify"))
    card = score.value.json()
    expect(loc("#verification")).to_be_visible(timeout=15000)
    for kind in ("forecast", "nowcast", "hindcast"):
        loc("#kind").select_option(kind)
        for sid in ("CABP6", "CABP8", "CAHSB", "all"):
            loc("#station").select_option(sid)
            if card["scores"][kind][sid]["n"]:
                expect(loc("#scores tr")).to_have_count(3)
                expect(loc("#counts")).to_contain_text(str(card["scores"][kind][sid]["n"]))
            assert page.evaluate("document.documentElement.scrollWidth <= innerWidth + 1")
    expect(loc('#freshness [data-station="CABP8"]')).to_be_visible()
    if screenshots:
        page.screenshot(path=screenshots / f"{label}-scores.png", full_page=True)
    if (card.get("mass80") or {}).get("pairs"):
        loc("#kind").select_option("forecast")
        expect(loc("#massPanel")).to_be_visible()
        for sid in ("CABP6", "CABP8", "CAHSB", "all"):
            loc("#massStation").select_option(sid)
            valid = loc("#massValid").input_value()
            subset = [
                p for p in card["mass80"]["pairs"]
                if p["valid_time"] == valid and (sid == "all" or p["station"] == sid)
            ]
            assert subset, "Station forecast selector lost its data"
            expect(loc("#massPairs tr.pair")).to_have_count(len(subset))
            assert page.evaluate("document.documentElement.scrollWidth <= innerWidth + 1")
        print(label, "HRRR 80 m paired station forecasts", card["mass80"]["latest_cycle"], valid)
        if screenshots:
            loc("#mass80").screenshot(path=screenshots / f"{label}-mass80.png")
    assert not errors, errors


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "target",
        nargs="?",
        default="http://127.0.0.1:8000/",
        help="Viewer directory to serve locally, or an existing URL",
    )
    parser.add_argument(
        "--data", type=Path, help="Serve this local forecast directory under /data/"
    )
    parser.add_argument(
        "--screenshots", type=Path, help="Optional CI artifact directory"
    )
    args = parser.parse_args()
    if args.screenshots:
        args.screenshots.mkdir(parents=True, exist_ok=True)
    with serve(args.target, args.data) as url, sync_playwright() as runner:
        browser = runner.chromium.launch(executable_path=os.getenv("CHROMIUM_EXECUTABLE"))
        for mobile, width, height in ((False, 1366, 900), (True, 390, 844)):
            page = browser.new_page(
                viewport={"width": width, "height": height},
                is_mobile=mobile,
                has_touch=mobile,
                timezone_id="UTC",
            )
            check_view(page, url, mobile, args.screenshots)
            page.close()
        browser.close()


if __name__ == "__main__":
    main()
