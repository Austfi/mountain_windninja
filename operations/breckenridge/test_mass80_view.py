"""Offline Chromium checks for the HRRR 80 m station pairs and the legacy report."""

import os
import unittest
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import urlsplit

import mass80_trial
from test_report_age import VIEWER, card

try:
    from playwright.sync_api import Error, expect, sync_playwright
except ImportError:
    sync_playwright = None


def paired_card():
    data = card(False)
    cycle = "2026-12-26T09:00:00Z"
    pairs, feeds = [], {}
    now = datetime(2026, 12, 26, 12, tzinfo=UTC)
    for site, raw, adjusted, observed, mode in (
        ("CABP6", 33, 28, 29, "direction+recent"),
        ("CABP8", 27, 32, 31, "direction"),
        ("CAHSB", 0, 0, 1, "raw"),
    ):
        feeds[site] = (
            dict(
                status="current",
                fetched_utc=data["generated_utc"],
                observed_utc=data["generated_utc"],
            ),
            {now.replace(hour=11): dict(wind_speed=observed, wind_direction=6, wind_gust=40)},
            {},
        )
        for hour in (11, 12, 13):
            turning = site == "CABP8" and hour == 13
            recent = mode == "direction+recent" or turning
            pairs.append(
                dict(
                    station=site,
                    cycle=cycle,
                    valid_time=f"2026-12-26T{hour}:00:00Z",
                    published_at="2026-12-26T10:22:00Z",
                    lead=hour - 9,
                    raw=dict(mph=raw, from_deg_true=354 if raw else None),
                    corrected=dict(
                        mph=adjusted, from_deg_true=1 if turning else 354 if adjusted else None
                    ),
                    kind="forecast",
                    run="test",
                    mode="direction+recent" if turning else mode,
                    obs_weight=0.21 if recent else 0,
                    obs_count=2 if turning else int(recent),
                    obs_time=cycle if recent else None,
                )
            )

    data["mass80"], _ = mass80_trial.report({}, pairs, {"version": "mass80-station-v1"}, feeds, now)
    return data


@unittest.skipUnless(sync_playwright, "Requires Playwright and Chromium")
class MassView(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        runner = sync_playwright().start()
        cls.addClassCleanup(runner.stop)
        try:
            cls.browser = runner.chromium.launch(executable_path=os.getenv("CHROMIUM_EXECUTABLE"))
        except Error as exc:
            if "Executable doesn't exist" in str(exc):
                raise unittest.SkipTest("Install Chromium or set CHROMIUM_EXECUTABLE") from exc
            raise
        cls.addClassCleanup(cls.browser.close)

    def open_page(self, data):
        page = self.browser.new_page(viewport={"width": 320, "height": 660}, timezone_id="UTC")
        self.addCleanup(page.close)
        page.clock.install(time=datetime(2026, 12, 26, 12, tzinfo=UTC))

        def intercept(route):
            filename = Path(urlsplit(route.request.url).path).name
            if filename == "scorecard.json":
                route.fulfill(json=data, headers={"Access-Control-Allow-Origin": "*"})
            else:
                route.fulfill(path=VIEWER / filename)

        page.route("**/*", intercept)
        page.goto("https://local.test/verification.html#mass80")
        expect(page.locator("#massTitle")).to_be_in_viewport()
        return page

    def test_hourly_inputs_and_paired_scores(self):
        page = self.open_page(paired_card())
        loc = page.locator
        expect(loc("#massPairs .pair")).to_have_count(3)
        expect(loc("#massAsOf")).to_contain_text("2:00 AM MST")
        expect(loc("#massPairs .input").first).to_contain_text(
            "21% observation weight · Latest input ended Dec 26, 3:00 AM MST (22 min old at issue)"
        )
        expect(loc("#massPairs .input").nth(1)).to_contain_text("Direction only")
        expect(loc("#massPairs .input").last).to_contain_text("Uncorrected")
        expect(loc("#massValid")).to_have_value("2026-12-26T12:00:00Z")
        expect(loc("#massPairs .pair").first).to_contain_text("Pending")
        loc("#massNext").click()
        expect(loc("#massNext")).to_be_disabled()
        expect(loc("#massIssue")).to_contain_text("+4 h")
        expect(loc("#massPairs .pair").nth(1).locator("td small").first).to_have_text("354.0°")
        expect(loc("#massPairs .pair").nth(1).locator("td small").nth(1)).to_have_text("1.0°")
        expect(loc("#massPairs .input").nth(1)).to_contain_text("2 recent hours")
        loc("#massPrev").click()
        loc("#massPrev").click()
        expect(loc("#massPrev")).to_be_disabled()
        expect(loc("#massPairs .pair").first.locator("td")).to_have_text(
            ["33.0354.0°", "28.0354.0°", "29.06.0°"]
        )
        expect(loc("#massCount")).to_contain_text("3 matched station-hours")
        expect(loc("#massSamples")).to_contain_text("9 issued · 6 pending · 2 direction · 3 vector")
        rows = loc("#massErrors tr")
        expect(rows).to_have_count(7)
        for i, values in [
            (0, ["3.0", "1.0"]),
            (2, ["12.0°", "12.0°"]),
            (4, ["0", "1"]),
            (5, ["1", "0"]),
            (6, ["1", "0"]),
        ]:
            expect(rows.nth(i).locator("td")).to_have_text(values)
        for width in (320, 390, 1366):
            page.set_viewport_size({"width": width, "height": 844})
            self.assertTrue(page.evaluate("document.documentElement.scrollWidth <= innerWidth"))
        loc("#massGroup").select_option("strong")
        expect(rows).to_have_count(4)
        loc("#massGroup").select_option("with_recent")
        expect(loc("#massCount")).to_contain_text("1 matched station-hour")
        loc("#massGroup").select_option("3")
        expect(loc("#massScores")).to_be_hidden()
        expect(loc("#massNote")).to_contain_text("No completed matches")
        expect(loc("#massPairs .pair")).to_have_count(3)
        loc("#massStation").select_option("CABP6")
        expect(loc("#station")).to_have_value("CABP6")
        expect(loc("#massPairs .pair")).to_have_count(1)
        loc("#station").select_option("CAHSB")
        expect(loc("#massStation")).to_have_value("CAHSB")
        loc("#massGroup").select_option("overall")
        expect(rows.nth(2).locator("td")).to_have_text(["—", "—"])
        loc("#kind").select_option("hindcast")
        expect(loc("#mass80")).to_be_hidden()
        loc('a[href="#mass80"]').click()
        expect(loc("#kind")).to_have_value("forecast")
        expect(loc("#massTitle")).to_be_in_viewport()
        page.clock.fast_forward(3600000)
        expect(loc("#massWarning")).to_contain_text("four hours old")

    def test_legacy_and_empty_report(self):
        data = card(False)
        page = self.open_page(data)
        expect(page.locator("#massPanel")).to_be_hidden()
        expect(page.locator("#scores tr")).to_have_count(3)
        data["mass80"] = paired_card()["mass80"]
        data["mass80"].update(pairs=[], latest_cycle=None)
        page.locator("#retry").click()
        expect(page.locator("#massEmpty")).to_be_visible()
        expect(page.locator("#massHours")).to_be_hidden()
        expect(page.locator("#scores tr")).to_have_count(3)
        data["mass80"].update(pairs=[{"station": "CABP8", "valid_time": "invalid"}])
        page.locator("#retry").click()
        expect(page.locator("#massPanel")).to_be_hidden()
        expect(page.locator("#scores tr")).to_have_count(3)


if __name__ == "__main__":
    unittest.main()
