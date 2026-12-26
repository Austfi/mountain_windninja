"""Offline browser checks for both scorecards. Run with python -m unittest test_report_age."""

import os
import unittest
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import urlsplit

try:
    from playwright.sync_api import Error, expect, sync_playwright
except ImportError:
    sync_playwright = None

VIEWER = Path(__file__).resolve().parent / "viewer"
STAMP = "2026-12-26T12:00:00Z"


def card(trial):
    data = dict(
        generated_utc=STAMP,
        stations={
            key: dict(status="current", last_wind_utc="2026-12-26T11:00:00Z")
            for key in ("CABP6", "CABP8", "CAHSB")
        },
        pairs=[],
    )
    keys = ["hrrr", "mass", "momentum"]
    if trial:
        keys.extend(["nbm", "hrrr80", "rrfs80"])
    models = {m: dict(mae_mph=4, hit=0, miss=0, false_alarm=1) for m in keys}
    scores = {}
    for station, n in zip(["all", *data["stations"]], [30, 2, 0, 28], strict=True):
        score = dict(n=n, n_direction=n, n_vector=n, models=models, exclusions={})
        scores[station] = (
            dict(overall=score, clean=score, by_lead={}, by_speed={}, by_direction={})
            if trial
            else score
        )
    if trial:
        data.update(
            schema=1,
            phase="collecting",
            start_utc="2026-12-25T12:00:00Z",
            end_utc="2027-01-24T12:00:00Z",
            scores=scores,
            coverage=dict(issued=30, cycles=10, closed=72, expected=2160, missing_forecasts=42),
        )
    else:
        data.update(
            schema_version=1,
            window_days=31,
            scores=dict(forecast=scores, nowcast=scores, hindcast=scores),
        )
    return data


@unittest.skipUnless(sync_playwright, "Requires Playwright and Chromium")
class ReportAge(unittest.TestCase):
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

    def open_page(self, trial):
        page = self.browser.new_page(viewport={"width": 320, "height": 660}, timezone_id="UTC")
        self.addCleanup(page.close)
        page.clock.install(time=datetime(2026, 12, 26, 14, 59, tzinfo=UTC))
        data = card(trial)

        def intercept(route):
            filename = Path(urlsplit(route.request.url).path).name
            if filename == "scorecard.json":
                route.fulfill(json=data, headers={"Access-Control-Allow-Origin": "*"})
            else:
                route.fulfill(path=VIEWER / filename)

        page.route("**/*", intercept)
        page.goto("https://local.test/" + ("trial.html" if trial else "verification.html"))
        expect(page.locator("#stationAsOf")).to_contain_text("5:00 AM MST")
        expect(page.locator("#freshness span").first).to_have_text("Recent at update")
        return page, data

    def test_both_reports_age_in_place_and_keep_latest(self):
        for trial in (False, True):
            with self.subTest(trial=trial):
                page, data = self.open_page(trial)
                stale = page.locator("#reportWarning")
                sparse = page.locator("#sampleWarning")
                expect(stale).to_be_hidden()
                expect(sparse).to_be_hidden()
                page.clock.fast_forward(60000)
                expect(stale).to_contain_text("Stale scorecard")
                page.locator("#station").select_option("CABP6")
                expect(sparse).to_contain_text("Small sample")
                self.assertTrue(page.evaluate("document.documentElement.scrollWidth <= innerWidth"))
                page.locator("#station").select_option("all")
                expect(sparse).to_be_hidden()
                data["generated_utc"] = "2026-12-26T15:00:00Z"
                page.locator("#retry").click()
                expect(stale).to_be_hidden()
                expect(page.locator("#stationAsOf")).to_contain_text("8:00 AM MST")
                data["generated_utc"] = STAMP
                page.locator("#retry").click()
                expect(page.locator("#retry")).to_be_enabled()
                expect(page.locator("#stationAsOf")).to_contain_text("8:00 AM MST")

    def test_calibration_stays_separate_and_reacts_to_filters(self):
        page, data = self.open_page(False)
        panel = page.locator("#calibration")
        expect(panel).to_be_hidden()
        models = {
            m: dict(mae_mph=5.5, bias_mph=-4.3, hits=1, misses=0, false_alarms=1)
            for m in ("hrrr", "mass", "momentum", "adjusted")
        }
        sites = {
            s: dict(
                issued=4,
                pending=1,
                all=dict(n=3, models=models),
                light=dict(n=0, models=models),
                strong=dict(n=1, models=models),
            )
            for s in ("all", "CABP6")
        }
        data["speed_trial"] = {"version": "hrrr10-cell-speed-v1", "stations": sites}
        page.locator("#retry").click()
        expect(panel).to_be_visible()
        expect(page.locator("#trialRows tr")).to_have_count(4)
        self.assertTrue(page.evaluate("document.documentElement.scrollWidth <= innerWidth"))
        page.locator("#station").select_option("CABP6")
        page.locator('[data-band="strong"]').click()
        expect(page.locator("#trialCount")).to_have_text("Peak 6 · 1 matched station-hour")
        expect(page.locator("#trialRows tr").first.locator("td")).to_have_count(2)
        page.locator('[data-band="light"]').click()
        expect(page.locator("#trialTable")).to_be_hidden()
        page.locator("#kind").select_option("hindcast")
        expect(panel).to_be_hidden()

    def test_trial_issue_gap_and_frozen_result(self):
        page, data = self.open_page(True)
        page.locator("#metric").select_option("events")
        expect(page.locator("#sampleWarning")).to_contain_text("Only false alarms")
        data.update(last_attempt={"status": "unavailable"}, last_issue={"published_at": STAMP})
        page.locator("#retry").click()
        expect(page.locator("#reportWarning")).to_contain_text("No new forecast")
        data["phase"] = "complete"
        page.locator("#retry").click()
        expect(page.locator("#status")).to_contain_text("Complete")
        for _ in range(2):
            page.clock.fast_forward(20 * 86400000)
        expect(page.locator("#reportWarning")).to_be_hidden()


if __name__ == "__main__":
    unittest.main()
