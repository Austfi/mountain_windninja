"""Run with python -m unittest test_station_verify in the forecast directory."""

from datetime import datetime, UTC, timedelta
import unittest

import station_verify as sv

T = datetime(2026, 1, 1, tzinfo=UTC)
H = timedelta(hours=1)
NOW = T + 26 * H


def point(speed=10, bearing=359):
    return {"mph": speed, "from_deg_true": bearing}


def summary(base=T, speed=10):
    return {
        "status": "pass",
        "cycle": sv.iso(base),
        "generated_at": sv.iso(base + H / 2),
        "hours": [
            {
                "lead": n,
                "valid_time": sv.iso(base + n * H),
                "station_locations": {sid: point(speed) for sid in sv.STATIONS},
                "hrrr_at_same_cells": {sid: point(8) for sid in sv.STATIONS},
            }
            for n in range(1, 7)
        ],
    }


def fake_station(sid="CABP6"):
    _, lat, lon = sv.STATIONS[sid]
    return {
        "station": sid,
        "schema_version": 1,
        "units": {"wind_speed": "mph", "wind_direction": "degrees", "wind_gust": "mph"},
        "latitude": lat,
        "longitude": lon,
        "observed_utc": sv.iso(T + 25 * H),
        "fetched_utc": sv.iso(NOW),
        "hours": [
            {
                "time": sv.iso(T + n * H),
                "wind_speed": 10,
                "wind_direction": 1,
                "wind_gust": 40,
            }
            for n in range(1, 26)
        ],
    }


class ValidationTests(unittest.TestCase):
    def setUp(self):
        self.feeds = {
            s: sv.station_series(s, fake_station(s), NOW) for s in sv.STATIONS
        }
        self.pairs = sv.pair_models(summary(), summary(speed=13), T + H, NOW)

    def test_valid_time_cutoff_and_common_units(self):
        report = sv.compile_report(self.pairs, None, self.feeds, NOW)
        self.assertEqual(report["scores"]["nowcast"]["all"]["n"], 3)
        self.assertEqual(report["scores"]["forecast"]["all"]["n"], 15)
        metrics = report["scores"]["forecast"]["CABP6"]["models"]
        self.assertEqual(metrics["mass"]["mae_mph"], 0)
        self.assertEqual(metrics["mass"]["direction_mae_deg"], 2)
        self.assertAlmostEqual(metrics["mass"]["vector_rmse_mph"], 0.349)
        self.assertEqual(metrics["momentum"]["bias_mph"], 3)
        self.assertEqual(metrics["hrrr"]["bias_mph"], -2)

    def test_finalized_window_only(self):
        first = self.pairs[0]
        status, *_ = sv.reconcile(first, self.feeds["CABP6"], T + 1.99 * H)
        self.assertEqual(status, "pending")
        status, *_ = sv.reconcile(first, self.feeds["CABP6"], T + 2 * H)
        self.assertEqual(status, "matched")

    def test_late_publication(self):
        rows = sv.pair_models(summary(), summary(speed=13), T + 8 * H, NOW)
        report = sv.compile_report(rows, None, self.feeds, NOW)
        self.assertEqual(report["scores"]["nowcast"]["all"]["n"], 0)
        self.assertEqual(report["scores"]["forecast"]["all"]["n"], 0)
        self.assertEqual(
            report["scores"]["nowcast"]["all"]["exclusions"]["excluded"], 18
        )

    def test_hindcasts_stay_separate_and_reissues_deduplicate(self):
        rows = sv.pair_models(summary(), summary(speed=13), None, NOW)
        prior = sv.compile_report(rows, None, self.feeds, NOW)
        report = sv.compile_report(self.pairs, prior, self.feeds, NOW)
        later = sv.pair_models(summary(), summary(speed=16), T + 2 * H, NOW)
        report = sv.compile_report(later, report, self.feeds, NOW)
        self.assertEqual(report["scores"]["hindcast"]["all"]["n"], 18)
        self.assertEqual(report["scores"]["forecast"]["all"]["n"], 15)
        self.assertEqual(
            report["scores"]["forecast"]["all"]["models"]["momentum"]["bias_mph"], 3
        )
        self.assertEqual(len(report["pairs"]), 36)

    def test_most_recent_cycle_per_hour_overall(self):
        later = sv.pair_models(summary(T + H, 14), summary(T + H, 12), T + 1.5 * H, NOW)
        r = sv.compile_report(self.pairs + later, None, self.feeds, NOW)
        self.assertEqual(r["scores"]["forecast"]["all"]["n"], 18)
        self.assertEqual(
            r["scores"]["forecast"]["all"]["models"]["mass"]["bias_mph"], 4
        )
        self.assertEqual(r["by_lead"]["forecast"]["2"]["all"]["n"], 6)

    def test_stale_station_has_gaps(self):
        d = fake_station()
        d["observed_utc"] = sv.iso(T + H)
        feed = sv.station_series("CABP6", d, NOW)
        self.assertEqual(feed[0]["status"], "stale")
        self.assertEqual(sv.reconcile(self.pairs[0], feed, NOW)[0], "matched")
        self.assertEqual(sv.reconcile(self.pairs[3], feed, NOW)[:2], ("missing", None))

    def test_physical_bounds_missing_and_station_qc(self):
        d = fake_station()
        d["validation"] = {"excluded_wind_hours": [int((T + H).timestamp())]}
        d["hours"][1]["wind_speed"] = 999
        d["hours"][2]["wind_speed"] = None
        d["hours"][3]["wind_direction"] = -1
        feed = sv.station_series("CABP6", d, NOW)
        self.assertEqual(sv.reconcile(self.pairs[0], feed, NOW)[2], "breckwx_qc")
        self.assertEqual(sv.reconcile(self.pairs[3], feed, NOW)[2], "speed_range")
        self.assertEqual(sv.reconcile(self.pairs[6], feed, NOW)[:2], ("missing", None))
        self.assertEqual(
            sv.reconcile(self.pairs[9], feed, NOW)[2], "no_usable_direction"
        )

    def test_zero_speed_and_gust_streak_with_gap(self):
        d = fake_station()
        for row in d["hours"]:
            row.update(wind_speed=0, wind_gust=0)
        self.assertEqual(len(sv.station_series("CABP6", d, NOW)[2]), 25)
        del d["hours"][13]
        self.assertEqual(len(sv.station_series("CABP6", d, NOW)[2]), 0)

    def test_calm_and_missing_direction_have_separate_denominators(self):
        row = {**self.pairs[0], "observed": point(0, None), "status": "matched"}
        second = {**self.pairs[1], "observed": point(7, None), "status": "matched"}
        s = sv.score([row, second])
        self.assertEqual((s["n"], s["n_vector"], s["n_direction"]), (2, 1, 0))
        self.assertIsNone(s["models"]["mass"]["direction_mae_deg"])
        self.assertEqual(s["models"]["mass"]["vector_rmse_mph"], 10)

    def test_feed_outage_keeps_previous_scores(self):
        old = sv.compile_report(self.pairs, None, self.feeds, NOW)
        self.feeds["CABP8"] = ({"status": "unavailable"}, {}, {})
        r = sv.compile_report([], old, self.feeds, NOW)
        self.assertEqual(old["scores"], r["scores"])

    def test_bad_units_and_shifted_stations_rejected(self):
        d = fake_station()
        d["units"]["wind_speed"] = "m/s"
        with self.assertRaises(ValueError):
            sv.station_series("CABP6", d, NOW)
        d = fake_station()
        d["latitude"] += 0.01
        with self.assertRaises(ValueError):
            sv.station_series("CABP6", d, NOW)

    def test_unequal_inputs_and_future_clock_rejected(self):
        bad = summary()
        bad["hours"][0]["hrrr_at_same_cells"]["CABP6"]["mph"] = 7
        with self.assertRaises(ValueError):
            sv.pair_models(summary(), bad, None, NOW)
        with self.assertRaises(ValueError):
            sv.pair_models(summary(), summary(T + H), None, NOW)
        with self.assertRaises(ValueError):
            sv.pair_models(summary(), summary(), T, NOW)
        with self.assertRaises(ValueError):
            sv.pair_models(summary(), summary(), NOW + H, NOW)
        with self.assertRaises(ValueError):
            sv.utc("2026-01-01T01:00:00")


if __name__ == "__main__":
    unittest.main()
