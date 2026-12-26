"""Offline tests. Run python -m unittest test_compare_score."""

import json
import unittest
from datetime import UTC, datetime, timedelta

import compare_score as cs
import station_verify as sv

T = datetime(2026, 12, 1, tzinfo=UTC)
H = timedelta(hours=1)
NOW = T + 48 * H


def point(mph, bearing=0):
    return {"mph": mph, "from_deg_true": bearing}


def pair(i=0, station="CABP6", lead=2, mph=10, bearing=0):
    valid = T + i * H
    return {
        "station": station,
        "cycle": sv.iso(valid - lead * H),
        "valid_time": sv.iso(valid),
        "lead": lead,
        "published_at": sv.iso(valid - H / 2),
        "kind": "forecast",
        **{m: point(mph, bearing) for m in cs.MODELS},
    }


def feed(samples, station="CABP6", fetched=NOW, excluded=()):
    _, lat, lon = sv.STATIONS[station]
    source = {
        "schema_version": 1,
        "station": station,
        "latitude": lat,
        "longitude": lon,
        "units": {"wind_speed": "mph", "wind_gust": "mph", "wind_direction": "degrees"},
        "observed_utc": sv.iso(T + (len(samples) - 1) * H),
        "fetched_utc": sv.iso(fetched),
        "validation": {
            "excluded_wind_hours": [int((T + i * H).timestamp()) for i in excluded]
        },
        "hours": [
            {
                "time": sv.iso(T + i * H),
                "wind_speed": s,
                "wind_direction": d,
                "wind_gust": g,
            }
            for i, (s, d, g) in enumerate(samples)
        ],
    }
    return {station: sv.station_series(station, source, fetched)}


class ComparisonTests(unittest.TestCase):
    def test_strict_prepublication_and_label(self):
        rows = [pair(i) for i in range(6)]
        rows[0]["published_at"] = sv.iso(T - timedelta(seconds=1))
        rows[1]["published_at"] = sv.iso(T + H)
        rows[2]["published_at"] = sv.iso(T + 2 * H + timedelta(seconds=1))
        rows[3]["kind"] = "nowcast"
        rows[4]["published_at"] = None
        rows[5]["published_at"] = sv.iso(T + 2 * H)  # before the source cycle
        totals = cs.evaluate(rows, feed([(10, 30, 35)] * 6), NOW)["all"]["overall"]
        self.assertEqual(totals["n"], 1)
        self.assertEqual(totals["exclusions"], {"excluded": 5})
        self.assertEqual(
            totals["exclusion_reasons"],
            {"not_prepublished": 3, "unverified_publication": 2},
        )
        self.assertEqual(rows[0]["observed"], point(10, 30))
        self.assertTrue(all(p["observed"] is None for p in rows[1:]))

    def test_hour_closes_at_exact_boundary_and_snapshot_must_follow(self):
        rows = [pair()]
        before = T + H - timedelta(seconds=1)
        feeds = feed([(10, 0, 20)], fetched=before)
        cs.evaluate(rows, feeds, before)
        self.assertEqual(rows[0]["status"], "pending")
        cs.evaluate(rows, feeds, T + H)
        self.assertEqual(rows[0]["status"], "unavailable")
        cs.evaluate(rows, feed([(10, 0, 20)], fetched=T + H), T + H)
        self.assertEqual(rows[0]["status"], "matched")

    def test_missing_data_never_becomes_wind(self):
        rows = [pair(i) for i in range(5)]
        rows[2].pop("rrfs80")
        rows[3]["nbm"] = point(float("nan"))
        result = cs.evaluate(
            rows, feed([(12, 90, 18), (None, 90, 18), (11, 90, 18), (11, 90, 18)]), NOW
        )
        self.assertEqual(result["all"]["overall"]["n"], 1)
        self.assertEqual(
            result["all"]["overall"]["exclusion_reasons"],
            {"missing_speed": 2, "incomplete_forecast": 2},
        )
        self.assertTrue(all(r["observed"] is None for r in rows[1:]))
        self.assertEqual(result["CABP8"]["overall"]["n"], 0)
        self.assertIsNone(result["CABP8"]["overall"]["models"]["mass"]["delta_mae_mph"])
        json.dumps(result, allow_nan=False)

    def test_earliest_issue_of_latest_eligible_cycle_per_site_hour(self):
        rows = [
            pair(lead=4, mph=6),
            pair(lead=1, mph=30),
            pair(lead=2, mph=40),
            pair(lead=2, mph=11),
            pair(station="CABP8", mph=15),
        ]
        rows[1]["published_at"] = sv.iso(T)
        rows[3]["published_at"] = sv.iso(T - H)
        feeds = {**feed([(10, 0, 40)]), **feed([(15, 0, 40)], "CABP8")}
        report = cs.evaluate(rows, feeds, NOW)
        self.assertEqual(report["all"]["overall"]["n"], 2)
        self.assertEqual(report["all"]["overall"]["models"]["mass"]["mae_mph"], 0.5)
        self.assertEqual(report["CABP6"]["by_lead"]["2"]["n"], 1)
        self.assertEqual(
            report["all"]["by_lead"]["4"]["models"]["mass"]["bias_mph"], -4
        )
        self.assertEqual(report["all"]["by_lead"]["1"]["n"], 0)
        self.assertEqual(report, cs.evaluate(rows[::-1], feeds, NOW))

    def test_mae_bias_rmse_vector_and_inclusive_event_threshold(self):
        rows = [pair(i, mph=35) for i in range(3)]
        for p, v in zip(rows, [30, 29, 30], strict=True):
            p["hrrr80"] = point(v)
        group = cs.evaluate(rows, feed([(30, 0, 40), (31, 0, 50), (29, 0, 60)]), NOW)[
            "all"
        ]
        candidate = group["overall"]["models"]["hrrr80"]
        self.assertEqual(
            candidate,
            {
                "mae_mph": 1,
                "bias_mph": -0.333,
                "rmse_mph": 1.291,
                "direction_mae_deg": 0,
                "vector_rmse_mph": 1.291,
                "delta_mae_mph": -4,
                "hit": 1,
                "miss": 1,
                "false_alarm": 1,
            },
        )
        self.assertEqual(group["overall"]["models"]["mass"]["delta_mae_mph"], 0)
        self.assertEqual(group["by_speed"]["30+"]["n"], 2)
        self.assertEqual(group["by_speed"]["15–29"]["n"], 1)

    def test_common_direction_and_vector_denominators(self):
        rows = [pair(i, bearing=1) for i in range(4)]
        rows[1]["momentum"] = point(8, None)
        rows[3] = pair(3, mph=0, bearing=None)
        observations = [(10, 359, 30), (10, 90, 21), (8, None, 20), (0, None, 2)]
        totals = cs.evaluate(rows, feed(observations), NOW)["all"]["overall"]
        self.assertEqual(
            (totals["n"], totals["n_direction"], totals["n_vector"]), (4, 1, 2)
        )
        self.assertEqual(
            totals["flags"], {"missing_model_direction": 1, "no_usable_direction": 1}
        )
        for model in totals["models"].values():
            self.assertEqual(model["direction_mae_deg"], 2)
            self.assertEqual(model["vector_rmse_mph"], 0.247)

    def test_strata_use_measurements_only(self):
        samples = [
            (4, 30, 6),
            (5, 337.5, 20),
            (14.99, 22.5, 25),
            (15, 67.5, 20),
            (29.99, 360, 30),
            (30, 270, 40),
        ]
        group = cs.evaluate(
            [pair(i, mph=37, bearing=180) for i in range(6)], feed(samples), NOW
        )["all"]
        counts = {k: s["n"] for k, s in group["by_speed"].items()}
        self.assertEqual(counts, {"<15": 3, "15–29": 2, "30+": 1})
        sectors = {k: s["n"] for k, s in group["by_direction"].items() if s["n"]}
        self.assertEqual(sectors, {"N": 2, "NE": 1, "E": 1, "W": 1})
        self.assertEqual(group["overall"]["n_direction"], 5)

    def test_long_flatline_excluded_and_short_zero_flagged(self):
        samples = [(0, None, 0)] * 24 + [
            (5, 90, 10),
            (0, None, 0),
            (0, None, 3),
            (10, 90, None),
            (10, 90, 5),
        ]
        rows = [pair(i) for i in range(len(samples))]
        group = cs.evaluate(rows, feed(samples, excluded=[24]), NOW)["all"]
        self.assertEqual(group["overall"]["n"], 4)
        self.assertEqual(group["clean"]["n"], 3)
        self.assertEqual(
            group["overall"]["exclusion_reasons"],
            {"breckwx_qc": 1, "zero_speed_and_gust_24h": 24},
        )
        self.assertEqual(
            group["overall"]["flags"],
            {cs.ZERO: 1, "missing_or_invalid_gust": 1, "gust_below_speed": 1},
        )
        self.assertEqual(rows[25]["status"], "matched")

    def test_disruption_preserves_exact_previous_matches_and_flags_only(self):
        rows = [pair()]
        cs.evaluate(rows, feed([(0, None, 0)]), NOW)
        rows.append(pair(1))
        failed = {"CABP6": ({"status": "unavailable"}, {}, {})}
        for _ in range(2):
            group = cs.evaluate(rows, failed, NOW)["all"]
            self.assertEqual(group["overall"]["n"], 1)
            self.assertEqual(group["clean"]["n"], 0)
            self.assertEqual(
                group["overall"]["flags"], {cs.ZERO: 1, "previously_matched": 1}
            )
            self.assertIsNone(rows[1]["observed"])
        cs.evaluate(rows, feed([(0, None, 0), (13, 90, 17)], excluded=[0]), NOW)
        self.assertEqual(rows[0]["status"], "excluded")
        self.assertEqual(rows[1]["observed"], point(13, 90))

    def test_later_leads_and_outage_metadata(self):
        rows = [pair(0, lead=7), pair(1, lead=18)]
        cs.evaluate(rows, feed([(8, None, None), (12, 0, 5)]), NOW)
        rows[1]["flags"].append("instrument_review")
        failed = {"CABP6": ({"status": "unavailable"}, {}, {})}
        group = cs.evaluate(rows, failed, NOW)["all"]
        self.assertEqual(
            list(group["by_lead"]), ["1", "2", "3", "4", "5", "6", "7", "18"]
        )
        self.assertEqual(group["by_lead"]["7"]["n"], 1)
        self.assertEqual(group["by_lead"]["18"]["n"], 1)
        self.assertEqual(
            group["overall"]["flags"],
            {
                "missing_or_invalid_gust": 1,
                "no_usable_direction": 1,
                "gust_below_speed": 1,
                "instrument_review": 1,
                "previously_matched": 2,
            },
        )
        with self.assertRaises(ValueError):
            cs.evaluate([pair(lead=19)], failed, NOW)

    def test_final_settlement_outlives_rolling_feed(self):
        # A 744-row feed includes the open bucket. At +36 h past a
        # 720-hour trial, the first 13 completed hours are gone.
        rows = [pair(i) for i in range(720)]
        end = T + 720 * H
        inputs = [(0, None, 0)] + [(10, 0, 20)] * 719
        first = feed(inputs, fetched=end, excluded=[1])
        group = cs.evaluate(rows, first, end)["all"]
        self.assertEqual(group["overall"]["n"], 719)
        self.assertEqual(group["clean"]["n"], 718)
        before = rows[0]["observation_fetched_utc"]
        # Exercise actual persisted UTC strings instead of references.
        rows = json.loads(json.dumps(rows))
        final = end + 36 * H
        inputs.extend([(10, 0, 20)] * 37)
        inputs[13] = (27, 45, 30)
        meta, complete, _ = feed(inputs, fetched=final)["CABP6"]
        rolling = {d: r for d, r in complete.items() if d >= T + 13 * H}
        self.assertEqual(len(rolling), 744)
        feeds = {"CABP6": (meta, rolling, {})}
        for _ in range(2):
            group = cs.evaluate(rows, feeds, final)["all"]
            self.assertEqual(group["overall"]["n"], 719)
            self.assertEqual(group["clean"]["n"], 718)
            self.assertEqual(group["overall"]["flags"]["previously_matched"], 12)
            self.assertEqual(rows[0]["observation_fetched_utc"], before)
            self.assertEqual(rows[0]["observed"], point(0, None))
            self.assertEqual(rows[1]["reason"], "breckwx_qc")
            self.assertEqual(rows[13]["observed"], point(27, 45))
            self.assertEqual(rows[13]["observation_fetched_utc"], sv.iso(final))
        never_seen = pair()
        cs.evaluate([never_seen], feeds, final)
        self.assertEqual(never_seen["status"], "missing")
        self.assertIsNone(never_seen["observed"])

    def test_new_qc_and_corrections_take_precedence_over_older_snapshots(self):
        rows = [pair(i) for i in range(3)]
        initial = feed([(12, 20, 30)] * 3, fetched=T + 4 * H)
        cs.evaluate(rows, initial, NOW)
        corrected = feed(
            [(20, 90, 35), (12, 20, 30), (None, None, None)],
            fetched=T + 5 * H,
            excluded=[1],
        )
        cs.evaluate(rows, corrected, NOW)
        cs.evaluate(rows, initial, NOW)
        self.assertEqual(
            [p["status"] for p in rows], ["matched", "excluded", "missing"]
        )
        self.assertEqual(rows[0]["observed"], point(20, 90))
        self.assertEqual(rows[1]["reason"], "breckwx_qc")
        self.assertEqual(rows[2]["reason"], "missing_speed")
        self.assertTrue(
            all(p["observation_fetched_utc"] == sv.iso(T + 5 * H) for p in rows)
        )

    def test_future_snapshots_cannot_score_or_overwrite_observations(self):
        now = T + 2 * H
        rows = [pair()]
        cs.evaluate(rows, feed([(13, 20, 30)], fetched=T + H), now)
        rows.append(pair(1))
        future = feed([(20, 40, 30)] * 3, fetched=now + timedelta(seconds=1))
        cs.evaluate(rows, future, now)
        self.assertEqual(rows[0]["observed"], point(13, 20))
        self.assertEqual(rows[1]["reason"], "future_station_data")
        self.assertIsNone(rows[1]["observed"])
        # A row after the station's last report is unusable. A separate
        # earlier closed hour in that same feed may still be verified.
        inconsistent = feed([(20, 40, 30)] * 2, fetched=now)
        inconsistent["CABP6"][0]["observed_utc"] = sv.iso(T)
        inconsistent["CABP6"][1][now + H] = {"wind_speed": None, "wind_gust": None}
        cs.evaluate(rows, inconsistent, now)
        self.assertEqual(rows[0]["observed"], point(20, 40))
        self.assertIsNone(rows[1]["observed"])
        inconsistent["CABP6"][0]["observed_utc"] = sv.iso(T + H)
        cs.evaluate(rows, inconsistent, now)
        self.assertEqual(rows[1]["observed"], point(20, 40))

    def test_flatline_cannot_use_future_rows_to_reject_a_match(self):
        rows = [pair()]
        cs.evaluate(rows, feed([(0, None, 0)], fetched=T + H), NOW)
        inconsistent = feed([(0, None, 0)] * 24)
        inconsistent["CABP6"][0]["observed_utc"] = sv.iso(T + 22 * H)
        cs.evaluate(rows, inconsistent, NOW)
        self.assertEqual(rows[0]["status"], "matched")
        self.assertEqual(rows[0]["reason"], "previously_matched")
        inconsistent["CABP6"][0]["observed_utc"] = sv.iso(T + 23 * H)
        cs.evaluate(rows, inconsistent, NOW)
        self.assertEqual(rows[0]["status"], "excluded")
        self.assertEqual(rows[0]["reason"], "zero_speed_and_gust_24h")

    def test_reject_invalid_lead_and_time_axis(self):
        for change in (
            {"lead": 1},
            {"valid_time": sv.iso(T + H / 2)},
            {"station": "NOPE"},
        ):
            with self.subTest(change=change), self.assertRaises(ValueError):
                cs.evaluate([{**pair(), **change}], {}, NOW)
        with self.assertRaises(ValueError):
            cs.evaluate([], {}, NOW.replace(tzinfo=None))


def expanded(i=0, **kwargs):
    r = pair(i, **kwargs)
    r.update(hrrr80_50=point(37, 1), hrrr_profile=point(29, 315))
    return r


class ExpandedComparisonTests(unittest.TestCase):
    def test_older_complete_cycle_and_leads_are_scored_independently(self):
        rows = [
            expanded(lead=4, mph=2),
            expanded(lead=2, mph=23),
            pair(lead=1, mph=30),
            pair(1),
            expanded(2),
            expanded(3),
        ]
        del rows[4]["hrrr_profile"]
        rows[5]["hrrr80_50"]["mph"] = -3
        feeds = feed([(30, 315, 40)] * 4)
        result = cs.evaluate(rows, feeds, NOW)
        self.assertEqual(result["all"]["overall"]["n"], 4)
        self.assertEqual(result["all"]["overall"]["models"]["mass"]["mae_mph"], 15)
        new = result["experimental"]["all"]
        self.assertEqual(new["overall"]["n"], 1)
        self.assertEqual(new["overall"]["models"]["hrrr80"]["mae_mph"], 7)
        self.assertEqual(new["overall"]["models"]["hrrr_profile"]["delta_mae_mph"], -6)
        self.assertEqual(new["by_lead"]["1"]["n"], 0)
        self.assertEqual(new["by_lead"]["4"]["n"], 1)
        self.assertEqual(new["by_lead"]["2"]["n"], 1)
        self.assertEqual([r for r in rows if r["selected_experimental"]], [rows[1]])
        self.assertEqual(cs.evaluate(rows[::-1], feeds, NOW), result)

    def test_expanded_late_supplements_cannot_replace_an_earlier_forecast(self):
        rows = [expanded(lead=1), expanded(lead=4), expanded(1), expanded(2)]
        rows[0]["experimental_published_at"] = sv.iso(T)
        rows[2]["arm_published_at"] = {"hrrr80_50": sv.iso(T + H)}
        rows[3]["experimental_published_at"] = sv.iso(T + 2 * H - timedelta(seconds=1))
        result = cs.evaluate(rows, feed([(30, 315, 40)] * 3), NOW)
        self.assertEqual(result["all"]["overall"]["n"], 3)
        self.assertEqual(result["experimental"]["all"]["overall"]["n"], 2)
        self.assertEqual(
            [r["selected_experimental"] for r in rows], [False, True, False, True]
        )
        rows[3]["experimental_published_at"] = sv.iso(T + 2 * H)
        cs.evaluate(rows, feed([(30, 315, 40)] * 3), NOW)
        self.assertFalse(rows[3]["selected_experimental"])

    def test_expanded_speed_direction_cross_and_site_counts(self):
        samples = [
            (4.9, 180, 10),
            (5, 337.5, 12),
            (15, 22.5, 42),
            (30, 315, 50),
            (31, None, 39),
        ]
        rows = [
            expanded(i, station=sid) for sid in sv.STATIONS for i in range(len(samples))
        ]
        feeds = {sid: feed(samples, sid)[sid] for sid in sv.STATIONS}
        result = cs.evaluate(rows, feeds, NOW)
        for scores, models in (
            (result, cs.MODELS),
            (result["experimental"], cs.ALL_MODELS),
        ):
            for site in ["all", *sv.STATIONS]:
                group = scores[site]
                n = 3 if site == "all" else 1
                self.assertEqual(group["overall"]["n"], n * 5)
                self.assertEqual(set(group["overall"]["models"]), set(models))
                self.assertEqual(group["by_speed"]["30+"]["n"], 2 * n)
                joint = group["by_speed_direction"]
                self.assertEqual(joint["<15"]["S"]["n"], 0)
                self.assertEqual(joint["<15"]["N"]["n"], n)
                self.assertEqual(joint["15–29"]["NE"]["n"], n)
                self.assertEqual(joint["30+"]["NW"]["n"], n)
                for sector in cs.SECTORS:
                    self.assertEqual(
                        sum(band[sector]["n"] for band in joint.values()),
                        group["by_direction"][sector]["n"],
                    )
        strong = result["experimental"]["all"]["by_speed_direction"]["30+"]["NW"]
        self.assertEqual(strong["models"]["hrrr80_50"]["hit"], 3)
        self.assertEqual(strong["models"]["hrrr_profile"]["miss"], 3)
        self.assertEqual(strong["models"]["hrrr80_50"]["direction_mae_deg"], 46)

    def test_expanded_direction_qc_does_not_change_original_sample(self):
        rows = [expanded(), expanded(1), expanded(2)]
        rows[0]["hrrr_profile"] = point(10, None)
        result = cs.evaluate(rows, feed([(10, 359, 20), (10, 359, 40), (0, 0, 0)]), NOW)
        orig = result["all"]["overall"]
        new = result["experimental"]["all"]
        self.assertEqual(orig["n_direction"], 2)
        self.assertEqual(orig["n_vector"], 3)
        self.assertNotIn("missing_model_direction", orig["flags"])
        self.assertEqual(new["overall"]["n_direction"], 1)
        self.assertEqual(new["overall"]["n_vector"], 2)
        self.assertEqual(new["overall"]["flags"]["missing_model_direction"], 1)
        self.assertEqual(new["overall"]["models"]["hrrr80_50"]["direction_mae_deg"], 2)
        self.assertEqual(new["clean"]["n"], 2)
