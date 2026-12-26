"""Offline lifecycle tests for the Breckenridge comparison ledger."""

import csv
import gzip
import json
import tempfile
import unittest
from copy import deepcopy
from datetime import UTC, datetime, timedelta
from pathlib import Path

import compare_ledger as log
from station_verify import HOUR, STATIONS, iso

CYCLE = datetime(2026, 12, 1, 4, tzinfo=UTC)
PUSH = CYCLE + HOUR
START = CYCLE + 2 * HOUR  # 23:00 MST on November 30, just before local midnight.
END = START + timedelta(days=30)
SECOND = timedelta(seconds=1)


def issue(cycle=CYCLE, leads=(1, 2, 3), mph=12):
    return {
        "schema": 1,
        "cycle": iso(cycle),
        "generated_at": iso(cycle + HOUR / 2),
        "gaps": [],
        "pairs": [
            {
                "station": site,
                "cycle": iso(cycle),
                "valid_time": iso(cycle + lead * HOUR),
                "lead": lead,
                **{m: {"mph": mph, "from_deg_true": 270} for m in log.MODELS},
            }
            for lead in leads
            for site in STATIONS
        ],
    }


def feeds(now, mph=10):
    return {
        sid: (
            {"status": "current", "fetched_utc": iso(now), "observed_utc": iso(now)},
            {
                START + i * HOUR: {
                    "wind_speed": mph,
                    "wind_direction": 270,
                    "wind_gust": mph + 5,
                }
                for i in range(4)
            },
            {},
        )
        for sid in STATIONS
    }


def started():
    return log.add_issue(None, issue(), PUSH, PUSH)[0]


class IssueTests(unittest.TestCase):
    def test_actual_push_sets_first_eligible_hour(self):
        trial = started()
        self.assertEqual(trial["start_utc"], iso(START))
        self.assertEqual(trial["end_utc"], iso(END))
        self.assertEqual(len(trial["pairs"]), 6)
        self.assertEqual({p["lead"] for p in trial["pairs"]}, {2, 3})
        self.assertTrue(all(p["published_at"] == iso(PUSH) for p in trial["pairs"]))
        earlier, _ = log.add_issue(None, issue(), PUSH - SECOND, PUSH)
        self.assertEqual(earlier["start_utc"], iso(PUSH))
        self.assertEqual(len(earlier["pairs"]), 9)

    def test_no_future_hours_or_impossible_publication(self):
        for pushed, now in [
            (CYCLE, PUSH),  # Before generation.
            (PUSH + SECOND, PUSH),  # After the reporting clock.
            (CYCLE + 3 * HOUR, CYCLE + 4 * HOUR),  # Last valid time is already past.
        ]:
            with self.subTest(pushed=pushed), self.assertRaises(ValueError):
                log.add_issue(None, issue(), pushed, now)

    def test_retry_preserves_first_values_and_only_adds_missing_hours(self):
        trial = started()
        original = deepcopy(trial)
        retry = PUSH + timedelta(minutes=10)
        trial, added = log.add_issue(trial, issue(mph=70), retry, retry)
        self.assertFalse(added)
        self.assertEqual(trial, original)
        trial, added = log.add_issue(
            trial, issue(leads=(2, 3, 4), mph=70), retry, retry
        )
        self.assertTrue(added)
        self.assertEqual(trial["pairs"][:6], original["pairs"])
        self.assertEqual(len(trial["issues"]), 2)
        self.assertEqual(len(trial["pairs"]), 9)
        for p in trial["pairs"][6:]:
            self.assertEqual(
                (p["lead"], p["published_at"], p["issue"]), (4, iso(retry), 1)
            )
            self.assertEqual(p["mass"]["mph"], 70)

    def test_invalid_or_partial_issue_is_not_appended(self):
        trial = started()
        original = deepcopy(trial)
        for change in ["absent", "wrong_time", "invalid_speed", "wrong_cycle"]:
            candidate = issue(leads=(4, 5))
            row = candidate["pairs"][-1]
            if change == "absent":
                candidate["pairs"].pop()
            elif change == "wrong_time":
                row["valid_time"] = iso(CYCLE + 4 * HOUR)
            elif change == "invalid_speed":
                row["nbm"]["mph"] = float("nan")
            else:
                row["cycle"] = iso(CYCLE - HOUR)
            with self.subTest(change=change), self.assertRaises(ValueError):
                log.add_issue(trial, candidate, PUSH, PUSH)
            self.assertEqual(trial, original)

    def test_end_is_exclusive(self):
        trial = started()
        late = issue(END - 3 * HOUR, (2, 3, 4))
        trial, added = log.add_issue(trial, late, END - 2 * HOUR, END - 2 * HOUR)
        self.assertTrue(added)
        self.assertEqual(len(trial["pairs"]), 9)
        self.assertEqual(
            {p["valid_time"] for p in trial["pairs"][-3:]}, {iso(END - HOUR)}
        )
        self.assertEqual(trial["end_utc"], iso(END))


class PlanTests(unittest.TestCase):
    def setUp(self):
        self.source = {
            "cycle": iso(CYCLE),
            "generated_at": iso(PUSH),
            "replay": False,
            "hours": [
                {"lead": lead, "valid_time": iso(CYCLE + lead * HOUR)}
                for lead in [1, 2, 3]
            ],
        }

    def test_unavailable_and_expired_references(self):
        for reference in [
            None,
            {**self.source, "replay": True},
            {**self.source, "generated_at": iso(PUSH + SECOND)},
            {**self.source, "generated_at": iso(PUSH - timedelta(minutes=86))},
        ]:
            with self.subTest(reference=reference):
                self.assertEqual(log.plan(None, reference, PUSH), "unavailable")

    def test_only_solve_unknown_future_leads(self):
        self.assertEqual(log.plan(None, self.source, PUSH), "solve")
        self.assertEqual(log.plan(started(), self.source, PUSH), "unchanged")
        self.source["hours"].append({"lead": 8, "valid_time": iso(CYCLE + 8 * HOUR)})
        self.assertEqual(log.plan(started(), self.source, PUSH), "solve")

    def test_collection_stops_and_settles_without_another_forecast(self):
        trial = started()
        self.assertEqual(log.plan(trial, None, END), "refresh")
        trial["phase"] = "complete"
        self.assertEqual(log.plan(trial, None, END + log.SETTLE), "complete")


class ReportTests(unittest.TestCase):
    def test_pending_closed_and_missing_forecast_counts(self):
        trial = started()
        now = START + HOUR - SECOND
        card, _ = log.update(trial, feeds(now), now, "published")
        self.assertEqual(card["coverage"]["closed"], 0)
        self.assertEqual(card["scores"]["all"]["overall"]["exclusions"], {"pending": 6})
        now += SECOND
        card, _ = log.update(trial, feeds(now), now, "refresh")
        self.assertEqual(card["coverage"]["closed"], 3)
        self.assertEqual(card["scores"]["all"]["overall"]["n"], 3)
        now += 2 * HOUR
        card, _ = log.update(trial, feeds(now), now, "unavailable")
        self.assertEqual(
            card["coverage"],
            {
                "expected": 2160,
                "closed": 9,
                "issued": 6,
                "missing_forecasts": 3,
                "cycles": 1,
            },
        )
        self.assertEqual(card["last_attempt"]["status"], "unavailable")

    def test_observation_updates_do_not_revise_predictions(self):
        trial = started()
        now = START + 2 * HOUR
        before = deepcopy(trial["pairs"])
        first, _ = log.update(trial, feeds(now), now, "published")
        revised, _ = log.update(trial, feeds(now, mph=20), now, "refresh")
        self.assertEqual(
            first["scores"]["all"]["overall"]["models"]["mass"]["bias_mph"], 2
        )
        self.assertEqual(
            revised["scores"]["all"]["overall"]["models"]["mass"]["bias_mph"], -8
        )
        for record, frozen in zip(trial["pairs"], before, strict=True):
            self.assertEqual({k: record[k] for k in frozen}, frozen)

    def test_end_and_settling_boundaries(self):
        trial = started()
        for instant, phase in [
            (END - SECOND, "collecting"),
            (END, "settling"),
            (END + timedelta(hours=36) - SECOND, "settling"),
            (END + timedelta(hours=36), "complete"),
        ]:
            with self.subTest(instant=instant):
                card, _ = log.update(trial, feeds(instant), instant, "refresh")
                self.assertEqual(card["phase"], phase)
                self.assertEqual(trial["phase"], phase)
        self.assertEqual(card["coverage"]["closed"], 2160)
        self.assertEqual(card["coverage"]["missing_forecasts"], 2154)

    def test_save_read_and_latest_cycle_selection_across_midnight(self):
        trial = started()
        newer = issue(CYCLE + HOUR, (2,), mph=20)
        trial, _ = log.add_issue(trial, newer, START, START)
        now = START + 2 * HOUR
        card, chosen = log.update(trial, feeds(now), now, "refresh")
        self.assertEqual(len(chosen), 6)
        self.assertEqual(card["coverage"]["cycles"], 2)
        self.assertEqual(card["coverage"]["issued"], 6)
        self.assertEqual(
            card["scores"]["all"]["overall"]["models"]["mass"]["mae_mph"], 6
        )
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            log.save(root, trial, card, chosen)
            self.assertEqual(log.archive(root / "ledger.json.gz"), trial)
            self.assertEqual(log.read(root / "scorecard.json"), card)
            with (root / "pairs.csv").open(newline="") as f:
                rows = list(csv.DictReader(f))
            self.assertEqual(len(rows), 9)
            self.assertEqual(sum(int(r["selected"]) for r in rows), 6)
            self.assertTrue(all(r["selected"] == "0" for r in rows if r["lead"] == "3"))
            with (root / "daily.csv").open(newline="") as f:
                daily = list(csv.DictReader(f))
            all_mass = {
                r["date_mountain"]: (int(r["n"]), float(r["mae_mph"]))
                for r in daily
                if r["site"] == "all" and r["model"] == "mass"
            }
            self.assertEqual(all_mass, {"2026-11-30": (3, 2), "2026-12-01": (3, 10)})

    def test_inconsistent_issue_timestamp_fails(self):
        trial = started()
        trial["pairs"][0]["published_at"] = iso(PUSH + SECOND)
        with self.assertRaises(ValueError):
            log.update(trial, feeds(START), START, "refresh")

    def test_archive_rejects_changed_window(self):
        trial = started()
        trial["end_utc"] = iso(END + HOUR)
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "ledger.json.gz"
            path.write_bytes(gzip.compress(json.dumps(trial).encode()))
            with self.assertRaises(ValueError):
                log.archive(path)


if __name__ == "__main__":
    unittest.main()
