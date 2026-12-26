import unittest
from copy import deepcopy

import speed_trial as trial
import station_verify as sv
from test_station_verify import H, NOW, T, fake_station, summary


def forecasts(cycle=T, publication=T + H / 2):
    mass = summary(cycle)
    mass["stations"] = {s: {"index": i} for s, i in trial.CELLS.items()}
    pairs = sv.pair_models(mass, summary(cycle, foam=True), publication, NOW)
    return mass, pairs


class SpeedTrial(unittest.TestCase):
    def setUp(self):
        self.mass, self.pairs = forecasts()
        self.issued = trial.issue(self.mass)
        self.feeds = {s: sv.station_series(s, fake_station(s), NOW) for s in sv.STATIONS}

    def test_issue_exactly_matches_raw_and_never_changes_main_scores(self):
        old = sv.compile_report(self.pairs, None, self.feeds, NOW)
        self.assertEqual(old["speed_trial"]["stations"]["all"]["issued"], 0)
        trial.attach(self.pairs, self.mass, self.issued)
        new = sv.compile_report(self.pairs, None, self.feeds, NOW)
        self.assertEqual(new["scores"], old["scores"])
        self.assertEqual(len(self.issued["points"]), 18)
        self.assertEqual(self.pairs[0]["speed_trial"]["mph"], 16.27)
        self.assertEqual(self.pairs[0]["hrrr"]["mph"], 8)
        self.assertNotIn("observed", self.issued["points"][0])
        site = new["speed_trial"]["stations"]["CABP6"]
        self.assertEqual(site["light"]["n"], 6)
        self.assertAlmostEqual(site["all"]["models"]["adjusted"]["mae_mph"], 6.27)
        self.assertIsNone(site["strong"]["models"]["hrrr"]["mae_mph"])

    def test_no_replay_late_shifted_or_tampered_forecast(self):
        for change in [{"replay": True}, {"stations": dict.fromkeys(trial.GAINS, {"index": 0})}]:
            with self.assertRaises(ValueError):
                trial.issue({**self.mass, **change})
        corrupt = deepcopy(self.issued)
        corrupt["points"][-1]["adjusted_mph"] = 0
        with self.assertRaises(ValueError):
            trial.attach(self.pairs, self.mass, corrupt)
        self.assertFalse(any("speed_trial" in r for r in self.pairs))
        mass, rows = forecasts(publication=T + H)
        trial.attach(rows, mass, trial.issue(mass))
        self.assertFalse(any("speed_trial" in r for r in rows[:3]))
        self.assertTrue(all("speed_trial" in r for r in rows[3:]))
        rows[3]["published_at"] = rows[3]["valid_time"]
        self.assertEqual(
            trial.report([{**rows[3], "status": "pending"}])["stations"]["all"]["issued"], 0
        )

    def test_separate_leads_and_no_retroactive_credit(self):
        original = sv.compile_report(self.pairs, None, self.feeds, NOW)
        trial.attach(self.pairs, self.mass, self.issued)
        same = sv.compile_report(self.pairs, original, self.feeds, NOW)
        self.assertEqual(same["speed_trial"]["stations"]["all"]["issued"], 0)
        mass, more = forecasts(T + H, T + 1.5 * H)
        trial.attach(more, mass, trial.issue(mass))
        combined = sv.compile_report(more + self.pairs, None, self.feeds, NOW)
        self.assertEqual(combined["speed_trial"]["stations"]["all"]["issued"], 21)
        rows = [{"lead": 7}, *self.mass["hours"]]
        self.assertEqual(trial.issue({**self.mass, "hours": rows}), self.issued)

    def test_strong_winds_and_pending_are_distinct(self):
        trial.attach(self.pairs, self.mass, self.issued)
        row = {**self.pairs[0], "status": "matched", "observed": {"mph": 30}}
        stats = trial.report([row, {**self.pairs[1], "status": "pending"}])["stations"]["all"]
        self.assertEqual(stats["issued"], 2)
        self.assertEqual(stats["pending"], 1)
        self.assertEqual(stats["strong"]["n"], 1)
        self.assertEqual(stats["strong"]["models"]["adjusted"]["misses"], 1)
        self.assertEqual(stats["light"]["n"], 0)


if __name__ == "__main__":
    unittest.main()
