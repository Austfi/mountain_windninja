import unittest
from datetime import timedelta
from pathlib import Path
from unittest.mock import patch

import backtest_mass80 as replay

H = replay.HOUR
SITE = "CABP6"
T = replay.TEST_START
RAW = {"mph": 17, "from_deg_true": 359}
OBS = {"mph": 12, "from_deg_true": 1}


def archives():
    modeled, training = [], []
    for i in range(31 * 24):
        valid = replay.START + i * H
        lead = (valid.hour - 2) % 6 + 1
        cycle = (valid - lead * H).isoformat()
        key = {"station": SITE, "valid_utc": valid.isoformat()}
        modeled.append(dict(key, cycle_utc=cycle, lead_hr=lead, speed_mph=17, direction_deg=359))
        training.append(
            dict(
                key,
                split="train" if i < 23 * 24 else "gap" if i < 24 * 24 else "test",
                f01_06_cycle_utc=cycle,
                f01_06_lead_hr=lead,
                mass100_mph=17,
                mass100_from_deg=359,
                status="usable",
                usable_vector="1",
                obs_mph=12,
                obs_gust_mph=20,
                obs_from_deg=1,
                direction_review="",
            )
        )
    return modeled, training


class Holdout(unittest.TestCase):
    def load(self, modeled, training):
        with (
            patch.object(replay, "STATIONS", (SITE,)),
            patch.object(replay, "rows", side_effect=[modeled, training]),
        ):
            return replay.load_archive(Path("."))

    def test_reordered_archive_and_chronological_bounds(self):
        modeled, training = archives()
        buckets = self.load(modeled, reversed(training))
        matched, counts = replay.simulate(buckets)
        self.assertEqual(counts, {"train": 552, "gap": 24, "test": 168, "late": 28})
        self.assertEqual(len(matched[SITE]), 140)
        self.assertEqual(matched[SITE][0]["raw"], RAW)

    def test_incomplete_duplicate_and_misaligned_inputs(self):
        modeled, training = archives()
        for invalid in [
            modeled[1:],
            modeled + [modeled[0]],
            [dict(modeled[0], lead_hr=2), *modeled[1:]],
        ]:
            with self.assertRaises(ValueError):
                self.load(invalid, training)
        for change in (
            {"station": "CAHSB"},
            {"valid_utc": training[1]["valid_utc"]},
            {"f01_06_cycle_utc": T.isoformat()},
            {"f01_06_lead_hr": 4},
            {"mass100_mph": 18},
            {"mass100_from_deg": 1},
            {"split": "test"},
        ):
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.load(modeled, [dict(training[0], **change), *training[1:]])

    def test_questionable_bearings_speeds_and_gusts(self):
        row = archives()[1][0]
        reviewed = replay.observation(dict(row, direction_review="pre_gap_check_alignment"))
        self.assertEqual(reviewed, {"mph": 12, "from_deg_true": None})
        for change in (
            {"obs_mph": 0, "obs_gust_mph": 0},
            {"obs_gust_mph": 11},
            {"status": "review", "usable_vector": "0"},
            {"status": "missing", "usable_vector": "0"},
        ):
            self.assertIsNone(replay.observation(dict(row, **change)))

    def test_lag_age_and_station_filters(self):
        buckets = {(SITE, T - i * H): (None, RAW, OBS) for i in range(5)}
        buckets["CABP8", T] = (None, RAW, {"mph": 80, "from_deg_true": 90})
        cutoff = T + H + replay.OBS_LAG
        for issue, expected in [
            (cutoff, [T, T - H, T - 2 * H]),
            (cutoff - timedelta(seconds=1), [T - H, T - 2 * H]),
        ]:
            recent = replay.recent_hours(buckets, SITE, issue)
            self.assertEqual([o["time"] for o in recent], expected)
            self.assertEqual([o["mph"] for o in recent], [12] * len(expected))
        self.assertEqual(replay.recent_hours(buckets, SITE, T + 3 * H), [])

    def test_earlier_holdout_hour_becomes_available_only_on_next_cycle(self):
        cycle = T - 3 * H
        buckets = {
            (SITE, T): (cycle, RAW, OBS),
            (SITE, T + H): (cycle, RAW, OBS),
            (SITE, T + 3 * H): (cycle, RAW, OBS),
            (SITE, T + 4 * H): (cycle + 6 * H, RAW, None),
            (SITE, T + 5 * H): (cycle + 6 * H, RAW, OBS),
            (SITE, replay.END): (replay.END - 3 * H, RAW, OBS),
        }
        with patch.object(replay.mass80_model, "correct", wraps=replay.mass80_model.correct) as fn:
            matched, counts = replay.simulate(buckets)
        self.assertEqual(counts["test"], 4)
        self.assertEqual(len(matched[SITE]), 4)
        self.assertEqual(fn.call_count, 8)
        self.assertTrue(all(call.args[2] == [] for call in fn.call_args_list[:-1]))
        self.assertEqual([o["time"] for o in fn.call_args.args[2]], [T + 3 * H, T + H])

    def test_common_vector_and_direction_sample(self):
        row = dict(status="matched", flags=[], observed=OBS, raw=RAW, sector=RAW, full=RAW)
        missing = dict(row, observed=dict(OBS, mph=30), full={"mph": 0.6, "from_deg_true": None})
        boundary = dict(row, observed=dict(OBS, mph=15))
        scores, high, light = replay.metrics([row, missing, boundary])
        self.assertEqual((scores["n"], scores["n_vector"], scores["n_direction"]), (3, 2, 2))
        self.assertEqual(scores["models"]["raw"]["direction_mae_deg"], 2)
        self.assertEqual((high["n"], light["n"]), (1, 1))
        self.assertEqual(high["models"]["raw"]["mae_mph"], 13)
        self.assertEqual(light["models"]["raw"]["mae_mph"], 5)


if __name__ == "__main__":
    unittest.main()
