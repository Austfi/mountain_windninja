"""Offline checks for the pre-publication boundary and the matched station ledger."""

from copy import deepcopy
from datetime import UTC, datetime, timedelta
import json
from pathlib import Path
import tempfile
import unittest

from fit_mass80 import fit, TRAIN_END
import mass80_model as model
import mass80_trial as trial
from station_verify import STATIONS, HOUR, iso

C = datetime(2026, 12, 26, 10, tzinfo=UTC)
F = C + 1.5 * HOUR
RAW = {"mph": 20, "from_deg_true": 350}
CELLS = {"CABP6": 2841, "CABP8": 5148, "CAHSB": 4958}
PUB = F + timedelta(minutes=2)


def feeds(at, speed=30, gust=40):
    return {
        s: (
            {"status": "current", "fetched_utc": iso(at), "observed_utc": iso(at)},
            {
                C + n * HOUR: dict(wind_speed=speed, wind_gust=gust, wind_direction=10)
                for n in range(-4, 9)
            },
            {},
        )
        for s in STATIONS
    }


def source(cycle=C, run="42"):
    hours = []
    for n in range(1, 7):
        h = dict(lead=n, valid_time=iso(cycle + n * HOUR))
        hours.append(
            dict(
                **h,
                stations=dict.fromkeys(STATIONS, RAW),
                source=dict(**h, model="hrrr80", cycle=iso(cycle), height_m_agl=80),
                output=dict(mesh_m=100, input_height_m=80, output_height_m=10, indices=CELLS),
            )
        )
    info = dict(cycle=iso(cycle), windninja_image="image", landscape_sha256="land")
    mass = dict(
        **info,
        solver="mass_conservation",
        replay=False,
        status="pass",
        height_reference="above vegetation",
        height_m=10,
        generated_at=iso(cycle + HOUR),
        stations={s: dict(index=i) for s, i in CELLS.items()},
        hours=hours,
    )
    return dict(
        **info,
        primary_generated_at=mass["generated_at"],
        workflow_run=run,
        generated_at=iso(cycle + 1.25 * HOUR),
        hours=deepcopy(hours),
        gaps=[],
    ), mass


class CorrectionTests(unittest.TestCase):
    def setUp(self):
        self.obs = [dict(time=C - n * HOUR, mph=30, from_deg_true=10) for n in range(3)]

    def adjust(self, obs, raw=RAW, lead=2, site="CABP8"):
        return model.correct(site, raw, obs, C + lead * HOUR, F)

    def test_direction_wrap_and_station_specificity(self):
        a = self.adjust(self.obs)
        self.assertGreater(a["corrected"]["from_deg_true"], 350)
        self.assertEqual(self.adjust(self.obs, site="CABP6")["corrected"]["from_deg_true"], 350)
        self.obs[0]["from_deg_true"] = 170
        self.assertEqual(self.adjust(self.obs)["corrected"]["from_deg_true"], 350)
        self.assertAlmostEqual(
            model.sector_bias("CAHSB", 359.99999), model.sector_bias("CAHSB", 0), places=5
        )
        self.assertEqual(len({model.sector_bias(s, 270) for s in STATIONS}), 3)
        self.assertEqual(RAW, dict(mph=20, from_deg_true=350))

    def test_closed_only_age_and_lead_decay(self):
        a = self.adjust(self.obs)
        self.assertEqual(a["obs_count"], 3)
        self.assertEqual(a["obs_time"], iso(C))
        self.assertEqual(a, self.adjust(self.obs + [dict(self.obs[0], time=C + HOUR, mph=160)]))
        self.assertGreater(a["obs_weight"], self.adjust(self.obs, lead=6)["obs_weight"])
        self.assertEqual(self.adjust(self.obs[-1:]), self.adjust([]))
        self.assertEqual(self.adjust([])["mode"], "direction")
        with self.assertRaises(ValueError):
            self.adjust(self.obs, lead=1)
        with self.assertRaises(ValueError):
            self.adjust(self.obs * 2)

    def test_light_wind_and_limits(self):
        calm = dict(mph=0.5, from_deg_true=None)
        self.assertEqual(self.adjust([], calm)["corrected"], calm)
        self.assertIsNone(self.adjust(self.obs, calm)["corrected"]["from_deg_true"])
        self.assertEqual(self.adjust(self.obs, calm)["mode"], "recent")
        self.assertLess(self.adjust([dict(self.obs[0], mph=195)])["corrected"]["mph"], 31)

    def test_training_boundary(self):
        history = {("CABP6", TRAIN_END - HOUR): (C, RAW, dict(mph=30))}
        baseline = fit(history)
        history["CABP6", TRAIN_END] = (C, RAW, dict(mph=200))
        self.assertEqual(fit(history), baseline)
        self.assertEqual(sum(baseline["stations"]["CABP6"]["n"]), 1)


class LedgerTests(unittest.TestCase):
    def setUp(self):
        self.s, self.m = source()
        self.issue = trial.issue(self.s, self.m, "42", feeds(F), F)
        self.pairs = trial.accept(self.issue, self.m, "42", PUB, PUB)

    def test_outages_and_qc(self):
        for feed in [
            ({"status": "unavailable"}, {}, {}),
            feeds(F, 0, 0)["CABP6"],
            feeds(F, 20, 19)["CABP6"],
            feeds(F + HOUR)["CABP6"],
        ]:
            self.assertEqual(trial.recent_inputs(feed, F)["hours"], [])
        feed = feeds(F)["CABP6"]
        feed[2][C] = "breckwx_qc"
        inputs = trial.recent_inputs(feed, F)
        self.assertEqual([h["time"] for h in inputs["hours"]], [iso(C - HOUR), iso(C - 2 * HOUR)])
        stale = {s: ({"status": "unavailable"}, {}, {}) for s in STATIONS}
        bundle = trial.issue(self.s, self.m, "42", stale, F)
        self.assertTrue(all(p["mode"] == "direction" for p in bundle["pairs"]))

    def test_wrong_run_source_input_or_frozen_prediction_rejected(self):
        for field, key, value in [
            (self.issue["pairs"][0]["corrected"], "mph", 250),
            (self.s["hours"][1]["source"], "height_m_agl", 10),
            (self.issue["inputs"]["CAHSB"], "fetched", iso(F + HOUR)),
            (self.issue["inputs"]["CABP6"]["hours"][0], "time", iso(C + HOUR)),
            (self.s, "workflow_run", "41"),
            (self.issue, "frozen_at", iso(F + HOUR)),
        ]:
            old = field[key]
            field[key] = value
            with self.assertRaises(ValueError):
                trial.accept(self.issue, self.m, "42", PUB, PUB)
            field[key] = old

    def test_published_before_valid_and_only_closed_scores(self):
        self.assertEqual(len(self.pairs), 15)
        at = C + 2 * HOUR
        late = trial.accept(self.issue, self.m, "42", at, at)
        self.assertEqual(len(late), 12)
        card, archive = trial.report({}, self.pairs, self.issue, feeds(at), at)
        self.assertEqual(card["stations"]["all"]["overall"]["pending"], 15)
        at += HOUR
        card, archive = trial.report(archive, [], None, feeds(at), at)
        stats = card["stations"]["all"]
        self.assertEqual(stats["overall"]["n"], 3)
        self.assertEqual(stats["overall"]["models"]["raw"]["mae_mph"], 10)
        self.assertEqual(stats["strong"]["n"], stats["with_recent"]["n"])
        self.assertEqual(stats["by_lead"]["2"]["n"], 3)
        outage = {s: ({"status": "unavailable"}, {}, {}) for s in STATIONS}
        card, archive = trial.report(archive, [], None, outage, at)
        self.assertEqual(card["stations"]["all"]["overall"]["n"], 3)
        card, archive = trial.report(archive, [], None, feeds(at, 0, 0), at)
        self.assertEqual(card["stations"]["all"]["overall"]["exclusions"]["excluded"], 3)
        card, _ = trial.report(archive, [], None, outage, at + 33 * 24 * HOUR)
        self.assertFalse(card["pairs"])

    def test_first_publication_and_newer_cycle_selection(self):
        _, archive = trial.report({}, self.pairs, self.issue, feeds(PUB), PUB)
        s, m = source(run="43")
        reissue = trial.issue(s, m, "43", feeds(F, 10), F)
        later = PUB + timedelta(minutes=3)
        repeat = trial.accept(reissue, m, "43", later, later)
        _, archive = trial.report(archive, repeat, reissue, feeds(later), later)
        self.assertEqual(list(archive["runs"]), ["42"])
        s, m = source(C + HOUR, "44")
        bundle = trial.issue(s, m, "44", feeds(F + HOUR), F + HOUR)
        at = PUB + HOUR
        newer = trial.accept(bundle, m, "44", at, at)
        card, archive = trial.report(archive, newer, bundle, feeds(at), at)
        self.assertEqual(len(card["pairs"]), 18)
        self.assertEqual(len(archive["pairs"]), 30)
        self.assertEqual(card["stations"]["all"]["by_lead"]["2"]["issued"], 6)
        self.assertEqual(card["pairs"][3]["run"], "44")

    def test_no_new_pairs_from_missing_or_late_artifact(self):
        with tempfile.TemporaryDirectory() as tmp:
            data = Path(tmp)
            (data / "files").mkdir()
            (data / "files/provenance.json").write_text(json.dumps(dict(workflow_run="42")))
            result = {"generated_utc": iso(PUB)}
            for issue in [None, self.issue]:
                if issue:
                    (data / "files/mass80.json").write_text(json.dumps(issue))
                trial.attach(result, None, feeds(PUB), self.m, data, PUB)
                self.assertEqual(len(result["mass80"]["pairs"]), 15 if issue else 0)
            trial.attach(result, deepcopy(result), feeds(PUB), None, None, None)
            self.assertEqual(len(result["mass80"]["pairs"]), 15)
