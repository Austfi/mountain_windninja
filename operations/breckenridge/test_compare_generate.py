"""Offline regression checks for the supplementary station comparison."""

import json
import tempfile
import unittest
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import patch

import numpy as np

import compare_generate as c


class ComparisonTest(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        root = Path(scratch.name)
        self.data, self.out, self.grids = (
            root / "paired",
            root / "extra.json",
            root / "grids",
        )
        (self.data / "files").mkdir(parents=True)
        (self.data / "momentum").mkdir()
        self.cycle = datetime(2026, 1, 1, 19, tzinfo=UTC)
        self.landscape = {"sha256": c.g.sha(b"terrain"), "z0_sha256": "b" * 64}
        self.source = {
            "cycle": c.g.stamp(self.cycle),
            "hours": [{"lead": n} for n in range(3, 9)],
            "workflow_run": "987",
            "commit": "b" * 40,
            "height_reference": "above vegetation",
            "windninja_image": c.g.IMAGE,
            "upstream_commit": c.SCM,
            "landscape": self.landscape,
            "terrain": {"url": "elevation"},
            "x0": 400300,
            "y0": 4365000,
        }
        c.g.write_json(self.data / "files/provenance.json", self.source)
        self.summary = {
            "stations": {
                "CABP6": {"index": 2841},
                "CABP8": {"index": 5148},
                "CAHSB": {"index": 4958},
            }
        }
        for d in [self.data, self.data / "momentum"]:
            c.g.write_json(d / "summary.json", self.summary)
        self.verify = self.enterContext(
            patch.object(c.qa, "verify_pair", return_value=(self.summary, self.summary))
        )
        self.enterContext(patch.object(c.subprocess, "run"))
        self.version = self.enterContext(
            patch.object(
                c.subprocess,
                "check_output",
                return_value=f"WindNinja version: 4.0.0\nSCM version: {c.SCM}\n",
            )
        )
        self.terrain = self.enterContext(
            patch.object(c.g, "terrain", return_value=(None, self.source["terrain"]))
        )

        def landscape(src, dest):
            dest.write_bytes(b"terrain")
            return self.landscape

        self.land = self.enterContext(
            patch.object(c.g, "build_landscape", side_effect=landscape)
        )
        self.get = self.enterContext(
            patch.object(c.compare_inputs, "get_field", side_effect=self.field)
        )
        self.solve = self.enterContext(
            patch.object(c.g, "solve", side_effect=self.solution)
        )

    def field(self, model, cycle, lead):
        mass = model in c.MASS
        keys = ("UGRD", "VGRD") if mass else ("WIND", "WDIR")
        return (
            np.full((482, 482), 4.4704),
            np.full((482, 482), 270.0),
            {
                "model": model,
                "cycle": c.g.stamp(cycle),
                "lead": lead,
                "valid_time": c.g.stamp(cycle + lead * c.g.HOUR),
                "height_m_agl": 80 if mass else 10,
                "url": c.compare_inputs.source_url(model, cycle, lead),
                "fields": {
                    k: {
                        "sha256": c.g.sha(k.encode()),
                        "byte_range": [10 * i, 10 * i + 9],
                        "grid_relative": mass,
                    }
                    for i, k in enumerate(keys)
                },
            },
        )

    def solution(self, root, valid, speed, direction, momentum, *, input_height, tag):
        self.assertIs(momentum, False)
        self.assertEqual(input_height, 80)
        self.assertIn(tag, c.MASS)
        grid = np.arange(10000, dtype=float).reshape((100, 100)) * 0.01 + valid.hour
        if tag == "rrfs80":
            grid += 0.3
        return c.GRID, grid, np.full_like(grid, 340.2), c.g.sha(tag.encode()), []

    def test_six_complete_leads(self):
        before = {p: p.read_bytes() for p in self.data.rglob("*.json")}
        c.run(self.data, self.out, self.grids)
        self.verify.assert_called_once_with(self.data, persist=False)
        self.terrain.assert_called_once()
        self.land.assert_called_once()
        self.assertEqual(self.solve.call_count, 12)
        self.assertEqual(self.get.call_count, 18)
        self.assertEqual(before, {p: p.read_bytes() for p in self.data.rglob("*.json")})
        report = json.loads(self.out.read_text())
        self.assertEqual([h["lead"] for h in report["hours"]], list(range(3, 9)))
        self.assertEqual(report["gaps"], [])
        self.assertEqual(report["workflow_run"], "987")
        h = report["hours"][0]
        self.assertEqual(h["valid_time"], "2026-01-01T22:00:00Z")
        site = h["stations"]["CABP6"]
        self.assertEqual(site["hrrr80"], {"mph": 50.41, "from_deg_true": 340.2})
        self.assertEqual(site["rrfs80"]["mph"], 50.71)
        self.assertEqual(site["nbm"], {"mph": 10.0, "from_deg_true": 269.3})
        self.assertEqual(len(list(self.grids.glob("*.asc"))), 24)
        for hour in report["hours"]:
            for row in hour["outputs"].values():
                for key in ["speed", "direction"]:
                    c.qa.read_asc(
                        self.grids / row[key + "_file"],
                        row[key + "_sha256"],
                        400300,
                        4365000,
                    )

    def test_unavailable_drops_whole_lead(self):
        def missing(model, cycle, lead):
            if model == "rrfs80" and lead == 5:
                raise c.compare_inputs.FieldUnavailable("do not expose request details")
            return self.field(model, cycle, lead)

        self.get.side_effect = missing
        c.run(self.data, self.out)
        result = json.loads(self.out.read_text())
        self.assertEqual(result["gaps"], [{"lead": 5, "reason": "rrfs80_unavailable"}])
        self.assertEqual([h["lead"] for h in result["hours"]], [3, 4, 6, 7, 8])
        self.assertEqual(self.solve.call_count, 10)

    def rejected(self):
        with self.assertRaises(ValueError):
            c.run(self.data, self.out, self.grids)
        self.assertFalse(self.out.exists())
        self.assertFalse(self.grids.exists())

    def test_missing_all(self):
        self.get.side_effect = c.compare_inputs.FieldUnavailable("network")
        self.rejected()
        self.solve.assert_not_called()

    def test_bad_inputs_are_not_coverage_gaps(self):
        for changed in [
            {"height_m_agl": 100},
            {"cycle": "wrong"},
            {"lead": 1},
            {"fields": {}},
        ]:
            with self.subTest(changed=changed):
                s, d, meta = self.field("hrrr80", self.cycle, 4)
                self.get.side_effect = None
                self.get.return_value = s, d, meta | changed
                with self.assertRaises(ValueError):
                    c.forcing("hrrr80", self.cycle, 4)
        s[0, 0] = np.nan
        self.get.return_value = s, d, meta
        with self.assertRaises(ValueError):
            c.forcing("hrrr80", self.cycle, 4)

    def test_published_landscape_reused_without_regeneration(self):
        published = self.data / "files" / "landscape.tif"
        published.write_bytes(b"terrain")
        with tempfile.TemporaryDirectory() as tmp:
            c.prepare(self.data, Path(tmp), self.source)
            self.assertEqual(
                (Path(tmp) / "landscape.tif").read_bytes(), published.read_bytes()
            )
        self.terrain.assert_not_called()
        self.land.assert_not_called()

    def test_corrupt_published_landscape_cannot_fall_back(self):
        (self.data / "files" / "landscape.tif").write_bytes(b"changed")
        self.rejected()
        self.terrain.assert_not_called()
        self.land.assert_not_called()
        self.get.assert_not_called()

    def test_changed_landscape(self):
        def other(src, dest):
            dest.write_bytes(b"other")
            return self.landscape

        self.land.side_effect = other
        self.rejected()
        self.get.assert_not_called()

    def test_wrong_binary(self):
        self.version.return_value = "WindNinja version: 4.0.0\nSCM version: wrong\n"
        self.rejected()
        self.terrain.assert_not_called()

    def test_bad_summary(self):
        c.g.write_json(self.data / "momentum" / "summary.json", {})
        self.rejected()
        self.terrain.assert_not_called()

    def test_shifted_grid(self):
        def shifted(*args, **kwargs):
            t, *rest = self.solution(*args, **kwargs)
            return (t * c.GRID.translation(1, 0), *rest)

        self.solve.side_effect = shifted
        self.rejected()

    def test_invalid_model_wind(self):
        def bad(*args, **kwargs):
            t, mph, *rest = self.solution(*args, **kwargs)
            mph[5, 5] = -9999
            return t, mph, *rest

        self.solve.side_effect = bad
        self.rejected()

    def test_duplicate_result(self):
        def copied(*args, **kwargs):
            kwargs["tag"] = "hrrr80"
            return self.solution(*args, **kwargs)

        self.solve.side_effect = copied
        self.rejected()

    def test_read_only(self):
        with self.assertRaises(ValueError):
            c.run(self.data, self.data / "other.json")
        self.verify.assert_not_called()

    def test_light_wind(self):
        self.assertIsNone(c.sample(0.99, 50)["from_deg_true"])
        self.assertEqual(c.sample(1, 359.96)["from_deg_true"], 0)


if __name__ == "__main__":
    unittest.main()
