"""Offline tests for the observation-free HRRR 80 m branch."""

import json
import tempfile
import unittest
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import patch

import numpy as np

import compare_generate as cg
import compare_inputs
import generate as g
import mass80_source as mass


class Mass80SourceTest(unittest.TestCase):
    def setUp(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.data, self.out = root / "public/data", root / "private/source.json"
        self.data.mkdir(parents=True)
        self.cycle = datetime(2026, 1, 1, 20, tzinfo=UTC)
        self.now = self.cycle.replace(hour=22, minute=15)
        self.enterContext(patch.object(mass, "datetime")).now.return_value = self.now
        self.enterContext(patch.object(mass, "print", create=True))
        self.indices = {"CABP6": 2841, "CABP8": 5148, "CAHSB": 4958}
        self.primary = {
            "cycle": g.stamp(self.cycle),
            "generated_at": "2026-01-01T22:04:00Z",
            "workflow_run": "987",
            "windninja_image": g.IMAGE,
            "landscape": {"sha256": g.sha(b"landscape")},
            "hours": [
                {
                    "lead": n,
                    "valid_time": g.stamp(self.cycle + n * g.HOUR),
                    "source": compare_inputs.source_url("hrrr80", self.cycle, n),
                    "input_grids": {
                        key: {"sha256": g.sha(f"{key}-10".encode())}
                        for key in ("UGRD", "VGRD")
                    },
                }
                for n in range(2, 8)
            ],
        }
        self.enterContext(
            patch.object(cg, "reference", return_value=(self.primary, self.indices))
        )
        self.enterContext(patch.object(cg, "prepare"))
        self.missing = set()
        self.get = self.enterContext(
            patch.object(compare_inputs, "get_field", side_effect=self.field)
        )
        self.solve = self.enterContext(
            patch.object(g, "solve", side_effect=self.solution)
        )

    def field(self, model, cycle, lead):
        self.assertEqual((model, cycle), ("hrrr80", self.cycle))
        if lead in self.missing:
            raise compare_inputs.FieldUnavailable("missing upstream field")
        return (
            np.full((482, 482), 5.0),
            np.full((482, 482), 270.0),
            {
                "model": model,
                "cycle": g.stamp(cycle),
                "lead": lead,
                "valid_time": g.stamp(cycle + lead * g.HOUR),
                "url": compare_inputs.source_url(model, cycle, lead),
                "height_m_agl": 80,
                "fields": {
                    key: {
                        "sha256": g.sha(f"{key}-80".encode()),
                        "byte_range": [i * 10, i * 10 + 9],
                        "grid_relative": True,
                    }
                    for i, key in enumerate(("UGRD", "VGRD"))
                },
            },
        )

    def solution(self, root, valid, speed, direction, momentum, *, input_height, tag):
        self.assertEqual((momentum, input_height, tag), (False, 80, "hrrr80"))
        mph = np.full((100, 100), 10.0 + (valid - self.cycle) / g.HOUR)
        angle = np.full_like(mph, 280.0)
        mph.flat[5148] = 0.75
        angle.flat[4958] = 359.98
        return cg.GRID, mph, angle, g.sha(b"config"), []

    def test_all_six_primary_leads_with_no_other_model(self):
        mass.run(self.data, self.out)
        report = json.loads(self.out.read_text())
        self.assertEqual(report["generated_at"], g.stamp(self.now))
        self.assertEqual(report["primary_generated_at"], self.primary["generated_at"])
        self.assertEqual(
            report["landscape_sha256"], self.primary["landscape"]["sha256"]
        )
        self.assertEqual(report["workflow_run"], "987")
        self.assertEqual(report["gaps"], [])
        self.assertEqual(self.get.call_count, 6)
        self.assertEqual(self.solve.call_count, 6)
        self.assertEqual(list(self.data.iterdir()), [])
        for h, primary in zip(report["hours"], self.primary["hours"], strict=True):
            self.assertEqual(h["valid_time"], primary["valid_time"])
            self.assertEqual(h["source"]["url"], primary["source"])
            self.assertEqual(h["source"]["height_m_agl"], 80)
            self.assertEqual(h["output"]["indices"], self.indices)
            self.assertEqual(
                h["stations"],
                {
                    "CABP6": {"mph": 10 + h["lead"], "from_deg_true": 280.0},
                    "CABP8": {"mph": 0.75, "from_deg_true": None},
                    "CAHSB": {"mph": 10 + h["lead"], "from_deg_true": 0.0},
                },
            )

    def test_unavailable_leads_are_never_substituted(self):
        self.missing = {3, 5}
        mass.run(self.data, self.out)
        report = json.loads(self.out.read_text())
        self.assertEqual([h["lead"] for h in report["hours"]], [2, 4, 6, 7])
        self.assertEqual(
            report["gaps"],
            [{"lead": n, "reason": "hrrr80_unavailable"} for n in (3, 5)],
        )
        self.assertEqual(self.solve.call_count, 4)

    def test_all_missing_produces_no_forecast(self):
        self.missing = set(range(2, 8))
        with self.assertRaises(cg.NoOverlap):
            mass.run(self.data, self.out)
        self.assertFalse(self.out.exists())
        self.solve.assert_not_called()

    def test_reused_10m_field_fails_closed(self):
        self.primary["hours"][0]["input_grids"]["UGRD"]["sha256"] = g.sha(b"UGRD-80")
        with self.assertRaisesRegex(ValueError, "reused 10 m"):
            mass.run(self.data, self.out)
        self.assertFalse(self.out.exists())

    def test_independent_checks_reject_bad_cells_metadata_and_bytes(self):
        grids = self.out.parent
        grids.mkdir()
        field = self.field("hrrr80", self.cycle, 2)
        output, points = cg.mass_output(
            grids, grids, self.cycle, 2, "hrrr80", field, self.indices
        )
        for obj, change, error in (
            (output, {"mesh_m": 50}, "Invalid HRRR"),
            (output, {"input_height_m": 10}, "Invalid HRRR"),
            (output, {"output_height_m": 80}, "Invalid HRRR"),
            (output, {"indices": dict(self.indices, CAHSB=5148)}, "Invalid HRRR"),
            (points, {"UNKNOWN": points["CABP8"]}, "station identity"),
            (points["CABP6"], {"mph": 0.75}, "speed cell"),
            (points["CABP6"], {"from_deg_true": 290.5}, "direction cell"),
            (points["CABP6"], {"from_deg_true": None}, "Missing non-calm"),
            (points["CABP8"], {"from_deg_true": 280.0}, "direction cell"),
        ):
            with (
                self.subTest(change=change),
                patch.dict(obj, change),
                self.assertRaisesRegex(ValueError, error),
            ):
                mass.check_output(grids, self.cycle, 2, output, points)
        (grids / output["direction_file"]).write_bytes(b"wrong raster")
        with self.assertRaisesRegex(ValueError, "Checksum mismatch"):
            mass.check_output(grids, self.cycle, 2, output, points)

    def test_no_public_writes_or_overwrites(self):
        self.out.parent.mkdir()
        self.out.write_bytes(b"previous")
        for dest in (self.out, self.data / "new.json", self.data.parent / "new.json"):
            with self.assertRaisesRegex(ValueError, "private output"):
                mass.run(self.data, dest)
        self.assertEqual(self.out.read_bytes(), b"previous")
        self.get.assert_not_called()


if __name__ == "__main__":
    unittest.main()
