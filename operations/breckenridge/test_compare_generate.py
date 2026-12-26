"""Offline regression checks for the supplementary station comparison."""

import json
import tempfile
import unittest
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import MagicMock, call, patch

import numpy as np

import compare_generate as c


class NativeGridTest(unittest.TestCase):
    def test_native_crop_and_true_bearings(self):
        valid = datetime(2026, 12, 24, 14, tzinfo=UTC)
        s = np.full((482, 482), 7.5)
        d = np.full_like(s, 290)
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "landscape.tif").write_bytes(b"same terrain")
            for tag, mesh in (
                ("hrrr80", 100),
                ("hrrr80_50", 50),
                ("hrrr_profile", 100),
            ):
                side = 14400 // mesh + 1
                full = c.from_origin(398100, 4362800 + side * mesh, mesh, mesh)
                rows, cols = np.indices((side, side))
                area = 10000 // mesh
                speeds = 10 + rows * 0.1 + cols * 0.01

                def execute(cmd, mesh=mesh, speeds=speeds, full=full, **kwargs):
                    directory = root / Path(cmd[-2]).name
                    cfg = (directory / "run.cfg").read_text()
                    self.assertIn(f"mesh_resolution = {mesh}.0", cfg)
                    self.assertIn("input_wind_height = 80.0", cfg)
                    self.assertIn("output_wind_height = 10.0", cfg)
                    self.assertIn("momentum_flag = false", cfg)
                    self.assertEqual(
                        (directory / "landscape.tif").read_bytes(), b"same terrain"
                    )
                    out = directory / "out"
                    c.g.ascii_grid(out / "mock_vel.asc", speeds, full)
                    c.g.ascii_grid(out / "mock_ang.asc", np.zeros_like(speeds), full)
                    return c.subprocess.CompletedProcess(cmd, 0, stdout="")

                with (
                    self.subTest(tag=tag),
                    patch.object(c.subprocess, "run", side_effect=execute),
                ):
                    t, mph, deg, _, audit = c.g.solve(
                        root, valid, s, d, False, input_height=80, tag=tag
                    )
                    self.assertEqual(t, c.from_origin(400300, 4375000, mesh, mesh))
                    self.assertEqual(mph.shape, (area, area))
                    offset = 2200 // mesh
                    expected = speeds[
                        offset + 1 : offset + area + 1, offset : offset + area
                    ]
                    np.testing.assert_allclose(mph, expected, atol=1e-5)
                    # A wind from grid north is just west of true north here.
                    self.assertTrue(np.all((deg > 359) & (deg < 359.5)))
                    self.assertEqual(audit, [])

    def test_fine_or_profile_only_with_mass_80m(self):
        for tag in c.EXPERIMENTS:
            for momentum, height in ((True, 80), (False, 10)):
                with self.assertRaisesRegex(ValueError, "Unrecognized solver input"):
                    c.g.solve(
                        None, None, None, None, momentum, input_height=height, tag=tag
                    )


class InventoryTest(unittest.TestCase):
    def setUp(self):
        self.cycle = datetime(2026, 12, 26, 9, tzinfo=UTC)
        self.hours = [{"lead": 1}, {"lead": 2}, {"lead": 3}]
        clock = self.enterContext(patch.object(c, "datetime"))
        clock.now.return_value = self.cycle.replace(hour=9, minute=58)
        self.enterContext(patch.object(c, "print", create=True))
        self.get = self.enterContext(patch.object(c.requests, "get"))
        self.sleep = self.enterContext(patch.object(c.time, "sleep"))

    def test_probe_first_usable_lead_until_present(self):
        missing, ready = MagicMock(), MagicMock()
        missing.__enter__.return_value.status_code = 404
        ready.__enter__.return_value.status_code = 200
        self.get.side_effect = [missing, ready]
        c.wait_for_rrfs(self.cycle, self.hours)
        url = c.compare_inputs.source_url("rrfs80", self.cycle, 2) + ".idx"
        self.assertEqual(
            self.get.call_args_list, [call(url, stream=True, timeout=4)] * 2
        )
        self.sleep.assert_called_once_with(30)

    def test_wait_is_bounded_and_only_for_late_inventories(self):
        self.get.return_value.__enter__.return_value.status_code = 404
        c.wait_for_rrfs(self.cycle, self.hours)
        self.assertEqual(self.get.call_count, 4)
        self.assertEqual(self.sleep.call_args_list, [call(30)] * 3)
        self.sleep.reset_mock()
        self.get.return_value.__enter__.return_value.status_code = 503
        c.wait_for_rrfs(self.cycle, self.hours)
        self.get.side_effect = c.requests.Timeout()
        c.wait_for_rrfs(self.cycle, self.hours)
        self.sleep.assert_not_called()

    def test_skip_workflow_waits_and_unusable_leads(self):
        for hour in (0, 12):
            c.wait_for_rrfs(self.cycle.replace(hour=hour), [{"lead": 14}])
        c.wait_for_rrfs(self.cycle, [{"lead": 1}])
        self.get.assert_not_called()
        self.sleep.assert_not_called()


class ComparisonTest(unittest.TestCase):
    def setUp(self):
        # Simulated failures should not emit annotations on real workflow runs.
        self.enterContext(patch.object(c, "print", create=True))
        self.probe = self.enterContext(patch.object(c, "wait_for_rrfs"))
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
        self.profile = self.enterContext(
            patch.object(c.compare_profile, "get_field", side_effect=self.profile_field)
        )
        self.solve = self.enterContext(
            patch.object(c.g, "solve", side_effect=self.solution)
        )

    def field(self, model, cycle, lead, *, native=None):
        if native is not None:
            self.assertEqual(model, "hrrr80")
            self.assertEqual(native, {})
            native["lead"] = lead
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

    def profile_field(self, cycle, lead, landscape, native, anchor):
        self.assertEqual(native, {"lead": lead})
        self.assertEqual(landscape.read_bytes(), b"terrain")
        s, d, source = anchor
        self.assertEqual(source["model"], "hrrr80")
        return (
            s + 1,
            d,
            dict(
                source,
                model="hrrr_profile",
                anchor="hrrr80",
                method="dem80-linear-650-625-600-v1",
                url=source["url"].replace("wrfsfcf", "wrfprsf"),
                held_native_frac=0.53,
                capped_frac=0.01,
                capped_max_m=90.0,
                fields={
                    name: {
                        "byte_range": [ix * 10, ix * 10 + 9],
                        "sha256": c.g.sha(name.encode()),
                        "grid_relative": True,
                    }
                    for ix, name in enumerate(
                        ["HGT_surface"]
                        + [
                            f"{key}_{level}"
                            for level in (650, 625, 600)
                            for key in ("HGT", "UGRD", "VGRD")
                        ]
                    )
                },
            ),
        )

    def solution(self, root, valid, speed, direction, momentum, *, input_height, tag):
        self.assertIs(momentum, False)
        self.assertEqual(input_height, 80)
        self.assertIn(tag, (*c.MASS, *c.EXPERIMENTS))
        if tag == "hrrr80_50":
            self.assertTrue(np.all(speed == 4.4704))
            grid = (
                np.arange(40000, dtype=float).reshape((200, 200)) * 0.005 + valid.hour
            )
            return (
                c.FINE_GRID,
                grid,
                np.full_like(grid, 250.9),
                c.g.sha(tag.encode()),
                [],
            )
        grid = np.arange(10000, dtype=float).reshape((100, 100)) * 0.01 + valid.hour
        if tag == "rrfs80":
            grid += 0.3
        if tag == "hrrr_profile":
            self.assertTrue(np.all(speed == 5.4704))
            grid += 1.36
        return c.GRID, grid, np.full_like(grid, 340.2), c.g.sha(tag.encode()), []

    def test_six_complete_leads(self):
        before = {p: p.read_bytes() for p in self.data.rglob("*.json")}
        c.run(self.data, self.out, self.grids)
        self.verify.assert_called_once_with(self.data, persist=False)
        self.probe.assert_called_once_with(self.cycle, self.source["hours"])
        self.terrain.assert_called_once()
        self.land.assert_called_once()
        self.assertEqual(self.solve.call_count, 24)
        self.assertEqual(self.get.call_count, 18)
        self.assertEqual(self.profile.call_count, 6)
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
        self.assertEqual(site["hrrr80_50"], {"mph": 79.41, "from_deg_true": 250.9})
        self.assertEqual(site["hrrr_profile"]["mph"], 51.77)
        self.assertEqual(
            h["outputs"]["hrrr80_50"]["indices"],
            {"CABP6": 11482, "CABP8": 20697, "CAHSB": 19716},
        )
        self.assertEqual(
            h["outputs"]["hrrr_profile"]["indices"],
            {"CABP6": 2841, "CABP8": 5148, "CAHSB": 4958},
        )
        self.assertEqual(len(list(self.grids.glob("*.asc"))), 48)
        for hour in report["hours"]:
            self.assertEqual(hour["experiment_gaps"], {})
            self.assertEqual(
                hour["sources"]["hrrr80_50"],
                dict(hour["sources"]["hrrr80"], model="hrrr80_50"),
            )
            for model, row in hour["outputs"].items():
                mesh = 50 if model == "hrrr80_50" else 100
                self.assertEqual(row["mesh_m"], mesh)
                self.assertEqual(row["input_height_m"], 80)
                self.assertEqual(row["output_height_m"], 10)
                for key in ["speed", "direction"]:
                    values = c.qa.read_asc(
                        self.grids / row[key + "_file"],
                        row[key + "_sha256"],
                        400300,
                        4365000,
                        mesh_m=mesh,
                    )
                    self.assertEqual(len(values), (10000 // mesh) ** 2)

    def test_unavailable_drops_whole_lead(self):
        def missing(model, cycle, lead, **kwargs):
            if model == "rrfs80" and lead == 5:
                raise c.compare_inputs.FieldUnavailable("do not expose request details")
            return self.field(model, cycle, lead, **kwargs)

        self.get.side_effect = missing
        c.run(self.data, self.out)
        result = json.loads(self.out.read_text())
        self.assertEqual(result["gaps"], [{"lead": 5, "reason": "rrfs80_unavailable"}])
        self.assertEqual([h["lead"] for h in result["hours"]], [3, 4, 6, 7, 8])
        self.assertEqual(self.solve.call_count, 20)
        self.assertNotIn("request details", str(c.print.call_args_list))

    def test_input_diagnostics_keep_hard_errors_and_redact_request_details(self):
        for message, expected in (
            ("HTTP 404 for private URL", "HTTP 404"),
            ("Missing nbm WIND at private URL", "missing inventory field"),
        ):
            self.get.side_effect = c.compare_inputs.FieldUnavailable(message)
            c.solve_hour(None, None, self.cycle, 3, {})
            self.assertIn(
                f"nbm 2026-01-01T19:00:00Z f03 unavailable ({expected})",
                str(c.print.call_args),
            )
            self.assertNotIn("private URL", str(c.print.call_args))
        self.get.side_effect = ValueError("wrong level")
        with self.assertRaisesRegex(ValueError, "wrong level") as error:
            c.solve_hour(None, None, self.cycle, 3, {})
        self.assertIn("nbm 2026-01-01T19:00:00Z f03", error.exception.__notes__[0])

    def test_optional_failure_isolated_by_lead_and_model(self):
        def altered(cycle, lead, *args):
            if lead == 3:
                raise c.compare_inputs.FieldUnavailable("sensitive network error")
            s, d, source = self.profile_field(cycle, lead, *args)
            if lead == 5:
                source["lead"] += 1
            return s, d, source

        def fail_fine(*args, **kwargs):
            t, *rest = self.solution(*args, **kwargs)
            if kwargs["tag"] == "hrrr80_50" and args[1].hour == 23:
                t = c.GRID
            return t, *rest

        self.profile.side_effect = altered
        self.solve.side_effect = fail_fine
        c.run(self.data, self.out, self.grids)
        got = json.loads(self.out.read_text())
        self.assertNotIn("sensitive", self.out.read_text())
        self.assertEqual(len(got["hours"]), 6)
        self.assertFalse(got["gaps"])
        skipped = {
            3: {"hrrr_profile": "unavailable"},
            4: {"hrrr80_50": "invalid"},
            5: {"hrrr_profile": "invalid"},
        }
        for h in got["hours"]:
            omitted = skipped.get(h["lead"], {})
            expected = set(c.MASS + c.EXPERIMENTS).difference(omitted)
            self.assertEqual(h["experiment_gaps"], omitted)
            self.assertEqual(set(h["outputs"]), expected)
            self.assertEqual(set(h["sources"]), expected | {"nbm"})
            for row in h["stations"].values():
                self.assertEqual(set(row), expected | {"nbm"})
        self.assertEqual(len(list(self.grids.glob("*.asc"))), 42)

    def test_duplicate_profile_output_is_excluded(self):
        def duplicate(*args, **kwargs):
            if kwargs["tag"] == "hrrr_profile":
                kwargs["tag"] = "hrrr80"
            return self.solution(*args, **kwargs)

        self.solve.side_effect = duplicate
        c.run(self.data, self.out, self.grids)
        self.assertFalse(list(self.grids.glob("hrrr_profile*")))
        for h in json.loads(self.out.read_text())["hours"]:
            self.assertEqual(h["experiment_gaps"], {"hrrr_profile": "invalid"})
            self.assertEqual(set(h["outputs"]), {"hrrr80", "rrfs80", "hrrr80_50"})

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
