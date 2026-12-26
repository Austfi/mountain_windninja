"""Offline tests for deterministic NOAA extraction and wind rotation."""

import unittest
from datetime import UTC, datetime
from unittest.mock import patch

import numpy as np
import requests

import compare_inputs as ci

T = datetime(2026, 12, 25, 23, tzinfo=UTC)
RRFS = """1:0:d=2026122523:UGRD:80 m above ground:45 min fcst:
2:29:d=2026122523:UGRD:10 m above ground:1 hour fcst:
3:54:d=2026122523:UGRD:80 m above ground:1 hour fcst:
4:108:d=2026122523:VGRD:80 m above ground:1 hour fcst:
"""
NBM = """1:0:d=2026122523:WDIR:80 m above ground:1 hour fcst:
2:16:d=2026122523:WDIR:10 m above ground:1 hour fcst:
3:40:d=2026122523:WIND:10 m above ground:1 hour fcst:
4:64:d=2026122523:WIND:10 m above ground:1 hour fcst:ens std dev
"""


class TestInventory(unittest.TestCase):
    def test_hour_ends_and_deterministic_only(self):
        self.assertEqual(
            ci._spans(RRFS, "rrfs80", T, 1), {"UGRD": (54, 107), "VGRD": (108, None)}
        )
        self.assertEqual(
            ci._spans(NBM, "nbm", T, 1), {"WIND": (40, 63), "WDIR": (16, 39)}
        )

    def test_missing_level_is_gap_but_malformed_is_error(self):
        with self.assertRaises(ci.FieldUnavailable):
            ci._spans(RRFS.replace("VGRD:80", "VGRD:10"), "rrfs80", T, 1)
        for bad in (
            "",
            RRFS.replace("2026122523", "2026122522"),
            RRFS + RRFS,
            RRFS.replace("4:108", "4:45"),
        ):
            with self.subTest(index=bad), self.assertRaises(ValueError):
                ci._spans(bad, "rrfs80", T, 1)

    def test_product_and_times(self):
        for model, end in (
            ("hrrr80", "/conus/hrrr.t23z.wrfsfcf18.grib2"),
            ("rrfs80", "/23/rrfs.t23z.2dfld.3km.subh.f018.conus.grib2"),
            ("nbm", "/23/core/blend.t23z.core.f018.co.grib2"),
        ):
            self.assertTrue(ci.source_url(model, T, 18).endswith(end))
        for model, t, lead in (
            ("rrfs", T, 1),
            ("nbm", T.replace(tzinfo=None), 1),
            ("nbm", T.replace(minute=1), 1),
            ("hrrr80", T, True),
            ("nbm", T, 0),
            ("rrfs80", T, 19),
        ):
            with (
                self.subTest(model=model, t=t, lead=lead),
                self.assertRaises(ValueError),
            ):
                ci.source_url(model, t, lead)

    def test_grib_metadata(self):
        tags = {
            "GRIB_ELEMENT": "UGRD",
            "GRIB_UNIT": "[m/s]",
            "GRIB_SHORT_NAME": "80-HTGL",
            "GRIB_PDS_PDTN": "0",
            "GRIB_REF_TIME": str(int(T.timestamp())),
            "GRIB_VALID_TIME": str(int((T + ci.HOUR).timestamp())),
            "GRIB_FORECAST_SECONDS": "3600",
        }
        ci._check_tags(tags, "rrfs80", "UGRD", T, 1)
        for key, bad in zip(
            tags, ["VGRD", "[kt]", "10-HTGL", "2", "0", "0", "7200"], strict=True
        ):
            with self.subTest(key=key), self.assertRaises(ValueError):
                ci._check_tags({**tags, key: bad}, "rrfs80", "UGRD", T, 1)

    @patch.object(ci.http, "get")
    def test_network_gaps_and_bad_ranges(self, get):
        r = get.return_value.__enter__.return_value
        for status in [404, 503]:
            r.status_code = status
            with self.assertRaises(ci.FieldUnavailable):
                ci._fetch("https://example.invalid/index")
        r.status_code = 206
        r.headers = {"Content-Range": "bytes 16-39/40"}
        r.content = b"GRIBabcd" + (24).to_bytes(8, "big") + b"xyz07777"
        self.assertEqual(ci._fetch("url", (16, None)), r.content)
        self.assertEqual(get.call_args.kwargs["headers"]["Range"], "bytes=16-")
        with self.assertRaises(ValueError):
            ci._fetch("url", (15, 38))
        r.content = r.content[:-1]
        with self.assertRaises(ValueError):
            ci._fetch("url", (16, None))
        get.side_effect = requests.Timeout
        with self.assertRaises(ci.FieldUnavailable):
            ci._fetch("url")

    def test_mixed_or_unexpected_frame(self):
        for model in ci.HEIGHT:
            with (
                patch.object(ci, "grid_relative", return_value=model == "nbm"),
                self.assertRaises(ValueError),
            ):
                ci._read(b"wrong-frame", model, "WIND", T, 1)


class TestWinds(unittest.TestCase):
    def test_north_wrap(self):
        fields = {"WIND": np.array([4.0, 4.0]), "WDIR": np.array([350.0, 10.0])}
        u, v = ci._components(fields)
        self.assertAlmostEqual(u.mean(), 0)
        self.assertLess(v.mean(), -3.9)
        fields["WDIR"][0] = 361
        with self.assertRaises(ValueError):
            ci._components(fields)

    @patch.object(ci, "_read")
    @patch.object(ci, "_fetch")
    def test_real_warp_and_provenance(self, fetch, read):
        # True-north wind on a synthetic coarse grid spanning the entire PAD region.
        transform = ci.PAD * ci.PAD.scale(60)
        fetch.side_effect = [NBM, b"x" * 24, b"y" * 24]
        read.side_effect = [
            (np.full((10, 10), value), ci.CRS, transform, False) for value in (7.0, 0.0)
        ]
        speed, direction, meta = ci.get_field("nbm", T, 1)
        self.assertEqual(speed.shape, (482, 482))
        np.testing.assert_allclose(speed, 7.0)
        self.assertAlmostEqual(direction[241, 241], 0.70, places=2)
        self.assertEqual(meta["valid_time"], "2026-12-26T00:00:00Z")
        self.assertEqual(meta["height_m_agl"], 10)
        self.assertEqual(
            meta["fields"]["WIND"],
            {
                "byte_range": [40, 63],
                "sha256": ci.sha(b"x" * 24),
                "grid_relative": False,
            },
        )

    def test_lambert_rotation_sign(self):
        # At the center, CONUS Lambert convergence is -5.35° and UTM is -0.70°.
        lcc = "+proj=lcc +lat_0=38.5 +lon_0=-97.5 +lat_1=38.5 +R=6371229 +units=m"
        x, y = ci.Proj(lcc)(-106.101, 39.474)
        tr = rio_transform(x, y)
        fields = {"UGRD": np.full((10, 10), 4.0), "VGRD": np.full((10, 10), 0.0)}
        speed, direction = ci._project(fields, lcc, tr, True)
        np.testing.assert_allclose(speed, 4.0)
        self.assertAlmostEqual(direction[241, 241], 265.35, places=1)


def rio_transform(x, y):
    return ci.rio.transform.from_origin(x - 15000, y + 15000, 3000, 3000)


if __name__ == "__main__":
    unittest.main()
