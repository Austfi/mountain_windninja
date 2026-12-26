"""Offline tests for height-adjusted HRRR mass input and audit metadata."""

import unittest
from datetime import UTC, datetime
from unittest.mock import patch

import numpy as np

import compare_inputs as ci
import compare_profile as cp

T = datetime(2026, 12, 24, 13, tzinfo=UTC)
GRID = (ci.CRS, ci.PAD * ci.PAD.scale(60), (10, 10), True)


def inventory(levels):
    records = [
        f"{key}:{name}"
        for name in levels
        for key in (
            ["HGT"]
            if name == "surface"
            else ["UGRD", "VGRD"]
            if "ground" in name
            else ["HGT", "UGRD", "VGRD"]
        )
    ]
    return "".join(
        f"{n + 1}:{n * 50}:d=2026122413:{pair}:1 hour fcst:\n"
        for n, pair in enumerate(records)
    )


PROFILE = inventory(["surface", "650 mb", "625 mb", "600 mb"])
ANCHOR = inventory(["80 m above ground"])


def field(data, model, key, cycle, lead, *, short_name=None):
    values = {
        None: (0, 3, 4),
        "0-SFC": (3300, 0, 0),
        "65000-ISBL": (3500, 6, 8),
        "62500-ISBL": (3800, 10, 11),
        "60000-ISBL": (4100, 12, 13),
    }
    val = values[short_name][("HGT", "UGRD", "VGRD").index(key)]
    crs, tf, shape, relative = GRID
    return np.full(shape, val, dtype=float), crs, tf, relative


class TestProfile(unittest.TestCase):
    @patch.object(cp, "_target", return_value=np.full(ci.SHAPE, 3440.0))
    @patch.object(ci, "_read", side_effect=field)
    @patch.object(ci, "_fetch")
    def test_one_anchor_download_and_full_provenance(self, fetch, read, target):
        fetch.side_effect = [ANCHOR, b"x" * 50, b"y" * 50, PROFILE] + [
            bytes([i]) * 50 for i in range(10)
        ]
        native = {}
        anchor = ci.get_field("hrrr80", T, 1, native=native)
        s, d, meta = cp.get_field(T, 1, "landscape", native, anchor)
        np.testing.assert_allclose(anchor[0], 5.0)
        np.testing.assert_allclose(s, 7.5)
        np.testing.assert_allclose(d, anchor[1])
        self.assertEqual(fetch.call_count, 14)  # two inventories and 12 messages
        self.assertEqual(meta["anchor"], "hrrr80")
        self.assertEqual(meta["model"], "hrrr_profile")
        self.assertEqual(meta["valid_time"], "2026-12-24T14:00:00Z")
        self.assertTrue(meta["url"].endswith("/hrrr.t13z.wrfprsf01.grib2"))
        self.assertEqual(len(meta["fields"]), 10)
        self.assertEqual(meta["fields"]["HGT_surface"]["byte_range"], [0, 49])
        self.assertEqual(meta["fields"]["UGRD_625"]["sha256"], ci.sha(bytes([5]) * 50))
        self.assertEqual(meta["fields"]["VGRD_600"]["byte_range"], [450, 499])
        self.assertEqual(meta["capped_frac"], 0)
        with self.assertRaisesRegex(ValueError, "anchor"):
            cp.get_field(T, 2, "landscape", native, anchor)
        self.assertEqual(fetch.call_count, 14)

    def test_missing_and_wrong_level_never_substitute(self):
        for bad, reason in [
            (PROFILE.replace("650 mb", "675 mb"), ci.FieldUnavailable),
            (PROFILE.replace("1 hour fcst", "2 hour fcst"), ci.FieldUnavailable),
            (PROFILE.replace("2413", "2412"), ValueError),
            (PROFILE + PROFILE, ValueError),
        ]:
            with (
                patch.object(ci, "_fetch", return_value=bad) as fetch,
                self.assertRaises(reason),
            ):
                cp._download("url", T, 1, GRID)
            self.assertEqual(fetch.call_count, 1)

    def test_check_geopotential_metadata(self):
        tags = {
            "GRIB_ELEMENT": "HGT",
            "GRIB_UNIT": "[gpm]",
            "GRIB_SHORT_NAME": "65000-ISBL",
            "GRIB_PDS_PDTN": "0",
            "GRIB_REF_TIME": str(int(T.timestamp())),
            "GRIB_VALID_TIME": str(int((T + ci.HOUR).timestamp())),
            "GRIB_FORECAST_SECONDS": "3600",
        }
        ci._check_tags(tags, cp.MODEL, "HGT", T, 1, short_name="65000-ISBL")
        for bad in [
            {"GRIB_ELEMENT": "UGRD"},
            {"GRIB_UNIT": "[m]"},
            {"GRIB_SHORT_NAME": "62500-ISBL"},
            {"GRIB_FORECAST_SECONDS": "0"},
        ]:
            with self.assertRaises(ValueError):
                ci._check_tags(
                    tags | bad, cp.MODEL, "HGT", T, 1, short_name="65000-ISBL"
                )

    @patch.object(ci, "_read", side_effect=field)
    @patch.object(ci, "_fetch", side_effect=[PROFILE, b"x" * 50])
    def test_different_geometry_fails(self, fetch, read):
        with self.assertRaisesRegex(ValueError, "grid"):
            cp._download("url", T, 1, (ci.CRS, ci.PAD, (10, 10), True))


class TestInterpolation(unittest.TestCase):
    def setUp(self):
        def band(z, u, v):
            return {
                "HGT": np.array(z, dtype=float),
                "UGRD": np.array(u, dtype=float),
                "VGRD": np.array(v, dtype=float),
            }

        self.native = {"fields": band([0, 0], [4, 4], [0, 0]), "geometry": GRID}
        self.col = {
            "surface": {"HGT": np.array([3420, 3220])},
            650: band([3400, 3500], [90, 0], [0, 8]),
            625: band([3800, 3800], [0, 0], [12, 12]),
            600: band([4100, 4100], [16, 16], [0, 0]),
        }

    def adjust(self):
        # Represent two equally weighted native points per output cell.
        target = np.array([3300, 3450, 3500, 3650, 3800, 4250])
        with (
            patch.object(ci, "_rotation", return_value=(0, 0)),
            patch.object(
                ci, "_warp", side_effect=lambda a, *_: np.full(target.shape, np.mean(a))
            ),
        ):
            return cp._adjust(
                self.native,
                self.col,
                target,
                np.full(target.shape, 4.0),
                np.full(target.shape, 270.0),
            )

    def test_mask_before_warp_interpolate_vectors_and_cap(self):
        s, d, stats = self.adjust()
        # First 650 hPa U=90 is below the native 80 m anchor and must be
        # replaced before averaging. The 3500 m vector is (2,4), not (45,4).
        a = np.radians(d)
        np.testing.assert_allclose(-s * np.sin(a), [4, 3, 2, 1, 0, 16], atol=1e-12)
        np.testing.assert_allclose(-s * np.cos(a), [0, 2, 4, 8, 12, 0], atol=1e-12)
        self.assertEqual(
            stats,
            {"held_native_frac": 1 / 6, "capped_frac": 1 / 6, "capped_max_m": 150},
        )

    def test_reversed_profile_rejected(self):
        self.col[600]["HGT"][:] = 3700
        with self.assertRaisesRegex(ValueError, "Reversed"):
            self.adjust()

    def test_wrong_native_anchor_rejected(self):
        self.native["fields"]["UGRD"][:] = 6
        with self.assertRaisesRegex(ValueError, "Native"):
            self.adjust()


if __name__ == "__main__":
    unittest.main()
