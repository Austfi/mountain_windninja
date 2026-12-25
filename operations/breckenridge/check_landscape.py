"""Run with Python and the hourly forecast dependencies. No network required."""

from pathlib import Path
import tempfile
import unittest

import numpy as np
import rasterio

import landscape


class LandscapeChecks(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.base = Path(folder.name)

    def write_dem(self, offset=0):
        # The terrain is synthetic. Keep the entire real, checksum-pinned vegetation.
        dem = self.base / "dem.tif"
        z = np.linspace(2900, 4110, 480 * 480, dtype=np.float32).reshape(480, 480)
        transform = rasterio.Affine(30, 0, 398100 + 30 * offset, 0, -30, 4377200)
        with rasterio.open(
            dem,
            "w",
            driver="GTiff",
            dtype="float32",
            width=480,
            height=480,
            count=1,
            crs="EPSG:32613",
            transform=transform,
        ) as out:
            out.write(z, 1)
        return dem, z

    def test_real_vegetation_and_wall_grid(self):
        dem, z = self.write_dem()
        path = self.base / "landscape.tif"
        meta = landscape.build_landscape(dem, path)
        self.assertEqual(meta["canopy_cells"], 138383)
        self.assertEqual(meta["barren_cells"], 35880)
        self.assertEqual(meta["nodata_cells"], 0)
        self.assertEqual(
            meta["z0_sha256"],
            "1d9186e43079e143f7650b50fdde39a4e0904f714db39163e9c464c884f9e348",
        )
        cc, ch, fm = landscape.source_layers()
        with rasterio.open(path) as src:
            self.assertEqual(src.count, 8)
            np.testing.assert_array_equal(src.read(1), z)
            np.testing.assert_array_equal(src.read(4), np.where(fm == 99, 90, fm))
            np.testing.assert_array_equal(src.read(5), cc)
            np.testing.assert_array_equal(src.read(6), ch)
        z0 = np.loadtxt(self.base / "z0.asc", skiprows=6)
        forest = (cc >= 5) & (ch > 0)
        np.testing.assert_allclose(z0[forest], ch[forest] * 0.01)
        np.testing.assert_allclose(z0[(fm == 99) & ~forest], 0.000230769)
        np.testing.assert_allclose(z0[(fm == 181) & ~forest], 0.006096)
        for site in meta["station_cells"].values():
            self.assertEqual(site["cover_pct"], 0)

    def test_threshold_and_invalid_sources(self):
        cc, ch, fm = landscape.source_layers().copy()
        cc[0, :3], ch[0, :3], fm[0, :3] = [4, 5, 85], [190, 190, 0], 181
        _, _, height = landscape.surface(cc, ch, fm)
        np.testing.assert_allclose(height[0, :3], [0.06096, 19.0, 0.06096])
        fm[0, 1] = -9999
        with self.assertRaises(ValueError):
            landscape.surface(cc, ch, fm)

    def test_shifted_dem_and_short_archive(self):
        shifted, _ = self.write_dem(1)
        with self.assertRaisesRegex(ValueError, "grid"):
            landscape.build_landscape(shifted, self.base / "landscape.tif")
        truncated = self.base / "incomplete.txt"
        truncated.write_bytes(landscape.SNAPSHOT.read_bytes()[:96])
        with self.assertRaisesRegex(ValueError, "snapshot"):
            landscape.source_layers(truncated)


if __name__ == "__main__":
    unittest.main()
