"""Exercise the optional OF11 ground lookup without requiring a full CFD run."""
import json
from pathlib import Path
import subprocess
import tempfile

HERE = Path(__file__).resolve().parent
CASE = """ncols 3
nrows 2
xllcorner 398100
yllcorner 4362800
cellsize 30
NODATA_value -9999
0.001 0.02 0.03
0.04 0.05 3.9
"""
UNIT = r'''
#include "BreckWall.H"
#include <cassert>
int main(int argc, char** argv) {
    assert(argc == 2);
    using breck_wall::Ground;
    Ground stock(nullptr);
    assert(!stock.enabled());
    Ground local("z0.asc");
    assert(local.enabled());
    assert(local.at(398101.,4362801.) == 0.04);
    assert(local.at(398145.,4362815.) == 0.05);
    assert(local.at(398130.,4362830.) == 0.02);
    assert(local.at(398115.,4362845.) == 0.001);
    assert(local.at(398189.,4362801.) == 3.9);
    bool invalid = false, outside = false;
    try { Ground bad("bad.asc"); }
    catch (const std::runtime_error&) { invalid=true; }
    try { local.at(398190.,4362801.); }
    catch (const std::runtime_error&) { outside=true; }
    assert(invalid && outside);
    local.audit(2,0.02,0.04,0.06);
}
'''


def test_ground():
    with tempfile.TemporaryDirectory() as d:
        directory = Path(d)
        (directory / "check.cpp").write_text(UNIT)
        (directory / "z0.asc").write_text(CASE)
        (directory / "bad.asc").write_text(CASE.replace("0.05", "-9999"))
        subprocess.run(
            ["g++", "-std=c++14", "-I", str(HERE), "check.cpp", "-o", "check"],
            cwd=d,
            check=True,
        )
        for mode in ("movingMesh", "incompressibleFluid"):
            subprocess.run(
                ["./check", mode],
                cwd=d,
                env={
                    "BRECK_Z0_AUDIT": "wall",
                    "OMPI_COMM_WORLD_RANK": "1",
                    "OMPI_COMM_WORLD_SIZE": "2",
                },
                check=True,
            )
            path = directory / "wall.1.json"
            if mode == "movingMesh":
                assert not path.exists()
            else:
                assert json.loads(path.read_text()) == {
                    "method": "breck-wall-v1",
                    "solver": mode,
                    "rank": 1,
                    "ranks": 2,
                    "faces": 2,
                    "min_z0_m": 0.02,
                    "mean_z0_m": 0.03,
                    "max_z0_m": 0.04,
                }


if __name__ == "__main__":
    test_ground()
