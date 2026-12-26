"""Print frozen direction offsets from the audited WindNinja replay archive."""

import argparse
import json
from pathlib import Path
from statistics import median

from backtest_mass80 import START, STATIONS, TRAIN_END, load_archive
from mass80_model import VERSION


def fit(archive):
    residuals = {sid: [[] for _ in range(8)] for sid in STATIONS}
    for (sid, valid), (_, raw, obs) in archive.items():
        if not START <= valid < TRAIN_END or not obs or raw["from_deg_true"] is None:
            continue
        index = int((raw["from_deg_true"] + 22.5) / 45) % 8
        residuals[sid][index].append(obs["mph"] - raw["mph"])
    sites = {}
    for sid, groups in residuals.items():
        sites[sid] = {
            "n": [len(g) for g in groups],
            "offset_mph": [
                round(max(-8, min(8, median(g) * len(g) / (len(g) + 24))), 5) if g else 0
                for g in groups
            ],
        }
    return {
        "version": VERSION,
        "train_start": START.isoformat(),
        "train_end_exclusive": TRAIN_END.isoformat(),
        "centers_deg_true": list(range(0, 360, 45)),
        "stations": sites,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    print(json.dumps(fit(load_archive(parser.parse_args().archive)), indent=2))
