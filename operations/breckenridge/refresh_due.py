"""Avoid duplicate scheduled solves. A missing or stale snapshot requests a run."""

import json
import sys
from datetime import UTC, datetime, timedelta
from http.client import HTTPException
from urllib.request import Request, urlopen

SUMMARY = (
    "https://api.github.com/repos/Austfi/mountain_windninja/contents/"
    "summary.json?ref=breck-wind-data"
)


def due(summary, now):
    cycle = datetime.fromisoformat(summary["cycle"])
    created = datetime.fromisoformat(summary["generated_at"])
    hours = summary["hours"]
    return not (
        summary["status"] == "pass"
        and summary["replay"] is False
        and len(hours) == 6
        and cycle <= created <= now
        and now - cycle < timedelta(hours=2)
        and now - created < timedelta(minutes=45)
        and datetime.fromisoformat(hours[-1]["valid_time"]) >= now + timedelta(hours=3)
    )


def scheduled_run(now):
    try:
        req = Request(SUMMARY, headers={"Accept": "application/vnd.github.raw+json"})
        with urlopen(req, timeout=10) as response:
            return due(json.loads(response.read(200_000)), now)
    except (OSError, HTTPException, KeyError, IndexError, TypeError, ValueError) as exc:
        print(f"Cannot confirm a fresh run ({type(exc).__name__}). Refreshing.", file=sys.stderr)
        return True


if __name__ == "__main__":
    print("solve=" + str(scheduled_run(datetime.now(UTC))).lower())
