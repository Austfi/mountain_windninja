import unittest
from datetime import UTC, datetime, timedelta
from unittest.mock import patch

from refresh_due import due, scheduled_run


class ScheduleTests(unittest.TestCase):
    def setUp(self):
        self.now = datetime(2026, 12, 26, 15, 43, tzinfo=UTC)
        self.run = dict(
            status="pass",
            replay=False,
            cycle="2026-12-26T14:00:00Z",
            generated_at="2026-12-26T15:21:00Z",
            hours=[{"valid_time": f"2026-12-26T{h}:00:00Z"} for h in range(15, 21)],
        )

    def test_second_slot_skips_fresh_run_but_next_hour_runs(self):
        self.assertFalse(due(self.run, self.now))
        self.assertTrue(due(self.run, self.now + timedelta(minutes=34)))

    def test_old_or_incomplete_coverage_does_not_block_recovery(self):
        for change in [
            {"cycle": "2026-12-26T13:00:00Z"},
            {"status": "failed"},
            {"replay": True},
            {"generated_at": "2026-12-26T15:50:00Z"},
            {"generated_at": "2026-12-26T14:58:00Z"},
            {"hours": self.run["hours"][:-1]},
            {"hours": self.run["hours"][:2] * 3},
        ]:
            with self.subTest(change=change):
                self.assertTrue(due({**self.run, **change}, self.now))

    @patch("refresh_due.urlopen")
    def test_lookup_failure_still_runs(self, get):
        get.side_effect = TimeoutError
        self.assertTrue(scheduled_run(self.now))
        get.side_effect = None
        get.return_value.__enter__.return_value.read.return_value = b"{}"
        self.assertTrue(scheduled_run(self.now))
