"""Tests for the freshness alert: its state machine, its messages, and how it measures lag.

Run from the project folder:  python -m unittest discover -s tests -v
No Docker, database or mail server needed: the database is a small fake.
"""
import contextlib
import dataclasses
import io
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "jobs"))
import freshness_alert as alert  # noqa: E402


SETTINGS = alert.Settings(
    limit_seconds=30.0, check_seconds=10.0, clear_after=3, remind_seconds=900.0,
    smtp_host="mail.test", smtp_port=1025, mail_from="from@test", mail_to="to@test",
    landing=Path("/nonexistent/landing"), checkpoint=Path("/nonexistent/checkpoint"))


def run_checks(lags, start=1000.0, seconds_between=10.0):
    """Feed one lag per check and return the notices sent at each, and the final state."""
    state, sent = alert.AlertState(), []
    for index, lag in enumerate(lags):
        notices = alert.step(SETTINGS, state, lag, start + index * seconds_between)
        if "clear" in notices:
            alert.reset_after_clear(state)
        sent.append(notices)
    return sent, state


class StateMachine(unittest.TestCase):
    def test_quiet_when_fresh(self):
        sent, _ = run_checks([5, 12, 20, 29.9, 30.0])
        self.assertEqual(sent, [[]] * 5)           # exactly 30 s is still within the promise

    def test_fires_once_on_first_breach(self):
        sent, state = run_checks([5, 31, 45, 60])
        self.assertEqual(sent, [[], ["fire"], [], []])
        self.assertTrue(state.firing)

    def test_clears_only_after_three_clean_checks(self):
        sent, state = run_checks([40, 10, 10, 10])
        self.assertEqual(sent, [["fire"], [], [], ["clear"]])
        self.assertFalse(state.firing)

    def test_a_dip_does_not_clear_it(self):
        sent, state = run_checks([40, 10, 10, 45, 10, 10])
        self.assertEqual(sent, [["fire"], [], [], [], [], []])   # the breach resets the clean count
        self.assertTrue(state.firing)

    def test_flash_sale_hovering_around_the_limit_sends_one_email(self):
        ten_minutes_of_flapping = [35, 28, 33, 29, 36, 27, 31, 30, 34, 26] * 6
        sent, _ = run_checks(ten_minutes_of_flapping)
        self.assertEqual(sum(len(notices) for notices in sent), 1)

    def test_reminder_only_after_the_reminder_interval(self):
        sent, _ = run_checks([40] * 90)                          # 890 s of continuous breach
        self.assertEqual([notices for notices in sent if notices], [["fire"]])      # 900 s not yet reached
        sent, _ = run_checks([40] * 100)                         # 990 s: check 91 is 900 s after the first notice
        self.assertEqual([notices for notices in sent if notices], [["fire"], ["remind"]])
        sent, _ = run_checks([40] * 100, seconds_between=20.0)   # 1980 s
        self.assertEqual([notices for notices in sent if notices], [["fire"], ["remind"], ["remind"]])

    def test_new_incident_after_clear_fires_again(self):
        sent, _ = run_checks([40, 10, 10, 10, 50])
        self.assertEqual(sent[-1], ["fire"])


class SettingsFromEnvironment(unittest.TestCase):
    def test_defaults_and_overrides(self):
        with mock.patch.dict(os.environ, {"FRESHNESS_LIMIT_SECONDS": "45", "ALERT_TO": "me@test"}):
            settings = alert.Settings.from_environment()
        self.assertEqual((settings.limit_seconds, settings.mail_to), (45.0, "me@test"))
        self.assertEqual((settings.clear_after, settings.remind_seconds), (3, 900.0))


class Messages(unittest.TestCase):
    def setUp(self):
        self.state = alert.AlertState(firing=True, since=1000.0, last_notice=1000.0, worst=52.0)

    def test_fire_email_names_who_acts_and_the_first_step(self):
        message = alert.compose(SETTINGS, "fire", self.state, 52.0, "2 landed file(s) not yet in the database", 1100.0)
        body = message.get_content()
        self.assertIn("ALERT STALE", message["Subject"])
        self.assertIn("52s behind", message["Subject"])
        self.assertIn("on-call analytics engineer", body)
        self.assertIn("python scripts/status.py", body)
        self.assertIn("runbook.md", body)

    def test_clear_email_reports_duration_and_worst_delay(self):
        message = alert.compose(SETTINGS, "clear", self.state, 8.0, "", 1160.0)
        self.assertIn("RESOLVED", message["Subject"])
        self.assertIn("incident lasted 160s", message["Subject"])
        self.assertIn("52 seconds", message.get_content())

    def test_the_password_is_only_read_from_the_environment(self):
        source = Path(alert.__file__).read_text(encoding="utf-8")
        self.assertIn('os.environ["PGPASSWORD"]', source)
        self.assertNotIn("PGPASSWORD=", source)


class FakeLedger:
    """Stands in for the database connection; records which tables were read."""

    def __init__(self, ready, newest_commit=None, slowest=None, batches=0):
        self.ready, self.newest_commit, self.slowest, self.batches = ready, newest_commit, slowest, batches
        self.queries = []
        self._answer = None

    def execute(self, sql, params=None):
        self.queries.append(sql)
        if "to_regclass" in sql:
            self._answer = (self.ready,)
        elif "max(committed_at)" in sql:
            self._answer = (self.newest_commit,)
        else:
            self._answer = (self.slowest, self.batches)
        return self

    def fetchone(self):
        return self._answer


class Measure(unittest.TestCase):
    NOW = 10_000.0

    def setUp(self):
        self.landing = tempfile.TemporaryDirectory()
        self.checkpoint = tempfile.TemporaryDirectory()
        self.settings = dataclasses.replace(SETTINGS, landing=Path(self.landing.name),
                                            checkpoint=Path(self.checkpoint.name) / "shopper_stream")

    def tearDown(self):
        self.landing.cleanup()
        self.checkpoint.cleanup()

    def land_file(self, name, seconds_ago):
        path = Path(self.landing.name) / name
        path.write_text("x", encoding="utf-8")
        os.utime(path, (self.NOW - seconds_ago, self.NOW - seconds_ago))

    def test_a_system_that_never_ran_the_job_is_not_a_breach_when_nothing_waits(self):
        ledger = FakeLedger(ready=False)
        lag, detail = alert.measure(self.settings, ledger, self.NOW - 10, self.NOW)
        self.assertEqual(lag, 0.0)
        self.assertIn("has not started yet", detail)
        self.assertFalse(any("ingest_batches" in query for query in ledger.queries if "to_regclass" not in query))

    def test_files_waiting_for_a_job_that_never_started_are_still_reported(self):
        self.land_file("events_000002.csv", seconds_ago=45)
        lag, detail = alert.measure(self.settings, FakeLedger(ready=False), self.NOW - 10, self.NOW)
        self.assertEqual(lag, 45.0)
        self.assertIn("1 landed file(s) not yet in the database", detail)

    def test_a_file_older_than_the_last_commit_is_not_waiting(self):
        self.land_file("events_000002.csv", seconds_ago=100)
        lag, _ = alert.measure(self.settings, FakeLedger(ready=True, newest_commit=self.NOW - 50), self.NOW - 10, self.NOW)
        self.assertEqual(lag, 0.0)

    def test_the_slowest_recent_batch_counts(self):
        lag, detail = alert.measure(self.settings, FakeLedger(ready=True, newest_commit=self.NOW, slowest=33.2, batches=4),
                                    self.NOW - 10, self.NOW)
        self.assertEqual(lag, 33.2)
        self.assertIn("slowest of 4 batch(es)", detail)

    def test_an_unreadable_landing_folder_is_reported_not_hidden(self):
        errors = io.StringIO()
        missing_folder = Path(self.landing.name) / "missing"
        settings = dataclasses.replace(self.settings, landing=missing_folder)
        with contextlib.redirect_stderr(errors):
            lag, detail = alert.measure(settings, FakeLedger(ready=True, newest_commit=self.NOW),
                                        self.NOW - 10, self.NOW)
        self.assertGreater(lag, settings.limit_seconds)
        self.assertIn("cannot read the landing folder", detail)
        self.assertIn("ERROR cannot read the landing folder", errors.getvalue())   # and the cause is logged once

    def beat(self, seconds_ago):
        path = Path(self.checkpoint.name) / "job_heartbeat"
        path.write_text("x", encoding="utf-8")
        os.utime(path, (self.NOW - seconds_ago, self.NOW - seconds_ago))

    def test_a_job_that_stopped_beating_is_reported_even_with_no_files_landing(self):
        self.beat(seconds_ago=75)
        lag, detail = alert.measure(self.settings, FakeLedger(ready=True, newest_commit=self.NOW),
                                    self.NOW - 10, self.NOW)
        self.assertEqual(lag, 75.0)
        self.assertIn("job has not been heard from for 75s", detail)

    def test_a_job_that_is_beating_is_not_a_breach(self):
        self.beat(seconds_ago=6)
        lag, _ = alert.measure(self.settings, FakeLedger(ready=True, newest_commit=self.NOW),
                               self.NOW - 10, self.NOW)
        self.assertEqual(lag, 0.0)

    def test_a_job_that_never_beat_is_not_a_breach(self):
        self.assertIsNone(alert.job_silence(self.settings, self.NOW))

    def test_a_batch_stuck_in_flight_counts(self):
        offsets = Path(self.checkpoint.name) / "shopper_stream" / "offsets"
        offsets.mkdir(parents=True)
        (offsets / "7").write_text("x", encoding="utf-8")
        os.utime(offsets / "7", (self.NOW - 70, self.NOW - 70))
        lag, detail = alert.measure(self.settings, FakeLedger(ready=True, newest_commit=self.NOW), self.NOW - 10, self.NOW)
        self.assertEqual(lag, 70.0)
        self.assertIn("batch 7 has been in flight for 70s", detail)


if __name__ == "__main__":
    unittest.main()
