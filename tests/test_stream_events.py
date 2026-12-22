"""Tests for the job's write path (jobs/stream_events.py): the one transaction per batch.
Runs inside the Spark container, because the module imports pyspark:

    docker compose exec spark spark-submit /opt/kloudkart/tests/test_stream_events.py

The database is a small fake that records every statement in order, so these tests check what
the job asks PostgreSQL to do, not PostgreSQL itself (the from-scratch run does that).
"""
import importlib.util
import os
import re
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

if importlib.util.find_spec("pyspark") is None:
    raise unittest.SkipTest("needs Spark: run this file inside the container (see the module docstring)")

import support

support.add_jobs_to_path()
import stream_events as se  # noqa: E402

SETTINGS = se.Settings(
    landing="/landing", checkpoint="/checkpoint", sql_dir=support.PROJECT_ROOT / "sql", trigger="5 seconds",
    max_files=200, run_id="run-test", source="folder", kafka_bootstrap="broker:9092", kafka_topic="topic",
    fault_exit_at="", fault_at_batch=0)

# The columns of raw_events in the order the job inserts them. raw_row() gives every column its own
# value (its name), so a swapped pair of columns in the INSERT or in the select list cannot pass unseen.
RAW_COLUMNS = ["event_id", "row_hash", "event_time", "event_minute", "session_id", "customer_id", "product_id",
               "category", "event_type", "quantity", "unit_price_ghs", "currency_original", "device", "city",
               "source_file", "landed_at"]


def raw_row(event_id: str, row_hash: str, event_time: str, event_minute: str) -> tuple:
    values = {column: f"<{column}>" for column in RAW_COLUMNS}
    values.update(event_id=event_id, row_hash=row_hash, event_time=event_time, event_minute=event_minute)
    return tuple(values[column] for column in RAW_COLUMNS)


RAW_ROW = raw_row("e-1", "h-1", "2026-12-21T21:02:04.000+00:00", "2026-12-21T21:02:00.000+00:00")
LATE_ROW = raw_row("e-2", "h-2", "2026-12-21T20:59:10.000+00:00", "2026-12-21T20:59:00.000+00:00")
BAD_ROW = ("lh-1", "events_000001.csv", "bad,line", "short_row", "2026-12-21T21:05:00.000+00:00")


class FakeConnection:
    """Records statements; executemany reports as many rows as it was given."""

    def __init__(self, inserted=None):
        self.statements, self.rowcount, self.inserted = [], 0, inserted

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def transaction(self):
        self.statements.append("BEGIN")
        return self

    def cursor(self):
        return self

    def executemany(self, sql, rows, returning=False):
        self.statements.append(sql.split("INTO")[1].split()[0])
        self.rows_sent = getattr(self, "rows_sent", {})
        self.rows_sent[self.statements[-1]] = list(rows)
        self.rowcount = len(rows) if self.inserted is None else self.inserted

    def execute(self, sql, params=None):
        if "ingest_batches" in sql:
            self.statements.append("ledger")
            self.ledger_params = params
        else:
            self.statements.append("scoreboard")
            self.scoreboard_params = params


def collected(raw_rows=(), bad_rows=(), files=1, rows_read=None):
    rows_read = len(raw_rows) + len(bad_rows) if rows_read is None else rows_read
    return se.Collected(list(raw_rows), list(bad_rows), files, rows_read, "2026-12-21T21:05:00.000+00:00")


class Store(unittest.TestCase):
    def store(self, batch, inserted=None, settings=SETTINGS):
        connection = FakeConnection(inserted)
        with mock.patch.object(se, "connect", return_value=connection):
            result = se.store(settings, 7, batch)
        return result, connection

    def test_one_transaction_writes_raw_then_quarantine_then_scoreboard_then_ledger(self):
        _, connection = self.store(collected([RAW_ROW], [BAD_ROW]))
        self.assertEqual(connection.statements, ["BEGIN", "raw_events", "quarantine_events", "scoreboard", "ledger"])

    def test_scoreboard_gets_every_minute_the_batch_touched_including_late_ones(self):
        _, connection = self.store(collected([RAW_ROW, LATE_ROW]))
        self.assertEqual(connection.scoreboard_params["minutes"], [LATE_ROW[3], RAW_ROW[3]])

    def test_a_batch_of_only_bad_rows_does_not_touch_the_scoreboard(self):
        _, connection = self.store(collected([], [BAD_ROW]))
        self.assertNotIn("scoreboard", connection.statements)
        self.assertEqual(connection.statements[-1], "ledger")      # the ledger row is always written

    def test_rows_the_database_already_had_are_recorded_as_ignored_in_the_ledger(self):
        (inserted, quarantined), connection = self.store(collected([RAW_ROW, LATE_ROW], [BAD_ROW]), inserted=1)
        self.assertEqual((inserted, quarantined), (1, 1))
        # ledger row: run_id, batch_id, files, rows_read, inserted, ignored, quarantined, oldest_landed_at
        self.assertEqual(connection.ledger_params[:7], ("run-test", 7, 1, 3, 1, 1, 1))

    def test_the_insert_lists_the_columns_in_the_order_the_rows_are_built(self):
        listed = re.search(r"INSERT INTO raw_events \((.*?)\)\s*VALUES", se.INSERT_RAW, re.S).group(1)
        self.assertEqual([name.strip() for name in listed.split(",")], RAW_COLUMNS)
        self.assertEqual(se.INSERT_RAW.count("%s"), len(RAW_COLUMNS))

    def test_the_rows_reach_the_database_unchanged_and_in_column_order(self):
        _, connection = self.store(collected([RAW_ROW]))
        self.assertEqual(connection.rows_sent["raw_events"], [RAW_ROW])

    def test_the_fault_injection_is_off_unless_asked_for(self):
        with mock.patch.object(os, "_exit") as exit_now:
            se.fault_point(SETTINGS, "before_commit", 99)
        exit_now.assert_not_called()

    def test_the_fault_injection_exits_with_the_kill_status_at_the_chosen_batch(self):
        armed = se.Settings(**{**SETTINGS.__dict__, "fault_exit_at": "before_commit", "fault_at_batch": 5})
        with mock.patch.object(os, "_exit") as exit_now:
            se.fault_point(armed, "before_commit", 4)
            exit_now.assert_not_called()
            se.fault_point(armed, "after_commit", 5)               # the wrong point
            exit_now.assert_not_called()
            se.fault_point(armed, "before_commit", 5)
        exit_now.assert_called_once_with(137)


class Heartbeat(unittest.TestCase):
    def test_the_heartbeat_file_sits_beside_the_checkpoint_and_is_written_with_the_current_time(self):
        with tempfile.TemporaryDirectory() as folder:
            settings = se.Settings(**{**SETTINGS.__dict__, "checkpoint": f"{folder}/shopper_stream"})
            self.assertEqual(settings.heartbeat_file, Path(folder) / "job_heartbeat")
            se.write_heartbeat(settings.heartbeat_file)
            self.assertAlmostEqual(float(settings.heartbeat_file.read_text(encoding="utf-8")), time.time(), delta=5)


class SettingsFromEnvironment(unittest.TestCase):
    def test_defaults(self):
        with mock.patch.dict(os.environ, {}, clear=True):
            settings = se.Settings.from_environment()
        self.assertEqual((settings.trigger, settings.max_files, settings.source), ("5 seconds", 200, "folder"))
        self.assertEqual(settings.checkpoint, "/opt/kloudkart/checkpoints/shopper_stream")
        self.assertEqual(len(settings.run_id), 12)

    def test_overrides(self):
        env = {"TRIGGER_SECONDS": "2", "SOURCE": "kafka", "RUN_ID": "abc", "MAX_FILES_PER_TRIGGER": "50"}
        with mock.patch.dict(os.environ, env, clear=True):
            settings = se.Settings.from_environment()
        self.assertEqual((settings.trigger, settings.source, settings.run_id, settings.max_files),
                         ("2 seconds", "kafka", "abc", 50))


if __name__ == "__main__":
    unittest.main(verbosity=2)
