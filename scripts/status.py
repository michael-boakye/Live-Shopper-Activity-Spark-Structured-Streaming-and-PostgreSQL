#!/usr/bin/env python3
"""One-screen health check of the pipeline. Read-only; prints no secrets.

Usage: python scripts/status.py [--db NAME] [--container ID]
                                [--landing HOST_DIR --checkpoints HOST_DIR]
Exit code 0 = HEALTHY, 1 = LAGGING or STUCK (a batch in flight too long), 2 = job not running
or the environment is not as expected.

By default the landing folder and checkpoint are read inside the Spark container, where
they live on Docker volumes (ADR-004). --landing/--checkpoints read host folders instead,
for the older runs that used the Windows shared drive.

What it checks:
  job         is the streaming process alive in the Spark container?
  checkpoint  newest planned batch (offsets) vs newest finished batch (commits).
              A planned batch with no commit is IN FLIGHT: normal for a few
              seconds, a problem if it stays that way.
  freshness   newest file in the landing folder vs the last batch committed to
              the database. A file newer than the last commit, and older than
              30 seconds, means the 30-second promise is being missed.
  recent      the last five batches: size and landed-to-queryable seconds.
"""
from __future__ import annotations

import argparse
import time
from pathlib import Path

from kloudkart import psql, run_main, run_quietly, spark_container

LIMIT_SECONDS = 30
CONTAINER_LANDING = "/opt/kloudkart/landing"
CONTAINER_CHECKPOINT = "/opt/kloudkart/checkpoints/shopper_stream"


def newest_numbered(folder: Path) -> int | None:
    numbers = [int(entry.name) for entry in folder.iterdir() if entry.name.isdigit()] if folder.is_dir() else []
    return max(numbers) if numbers else None


def host_view(landing: Path, checkpoint: Path) -> dict:
    """Landing files and checkpoint state read from folders on the host."""
    files = [entry for entry in landing.iterdir() if entry.is_file() and not entry.name.startswith(".")]
    newest = max(files, key=lambda entry: entry.stat().st_mtime) if files else None
    planned, finished = newest_numbered(checkpoint / "offsets"), newest_numbered(checkpoint / "commits")
    planned_age = None
    if planned is not None:
        planned_age = time.time() - (checkpoint / "offsets" / str(planned)).stat().st_mtime
    return {"now": time.time(), "file_count": len(files), "newest_name": newest.name if newest else None,
            "newest_modified": newest.stat().st_mtime if newest else None,
            "planned": planned, "finished": finished, "planned_age": planned_age}


def container_view(container: str) -> dict:
    """The same facts, read inside the container with one docker exec (one clock for every age)."""
    script = (
        f"now=$(date +%s.%N); cd {CONTAINER_LANDING} || exit 1; "
        "newest=$(find . -maxdepth 1 -type f ! -name '.*' -printf '%T@ %f\\n' | sort -n | tail -1); "
        "count=$(find . -maxdepth 1 -type f ! -name '.*' | wc -l); "
        f"planned=$(ls -1 {CONTAINER_CHECKPOINT}/offsets 2>/dev/null | grep -E '^[0-9]+$' | sort -n | tail -1); "
        f"finished=$(ls -1 {CONTAINER_CHECKPOINT}/commits 2>/dev/null | grep -E '^[0-9]+$' | sort -n | tail -1); "
        f"planned_time=$( [ -n \"$planned\" ] && stat -c %Y {CONTAINER_CHECKPOINT}/offsets/$planned ); "
        'echo "$now|$count|$newest|$planned|$finished|$planned_time"')
    output = run_quietly("docker", "exec", container, "sh", "-c", script)
    now, count, newest, planned, finished, planned_time = (output.split("|") + [""] * 6)[:6]
    modified, _, name = newest.partition(" ")
    return {"now": float(now) if now else time.time(), "file_count": int(count or 0),
            "newest_name": name or None, "newest_modified": float(modified) if modified else None,
            "planned": int(planned) if planned else None, "finished": int(finished) if finished else None,
            "planned_age": (float(now) - float(planned_time)) if planned and planned_time and now else None}


Verdict = tuple[str, int]      # (words for the last line, exit code)
HEALTHY: Verdict = ("HEALTHY", 0)


def worst(current: Verdict, new: Verdict | None) -> Verdict:
    """The verdict with the higher exit code wins; on a tie the earlier one stays."""
    return new if new and new[1] > current[1] else current


def parse_arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="One-screen health check of the pipeline.")
    parser.add_argument("--landing", type=Path, help="host landing folder (default: read inside the container)")
    parser.add_argument("--checkpoints", type=Path, help="host checkpoint folder (with --landing)")
    parser.add_argument("--container", help="container holding the volumes (default: the Spark service)")
    parser.add_argument("--db", help="database name (default: production); for rehearsals")
    arguments = parser.parse_args()
    if arguments.landing and not arguments.checkpoints:
        parser.error("--landing needs --checkpoints")
    return arguments


def report_job(container: str) -> Verdict | None:
    job_ids = run_quietly("docker", "exec", container, "pgrep", "-f", "python3 .*stream_events.py")
    print(f"job         : {'running (pid ' + job_ids.split()[0] + ')' if job_ids else 'NOT RUNNING'}")
    return None if job_ids else ("DOWN", 2)


def report_checkpoint(view: dict) -> Verdict | None:
    planned, finished = view["planned"], view["finished"]
    in_flight = planned is not None and (finished is None or planned > finished)
    note, verdict = "  -> nothing pending", None
    if in_flight:
        age = view["planned_age"] or 0.0
        note = f"  -> batch {planned} IN FLIGHT for {age:.0f}s"
        if age > LIMIT_SECONDS:
            # a batch normally finishes in seconds: a process list can still show a
            # job that has just been killed, so the age is the reliable signal
            verdict = (f"STUCK (batch {planned} in flight for over {LIMIT_SECONDS}s)", 1)
    print(f"checkpoint  : planned batch {planned}, finished batch {finished}{note}")
    return verdict


def report_freshness(view: dict, last_commit_epoch: str) -> Verdict | None:
    if not (view["newest_modified"] and last_commit_epoch):
        print("freshness   : no files, or nothing committed yet")
        return None
    file_age = view["now"] - view["newest_modified"]
    behind = view["newest_modified"] > float(last_commit_epoch)
    print(f"freshness   : newest file {view['newest_name']} landed {file_age:.0f}s ago; "
          f"last commit {view['now'] - float(last_commit_epoch):.0f}s ago; {view['file_count']} files in folder")
    if behind and file_age > LIMIT_SECONDS:
        return ("LAGGING (a landed file has waited more than 30s)", 1)
    return None


def report_recent_batches(database: str | None) -> None:
    print("recent batches (batch | files | rows read | inserted | ignored | quarantined | landed-to-queryable s):")
    recent = psql("SELECT batch_id, files, rows_read, rows_inserted, rows_ignored, rows_quarantined, "
                  "round(extract(epoch FROM committed_at - oldest_landed_at)::numeric, 1) "
                  "FROM ingest_batches ORDER BY committed_at DESC LIMIT 5", database)
    for row in recent.splitlines():
        print("  " + row.replace("|", " | "))


def main() -> int:
    arguments = parse_arguments()
    container = arguments.container or spark_container()
    verdict = worst(HEALTHY, report_job(container))
    view = host_view(arguments.landing, arguments.checkpoints) if arguments.landing else container_view(container)
    verdict = worst(verdict, report_checkpoint(view))

    last_commit_epoch, batch_count = (psql(
        "SELECT extract(epoch FROM max(committed_at)), count(*) FROM ingest_batches",
        arguments.db).split("|") + ["", ""])[:2]
    verdict = worst(verdict, report_freshness(view, last_commit_epoch))
    report_recent_batches(arguments.db)
    print(f"batches in ledger: {batch_count}")
    print(f"VERDICT: {verdict[0]}")
    return verdict[1]


if __name__ == "__main__":
    run_main(main)
