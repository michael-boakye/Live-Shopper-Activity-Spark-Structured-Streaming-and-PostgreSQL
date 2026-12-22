#!/usr/bin/env python3
"""Run the whole project from nothing, as the brief's "reproduces end to end" asks.

Usage:  python scripts/clean_run.py --yes [--minutes 20] [--evidence-dir evidence/production/clean_run]

DESTRUCTIVE on purpose, so --yes is required: it runs `docker compose down -v`, which deletes the
database, the landing volume and the checkpoint volume. It then rebuilds the stack, starts the job,
runs a live feed, replays an afternoon, reconciles every row, checks the alert stayed quiet and runs
the tests. Everything it records goes to the evidence folder. Needs .env filled in (it never reads
it). Takes about 30 minutes with the default feed. Exit code 0 only if every check passed.
"""
from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from kloudkart import DB_CONTAINER, SPARK_SERVICE, ProjectError, psql, run, run_main, run_quietly

CONTAINER_CHECKPOINT = "/opt/kloudkart/checkpoints"
MAIL_API = "http://localhost:8025/api/v1/messages"     # the local mail catcher, loopback only
WARMUP_SECONDS = 45          # the first batches include Spark's cold start; steady state is reported after this
LIMIT_SECONDS = 30
steps: list[str] = []


def step(message: str) -> None:
    line = f"{datetime.now(timezone.utc).strftime('%H:%M:%S')} {message}"
    steps.append(line)
    print(line, flush=True)


def wait_for(condition, what: str, attempts: int = 90, seconds_between: float = 4.0) -> None:
    for _ in range(attempts):
        if condition():
            return
        time.sleep(seconds_between)
    raise ProjectError(f"timed out waiting for {what}")


def ledger_files() -> int:
    try:
        return int(psql("SELECT coalesce(sum(files), 0) FROM ingest_batches"))
    except ProjectError:
        return -1          # the table does not exist yet


def compose(*arguments: str, timeout: float | None = None) -> str:
    return run("docker", "compose", *arguments, timeout=timeout)


def compose_quietly(*arguments: str) -> str:
    return run_quietly("docker", "compose", *arguments)


def run_script(*command: str) -> subprocess.CompletedProcess:
    return subprocess.run([sys.executable, *command], capture_output=True, text=True)


def without_ledger(snapshot: str) -> list[str]:
    return [line for line in snapshot.splitlines() if not line.startswith("ingest_batches")]


def rebuild_stack() -> str:
    """Delete everything, rebuild, wait for the database; return the Spark container's limits."""
    step("1. docker compose down -v (deletes the database and both volumes)")
    compose("--profile", "alerts", "--profile", "kafka", "down", "-v", "--remove-orphans")
    step("2. docker compose --profile alerts up -d --build")
    compose("--profile", "alerts", "up", "-d", "--build", timeout=1500)
    wait_for(lambda: "healthy" in run_quietly("docker", "inspect", DB_CONTAINER, "--format", "{{.State.Health.Status}}"),
             "the database")
    limits = run("docker", "inspect", compose("ps", "-q", SPARK_SERVICE), "--format",
                 "cpus={{.HostConfig.NanoCpus}} mem={{.HostConfig.Memory}}")
    step(f"   limits: {limits} (2000000000 = 2 CPUs, 4294967296 = 4 GiB)")
    step("   tables before the job starts: " + psql("SELECT count(*) FROM information_schema.tables WHERE table_schema = 'public'"))
    return limits


def start_job() -> None:
    step("3. start the job (the runbook's command)")
    compose("exec", "-d", SPARK_SERVICE, "sh", "-c",
            f"spark-submit /opt/kloudkart/jobs/stream_events.py >> {CONTAINER_CHECKPOINT}/job.log 2>&1")
    wait_for(lambda: "stream started" in compose_quietly("exec", "-T", SPARK_SERVICE, "cat", f"{CONTAINER_CHECKPOINT}/job.log"),
             "the job to start", 60, 3)
    step("   tables after the job started: " + psql(
        "SELECT string_agg(table_name, ', ' ORDER BY table_name) FROM information_schema.tables WHERE table_schema = 'public'"))


def run_feed(minutes: float, evidence: Path) -> tuple[int, int, float]:
    """Run the live feed inside the Spark container; return (files, rows, start time)."""
    step(f"4. live feed: the generator inside the Spark container, cohort_1, {minutes:g} minutes")
    started = time.time()
    generator = subprocess.run(
        ["docker", "compose", "exec", "-T", SPARK_SERVICE, "python3", "/opt/kloudkart/event_generator.py",
         "--cohort", "cohort_1", "--out", "/opt/kloudkart/landing", "--minutes", str(minutes),
         "--emit-truth", f"{CONTAINER_CHECKPOINT}/truth.json"], capture_output=True, text=True)
    (evidence / "generator.log").write_text(generator.stdout[-3000:] + generator.stderr[-1500:], encoding="utf-8")
    file_count = int(re.search(r"(\d+) file\(s\)", generator.stdout).group(1))
    row_count = int(re.search(r"(\d+) row\(s\) written", generator.stdout).group(1))
    step(f"   feed written: {file_count} files, {row_count} rows")
    wait_for(lambda: ledger_files() >= file_count, "the job to catch up", 90, 3)
    step(f"   job caught up: {ledger_files()} files in the ledger")
    compose("cp", f"{SPARK_SERVICE}:{CONTAINER_CHECKPOINT}/truth.json", str(evidence / "truth.json"))
    return file_count, row_count, started


def reconcile_feed(evidence: Path) -> tuple[subprocess.CompletedProcess, str]:
    """Reconcile every row against the generator's manifest; return the result and the table fingerprints."""
    step("5. reconcile every row (feed copied out of the volume, against the generator's manifest)")
    reconciliation = run_script("scripts/reconcile.py", "--truth", str(evidence / "truth.json"))
    (evidence / "reconcile.txt").write_text(reconciliation.stdout, encoding="utf-8")
    print(reconciliation.stdout, flush=True)
    fingerprints = run("sh", "scripts/snapshot_tables.sh")
    (evidence / "fingerprints_before_replay.txt").write_text(fingerprints + "\n", encoding="utf-8")
    return reconciliation, fingerprints


def latency_summary(started: float) -> dict:
    batches, median, p95, worst, over_limit = psql(
        "WITH recent AS (SELECT extract(epoch FROM committed_at - oldest_landed_at) AS seconds, "
        "extract(epoch FROM committed_at) AS committed FROM ingest_batches WHERE oldest_landed_at IS NOT NULL) "
        "SELECT count(*), round(percentile_cont(0.5) WITHIN GROUP (ORDER BY seconds)::numeric, 1), "
        "round(percentile_cont(0.95) WITHIN GROUP (ORDER BY seconds)::numeric, 1), round(max(seconds)::numeric, 1), "
        f"count(*) FILTER (WHERE seconds > {LIMIT_SECONDS}) FROM recent WHERE committed >= {started + WARMUP_SECONDS}").split("|")
    step(f"   landed-to-queryable (batches after the first {WARMUP_SECONDS} s): "
         f"n={batches} p50={median}s p95={p95}s worst={worst}s over {LIMIT_SECONDS} s: {over_limit}")
    cold_start_worst = psql("SELECT round(max(extract(epoch FROM committed_at - oldest_landed_at))::numeric, 1) FROM ingest_batches")
    step(f"   worst batch including the cold start: {cold_start_worst}s")
    return {"batches": int(batches), "p50_s": float(median), "p95_s": float(p95), "worst_s": float(worst),
            "over_30s": int(over_limit), "worst_including_cold_start_s": float(cold_start_worst)}


def report_late_data() -> None:
    step("6. late events and the late-data limit")
    late_rows, late_hours = psql(
        "SELECT count(*) FILTER (WHERE landed_at - event_time > interval '30 minutes'), "
        "round(max(extract(epoch FROM landed_at - event_time)) / 3600) FROM raw_events").split("|")
    too_late = psql("SELECT count(*) FROM quarantine_events WHERE reason LIKE '%too_late%'")
    step(f"   kept in their own minute: {late_rows} rows more than 30 min late (worst {late_hours} h); set aside as too_late: {too_late}")
    reasons = psql("SELECT reason || ': ' || count(*) FROM quarantine_events GROUP BY reason ORDER BY count(*) DESC").replace("\n", "; ")
    step(f"   quarantined, by reason: {reasons}")


def replay_and_compare(evidence: Path, fingerprints_before: str) -> tuple[bool, subprocess.CompletedProcess]:
    """Replay an afternoon and check the raw, quarantine and scoreboard tables did not move."""
    step("7. replay an afternoon (the generator's --replay) and check nothing moved")
    compose("exec", "-T", SPARK_SERVICE, "python3", "/opt/kloudkart/event_generator.py",
            "--replay", "/opt/kloudkart/landing", "--out", "/opt/kloudkart/landing")
    files_after_replay = int(compose("exec", "-T", SPARK_SERVICE, "sh", "-c", "ls /opt/kloudkart/landing | wc -l"))
    wait_for(lambda: ledger_files() >= files_after_replay, "the replay to be read", 120, 3)
    fingerprints_after = run("sh", "scripts/snapshot_tables.sh")
    (evidence / "fingerprints_after_replay.txt").write_text(fingerprints_after + "\n", encoding="utf-8")
    unchanged = without_ledger(fingerprints_before) == without_ledger(fingerprints_after)
    step(f"   raw, quarantine and scoreboard fingerprints identical after the replay: {unchanged}")
    reconciliation = run_script("scripts/reconcile.py")
    (evidence / "reconcile_after_replay.txt").write_text(reconciliation.stdout, encoding="utf-8")
    return unchanged, reconciliation


def alert_message_count() -> int:
    step("8. the alert stayed quiet on a healthy run (including the first minute of a new stack)")
    mail = run_quietly("curl", "-s", MAIL_API)
    count = json.loads(mail)["total"] if mail.startswith("{") else -1
    step(f"   messages in the mail catcher: {count} (0 expected: no false alarm)")
    return count


def run_tests(evidence: Path) -> tuple[subprocess.CompletedProcess, bool, list[str]]:
    step("9. tests")
    host = run_script("-m", "unittest", "discover", "-s", "tests", "-v")
    (evidence / "tests_host.txt").write_text(host.stderr, encoding="utf-8")
    step(f"   host tests: {host.stderr.strip().splitlines()[-1] if host.stderr.strip() else 'no output'}")
    # spark-submit sends Python's stderr to stdout, so the test summary is in the combined text
    lines: list[str] = []
    spark_ok = True
    for test_file in ("test_shopper_parse.py", "test_stream_events.py"):
        result = subprocess.run(["docker", "compose", "exec", "-T", SPARK_SERVICE, "spark-submit",
                                f"/opt/kloudkart/tests/{test_file}"], capture_output=True, text=True)
        spark_ok = spark_ok and result.returncode == 0
        lines += (result.stdout + result.stderr).splitlines()
    kept = [line for line in lines if line.startswith(("test_", "Ran ", "OK", "FAILED", "FAIL:", "ERROR:"))]
    (evidence / "tests_spark.txt").write_text("\n".join(kept) + "\n", encoding="utf-8")
    summary = [line for line in lines if line.startswith(("Ran ", "OK", "FAILED"))]
    step(f"   Spark tests: {' / '.join(summary)}")
    return host, spark_ok, summary


def parse_arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run the whole project from nothing (deletes the database and volumes).")
    parser.add_argument("--yes", action="store_true", help="required: confirm that the database and volumes are deleted")
    parser.add_argument("--minutes", type=float, default=20.0, help="length of the live feed (default 20)")
    parser.add_argument("--evidence-dir", type=Path, default=Path("evidence/production/clean_run"),
                        help="where the record goes (default evidence/production/clean_run)")
    arguments = parser.parse_args()
    if not arguments.yes:
        parser.error("this deletes the database and both volumes (docker compose down -v): pass --yes to confirm")
    if arguments.minutes <= 0:
        parser.error("--minutes must be greater than zero")
    return arguments


def record_final_status(evidence: Path) -> subprocess.CompletedProcess:
    step("10. final status")
    final_status = run_script("scripts/status.py")
    (evidence / "status.txt").write_text(final_status.stdout, encoding="utf-8")
    print(final_status.stdout, flush=True)
    compose_quietly("cp", f"{SPARK_SERVICE}:{CONTAINER_CHECKPOINT}/job.log", str(evidence / "job.log"))
    return final_status


def write_record(evidence: Path, result: dict, alert_messages: int, batches_over_limit: int) -> bool:
    """Save result.json and steps.txt, print the verdict line, and return whether every check passed."""
    (evidence / "result.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    (evidence / "steps.txt").write_text("\n".join(steps) + "\n", encoding="utf-8")
    required = ("reconcile_pass", "reconcile_after_replay_pass", "replay_changed_nothing",
                "host_tests_ok", "spark_tests_ok", "healthy_at_end")
    passed = all(result[key] for key in required) and alert_messages == 0 and batches_over_limit == 0
    step("RESULT: " + ("ALL CHECKS PASSED" if passed else "SOMETHING FAILED, see the lines above"))
    return passed


def main() -> int:
    arguments = parse_arguments()
    evidence = arguments.evidence_dir
    evidence.mkdir(parents=True, exist_ok=True)

    limits = rebuild_stack()
    start_job()
    file_count, row_count, started = run_feed(arguments.minutes, evidence)
    reconciliation, fingerprints_before = reconcile_feed(evidence)
    latency = latency_summary(started)
    report_late_data()
    replay_unchanged, reconciliation_after = replay_and_compare(evidence, fingerprints_before)
    mail_count = alert_message_count()
    host_tests, spark_tests_passed, spark_summary = run_tests(evidence)
    final_status = record_final_status(evidence)

    result = {
        "started_utc": datetime.fromtimestamp(started, timezone.utc).isoformat(timespec="seconds"),
        "spark_limits": limits, "feed_minutes": arguments.minutes, "files": file_count, "rows": row_count,
        "landed_to_queryable_after_warmup": {key: latency[key] for key in ("batches", "p50_s", "p95_s", "worst_s", "over_30s")},
        "worst_batch_including_cold_start_s": latency["worst_including_cold_start_s"],
        "reconcile_pass": reconciliation.returncode == 0, "reconcile_after_replay_pass": reconciliation_after.returncode == 0,
        "replay_changed_nothing": replay_unchanged, "alert_messages": mail_count,
        "host_tests_ok": host_tests.returncode == 0, "spark_tests_ok": spark_tests_passed and bool(spark_summary),
        "healthy_at_end": final_status.returncode == 0,
    }
    return 0 if write_record(evidence, result, mail_count, latency["over_30s"]) else 1


if __name__ == "__main__":
    run_main(main)
