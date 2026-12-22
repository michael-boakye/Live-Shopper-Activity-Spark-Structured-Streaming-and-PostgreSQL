#!/usr/bin/env python3
"""Does the delay grow with the number of files in the landing folder?

Runs the Spark job on a feed that keeps accumulating files in one Docker named volume
(the ADR-004 configuration) and reports landed-to-queryable delay against how many files
were already in the folder: the same table that exposed the problem on the Windows
shared drive (latency_report.md).

Usage:  python scripts/growth_check.py --tag vol1 --phases 0:20,320:5,640:3

  --phases  comma list of rate:minutes. Rate 0 is the feed's normal cadence. Phases run
            back to back into the same folder, one job running throughout.

It uses its own container (same image, limits and mounts as the spark service: 2 CPUs,
4 GiB), its own two named volumes (kk_<tag>_landing, kk_<tag>_ckpt) and its own database
(kloudkart_<tag>), so production volumes and tables are not touched. The generator runs
inside that container, so its CPU is charged to the same 2 CPUs. Stop the production job
first. Passwords come from .env through docker's --env-file; this script never reads them.
"""
from __future__ import annotations

import argparse
import json
import re
import statistics
import subprocess
import time
from pathlib import Path

from kloudkart import DB_CONTAINER, ProjectError, psql, run, run_main, run_quietly

IMAGE = "kloudkart-spark:4.1.3"
LIMIT_SECONDS = 30.0
WARMUP_SECONDS = 45
FILE_COUNT_EDGES = [0, 100, 200, 400, 800, 1600, 3200, 6400, 12800]   # bins for "files already in the folder"
CONTAINER_LANDING = "/opt/kloudkart/landing"
CONTAINER_CHECKPOINT = "/opt/kloudkart/checkpoints"


def percentile(values: list[float], fraction: float) -> float:
    ordered = sorted(values)
    position = (len(ordered) - 1) * fraction
    low, high = int(position), min(int(position) + 1, len(ordered) - 1)
    return round(ordered[low] + (ordered[high] - ordered[low]) * (position - low), 1)


def parse_phases(text: str) -> list[tuple[str, str]]:
    """'0:20,320:5' -> [('0', '20'), ('320', '5')]; anything else is a usage error."""
    phases = []
    for piece in text.split(","):
        rate, separator, minutes = piece.partition(":")
        try:
            valid = separator == ":" and float(rate) >= 0 and float(minutes) > 0
        except ValueError:
            valid = False
        if not valid:
            raise argparse.ArgumentTypeError(f"each phase must be rate:minutes (a rate of 0 or more, minutes above 0), got {piece!r}")
        phases.append((rate, minutes))
    return phases


def start_container(name: str, database: str, landing_volume: str, checkpoint_volume: str, project: Path) -> None:
    network = run("docker", "inspect", DB_CONTAINER, "--format", "{{range $name, $_ := .NetworkSettings.Networks}}{{$name}}{{end}}")
    run("docker", "run", "-d", "--name", name, "--network", network, "--cpus", "2", "--memory", "4g",
        "--env-file", ".env", "-e", "PGHOST=db", "-e", "PGPORT=5432", "-e", f"PGDATABASE={database}",
        "-e", f"LANDING_DIR={CONTAINER_LANDING}", "-e", f"CHECKPOINT_DIR={CONTAINER_CHECKPOINT}",
        "-v", f"{landing_volume}:{CONTAINER_LANDING}", "-v", f"{checkpoint_volume}:{CONTAINER_CHECKPOINT}",
        "--mount", f"type=bind,source={project / 'jobs'},target=/opt/kloudkart/jobs",
        "--mount", f"type=bind,source={project / 'sql'},target=/opt/kloudkart/sql,readonly",
        "--mount", f"type=bind,source={project / 'event_generator.py'},target=/opt/kloudkart/event_generator.py,readonly",
        IMAGE, "sleep", "infinity")


def start_job(container: str) -> None:
    run("docker", "exec", "-d", container, "sh", "-c",
        f"spark-submit /opt/kloudkart/jobs/stream_events.py >> {CONTAINER_CHECKPOINT}/job.log 2>&1")
    for _ in range(60):
        if "stream started" in run_quietly("docker", "exec", container, "cat", f"{CONTAINER_CHECKPOINT}/job.log"):
            return
        time.sleep(2)
    raise ProjectError("the job did not start within two minutes")


def run_phases(container: str, phases: list[tuple[str, str]], evidence: Path) -> tuple[int, int]:
    """Run each phase of the feed back to back; return (files, rows) written in total."""
    files_total = rows_total = 0
    for number, (rate, minutes) in enumerate(phases, start=1):
        command = ["docker", "exec", container, "python3", "/opt/kloudkart/event_generator.py", "--cohort", "cohort_1",
                   "--out", CONTAINER_LANDING, "--minutes", minutes, "--emit-truth", f"/tmp/truth_{number}.json"]
        if float(rate):
            command += ["--rate", rate]
        print(f"phase {number}: rate {rate or 'normal'} for {minutes} min ...", flush=True)
        generator = subprocess.run(command, capture_output=True, text=True)
        (evidence / f"generator_{number}.log").write_text(generator.stdout[-3000:] + generator.stderr[-1500:], encoding="utf-8")
        files_total += int(re.search(r"(\d+) file\(s\)", generator.stdout).group(1))
        rows_total += int(re.search(r"(\d+) row\(s\) written", generator.stdout).group(1))
    return files_total, rows_total


def wait_for_drain(database: str, files_total: int) -> bool:
    for _ in range(120):
        if int(psql("SELECT coalesce(sum(files), 0) FROM ingest_batches", database)) >= files_total:
            return True
        time.sleep(3)
    return False


def delays_by_folder_size(database: str, started: float) -> tuple[list[dict], list[float]]:
    """Per-batch delay against how many files were already in the folder, after the warm-up."""
    batches = [line.split("|") for line in psql(
        "SELECT batch_id, files, rows_read, extract(epoch FROM committed_at - oldest_landed_at), "
        "extract(epoch FROM committed_at) FROM ingest_batches ORDER BY batch_id", database).splitlines() if line]
    files_so_far, points = 0, []
    for _, files, _, seconds, committed in batches:
        files_so_far += int(files)
        if float(committed) >= started + WARMUP_SECONDS:
            points.append((files_so_far, float(seconds)))
    table = []
    for low, high in zip(FILE_COUNT_EDGES, FILE_COUNT_EDGES[1:]):
        delays = [seconds for count, seconds in points if low < count <= high]
        if delays:
            table.append({"files_already_landed": f"{low + 1}-{high}", "batches": len(delays),
                          "mean_s": round(statistics.mean(delays), 1), "p95_s": percentile(delays, 0.95),
                          "worst_s": round(max(delays), 1)})
    return table, [seconds for _, seconds in points]


def main() -> int:
    parser = argparse.ArgumentParser(description="Does the delay grow with the number of files in the landing folder?")
    parser.add_argument("--tag", required=True, help="short name for this run: its database, volumes and container")
    parser.add_argument("--phases", type=parse_phases, default=parse_phases("0:20,320:5,640:3"))
    parser.add_argument("--out", type=Path, default=None, help="default evidence/production/volume_<tag>")
    args = parser.parse_args()
    if not re.fullmatch(r"[a-z0-9]{1,12}", args.tag):
        parser.error("--tag must be 1 to 12 lower-case letters or digits")
    evidence = args.out or Path("evidence/production") / f"volume_{args.tag}"
    evidence.mkdir(parents=True, exist_ok=True)
    container, database = f"kk_{args.tag}", f"kloudkart_{args.tag}"
    landing_volume, checkpoint_volume = f"kk_{args.tag}_landing", f"kk_{args.tag}_ckpt"

    psql(f"CREATE DATABASE {database}", "postgres")
    run("docker", "volume", "create", landing_volume)
    run("docker", "volume", "create", checkpoint_volume)
    start_container(container, database, landing_volume, checkpoint_volume, Path.cwd().resolve())
    start_job(container)
    started = time.time()
    files_total, rows_total = run_phases(container, args.phases, evidence)
    generator_ended = time.time()
    drained = wait_for_drain(database, files_total)
    drain_seconds = time.time() - generator_ended
    run_quietly("docker", "exec", container, "pkill", "-f", "stream_events.py")
    run_quietly("docker", "cp", f"{container}:{CONTAINER_CHECKPOINT}/job.log", str(evidence / "job.log"))

    by_folder_size, steady_delays = delays_by_folder_size(database, started)
    result = {"tag": args.tag, "phases": [f"{rate}:{minutes}" for rate, minutes in args.phases],
              "files_written": files_total, "rows_written": rows_total,
              "drained": drained, "seconds_to_drain": round(drain_seconds, 1),
              "steady": {"batches": len(steady_delays), "p50_s": percentile(steady_delays, 0.5),
                         "p95_s": percentile(steady_delays, 0.95), "worst_s": round(max(steady_delays), 1),
                         "over_30s": sum(1 for seconds in steady_delays if seconds > LIMIT_SECONDS)},
              "by_files_in_folder": by_folder_size,
              "spark_limit": "2 CPUs / 4 GiB (docker run --cpus 2 --memory 4g), landing and checkpoint on named volumes",
              "volumes": [landing_volume, checkpoint_volume], "database": database}
    (evidence / "result.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(json.dumps(result, indent=2))
    run_quietly("docker", "rm", "-f", container)   # the container only; the volumes and database are kept as evidence
    return 0


if __name__ == "__main__":
    run_main(main)
