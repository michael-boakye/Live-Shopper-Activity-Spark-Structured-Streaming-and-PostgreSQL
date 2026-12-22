#!/usr/bin/env python3
"""Load test: drive the generator at stepped rates and measure freshness.

Usage (project folder, Docker running, production job STOPPED so it does not share
the Spark container's CPUs). --engine poller runs the same steps against
jobs/baseline_poller.py (the simpler design, ADR-003) for a like-for-like comparison:

    python scripts/load_test.py --rates 0,80,160,320,640,1280 --minutes 3

By default each step keeps its landing folder and checkpoint on the container's own disk and
runs the generator inside the container (--landing-mode local), which matches the shipped
configuration (ADR-004). --landing-mode bind reproduces the earlier runs on the Windows shared
drive; it only works if .env sets LANDING_DIR=./landing and CHECKPOINT_DIR=./checkpoints so the
host can see those folders. The shared-drive figures in latency_report.md were measured that way.

A rate of 0 means the feed's normal cadence (a file about every 3 s, ~26 events/s).
Any other rate is passed to the generator as --rate. Each step uses its own database
(kloudkart_ld<N>, or ldc<N> in local mode) and its own landing folder and checkpoint, so steps
do not touch each other or production. Per step it records, into
evidence/production/load/step_<N>.json:

  asked / achieved events per second (the generator's own figure),
  landed-to-queryable seconds per batch: p50, p95, worst, all batches and steady
  state (batches committed after --warmup seconds), batches over 30 s,
  seconds to drain the backlog after the generator stops,
  peak and mean CPU and memory of the Spark container (docker stats),
  the reconciliation result (scripts/reconcile.py) so correctness under load is shown.

It stops after the first step that breaks freshness (steady p95 over 30 s, backlog not
drained in time, or the generator below 90% of the asked rate) plus --extra more.
"""
from __future__ import annotations

import argparse
import json
import re
import statistics
import subprocess
import sys
import threading
import time
from dataclasses import dataclass
from pathlib import Path

from kloudkart import SPARK_SERVICE, ProjectError, psql, run, run_main, run_quietly, spark_container

LIMIT_SECONDS = 30.0
GENERATOR_SHORTFALL = 0.9    # a generator below 90% of the asked rate is itself the limit
SCRATCH_PREFIX = {"spark": "ld", "poller": "lp"}   # scratch databases and folders per engine


@dataclass(frozen=True)
class Settings:
    engine: str            # "spark" (the pipeline) or "poller" (jobs/baseline_poller.py, the simpler design)
    landing_mode: str      # "bind": folder on the Windows shared drive; "local": container disk, generator inside
    poll_seconds: str      # poller only: seconds between folder scans
    minutes: float
    warmup_seconds: float
    drain_timeout: float
    evidence_dir: Path

    @property
    def prefix(self) -> str:
        """ld, lp for the shared drive; ldc, lpc for the container's own disk."""
        return SCRATCH_PREFIX[self.engine] + ("c" if self.landing_mode == "local" else "")


def percentile(values: list[float], fraction: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    position = (len(ordered) - 1) * fraction
    low, high = int(position), min(int(position) + 1, len(ordered) - 1)
    return round(ordered[low] + (ordered[high] - ordered[low]) * (position - low), 1)


def summarise(latencies: list[float]) -> dict:
    return {"batches": len(latencies), "p50_s": percentile(latencies, 0.5), "p95_s": percentile(latencies, 0.95),
            "worst_s": round(max(latencies), 1) if latencies else None,
            "batches_over_30s": sum(1 for seconds in latencies if seconds > LIMIT_SECONDS)}


class StatsSampler(threading.Thread):
    """Samples the Spark container's CPU% and memory every 5 s (200% = both cores)."""

    def __init__(self, container: str) -> None:
        super().__init__(daemon=True)
        self.container = container
        self.cpu_percent: list[float] = []
        self.memory_mib: list[float] = []
        self.finished = threading.Event()

    def run(self) -> None:
        while not self.finished.is_set():
            line = run_quietly("docker", "stats", "--no-stream", "--format", "{{.CPUPerc}}|{{.MemUsage}}", self.container)
            match = re.match(r"([\d.]+)%\|([\d.]+)(MiB|GiB)", line)
            if match:
                self.cpu_percent.append(float(match.group(1)))
                self.memory_mib.append(float(match.group(2)) * (1024 if match.group(3) == "GiB" else 1))
            self.finished.wait(5)


@dataclass(frozen=True)
class StepPaths:
    """Where one step keeps its database, landing folder and checkpoint."""
    database: str
    host_base: Path
    host_landing: Path
    container_landing: str
    container_checkpoint: str

    @property
    def job_log(self) -> str:
        return f"{self.container_checkpoint}/job.log"


@dataclass(frozen=True)
class GeneratorRun:
    files: int
    rows: int
    achieved_per_second: float
    started: float
    ended: float


def prepare_step(settings: Settings, number: int) -> StepPaths:
    """Create the step's database and folders. In local mode they are on the container's own disk, and
    the generator runs inside the container, so its CPU is charged to the same 2 CPUs."""
    prefix = settings.prefix
    host_base = Path("checkpoints") / prefix / str(number)
    if settings.landing_mode == "local":
        paths = StepPaths(f"kloudkart_{prefix}{number}", host_base, host_base / "l", f"/tmp/{prefix}/{number}/l", f"/tmp/{prefix}/{number}")
        run("docker", "compose", "exec", "-T", SPARK_SERVICE, "mkdir", "-p", paths.container_landing)
    else:
        paths = StepPaths(f"kloudkart_{prefix}{number}", host_base, host_base / "l",
                          f"/opt/kloudkart/checkpoints/{prefix}/{number}/l", f"/opt/kloudkart/checkpoints/{prefix}/{number}")
        paths.host_landing.mkdir(parents=True, exist_ok=True)
    psql(f"CREATE DATABASE {paths.database}", "postgres")
    return paths


def read_job_log(settings: Settings, paths: StepPaths) -> str:
    if settings.landing_mode == "local":
        return run_quietly("docker", "compose", "exec", "-T", SPARK_SERVICE, "cat", paths.job_log)
    host_log = paths.host_base / "job.log"
    return host_log.read_text(encoding="utf-8", errors="replace") if host_log.exists() else ""


def start_job(settings: Settings, paths: StepPaths) -> None:
    environment = ["-e", f"PGDATABASE={paths.database}", "-e", f"LANDING_DIR={paths.container_landing}",
                   "-e", f"CHECKPOINT_DIR={paths.container_checkpoint}", "-e", f"POLL_SECONDS={settings.poll_seconds}"]
    job_command = ("spark-submit /opt/kloudkart/jobs/stream_events.py" if settings.engine == "spark"
                   else "python3 /opt/kloudkart/jobs/baseline_poller.py")
    run("docker", "compose", "exec", "-d", *environment, SPARK_SERVICE, "sh", "-c", f"{job_command} >> {paths.job_log} 2>&1")
    for _ in range(60):
        if re.search(r"stream started|poller started", read_job_log(settings, paths)):
            return
        time.sleep(2)
    raise ProjectError("the job did not start within two minutes")


def run_generator(settings: Settings, paths: StepPaths, number: int, rate: float) -> GeneratorRun:
    manifest = settings.evidence_dir / f"truth_{number}.json"
    if settings.landing_mode == "local":
        command = ["docker", "compose", "exec", "-T", SPARK_SERVICE, "python3", "/opt/kloudkart/event_generator.py",
                   "--cohort", "cohort_1", "--out", paths.container_landing, "--minutes", str(settings.minutes),
                   "--emit-truth", f"{paths.container_checkpoint}/truth.json"]
    else:
        command = [sys.executable, "event_generator.py", "--cohort", "cohort_1", "--out", str(paths.host_landing),
                   "--minutes", str(settings.minutes), "--emit-truth", str(manifest)]
    if rate:
        command += ["--rate", str(rate)]
    started = time.time()
    generator = subprocess.run(command, capture_output=True, text=True)
    ended = time.time()
    (settings.evidence_dir / f"generator_{number}.log").write_text(generator.stdout[-4000:] + generator.stderr[-2000:], encoding="utf-8")
    files = int(re.search(r"(\d+) file\(s\)", generator.stdout).group(1))
    rows = int(re.search(r"(\d+) row\(s\) written", generator.stdout).group(1))
    achieved = re.search(r"achieved ([\d,]+) events/s", generator.stdout)
    return GeneratorRun(files, rows, float(achieved.group(1).replace(",", "")) if achieved else rows / max(ended - started, 1e-9),
                        started, ended)


def wait_for_drain(settings: Settings, database: str, files_written: int, generator_ended: float) -> tuple[bool, float | None]:
    """Wait until the job has read every file the generator wrote; return (drained, seconds after the generator stopped)."""
    while time.time() - generator_ended < settings.drain_timeout:
        if int(psql("SELECT coalesce(sum(files), 0) FROM ingest_batches", database)) >= files_written:
            return True, time.time() - generator_ended
        time.sleep(3)
    return False, None


def batch_latencies(settings: Settings, database: str, generator_started: float) -> tuple[list[float], list[float]]:
    """Landed-to-queryable seconds per batch: all of them, and those committed after the warm-up."""
    rows = [line.split("|") for line in psql(
        "SELECT batch_id, files, rows_read, extract(epoch FROM committed_at - oldest_landed_at), "
        "extract(epoch FROM committed_at) FROM ingest_batches ORDER BY batch_id", database).splitlines() if line]
    everything = [float(row[3]) for row in rows if row[3]]
    steady = [float(row[3]) for row in rows if row[3] and float(row[4]) >= generator_started + settings.warmup_seconds]
    return everything, steady


def reconcile_step(settings: Settings, paths: StepPaths, number: int, container: str) -> subprocess.CompletedProcess:
    """Reconcile the step's feed from the host with the same script as every other run."""
    manifest = settings.evidence_dir / f"truth_{number}.json"
    host_landing = paths.host_landing
    if settings.landing_mode == "local":
        copy_target = Path("checkpoints/lc") / f"{settings.prefix}{number}"
        copy_target.mkdir(parents=True, exist_ok=True)
        run("docker", "cp", f"{container}:{paths.container_landing}", str(copy_target))
        run("docker", "cp", f"{container}:{paths.container_checkpoint}/truth.json", str(manifest))
        (settings.evidence_dir / f"job_{number}.log").write_text(read_job_log(settings, paths), encoding="utf-8")
        host_landing = copy_target / "l"
    return subprocess.run([sys.executable, "scripts/reconcile.py", "--landing", str(host_landing),
                           "--truth", str(manifest), "--db", paths.database], capture_output=True, text=True)


def run_step(settings: Settings, number: int, rate: float, container: str) -> dict:
    paths = prepare_step(settings, number)
    start_job(settings, paths)
    sampler = StatsSampler(container)
    sampler.start()
    generated = run_generator(settings, paths, number, rate)
    drained, drain_seconds = wait_for_drain(settings, paths.database, generated.files, generated.ended)
    sampler.finished.set()
    run_quietly("docker", "compose", "exec", SPARK_SERVICE, "pkill", "-f",
        "stream_events.py" if settings.engine == "spark" else "baseline_poller.py")
    all_latencies, steady_latencies = batch_latencies(settings, paths.database, generated.started)
    reconciliation = reconcile_step(settings, paths, number, container)
    result = {
        "engine": settings.engine, "landing_mode": settings.landing_mode, "poll_seconds": settings.poll_seconds,
        "step": number, "asked_events_per_s": rate or "normal cadence (~26)",
        "achieved_events_per_s": round(generated.achieved_per_second, 1),
        "minutes": settings.minutes, "files_written": generated.files, "rows_written": generated.rows,
        "all_batches": summarise(all_latencies), f"steady_after_{int(settings.warmup_seconds)}s": summarise(steady_latencies),
        "backlog_drained": drained,
        "seconds_to_drain_after_generator_stops": round(drain_seconds, 1) if drain_seconds is not None else None,
        "spark_cpu_pct_peak_mean": ([round(max(sampler.cpu_percent)), round(statistics.mean(sampler.cpu_percent))]
                                    if sampler.cpu_percent else None),
        "spark_mem_mib_peak": round(max(sampler.memory_mib)) if sampler.memory_mib else None,
        "reconcile_pass": reconciliation.returncode == 0,
        "reconcile_failed_lines": [line for line in reconciliation.stdout.splitlines() if line.startswith("FAIL")],
        "spark_limit": "2 CPUs / 4 GiB (docker compose, SPARK_CPUS=2 SPARK_MEM_LIMIT=4g)",
    }
    (settings.evidence_dir / f"step_{number}.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    return result


def why_broken(result: dict, warmup_seconds: float, asked_rate: float) -> str | None:
    """The reason freshness broke in this step, or None if it held."""
    steady = result[f"steady_after_{int(warmup_seconds)}s"]
    if not result["backlog_drained"]:
        return "backlog did not drain"
    if steady["p95_s"] is not None and steady["p95_s"] > LIMIT_SECONDS:
        return f"steady p95 {steady['p95_s']}s over {LIMIT_SECONDS:.0f}s"
    if asked_rate and result["achieved_events_per_s"] < GENERATOR_SHORTFALL * asked_rate:
        return f"generator reached only {result['achieved_events_per_s']} of {asked_rate} events/s"
    return None


def parse_rates(text: str) -> list[float]:
    """'0,80,160' -> [0.0, 80.0, 160.0]; a bad or negative value is a usage error."""
    try:
        rates = [float(piece) for piece in text.split(",")]
    except ValueError:
        raise argparse.ArgumentTypeError(f"rates must be numbers separated by commas, got {text!r}")
    if not rates or any(rate < 0 for rate in rates):
        raise argparse.ArgumentTypeError("rates must be zero or more events per second")
    return rates


def main() -> int:
    parser = argparse.ArgumentParser(description="Drive the generator at stepped rates and measure freshness.")
    parser.add_argument("--rates", type=parse_rates, default=parse_rates("0,80,160,320,640,1280"),
                        help="comma list of events/s; 0 = normal cadence")
    parser.add_argument("--minutes", type=float, default=3.0)
    parser.add_argument("--warmup", type=float, default=45.0, help="seconds of each step excluded from steady state")
    parser.add_argument("--drain-timeout", type=float, default=420.0)
    parser.add_argument("--extra", type=int, default=1, help="steps to run after the first broken one")
    parser.add_argument("--first-step", type=int, default=1)
    parser.add_argument("--engine", choices=["spark", "poller"], default="spark")
    parser.add_argument("--landing-mode", choices=["bind", "local"], default="local",
                        help="local = container disk, generator inside (default, the shipped setup); "
                             "bind = folder on the Windows shared drive (needs the old .env setting)")
    parser.add_argument("--poll-seconds", default="5", help="poller only: seconds between folder scans")
    parser.add_argument("--out-dir", type=Path, default=None, help="default evidence/production/load[_poller][_local]")
    args = parser.parse_args()
    if args.minutes <= 0 or args.warmup < 0 or args.drain_timeout <= 0 or args.extra < 0:
        parser.error("--minutes and --drain-timeout must be positive, --warmup and --extra not negative")

    folder = {"spark": "load", "poller": "load_poller"}[args.engine] + ("_local" if args.landing_mode == "local" else "")
    settings = Settings(args.engine, args.landing_mode, args.poll_seconds, args.minutes, args.warmup, args.drain_timeout,
                        args.out_dir or Path("evidence/production") / folder)
    settings.evidence_dir.mkdir(parents=True, exist_ok=True)
    container = spark_container()

    steps_left = None          # steps still to run after the first broken one
    for number, rate in enumerate(args.rates, start=args.first_step):
        print(f"step {number}: asking {rate or 'normal cadence'} events/s for {args.minutes:g} min ...", flush=True)
        result = run_step(settings, number, rate, container)
        steady = result[f"steady_after_{int(args.warmup)}s"]
        print(f"  achieved {result['achieved_events_per_s']}/s  steady p50={steady['p50_s']}s p95={steady['p95_s']}s "
              f"worst={steady['worst_s']}s  drain={result['seconds_to_drain_after_generator_stops']}s  "
              f"cpu(peak,mean)={result['spark_cpu_pct_peak_mean']}  reconcile={'PASS' if result['reconcile_pass'] else 'FAIL'}",
              flush=True)
        reason = why_broken(result, args.warmup, rate)
        if reason and steps_left is None:
            steps_left = args.extra
            print(f"  FRESHNESS BROKEN: {reason}", flush=True)
        elif steps_left is not None:
            steps_left -= 1
        if steps_left is not None and steps_left <= 0:
            break
    return 0


if __name__ == "__main__":
    run_main(main)
