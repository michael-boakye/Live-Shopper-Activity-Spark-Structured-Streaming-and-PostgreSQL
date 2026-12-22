#!/usr/bin/env python3
"""Load test: drive the generator at stepped rates and measure freshness.

Usage (project folder, Docker running, production job STOPPED so it does not share
the Spark container's CPUs):

    python scripts/load_test.py --rates 0,80,160,320,640,1280 --minutes 3

A rate of 0 means the feed's normal cadence (a file about every 3 s, ~26 events/s).
Any other rate is passed to the generator as --rate. Each step uses its own database
(kloudkart_ld<N>), landing folder and checkpoint under ./checkpoints/ld/<N>, so steps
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
from pathlib import Path

SPARK_SVC = "spark"
SPARK_CTR = "liveshopperactivitysparkstructuredstreamingandpostgresql-spark-1"
DB_CTR = "kloudkart_analytics"
OUT = Path("evidence/production/load")
LIMIT_S = 30.0


def sh(*cmd: str, check: bool = True) -> str:
    r = subprocess.run(list(cmd), capture_output=True, text=True)
    if check and r.returncode:
        raise RuntimeError(f"{' '.join(cmd[:4])}... failed: {r.stderr.strip()[:300]}")
    return r.stdout.strip()


def psql(db: str, sql: str) -> str:
    return sh("docker", "exec", DB_CTR, "sh", "-c",
              'psql -U "$POSTGRES_USER" -d "$0" -At -F "|" -c "$1"', db, sql)


def pct(values: list[float], p: float) -> float | None:
    if not values:
        return None
    v = sorted(values)
    k = (len(v) - 1) * p
    lo, hi = int(k), min(int(k) + 1, len(v) - 1)
    return round(v[lo] + (v[hi] - v[lo]) * (k - lo), 1)


def summarise(lat: list[float]) -> dict:
    return {"batches": len(lat), "p50_s": pct(lat, 0.5), "p95_s": pct(lat, 0.95),
            "worst_s": round(max(lat), 1) if lat else None,
            "batches_over_30s": sum(1 for x in lat if x > LIMIT_S)}


class StatsSampler(threading.Thread):
    """Samples the Spark container's CPU% and memory every 5 s (200% = both cores)."""

    def __init__(self) -> None:
        super().__init__(daemon=True)
        self.cpu: list[float] = []
        self.mem_mib: list[float] = []
        self.stop = threading.Event()

    def run(self) -> None:
        while not self.stop.is_set():
            out = sh("docker", "stats", "--no-stream", "--format", "{{.CPUPerc}}|{{.MemUsage}}",
                     SPARK_CTR, check=False)
            m = re.match(r"([\d.]+)%\|([\d.]+)(MiB|GiB)", out)
            if m:
                self.cpu.append(float(m.group(1)))
                self.mem_mib.append(float(m.group(2)) * (1024 if m.group(3) == "GiB" else 1))
            self.stop.wait(5)


def run_step(n: int, rate: float, minutes: float, warmup: float, drain_timeout: float) -> dict:
    db = f"kloudkart_ld{n}"
    base_host = Path("checkpoints/ld") / str(n)
    landing_host = base_host / "l"
    landing_ctr = f"/opt/kloudkart/checkpoints/ld/{n}/l"
    ckpt_ctr = f"/opt/kloudkart/checkpoints/ld/{n}"
    landing_host.mkdir(parents=True, exist_ok=True)
    psql("postgres", f"CREATE DATABASE {db}")

    log = f"/opt/kloudkart/checkpoints/ld/{n}/job.log"
    env = ["-e", f"PGDATABASE={db}", "-e", f"LANDING_DIR={landing_ctr}", "-e", f"CHECKPOINT_DIR={ckpt_ctr}"]
    sh("docker", "compose", "exec", "-d", *env, SPARK_SVC, "sh", "-c",
       f"spark-submit /opt/kloudkart/jobs/stream_events.py >> {log} 2>&1")
    job_log = base_host / "job.log"
    for _ in range(60):
        if job_log.exists() and "stream started" in job_log.read_text(errors="replace"):
            break
        time.sleep(2)
    else:
        raise RuntimeError("job did not start")

    sampler = StatsSampler()
    sampler.start()
    gen = ["python", "event_generator.py", "--cohort", "cohort_1", "--out", str(landing_host),
           "--minutes", str(minutes), "--emit-truth", str(OUT / f"truth_{n}.json")]
    if rate:
        gen += ["--rate", str(rate)]
    t_gen = time.time()
    g = subprocess.run(gen, capture_output=True, text=True)
    t_gen_end = time.time()
    (OUT / f"generator_{n}.log").write_text(g.stdout[-4000:] + g.stderr[-2000:])
    achieved = None
    m = re.search(r"achieved ([\d,]+) events/s", g.stdout)
    files_gen = int(re.search(r"(\d+) file\(s\)", g.stdout).group(1))
    rows_gen = int(re.search(r"(\d+) row\(s\) written", g.stdout).group(1))
    achieved = float(m.group(1).replace(",", "")) if m else rows_gen / max(t_gen_end - t_gen, 1e-9)

    drained, t_drain = False, None
    while time.time() - t_gen_end < drain_timeout:
        done = psql(db, "SELECT coalesce(sum(files),0) FROM ingest_batches")
        if int(done) >= files_gen:
            drained, t_drain = True, time.time() - t_gen_end
            break
        time.sleep(3)
    sampler.stop.set()
    sh("docker", "compose", "exec", SPARK_SVC, "pkill", "-f", "stream_events.py", check=False)

    rows = psql(db, "SELECT batch_id, files, rows_read, "
                    "extract(epoch FROM committed_at - oldest_landed_at), extract(epoch FROM committed_at) "
                    "FROM ingest_batches ORDER BY batch_id").splitlines()
    parsed = [r.split("|") for r in rows if r]
    all_lat = [float(r[3]) for r in parsed if r[3]]
    steady = [float(r[3]) for r in parsed if r[3] and float(r[4]) >= t_gen + warmup]
    rec = subprocess.run([sys.executable, "-I", "scripts/reconcile.py", "--landing", str(landing_host),
                          "--truth", str(OUT / f"truth_{n}.json"), "--db", db], capture_output=True, text=True)
    res = {
        "step": n, "asked_events_per_s": rate or "normal cadence (~26)", "achieved_events_per_s": round(achieved, 1),
        "minutes": minutes, "files_written": files_gen, "rows_written": rows_gen,
        "all_batches": summarise(all_lat), f"steady_after_{int(warmup)}s": summarise(steady),
        "backlog_drained": drained, "seconds_to_drain_after_generator_stops": round(t_drain, 1) if t_drain is not None else None,
        "spark_cpu_pct_peak_mean": [round(max(sampler.cpu), 0), round(statistics.mean(sampler.cpu), 0)] if sampler.cpu else None,
        "spark_mem_mib_peak": round(max(sampler.mem_mib), 0) if sampler.mem_mib else None,
        "reconcile_pass": rec.returncode == 0,
        "reconcile_failed_lines": [l for l in rec.stdout.splitlines() if l.startswith("FAIL")],
        "spark_limit": "2 CPUs / 4 GiB (docker compose, SPARK_CPUS=2 SPARK_MEM_LIMIT=4g)",
    }
    (OUT / f"step_{n}.json").write_text(json.dumps(res, indent=2))
    return res


def broken(res: dict, warmup: float, asked: float) -> str | None:
    steady = res[f"steady_after_{int(warmup)}s"]
    if not res["backlog_drained"]:
        return "backlog did not drain"
    if steady["p95_s"] is not None and steady["p95_s"] > LIMIT_S:
        return f"steady p95 {steady['p95_s']}s over {LIMIT_S:.0f}s"
    if asked and res["achieved_events_per_s"] < 0.9 * asked:
        return f"generator reached only {res['achieved_events_per_s']} of {asked} events/s"
    return None


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--rates", default="0,80,160,320,640,1280", help="comma list of events/s; 0 = normal cadence")
    ap.add_argument("--minutes", type=float, default=3.0)
    ap.add_argument("--warmup", type=float, default=45.0, help="seconds of each step excluded from steady state")
    ap.add_argument("--drain-timeout", type=float, default=420.0)
    ap.add_argument("--extra", type=int, default=1, help="steps to run after the first broken one")
    ap.add_argument("--first-step", type=int, default=1)
    a = ap.parse_args()
    OUT.mkdir(parents=True, exist_ok=True)
    remaining = None            # steps still to run after the first broken one
    for i, r in enumerate([float(x) for x in a.rates.split(",")], start=a.first_step):
        print(f"step {i}: asking {r or 'normal cadence'} events/s for {a.minutes:g} min ...", flush=True)
        res = run_step(i, r, a.minutes, a.warmup, a.drain_timeout)
        st = res[f"steady_after_{int(a.warmup)}s"]
        print(f"  achieved {res['achieved_events_per_s']}/s  steady p50={st['p50_s']}s p95={st['p95_s']}s "
              f"worst={st['worst_s']}s  drain={res['seconds_to_drain_after_generator_stops']}s  "
              f"cpu(peak,mean)={res['spark_cpu_pct_peak_mean']}  reconcile={'PASS' if res['reconcile_pass'] else 'FAIL'}",
              flush=True)
        why = broken(res, a.warmup, r)
        if why and remaining is None:
            remaining = a.extra
            print(f"  FRESHNESS BROKEN: {why}", flush=True)
        elif remaining is not None:
            remaining -= 1
        if remaining is not None and remaining <= 0:
            break
    return 0


if __name__ == "__main__":
    sys.exit(main())
