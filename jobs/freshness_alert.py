"""Freshness alert: tells a person when shopper data stops being fresh.

Runs as its own container (compose profile `alerts`), separate from the Spark job,
so a hung or dead job cannot silence it. Every check interval it measures freshness
four ways and treats any of them over the limit (30 s) as a breach:

  pending   age of the oldest landed file that no committed batch can contain yet
  in flight age of a batch the job planned but has not finished
  slow      the slowest landed-to-queryable time among batches committed since
            the previous check
  silent    time since the job's heartbeat file was last touched: a job that died shows
            up even when no files are landing (a file that never beat is not a breach)

State machine (decided in step(), tested in tests/test_freshness_alert.py):
  quiet  --breach-->                 FIRING   one email, at once
  FIRING --breach-->                 FIRING   silent; a reminder every 15 min
  FIRING --3 clean checks-->         quiet  one "resolved" email
So a flash sale that hovers around the limit sends one email, not one a minute.

A system that has just been installed has no ledger table yet (the job creates it on its
first start). That is "no batches so far", not a breach: files that then wait more than
the limit are still reported, because they are waiting for a job that is not running.

Errors: only the failures that genuinely mean "cannot see freshness" are turned into a
breach (database unreachable, landing folder unreadable), and each is logged to stderr with
its full message. Anything else is a bug and stops the process with its traceback; the
container's restart policy brings it back.

Needs only the PG* variables (from .env via compose) and the SMTP host of the mail
catcher. Nothing here holds a password.
"""
from __future__ import annotations

import os
import smtplib
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from email.message import EmailMessage
from pathlib import Path

@dataclass(frozen=True)
class Settings:
    """Everything the alert reads from the environment, read once in main()."""
    limit_seconds: float
    check_seconds: float
    clear_after: int
    remind_seconds: float
    smtp_host: str
    smtp_port: int
    mail_from: str
    mail_to: str
    landing: Path
    checkpoint: Path

    @classmethod
    def from_environment(cls) -> "Settings":
        env = os.environ.get
        return cls(
            limit_seconds=float(env("FRESHNESS_LIMIT_SECONDS", "30")),
            check_seconds=float(env("ALERT_CHECK_SECONDS", "10")),
            clear_after=int(env("ALERT_CLEAR_AFTER_CHECKS", "3")),
            remind_seconds=float(env("ALERT_REMIND_SECONDS", "900")),
            smtp_host=env("ALERT_SMTP_HOST", "mailpit"),
            smtp_port=int(env("ALERT_SMTP_PORT", "1025")),
            mail_from=env("ALERT_FROM", "pipeline@kloudkart.local"),
            mail_to=env("ALERT_TO", "oncall-analytics@kloudkart.local"),
            landing=Path(env("LANDING_DIR", "/opt/kloudkart/landing")),
            checkpoint=Path(env("CHECKPOINT_DIR", "/opt/kloudkart/checkpoints")) / "shopper_stream")


@dataclass
class AlertState:
    firing: bool = False
    clean_streak: int = 0
    since: float | None = None          # when the incident began
    last_notice: float | None = None    # when we last emailed about it
    worst: float = 0.0                  # worst lag seen during the incident


def step(settings: Settings, state: AlertState, lag: float, now: float) -> list[str]:
    """Advance the state by one check; return the notices to send ('fire', 'remind', 'clear')."""
    breach = lag > settings.limit_seconds
    notices: list[str] = []
    if breach:
        state.clean_streak = 0
        state.worst = max(state.worst, lag)
        if not state.firing:
            state.firing, state.since, state.last_notice = True, now, now
            notices.append("fire")
        elif now - (state.last_notice or now) >= settings.remind_seconds:
            state.last_notice = now
            notices.append("remind")
    elif state.firing:
        state.clean_streak += 1
        if state.clean_streak >= settings.clear_after:
            notices.append("clear")
    return notices


def reset_after_clear(state: AlertState) -> None:
    state.firing, state.clean_streak, state.since, state.last_notice, state.worst = False, 0, None, None, 0.0


def _newest_number(folder: Path) -> int | None:
    numbers = [int(entry.name) for entry in folder.iterdir() if entry.name.isdigit()] if folder.is_dir() else []
    return max(numbers) if numbers else None


def ledger_is_ready(connection) -> bool:
    """True once the job has created ingest_batches; False on a system that has never run it."""
    return connection.execute("SELECT to_regclass('public.ingest_batches') IS NOT NULL").fetchone()[0]


def landed_file_times(settings: Settings) -> list[float] | None:
    """Modification times of the files waiting in the landing folder, or None if it cannot be read."""
    try:
        return [entry.stat().st_mtime for entry in os.scandir(settings.landing)
                if entry.is_file() and not entry.name.startswith(".")]
    except OSError as error:
        log_error(f"cannot read the landing folder {settings.landing}: {error}")
        return None


def job_silence(settings: Settings, now: float) -> float | None:
    """Seconds since the job last beat, or None if it never has (a system that has not run it yet)."""
    try:
        return now - (settings.checkpoint.parent / "job_heartbeat").stat().st_mtime
    except FileNotFoundError:
        return None


def measure(settings: Settings, connection, since_epoch: float, now: float) -> tuple[float, str]:
    """Return (worst lag in seconds, a plain description of what it is)."""
    parts: list[tuple[float, str]] = []
    ledger_ready = ledger_is_ready(connection)
    last_commit = 0.0
    if ledger_ready:
        newest = connection.execute("SELECT extract(epoch FROM max(committed_at)) FROM ingest_batches").fetchone()[0]
        last_commit = float(newest) if newest is not None else 0.0

    landed = landed_file_times(settings)
    if landed is None:
        parts.append((settings.limit_seconds + 1,
                      f"the alert cannot read the landing folder {settings.landing}"))
    else:
        waiting = [modified for modified in landed if modified > last_commit]
        if waiting:
            age = now - min(waiting)
            parts.append((age, f"{len(waiting)} landed file(s) not yet in the database; "
                               f"the oldest landed {age:.0f}s ago"))

    planned, done = _newest_number(settings.checkpoint / "offsets"), _newest_number(settings.checkpoint / "commits")
    if planned is not None and (done is None or planned > done):
        age = now - (settings.checkpoint / "offsets" / str(planned)).stat().st_mtime
        parts.append((age, f"batch {planned} has been in flight for {age:.0f}s"))

    silent_for = job_silence(settings, now)
    if silent_for is not None and silent_for > settings.limit_seconds:
        parts.append((silent_for, f"the job has not been heard from for {silent_for:.0f}s "
                                  f"(no heartbeat): it is probably not running"))

    if ledger_ready:
        slowest, count = connection.execute(
            "SELECT max(extract(epoch FROM committed_at - oldest_landed_at)), count(*) FROM ingest_batches "
            "WHERE committed_at > to_timestamp(%s) AND oldest_landed_at IS NOT NULL", (since_epoch,)).fetchone()
        if slowest is not None:
            parts.append((float(slowest), f"the slowest of {count} batch(es) committed since the last check "
                                          f"took {float(slowest):.0f}s from landing to queryable"))
    if not parts:
        return 0.0, ("all landed files are in the database" if ledger_ready
                     else "the job has not started yet and nothing is waiting")
    return max(parts)


def stamp(epoch: float) -> str:
    return datetime.fromtimestamp(epoch, timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")


def compose(settings: Settings, kind: str, state: AlertState, lag: float, detail: str, now: float) -> EmailMessage:
    message = EmailMessage()
    message["From"], message["To"] = settings.mail_from, settings.mail_to
    if kind == "clear":
        message["Subject"] = (f"[KloudKart] RESOLVED: shopper data is fresh again "
                              f"(incident lasted {now - state.since:.0f}s)")
        message.set_content(
            f"Shopper data is back within {settings.limit_seconds:.0f} seconds.\n\n"
            f"Incident began: {stamp(state.since)}\nResolved:       {stamp(now)}\n"
            f"Worst delay:    {state.worst:.0f} seconds\n"
            f"Clear for {settings.clear_after} checks in a row ({settings.clear_after * settings.check_seconds:.0f}s).\n\n"
            "Nothing was lost: late files are still added, and re-reading a file changes no counts.\n"
            "Follow-up: note the cause in the incident log; see runbook.md section 3.")
        return message
    heading = "STALE" if kind == "fire" else "STILL STALE"
    message["Subject"] = (f"[KloudKart] ALERT {heading}: shopper data is {lag:.0f}s behind "
                          f"(promise: {settings.limit_seconds:.0f}s)")
    message.set_content(
        f"Shopper activity is not reaching the analytics database within {settings.limit_seconds:.0f} seconds.\n\n"
        f"What we see: {detail}\nWorst delay so far: {max(state.worst, lag):.0f} seconds\n"
        f"Began: {stamp(state.since)}   This notice: {stamp(now)}\n\n"
        "WHO ACTS: the on-call analytics engineer.\n"
        "FIRST STEP (two minutes): from the project folder run\n"
        "    python scripts/status.py\n"
        "  - job NOT RUNNING, or a batch STUCK in flight  -> runbook.md section 5\n"
        "  - job running but LAGGING                      -> runbook.md section 3\n"
        "Do not raise the CPU or memory limits to make the number go away.\n\n"
        "This is one notice for the whole incident. You will not be emailed again for "
        f"{settings.remind_seconds / 60:.0f} minutes, and you will get a RESOLVED email when it is over.")
    return message


def send(settings: Settings, message: EmailMessage) -> bool:
    try:
        with smtplib.SMTP(settings.smtp_host, settings.smtp_port, timeout=10) as server:
            server.send_message(message)
        return True
    except (OSError, smtplib.SMTPException) as error:
        log_error(f"email not sent ({type(error).__name__}: {error}); will retry on the next check")
        return False


def log(text: str) -> None:
    print(f"{stamp(time.time())} freshness_alert {text}", flush=True)


def log_error(text: str) -> None:
    print(f"{stamp(time.time())} freshness_alert ERROR {text}", file=sys.stderr, flush=True)


def main() -> None:
    import psycopg  # imported here so the state machine can be tested without it

    settings = Settings.from_environment()
    state, previous = AlertState(), time.time()
    log(f"started: limit={settings.limit_seconds:.0f}s check every {settings.check_seconds:.0f}s, "
        f"clear after {settings.clear_after} clean checks, reminder every "
        f"{settings.remind_seconds / 60:.0f} min, mail to {settings.mail_to}")
    while True:
        now = time.time()
        try:
            with psycopg.connect(host=os.environ["PGHOST"], port=os.environ["PGPORT"],
                                 dbname=os.environ["PGDATABASE"], user=os.environ["PGUSER"],
                                 password=os.environ["PGPASSWORD"], connect_timeout=5) as connection:
                lag, detail = measure(settings, connection, previous, now)
            previous = now
        except psycopg.OperationalError as error:       # cannot reach or log in to the database
            log_error(f"cannot read the database: {error}")
            lag, detail = settings.limit_seconds + 1, f"the alert cannot reach the database ({error})"
        for kind in step(settings, state, lag, now):
            log(f"{kind.upper()}: lag={lag:.0f}s {detail}")
            if send(settings, compose(settings, kind, state, lag, detail, now)):
                if kind == "clear":
                    reset_after_clear(state)
            elif kind == "fire":
                reset_after_clear(state)           # not delivered: fire again on the next check
            elif kind == "clear":
                state.clean_streak = settings.clear_after - 1   # not delivered: retry on the next clean check
        time.sleep(settings.check_seconds)


if __name__ == "__main__":
    main()
