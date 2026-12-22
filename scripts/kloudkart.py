"""Helpers shared by the project's command-line scripts.

Run the scripts from the project folder as `python scripts/<name>.py` (not `python -I`, which
hides this module). Nothing here reads .env or prints a password: the database login is the
one the database container already holds.
"""
from __future__ import annotations

import os
import subprocess
import sys

DB_CONTAINER = os.environ.get("KLOUDKART_DB_CONTAINER", "kloudkart_analytics")   # container_name in docker-compose.yml
SPARK_SERVICE = "spark"                # the compose service; its container name depends on the folder name


class ProjectError(RuntimeError):
    """The environment is not as a script needs it: Docker is down, a container is missing, a command failed."""


def run(*command: str, timeout: float | None = None, stdin: str | None = None) -> str:
    """Run a command (optionally feeding it `stdin`) and return its standard output without the trailing
    newline; raise ProjectError if it fails."""
    result = subprocess.run(list(command), capture_output=True, text=True, timeout=timeout, input=stdin)
    if result.returncode:
        detail = (result.stderr or result.stdout).strip()[:400]
        raise ProjectError(f"`{' '.join(command[:4])}` failed with exit code {result.returncode}: {detail}")
    return result.stdout.strip()


def run_quietly(*command: str, timeout: float | None = None) -> str:
    """Like run(), but a failing command gives its standard output (often empty) instead of an error.
    For probes where "not there yet" is an answer, such as waiting for a log line."""
    return subprocess.run(list(command), capture_output=True, text=True, timeout=timeout).stdout.strip()


def spark_container() -> str:
    """The id of the running Spark container, found through compose so no generated name is hard-coded."""
    container_id = run_quietly("docker", "compose", "ps", "-q", SPARK_SERVICE)
    if not container_id:
        raise ProjectError("the Spark container is not running: from the project folder run `docker compose up -d`")
    return container_id.splitlines()[0]


def psql(sql: str, database: str | None = None) -> str:
    """Run SQL in the database container: one line per row, columns joined by '|'.

    The SQL goes in on standard input, so it can hold several statements and needs no quoting.
    database=None means the production database; a name selects another one on the same server."""
    command = ["docker", "exec", "-i"]
    if database:
        command += ["-e", f"KLOUDKART_DATABASE={database}"]
    command += [DB_CONTAINER, "sh", "-c",
                'psql -U "$POSTGRES_USER" -d "${KLOUDKART_DATABASE:-$POSTGRES_DB}" -v ON_ERROR_STOP=1 -q -At -F "|"']
    return run(*command, stdin=sql)


def run_main(main) -> None:
    """Call main() and exit with its code; report a ProjectError as one line on stderr, not a traceback."""
    try:
        sys.exit(main())
    except ProjectError as error:
        print(f"error: {error}", file=sys.stderr)
        sys.exit(2)
