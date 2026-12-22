#!/usr/bin/env python3
"""Check the project against the brief's deliverables, the shared templates and basic hygiene.

Usage: python scripts/check_deliverables.py

Prints PASS, FAIL or OPEN per check. FAIL means something the brief requires is missing or
wrong; OPEN means a deliverable that cannot honestly exist yet (it needs an instructor drill)
and is reported, not hidden. Exit code 1 if any FAIL. Read-only. It reads .env only to look
for the password values in other files; it prints file names, never a value.
"""
from __future__ import annotations

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SKIP_FOLDERS = {"landing", "landing_prod", "checkpoints", ".git", "__pycache__", ".vscode"}
TEXT_SUFFIXES = {".md", ".py", ".sql", ".yml", ".yaml", ".sh", ".txt", ".json", ".log", ".csv", ".example", ""}
PRIVATE_NOTES = {"HANDOFF.md"}                 # git-ignored working notes, not deliverables
STARTER_FILES = {"event_generator.py"}         # from the brief's bundle, not edited
MAX_FILE_BYTES = 10_000_000
MAX_MEMO_WORDS = 620                           # about one page
MAX_MODULE_LINES = 400

ADR_HEADINGS = ["- **Status:**", "- **Date:**", "- **Decision owner:**", "## Context", "## Decision",
                "## Alternatives considered", "### Alternative A", "- **How it would work:**",
                "- **Why it is attractive:**", "- **Why rejected", "## Consequences", "- **What this buys:**",
                "- **What this costs:**", "- **What it costs the client if I am wrong:**",
                "- **What would make me revisit this:**", "## What this survives"]
FINDINGS_HEADINGS = ["# Data findings", "## Summary", "## Reconciliation", "| Stage | Rows | Delta | Reason |",
                     "## Findings, ranked by risk", "- **What it is:**", "- **How I detected it:**", "- **Scale:**",
                     "- **Effect on the client's number:**", "- **What I did about it:**", "- **Residual risk:**",
                     "## Looked wrong, is not wrong", "| Apparent problem | Why it looks wrong | Why it is actually fine |",
                     "## Could not verify"]
LATENCY_HEADINGS = ["## Target", "## Method", "## Results", "| Scenario | Runs | Median | p95 | Worst | Target met? |",
                    "## Before / after", "## Caveats", "Hardware", "Reproduce"]
MEMO_HEADINGS = ["# Memo to ", "**From:**", "**Date:**", "**Subject:**", "## What I found", "## What I built",
                 "| What you asked for | Status | Evidence |", "## What I recommend", "## What I could not stand behind"]
IMPROVEMENT_HEADINGS = ["# Improvement beyond the brief:", "## The problem it solves", "## What I built",
                        "## What it is worth to", "## What it cost"]
RUNBOOK_TOPICS = ["Start, stop, check", "Healthy or stuck", "freshness alert fires", "killed mid-batch",
                  "checkpoint cannot absorb", "safe to delete the checkpoint"]
MEMO_BANNED = (r"\b(spark|postgres\w*|docker|kafka|redpanda|mailpit|python|sql|checkpoint|quarantin\w*|idempoten\w*|"
               r"api|cpu|latency|pipeline|adr)\b")
REQUIRED_FILES = ["data_findings.md", "latency_report.md", "runbook.md", "client_memo.md", "improvement.md", "README.md",
                  "jobs/stream_events.py", "jobs/shopper_parse.py", "jobs/freshness_alert.py", "sql/001_schema.sql",
                  "sql/002_refresh_scoreboard.sql", "sql/003_live_conversion.sql", "docker-compose.yml", ".env.example",
                  "scripts/load_test.py", "scripts/reconcile.py", "scripts/status.py"]
REQUIRED_EVIDENCE = [("evidence/production/alert_demo.txt", "the alert shown firing and clearing"),
                     ("evidence/production/replay_proof.txt", "the re-upload shown to change nothing"),
                     ("evidence/production/load_matrix.log", "the load test, step by step"),
                     ("evidence/production/volume_vol1/result.json", "latency on the shipped storage"),
                     ("evidence/production/queue_swap.txt", "the queue swap (stretch)"),
                     ("evidence/production/clean_run/result.json", "the from-scratch run")]

Result = tuple[str, str, str]      # (PASS | FAIL | OPEN, check, detail)


def read(path: Path) -> str:
    return path.read_text(encoding="utf-8", errors="replace")


def read_if_present(relative: str) -> str:
    path = ROOT / relative
    return read(path) if path.exists() else ""


def missing_from(text: str, needles: list[str]) -> list[str]:
    return [needle for needle in needles if needle not in text]


def text_files() -> list[Path]:
    return [path for path in ROOT.rglob("*")
            if path.is_file() and path.suffix.lower() in TEXT_SUFFIXES
            and not any(part in SKIP_FOLDERS for part in path.relative_to(ROOT).parts)]


def verdict(passed: bool | str, name: str, detail: str = "") -> Result:
    return ("PASS" if passed is True else "FAIL" if passed is False else passed, name, detail)


def deliverables_exist() -> list[Result]:
    missing = [name for name in REQUIRED_FILES if not (ROOT / name).exists()]
    missing += [f"decisions/ADR-00{number}" for number in range(1, 8)
                if not list((ROOT / "decisions").glob(f"ADR-00{number}-*.md"))]
    return [verdict(not missing, "every deliverable file exists", ", ".join(missing)), postmortem_result()]


def postmortem_result() -> Result:
    """The post-mortem must describe a real instructor drill; one that says it is a rehearsal stays OPEN."""
    path = ROOT / "postmortem.md"
    if not path.exists():
        return verdict("OPEN", "postmortem.md", "absent: it needs a drill to write about")
    if "self-run rehearsal" in path.read_text(encoding="utf-8").lower():
        return verdict("OPEN", "postmortem.md", "written for a self-run rehearsal; replace it after the instructor's drill")
    return verdict(True, "postmortem.md")


def adr_checks() -> list[Result]:
    results = []
    for adr in sorted((ROOT / "decisions").glob("ADR-*.md")):
        text = read(adr)
        gaps = missing_from(text, ADR_HEADINGS)
        results.append(verdict(not gaps and re.match(r"^# ADR-00\d: ", text.splitlines()[0]) is not None,
                               f"{adr.name} follows the ADR template", ", ".join(gaps)))
    spark_adr = next((read(adr) for adr in (ROOT / "decisions").glob("ADR-003*.md")), "")
    results.append(verdict("Is Spark justified at this volume?" in spark_adr.splitlines()[0] if spark_adr else False,
                           "ADR-003 is titled 'Is Spark justified at this volume?'"))
    results.append(verdict("flip" in spark_adr.lower() and "events/s" in spark_adr and "## Decision" in spark_adr,
                           "ADR-003 gives rates, a verdict and where the answer flips"))
    return results


def document_checks() -> list[Result]:
    findings, latency = read_if_present("data_findings.md"), read_if_present("latency_report.md")
    improvement, runbook = read_if_present("improvement.md"), read_if_present("runbook.md")
    return [
        verdict(not missing_from(findings, FINDINGS_HEADINGS), "data_findings.md follows the template",
                ", ".join(missing_from(findings, FINDINGS_HEADINGS))),
        verdict(len(re.findall(r"^### F-\d\d: .+ — Severity:", findings, re.M)) >= 8,
                "data_findings.md ranks at least 8 findings with a severity",
                f"{len(re.findall(r'^### F-', findings, re.M))} found"),
        verdict(not missing_from(latency, LATENCY_HEADINGS), "latency_report.md follows the measurement template",
                ", ".join(missing_from(latency, LATENCY_HEADINGS))),
        verdict("2 CPUs" in latency and "4 GiB" in latency,
                "latency_report.md states the CPU and memory every number was measured on"),
        verdict(not missing_from(improvement, IMPROVEMENT_HEADINGS), "improvement.md follows the template",
                ", ".join(missing_from(improvement, IMPROVEMENT_HEADINGS))),
        verdict(not missing_from(runbook, RUNBOOK_TOPICS),
                "runbook.md covers start/stop/check, healthy vs stuck, the alert, both drills and when a checkpoint may be deleted",
                ", ".join(missing_from(runbook, RUNBOOK_TOPICS))),
    ]


def memo_checks() -> list[Result]:
    memo = read_if_present("client_memo.md")
    gaps = missing_from(memo, MEMO_HEADINGS)
    words = len(memo.split())
    banned = sorted({word.lower() for word in re.findall(MEMO_BANNED, memo, re.I)})
    results = [verdict(not gaps, "client_memo.md follows the template", ", ".join(gaps)),
               verdict(words <= MAX_MEMO_WORDS, "client_memo.md is about one page", f"{words} words"),
               verdict(not banned, "client_memo.md names no tool and uses no jargon", ", ".join(banned))]
    for phrase, label in (("Re-upload risk", "a yes-or-no on re-upload risk"),
                          ("bigger than you need", "whether the system is the right size"),
                          ("could not stand behind", "what could not be verified")):
        results.append(verdict(phrase.lower() in memo.lower(), f"client_memo.md answers: {label}"))
    return results


def evidence_checks() -> list[Result]:
    return [verdict((ROOT / path).exists(), f"evidence exists for {label}", path) for path, label in REQUIRED_EVIDENCE]


def password_values() -> set[str]:
    env = ROOT / ".env"
    values = set()
    if env.exists():
        for line in read(env).splitlines():
            match = re.match(r"^(POSTGRES_PASSWORD|PGPASSWORD)=(.*)$", line.strip())
            if match and match.group(2) and not match.group(2).startswith("CHANGE_ME"):
                values.add(match.group(2))
    return values


def security_checks() -> list[Result]:
    secrets = password_values()
    this_script = Path(__file__).name
    leaked = [str(path.relative_to(ROOT)) for path in text_files()
              if path.name not in {".env", this_script}
              and any(secret in read(path) for secret in secrets if len(secret) >= 6)]
    inline_assignment = re.compile(
        r"(?i)\b(password|passwd|pwd)\b\s*[:=]\s*['\"]?(?!\$\{|\$|os\.environ|<|your|CHANGE_ME|\s|['\"]?$)[A-Za-z0-9_!@#%^&*-]{6,}")
    inline = [str(path.relative_to(ROOT)) for path in text_files()
              if path.suffix in {".py", ".yml", ".sql", ".sh", ".md"} and path.name != this_script
              and inline_assignment.search(read(path))]
    gitignore = read_if_present(".gitignore").splitlines()
    return [verdict(not leaked and bool(secrets), "no password value appears in any file other than .env",
                    ("files: " + ", ".join(leaked)) if leaked
                    else ("" if secrets else ".env has no password to check against")),
            verdict(not inline, "no inline password assignment in code, config or documents", ", ".join(inline)),
            verdict(".env" in gitignore and "HANDOFF.md" in gitignore, ".gitignore keeps .env and HANDOFF.md out of git"),
            verdict(not (ROOT / "AI-USAGE.md").exists(), "no AI-USAGE.md (you asked for none)")]


def configuration_checks() -> list[Result]:
    compose, example = read_if_present("docker-compose.yml"), read_if_present(".env.example")
    return [verdict("${SPARK_CPUS:-2}" in compose and "${SPARK_MEM_LIMIT:-4g}" in compose,
                    "the Spark container is still pinned to 2 CPUs and 4 GB"),
            verdict("SPARK_CPUS=2" in example and "SPARK_MEM_LIMIT=4g" in example, ".env.example keeps the pinned limits")]


def consistency_checks() -> list[Result]:
    """Documents must not cite a file or link that does not exist."""
    path_pattern = re.compile(r"(?<![\w./-])((?:evidence|scripts|jobs|sql|decisions|tests)/[\w./*-]*[\w/*])")
    broken = []
    documents = [path for path in text_files() if path.suffix == ".md" and path.name not in PRIVATE_NOTES
                 and path.relative_to(ROOT).parts[0] != "evidence"]
    for document in documents:
        text = read(document)
        for match in path_pattern.finditer(text):
            reference = match.group(1).rstrip(".,;:)")
            found = any(ROOT.glob(reference)) if "*" in reference else (ROOT / reference).exists()
            if not found and "<" not in reference and not reference.endswith("_N.json") and "NAME" not in reference:
                broken.append(f"{document.name} -> {reference}")
        for match in re.finditer(r"\]\(([^)#]+)\)", text):
            target = match.group(1)
            if not target.startswith(("http", "mailto")) and not (document.parent / target).exists():
                broken.append(f"{document.name} -> link {target}")
    return [verdict(not broken, "every file path and link the documents cite exists", "; ".join(sorted(set(broken))[:12]))]


def is_untidy(text: str) -> bool:
    """Trailing spaces, three or more blank lines in a row (PEP 8 allows two between functions), or a missing or doubled final newline."""
    return bool(re.search(r"[ \t]+$", text, re.M) or "\n\n\n\n" in text or (text and not text.endswith("\n"))
                or text.endswith("\n\n"))


def hygiene_checks() -> list[Result]:
    files = text_files()
    this_script = Path(__file__).name
    machine_paths = [str(path.relative_to(ROOT)) for path in files
                     if path.name not in PRIVATE_NOTES | {this_script} and re.search(r"C:\\\\?Users|/Users/\w+|/home/\w+", read(path))]
    untidy = [str(path.relative_to(ROOT)) for path in files
              if path.suffix in {".py", ".sql", ".md", ".yml", ".sh"} and path.name not in STARTER_FILES | PRIVATE_NOTES
              and path.relative_to(ROOT).parts[0] != "evidence" and is_untidy(read(path))]
    too_big = [str(path.relative_to(ROOT)) for path in files if path.stat().st_size > MAX_FILE_BYTES]
    longest = max(((len(read(module).splitlines()), module.name) for module in (ROOT / "jobs").glob("*.py")),
                  default=(0, ""))
    return [verdict(not machine_paths, "no committed file names a local machine path", ", ".join(machine_paths)),
            verdict(not untidy, "no trailing spaces, doubled blank lines or missing final newline in code and docs",
                    ", ".join(untidy)),
            verdict(not too_big, "no tracked text file over 10 MB", ", ".join(too_big)),
            verdict(longest[0] <= MAX_MODULE_LINES, "no job module is a giant file", f"longest: {longest[1]} {longest[0]} lines")]


def main() -> int:
    results: list[Result] = []
    for group in (deliverables_exist, adr_checks, document_checks, memo_checks, evidence_checks, security_checks,
                  configuration_checks, consistency_checks, hygiene_checks):
        results += group()
    width = max(len(name) for _, name, _ in results)
    for status, name, detail in results:
        print(f"{status:<5} {name:<{width}}  {detail}")
    failures = sum(1 for status, _, _ in results if status == "FAIL")
    passes = sum(1 for status, _, _ in results if status == "PASS")
    opens = sum(1 for status, _, _ in results if status == "OPEN")
    print(f"\n{passes} pass, {failures} fail, {opens} open")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
