#!/usr/bin/env python3
"""Read-only profile of the landing folder: what is in the feed, before any pipeline.

Usage: python scripts/profile_landing.py [--landing ./landing] [--truth FILE] [--out FILE]

Never writes to the landing folder. Output is a JSON summary (for evidence/) plus
a short console report. data_findings.md was started from this profile; the final numbers
come from scripts/findings_numbers.py.
"""
from __future__ import annotations

import argparse
import csv
import io
import json
import re
from collections import Counter, defaultdict
from pathlib import Path

HEADER = ["event_id", "event_time", "session_id", "customer_id", "product_id",
          "category", "event_type", "quantity", "unit_price", "currency",
          "device", "city"]
FILE_NAME_PATTERN = re.compile(r"^events_(\d{6})_(\d{8}T\d{6})\.csv$")   # events_000002_20261221T210144.csv
NUMBER_PATTERN = re.compile(r"^-?\d+(\.\d+)?$")
VOCABULARY_COLUMNS = ("category", "event_type", "currency", "device", "city")
TIMESTAMP_SHAPES = {
    "iso_z": re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?Z$"),
    "iso_offset": re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?[+-]\d{2}:?\d{2}$"),
    "iso_naive": re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?$"),
    "space": re.compile(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(\.\d+)?$"),
    "epoch": re.compile(r"^\d{9,13}(\.\d+)?$"),
}


def timestamp_shape(value: str) -> str:
    for name, pattern in TIMESTAMP_SHAPES.items():
        if pattern.match(value):
            return name
    return "other" if value else "blank"


class FeedTally:
    """Everything counted about the feed, filled in one file at a time."""

    def __init__(self) -> None:
        self.file_names: list[str] = []
        self.bad_names: list[str] = []
        self.sequences: list[int] = []
        self.file_shapes: Counter = Counter()        # header / no header / extra columns / empty
        self.columns_per_row: Counter = Counter()
        self.rows_total = 0
        self.rows_per_file: dict[str, int] = {}
        self.blank_fields: Counter = Counter()
        self.vocabulary = {column: Counter() for column in VOCABULARY_COLUMNS}
        self.timestamp_shapes: Counter = Counter()
        self.quantities: Counter = Counter()
        self.prices: list[str] = []
        self.event_ids: dict[str, list] = defaultdict(list)    # event_id -> [(file, line number)]
        self.files_with_bom: list[str] = []
        self.files_with_crlf: list[str] = []
        self.files_with_blank_lines: list[str] = []

    def add_file(self, path: Path) -> None:
        self.file_names.append(path.name)
        name_match = FILE_NAME_PATTERN.match(path.name)
        if name_match:
            self.sequences.append(int(name_match.group(1)))
        else:
            self.bad_names.append(path.name)
        raw = path.read_bytes()
        if raw.startswith(b"\xef\xbb\xbf"):
            self.files_with_bom.append(path.name)
        if b"\r\n" in raw:
            self.files_with_crlf.append(path.name)
        lines = list(csv.reader(io.StringIO(raw.decode("utf-8-sig", errors="replace"))))
        if not lines:
            self.file_shapes["empty file"] += 1
            self.rows_per_file[path.name] = 0
            return
        first = lines[0]
        has_header = [column.strip().lower() for column in first[:len(HEADER)]] == HEADER
        if has_header:
            extra_columns = first[len(HEADER):]
            self.file_shapes["header" + (f" + extra cols {extra_columns}" if extra_columns else "")] += 1
            body, column_names = lines[1:], first
        else:
            self.file_shapes["no header"] += 1
            body, column_names = lines, HEADER
        row_count = 0
        for line_number, row in enumerate(body, start=2 if has_header else 1):
            if not row:
                self.files_with_blank_lines.append(path.name)
                continue
            row_count += 1
            self.add_row(dict(zip(column_names, row)), len(row), path.name, line_number)
        self.rows_per_file[path.name] = row_count
        self.rows_total += row_count

    def add_row(self, record: dict, field_count: int, file_name: str, line_number: int) -> None:
        self.columns_per_row[field_count] += 1
        for column in HEADER:
            if record.get(column, "").strip() == "":
                self.blank_fields[column] += 1
        for column in VOCABULARY_COLUMNS:
            self.vocabulary[column][record.get(column, "")] += 1
        self.timestamp_shapes[timestamp_shape(record.get("event_time", ""))] += 1
        self.quantities[record.get("quantity", "")] += 1
        self.prices.append(record.get("unit_price", ""))
        self.event_ids[record.get("event_id", "")].append((file_name, line_number))

    def summary(self) -> dict:
        repeated = {event_id: places for event_id, places in self.event_ids.items() if event_id and len(places) > 1}
        within_one_file = sum(1 for places in repeated.values() if len({file for file, _ in places}) == 1)
        sequences = self.sequences
        summary = {
            "files": len(self.file_names),
            "rows_total": self.rows_total,
            "bad_file_names": self.bad_names,
            "seq_min": min(sequences) if sequences else None,
            "seq_max": max(sequences) if sequences else None,
            "seq_gaps": [number for number in range(min(sequences), max(sequences) + 1) if number not in set(sequences)]
            if sequences else [],
            "seq_duplicates": [number for number, count in Counter(sequences).items() if count > 1],
            "file_shapes": dict(self.file_shapes),
            "columns_per_row": dict(self.columns_per_row),
            "files_with_bom": self.files_with_bom,
            "files_with_crlf_count": len(self.files_with_crlf),
            "blank_lines_in": sorted(set(self.files_with_blank_lines)),
            "blank_fields": dict(self.blank_fields),
            "event_id_distinct": len([event_id for event_id in self.event_ids if event_id]),
            "event_id_blank": len(self.event_ids.get("", [])),
            "event_id_duplicated": len(repeated),
            "duplicate_rows_extra": sum(len(places) - 1 for places in repeated.values()),
            "duplicates_within_one_file": within_one_file,
            "duplicates_across_files": len(repeated) - within_one_file,
            "timestamp_shapes": dict(self.timestamp_shapes),
            "quantity_values": dict(self.quantities.most_common(15)),
            "vocab": {column: dict(counts.most_common(40)) for column, counts in self.vocabulary.items()},
            "unit_price_unparseable": [price for price in self.prices if not NUMBER_PATTERN.match(price)][:15],
            "rows_per_file_min_max": [min(self.rows_per_file.values()), max(self.rows_per_file.values())]
            if self.rows_per_file else None,
        }
        numeric_prices = [float(price) for price in self.prices if NUMBER_PATTERN.match(price)]
        if numeric_prices:
            summary["unit_price_min_max"] = [min(numeric_prices), max(numeric_prices)]
            summary["unit_price_nonpositive"] = sum(1 for price in numeric_prices if price <= 0)
        return summary


def profile(landing: Path) -> dict:
    tally = FeedTally()
    for path in sorted(entry for entry in landing.iterdir() if entry.is_file()):
        tally.add_file(path)
    return tally.summary()


def compare_truth(truth_path: Path, landing: Path) -> dict:
    """Compare the folder with the generator's manifest: same files, same row total."""
    manifest = {entry["file"]: entry for entry in json.loads(truth_path.read_text(encoding="utf-8"))["files"]}
    present = {entry.name for entry in landing.iterdir() if entry.is_file()}
    return {
        "truth_files": len(manifest),
        "truth_rows_sum": sum(entry["rows"] for entry in manifest.values()),
        "in_truth_not_landing": sorted(set(manifest) - present)[:20],
        "in_landing_not_truth": sorted(present - set(manifest))[:20],
        "truth_keys_per_file": sorted({key for entry in manifest.values() for key in entry}),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Read-only profile of the landing folder.")
    parser.add_argument("--landing", type=Path, default=Path("./landing"))
    parser.add_argument("--truth", type=Path, help="the generator's --emit-truth manifest")
    parser.add_argument("--out", type=Path, help="write the JSON here as well as printing it")
    args = parser.parse_args()
    if not args.landing.is_dir():
        parser.error(f"--landing {args.landing} is not a folder")
    summary = profile(args.landing)
    if args.truth:
        summary["truth_comparison"] = compare_truth(args.truth, args.landing)
    text = json.dumps(summary, indent=2, ensure_ascii=False)
    if args.out:
        args.out.write_text(text, encoding="utf-8")
    print(text)


if __name__ == "__main__":
    main()
