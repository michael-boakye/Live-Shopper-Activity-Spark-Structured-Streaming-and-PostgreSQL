#!/usr/bin/env python3
"""Publish every line of every file in a folder to a topic, in the layout the generator's
--sink kafka uses (one message per CSV line, key = session_id, header batch_file = the file
name, no header line). It lets the SAME feed be read from a folder and from a topic, so the
two runs can be compared row for row (ADR-007).

Usage: python scripts/publish_folder_to_topic.py --folder ./landing --topic shopper-events \
           --bootstrap localhost:19092
Needs: pip install kafka-python==3.0.11   (run it without -I so the installed package is visible)
"""
import argparse
import csv
from pathlib import Path

from kafka import KafkaProducer

HEADER_PREFIX = "event_id,"
SESSION_FIELD = 2


def main() -> None:
    parser = argparse.ArgumentParser(description="Publish a folder of feed files to a topic, one message per line.")
    parser.add_argument("--folder", type=Path, required=True, help="folder holding events_*.csv files")
    parser.add_argument("--topic", default="shopper-events")
    parser.add_argument("--bootstrap", default="localhost:19092", help="the broker's address from this machine")
    args = parser.parse_args()
    if not args.folder.is_dir():
        parser.error(f"--folder {args.folder} is not a folder")
    producer = KafkaProducer(bootstrap_servers=args.bootstrap)
    sent = 0
    for file in sorted(args.folder.glob("events_*.csv")):
        for line in file.read_text(encoding="utf-8-sig").splitlines():
            if not line.strip() or line.startswith(HEADER_PREFIX):
                continue
            fields = next(csv.reader([line]), [])
            key = fields[SESSION_FIELD].encode() if len(fields) > SESSION_FIELD and fields[SESSION_FIELD] else None
            producer.send(args.topic, key=key, value=line.encode("utf-8"), headers=[("batch_file", file.name.encode())])
            sent += 1
    producer.flush()
    print(f"published {sent} messages from {args.folder} to {args.topic}")


if __name__ == "__main__":
    main()
