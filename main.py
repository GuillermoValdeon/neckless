"""python -m dbwork — the CLI over runtime.entry.run.

    python -m dbwork <db_path> <interpretation.json> <csv...> [options]

Config errors (unknown table, bad role, unknown field kind) die at
startup with named exceptions before any data flows. Row problems are
quarantined and summarized, never fatal. Exit code 0 means "the run
committed", not "every row was clean" — read the quarantine for that.
"""
from __future__ import annotations

import argparse
import json
import sys

from entry import run


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="dbwork",
        description="Dependency-aware ingestion into SQLite: interpretation "
                    "file + CSV sources -> plan -> verify -> resolve -> write.",
    )
    parser.add_argument("db_path", help="SQLite database file (schema must exist)")
    parser.add_argument("interpretation",
                        help="interpretation JSON: tables/roles/attribution, "
                             "field kinds, region dialect")
    parser.add_argument("sources", nargs="+", help="CSV files to ingest")
    parser.add_argument("--batch-size", type=int, default=500)
    parser.add_argument("--queue-max", type=int, default=4,
                        help="writer queue depth (backpressure)")
    args = parser.parse_args(argv)

    summary = run(args.db_path, args.interpretation, args.sources,
                  batch_size=args.batch_size, queue_max=args.queue_max)

    print(f"plan {summary.plan_id}: {summary.batches} batch(es), "
          f"{summary.records_seen} records")
    for table in sorted(summary.inserted):
        print(f"  {table}: inserted={summary.inserted[table]} "
              f"updated={summary.updated[table]} "
              f"skipped={summary.skipped[table]}")
    if summary.rejects:
        print("  rejects: " + json.dumps(summary.rejects, sort_keys=True))
        print("  (evidence in pipeline_quarantine)")
    return 0


if __name__ == "__main__":
    sys.exit(main())