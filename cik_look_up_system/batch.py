"""Plan and execute repeatable historical CIK batches from a metadata export."""

import argparse
import fcntl
import json
import sqlite3

from batch_execute import execute
from lookup import ROOT, VERSION, local_path
from meta_plan import ensure_plan, export_selector


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--meta-export", required=True, help="completed manifest.json or its securities.jsonl.gz"
    )
    parser.add_argument("--batch-size", type=int, default=400, help="maximum distinct tickers, 1..400")
    parser.add_argument("--plan-only", action="store_true")
    parser.add_argument("--adopt-plan", help="one-time adoption of completed experimental range windows")
    parser.add_argument(
        "--import-report",
        action="append",
        default=[],
        help="completed historical trial report to carry into execution",
    )
    parser.add_argument("--version", action="version", version=str(VERSION))
    args = parser.parse_args(argv)
    try:
        with (ROOT / ".run.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            manifest_path, manifest = export_selector(args.meta_export)
            handoff, path, cached = ensure_plan(
                manifest_path,
                manifest,
                batch_size=args.batch_size,
                adopt_plan=local_path(args.adopt_plan) if args.adopt_plan else None,
            )
            plan = handoff["plan"]
            print(
                json.dumps(
                    {
                        "event": "plan",
                        "plan_id": handoff["plan_id"],
                        "plan": str(path),
                        "plan_reused": cached,
                        "historical_ranges": len(plan["ranges"]),
                        "batches": len(plan["batches"]),
                        "batch_size": args.batch_size,
                        "maximum_pages": "response-dependent",
                        "metadata_reads": 0 if cached or args.adopt_plan else 1,
                    }
                ),
                flush=True,
            )
            if args.plan_only:
                return 0
            summary, output = execute(
                handoff, imported_reports=[local_path(value) for value in args.import_report]
            )
            print(json.dumps({"event": "finished", "output": str(output), **summary}), flush=True)
            return 130 if summary["interrupted"] else 0 if summary["complete"] and not summary["failure"] else 1
    except KeyboardInterrupt:
        print("Interrupted; completed cache entries and run transactions are retained.")
        return 130
    except (OSError, ValueError, KeyError, TypeError, sqlite3.Error) as error:
        print(f"Batch lookup failed: {error}")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
