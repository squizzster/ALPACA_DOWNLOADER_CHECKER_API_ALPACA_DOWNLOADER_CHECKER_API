"""Plan maximum-coverage dated cohorts and execute adaptive HTTP range seeks."""

import argparse
import fcntl
import json
import re
import sqlite3
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path

from incremental_plan import CARRY_POLICY_VERSION, ensure_incremental_plan
from lookup import ROOT, VERSION, atomic_json, local_path
from meta_plan import digest, export_selector
from observation_store import ObservationStore
from seek_execute import execute
from super_plan import PLAN_VERSION, ensure_plan


def clear_response_caches(root=ROOT):
    """Explicit fresh-run operation: remove only response MD5 entries."""
    removed = {}
    for name in ("http_cache", "result_cache"):
        directory = Path(root) / name
        count = 0
        if directory.exists():
            for path in directory.iterdir():
                if re.fullmatch(r"[0-9a-f]{32}\.json", path.name):
                    path.unlink()
                    count += 1
        removed[name] = count
    return removed


def require_complete_sql_projection(summary, imported):
    expected = summary["completed_ranges"]
    if (
        imported["source_items"] != expected
        or imported["range_links"] != expected
        or imported["distinct_range_links"] != expected
        or imported["unlinked_items"] != 0
    ):
        raise ValueError("completed range results do not have exact SQLite lineage coverage")


def select_resumed_plan(output, manifest, job_size, *, fresh):
    with closing(sqlite3.connect(f"{(output / 'state.sqlite3').as_uri()}?mode=ro", uri=True)) as db:
        row = db.execute("SELECT value FROM metadata WHERE key='plan_id'").fetchone()
    if row is None:
        raise ValueError("resume requires a recorded plan identity")
    for version, carry_version in ((PLAN_VERSION, CARRY_POLICY_VERSION), (2, 1)):
        selector = {"manifest": manifest, "plan_version": version, "job_size": job_size}
        base_path = ROOT / "plans" / ("super_" + digest(selector) + ".json")
        try:
            base = json.loads(base_path.read_text())
        except FileNotFoundError:
            continue
        if base.get("selector") != selector or base.get("plan", {}).get("version") != version:
            raise ValueError("incompatible completed base plan")
        if fresh:
            handoff, path = base, base_path
        else:
            binding = {
                "base_plan_id": base["plan_id"],
                "carry_policy_version": carry_version,
                "database": str(ROOT / "state" / "cik_observations.sqlite3"),
            }
            path = ROOT / "plans" / ("incremental_" + digest(binding) + ".json")
            try:
                handoff = json.loads(path.read_text())
            except FileNotFoundError:
                continue
            if handoff.get("incremental_selector") != binding or handoff.get("selector") != selector:
                raise ValueError("incompatible completed incremental plan")
        if handoff.get("plan_id") == row[0]:
            return handoff, path, base_path
    raise ValueError("resume cannot find the applicable completed plan")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--meta-export", required=True)
    parser.add_argument("--job-size", type=int, default=400)
    parser.add_argument("--adopt-historical-plan")
    parser.add_argument("--adopt-active-selection")
    parser.add_argument("--plan-only", action="store_true")
    parser.add_argument(
        "--fresh", action="store_true", help="clear raw/interpreted response caches and use a new run"
    )
    parser.add_argument("--baseline-active", help="completed active results.json for comparison only")
    parser.add_argument("--baseline-historical", help="saved historical results.json for comparison only")
    parser.add_argument("--resume-run", help="resume one selected run directory without cache clearing")
    parser.add_argument("--version", action="version", version=str(VERSION))
    args = parser.parse_args(argv)
    try:
        if args.fresh and (args.resume_run or args.plan_only):
            raise ValueError("--fresh cannot combine with --resume-run or --plan-only")
        with (ROOT / ".run.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            manifest_path, manifest = export_selector(args.meta_export)
            if args.resume_run:
                output = local_path(args.resume_run)
                if output.parent != ROOT / "runs" or not output.is_dir():
                    raise ValueError("resume requires an existing selected runs/ directory")
                fresh_marker = output / "fresh.json"
                resume_fresh = fresh_marker.exists()
                handoff, path, base_path = select_resumed_plan(
                    output, manifest, args.job_size, fresh=resume_fresh
                )
                if resume_fresh and json.loads(fresh_marker.read_text()).get("plan_id") != handoff["plan_id"]:
                    raise ValueError("fresh run does not apply to the selected metadata plan")
                base_reused = reused = True
                carry_reused = None if resume_fresh else True
            else:
                base_handoff, base_path, base_reused = ensure_plan(
                    manifest_path,
                    manifest,
                    job_size=args.job_size,
                    historical_plan=local_path(args.adopt_historical_plan)
                    if args.adopt_historical_plan
                    else None,
                    active_selection=local_path(args.adopt_active_selection)
                    if args.adopt_active_selection
                    else None,
                )
                if args.fresh:
                    handoff, path, reused = base_handoff, base_path, base_reused
                    carry_reused = None
                else:
                    handoff, path, carry_reused = ensure_incremental_plan(
                        base_handoff,
                        database=ROOT / "state" / "cik_observations.sqlite3",
                        root=ROOT,
                    )
                    reused = carry_reused
            plan = handoff["plan"]
            print(
                json.dumps(
                    {
                        "event": "super_plan",
                        "plan_id": handoff["plan_id"],
                        "plan": str(path),
                        "plan_reused": reused,
                        "base_plan": str(base_path),
                        "base_plan_reused": base_reused,
                        "carry_selection_reused": carry_reused,
                        "ranges": len(plan["ranges"]),
                        "carried_ranges": plan.get("carried_range_count", 0),
                        "http_selected_ranges": plan.get("http_selected_range_count", len(plan["ranges"])),
                        "date_cohorts": len(plan["batches"]),
                        "job_lots": sum(len(row["job_lots"]) for row in plan["batches"]),
                        "first_cohorts": [
                            {
                                "date": row["query_date"],
                                "tickers": len(row["tickers"]),
                                "ranges": len(row["range_ids"]),
                            }
                            for row in plan["batches"][:4]
                        ],
                        "http_requests": "determined by response pages and remaining tickers",
                    }
                ),
                flush=True,
            )
            if args.plan_only:
                return 0
            if args.fresh:
                stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S.%fZ")
                output = ROOT / "runs" / ("fresh_" + stamp)
                output.mkdir(parents=True, exist_ok=False)
            elif not args.resume_run:
                output = ROOT / "runs" / ("seek_" + handoff["plan_id"])
            baseline_path = output / "baseline.json"
            if baseline_path.exists():
                baseline = json.loads(baseline_path.read_text())
            else:
                baseline = {}
                for name in ("active", "historical"):
                    value = getattr(args, "baseline_" + name)
                    if value:
                        baseline[name] = json.loads(local_path(value).read_text())
                if baseline:
                    atomic_json(baseline_path, baseline)
            if args.fresh:
                # Comparison inputs publish before the explicitly requested cache reset.
                removed = clear_response_caches()
                atomic_json(output / "fresh.json", {"plan_id": handoff["plan_id"], "removed": removed})
                print(
                    json.dumps(
                        {
                            "event": "fresh_start",
                            "output": str(output),
                            "removed": removed,
                            "comparison_baseline_preserved": bool(baseline),
                        }
                    ),
                    flush=True,
                )
            summary, output = execute(handoff, output=output, baseline=baseline or None)
            if summary["complete"] and not summary["failure"]:
                with ObservationStore(ROOT / "state" / "cik_observations.sqlite3") as store:
                    imported = store.import_run(output, manifest_path, plan_handoff=path)
                require_complete_sql_projection(summary, imported)
                print(
                    json.dumps(
                        {
                            "event": "observation_store",
                            "database": str(ROOT / "state" / "cik_observations.sqlite3"),
                            "import_reused": imported["import_reused"],
                            "observations": imported["distinct_observations"],
                            "range_links": imported["distinct_range_links"],
                            "metadata_export": imported["metadata_export"],
                        }
                    ),
                    flush=True,
                )
            print(json.dumps({"event": "finished", "output": str(output), **summary}), flush=True)
            return 130 if summary["interrupted"] else 0 if summary["complete"] and not summary["failure"] else 1
    except KeyboardInterrupt:
        print("Interrupted; completed responses and run transactions are retained.")
        return 130
    except (OSError, ValueError, KeyError, TypeError, sqlite3.Error) as error:
        print(f"Maximum-coverage lookup failed: {error}")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
