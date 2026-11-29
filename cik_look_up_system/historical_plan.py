"""Group historical ticker ranges on shared interior market sessions, offline."""

import argparse
import json
from collections import Counter, defaultdict
from pathlib import Path

from lookup import ROOT, SCHEMA_VERSION, VERSION, atomic_json, local_path
from prepare import batches

CALENDAR = ROOT.parent / "libs/common/us_market_hours.json"
GAP = 3


def session_windows(rows, sessions):
    """Project each retained range once, using scheduled exchange sessions."""
    positions = {session: index for index, session in enumerate(sessions)}
    windows = []
    projected = {}
    for row in rows:
        endpoints = row["first_session"], row["last_session"]
        if endpoints not in projected:
            try:
                first, last = (positions[endpoint] for endpoint in endpoints)
            except KeyError as error:
                raise ValueError(f"range endpoint is outside the selected session calendar: {error}") from error
            count = last - first + 1
            if count < 1:
                raise ValueError("range has reversed session endpoints")
            if count >= 2 * GAP + 1:
                lower, upper, rule = first + GAP, last - GAP, "three_session_buffer"
            else:
                lower = upper = first + count // 2
                rule = "short_range_later_middle"
            projected[endpoints] = {
                "range_session_count": count,
                "eligible_first_session": sessions[lower],
                "eligible_last_session": sessions[upper],
                "date_rule": rule,
            }
        windows.append({**row, **projected[endpoints]})
    return windows


def range_key(row):
    return row["public_id"], row["ticker"], row["first_session"], row["last_session"]


def observations_from_reports(reports, source):
    """Carry completed dated observations; never re-parse their HTTP payloads."""
    observations = defaultdict(list)
    for path, report in reports:
        if (
            report.get("schema_version") != SCHEMA_VERSION
            or report.get("kind") != "historical_batch_trial"
            or report.get("catalogue_generation") != source["catalogue_generation"]
            or report.get("source_manifest") != source["source_manifest"]
            or not report.get("query_date")
            or report.get("http_status") != 200
            or not report.get("valid_results")
        ):
            raise ValueError(f"inapplicable completed historical report: {path}")
        results = {row["ticker"]: row for row in report["results"]}
        for row in report["securities"]:
            result = results.get(row["ticker"])
            if result is None or (not result["provider_matches"] and report["next_page_available"]):
                continue
            observations[range_key(row)].append(
                {
                    "query_date": report["query_date"],
                    "source_report": str(path),
                    "request": report["request"],
                    "cache_file": report["cache_file"],
                    "result": result,
                }
            )
    return observations


def group_windows(windows):
    """Greedily choose shared dates from windows ordered by their latest date."""
    cohorts = defaultdict(list)
    selected = None
    for row in sorted(
        windows,
        key=lambda r: (r["eligible_last_session"], r["eligible_first_session"], range_key(r)),
    ):
        if selected is None or selected < row["eligible_first_session"]:
            selected = row["eligible_last_session"]
        cohorts[selected].append(row)
    return cohorts


def build_plan(source, rows, sessions, *, through, reports=(), batch_size=400):
    if not 1 <= batch_size <= 400:
        raise ValueError("batch size must be between 1 and 400")
    windows = session_windows(rows, sessions)
    observations = observations_from_reports(reports, source)
    reused, pending = [], []
    for row in windows:
        applicable = next(
            (
                observation
                for observation in observations.get(range_key(row), ())
                if row["eligible_first_session"] <= observation["query_date"] <= row["eligible_last_session"]
            ),
            None,
        )
        if applicable is None:
            pending.append(row)
        else:
            reused.append({"security": row, **applicable})
    planned = []
    for session, cohort in sorted(group_windows(pending).items()):
        for batch in batches(cohort, batch_size, source, through, session=session):
            # This new producer owns the shared-date and batch-cap decision.
            if len(batch["tickers"]) > batch_size or any(
                not row["eligible_first_session"] <= session <= row["eligible_last_session"]
                for row in batch["securities"]
            ):
                raise ValueError("constructed batch exceeds its date or size scope")
            batch["number"] = len(planned) + 1
            planned.append(batch)
    scheduled = sum(len(batch["securities"]) for batch in planned)
    if scheduled + len(reused) != len(rows):
        raise ValueError("constructed plan does not cover every input range")
    rules = Counter(row["date_rule"] for row in windows)
    fallback_sizes = Counter(
        row["range_session_count"] for row in windows if row["date_rule"] == "short_range_later_middle"
    )
    summary = {
        **source,
        "runtime_version": VERSION,
        "through": through,
        "edge_gap_sessions": GAP,
        "max_tickers_per_batch": batch_size,
        "input_range_count": len(rows),
        "scheduled_range_count": scheduled,
        "reused_range_count": len(reused),
        "reused_cik_count": sum(row["result"]["cik"] is not None for row in reused),
        "date_rules": dict(rules),
        "short_range_session_counts": dict(sorted(fallback_sizes.items())),
        "omitted_range_count": 0,
        "batch_count": len(planned),
        "query_date_count": len({batch["query_date"] for batch in planned}),
        "singleton_batch_count": sum(len(batch["tickers"]) == 1 for batch in planned),
        "largest_batch_tickers": max((len(batch["tickers"]) for batch in planned), default=0),
        "http_requests_made": 0,
        "limits": [
            "session buffers use scheduled US market sessions, not a reconstruction of per-security prints",
            "short ranges use their later middle session; two-session ranges use their end session",
            "completed no-match and missing-CIK observations are retained, not converted to CIK successes",
            "shared date selection does not resolve competing identities or establish a CIK throughout a range",
            "first-page range requests can include extra tickers and require pagination",
        ],
    }
    return planned, reused, summary


def prepare_historical(preparation, calendar_path, output, *, completed_reports=(), batch_size=400):
    preparation, calendar_path, output = Path(preparation), Path(calendar_path), Path(output)
    if output.exists():
        raise FileExistsError(f"output already exists: {output}")
    selected = json.loads((preparation / "summary.json").read_text())
    if (
        selected.get("schema_version") != SCHEMA_VERSION
        or selected["files"]["dated_batches"] != "dated_batches.json"
    ):
        raise ValueError("requires completed prepared historical membership")
    source_plan = json.loads((preparation / selected["files"]["dated_batches"]).read_text())
    source = {key: value for key, value in source_plan.items() if key != "groups"}
    if any(source[key] != selected[key] for key in ("catalogue_generation", "source_manifest")):
        raise ValueError("prepared plan does not match its completed selector")
    rows = [row for group in source_plan["groups"] for batch in group["batches"] for row in batch["securities"]]
    # This explicit, pinned calendar input is read once. No internal Python
    # modules, source exports, production stores or price payloads are opened.
    calendar = json.loads(calendar_path.read_text())
    sessions = [row["date"][:10] for row in calendar]
    if not sessions or sessions != sorted(set(sessions)):
        raise ValueError("calendar sessions must be nonempty, increasing and unique")
    reports = [(str(path), json.loads(Path(path).read_text())) for path in completed_reports]
    planned, reused, summary = build_plan(
        source, rows, sessions, through=selected["through"], reports=reports, batch_size=batch_size
    )
    summary.update(
        source_preparation=str(preparation),
        calendar={"path": str(calendar_path), "first_session": sessions[0], "last_session": sessions[-1]},
        files={"batches": "batches.json", "reused": "reused.json"},
    )
    output.mkdir(parents=True, exist_ok=False)
    atomic_json(output / "batches.json", {**source, "batches": planned})
    atomic_json(output / "reused.json", {**source, "observations": reused})
    atomic_json(output / "summary.json", summary)
    return summary


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--preparation", default=ROOT / "lists/2026-11-27")
    parser.add_argument("--calendar", default=CALENDAR)
    parser.add_argument("--output", required=True)
    parser.add_argument("--completed-report", action="append", default=[])
    parser.add_argument("--batch-size", type=int, default=400)
    args = parser.parse_args(argv)
    try:
        calendar = Path(args.calendar).resolve()
        if not calendar.is_relative_to(ROOT.parent):
            raise ValueError("calendar must remain within /data/alpaca")
        summary = prepare_historical(
            local_path(args.preparation),
            calendar,
            local_path(args.output),
            completed_reports=[local_path(path) for path in args.completed_report],
            batch_size=args.batch_size,
        )
        print(json.dumps({"output": str(local_path(args.output)), **summary}))
        return 0
    except (OSError, ValueError, KeyError, TypeError) as error:
        print(f"Historical planning failed: {error}")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
