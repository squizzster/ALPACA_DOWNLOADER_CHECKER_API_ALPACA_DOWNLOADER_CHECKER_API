"""Deterministic maximum-coverage date cohorts and bounded logical job lots."""

import json
from bisect import bisect_left, bisect_right
from collections import defaultdict
from pathlib import Path

from historical_plan import CALENDAR
from lookup import ROOT, atomic_json, batch_request_for, cache_name
from meta_plan import digest, scope_adopted_windows, windows_from_export

PLAN_VERSION = 3
HISTORICAL_FIELDS = (
    "public_id",
    "ticker",
    "first_session",
    "last_session",
    "identity_partition",
    "range_session_count",
    "eligible_first_session",
    "eligible_last_session",
    "date_rule",
    "range_id",
    "listing_exchange",
)


def members(mask):
    while mask:
        bit = mask & -mask
        yield bit.bit_length() - 1
        mask ^= bit


def maximum_coverage(rows):
    """Evaluate every distinct eligibility configuration, remove coverage, repeat.

    Endpoint compression is exact for eligibility counts: between endpoints no
    new range becomes eligible. It does not assume provider page costs are known.
    """
    dates = sorted({row[key] for row in rows for key in ("eligible_first_session", "eligible_last_session")})
    starts, ends, by_ticker = defaultdict(int), defaultdict(int), defaultdict(int)
    for i, row in enumerate(rows):
        bit = 1 << i
        starts[bisect_left(dates, row["eligible_first_session"])] |= bit
        ends[bisect_right(dates, row["eligible_last_session"])] |= bit
        by_ticker[row["ticker"]] |= bit
    multiple = [mask for mask in by_ticker.values() if mask.bit_count() > 1]
    active = 0
    candidates = []
    for i, day in enumerate(dates):
        active = (active & ~ends[i]) | starts[i]
        overlaps = [mask for mask in multiple if (mask & active).bit_count() > 1]
        candidates.append((day, active, overlaps, i))
    remaining = (1 << len(rows)) - 1
    groups = []
    while remaining:

        def score(candidate):
            mask = candidate[1] & remaining
            ranges = mask.bit_count()
            tickers = ranges - sum(max(0, (mask & duplicate).bit_count() - 1) for duplicate in candidate[2])
            return tickers, ranges, -candidate[3]

        chosen = max(candidates, key=score)
        covered = chosen[1] & remaining
        if not covered:
            raise ValueError("no eligible date covers remaining work")
        groups.append((chosen[0], [rows[i] for i in members(covered)]))
        remaining &= ~covered
    return groups


def compile_batches(rows, job_size=400):
    """Optimize date cohorts over exactly the selected unresolved ranges."""
    if not 1 <= job_size <= 400:
        raise ValueError("job size must be between 1 and 400")
    cohorts = []
    if not rows:
        return cohorts
    for day, covered in maximum_coverage(rows):
        tickers = sorted({row["ticker"] for row in covered})
        if any(not row["eligible_first_session"] <= day <= row["eligible_last_session"] for row in covered):
            raise ValueError("new cohort exceeds its accepted date scope")
        request = batch_request_for(tickers, session=day)
        cohorts.append(
            {
                "number": len(cohorts) + 1,
                "batch_id": cache_name(request)[:-5],
                "query_date": day,
                "tickers": tickers,
                "range_ids": sorted(row["range_id"] for row in covered),
                "request": request,
                "cache_file": cache_name(request),
                "job_lots": [tickers[i : i + job_size] for i in range(0, len(tickers), job_size)],
            }
        )
    if sum(len(cohort["range_ids"]) for cohort in cohorts) != len(rows):
        raise ValueError("new plan omitted a selected range")
    return cohorts


def compile_plan(manifest, through, historical, active, job_size=400):
    rows = []
    for source in historical:
        row = {key: source[key] for key in HISTORICAL_FIELDS if key in source}
        row["selection_kind"] = "historical"
        if "range_id" not in row:
            key = (row["public_id"], row["ticker"], row["first_session"], row["last_session"])
            if "listing_exchange" in row:
                key += (row["eligible_first_session"], row["eligible_last_session"], row["listing_exchange"])
            row["range_id"] = digest(key)
        rows.append(row)
    for source in active:
        rows.append(
            {
                "public_id": source["public_id"],
                "ticker": source["ticker"],
                "first_session": source.get("first_session", through),
                "last_session": through,
                "selection_kind": "active",
                "date_rule": "active_metadata_session",
                "eligible_first_session": through,
                "eligible_last_session": through,
                "range_id": digest((source["public_id"], source["ticker"], "active", through)),
            }
        )
    rows.sort(key=lambda row: row["range_id"])
    if len({row["range_id"] for row in rows}) != len(rows):
        raise ValueError("duplicate range identity in new plan")
    cohorts = compile_batches(rows, job_size)
    return {
        "schema": "cik.maximum_coverage_plan",
        "version": PLAN_VERSION,
        "catalogue_generation": manifest["catalogue_generation"],
        "source_selection": manifest["selection"],
        "exported_identity_count": manifest["identity_count"],
        "through": through,
        "strategy": "maximum_remaining_distinct_tickers_then_ranges_then_earliest_date",
        "request_strategy": "dated_alphabetical_seek",
        "job_size": job_size,
        "ranges": rows,
        "batches": cohorts,
    }


def ensure_plan(
    manifest_path,
    manifest,
    *,
    root=ROOT,
    calendar_path=CALENDAR,
    job_size=400,
    historical_plan=None,
    active_selection=None,
):
    selector = {"manifest": manifest, "plan_version": PLAN_VERSION, "job_size": job_size}
    path = Path(root) / "plans" / ("super_" + digest(selector) + ".json")
    try:
        accepted = json.loads(path.read_text())
    except FileNotFoundError:
        accepted = None
    if accepted is not None:
        if (
            accepted.get("schema") != "cik.super_plan_handoff"
            or accepted.get("version") != 2
            or accepted.get("selector") != selector
        ):
            raise ValueError("incompatible completed maximum-coverage plan")
        return accepted, path, True
    if (historical_plan is None) != (active_selection is None):
        raise ValueError("adopt historical plan and active selection together")
    if historical_plan is not None:
        old = json.loads(Path(historical_plan).read_text())
        selected = json.loads(Path(active_selection).read_text())
        if (
            old.get("schema") != "cik.plan_handoff"
            or old.get("version") != 1
            or old["selector"]["manifest"] != manifest
        ):
            raise ValueError("historical plan does not apply to selected export")
        prior = old["plan"]
        if any(
            selected.get(key) != expected
            for key, expected in {
                "schema_version": 1,
                "catalogue_generation": manifest["catalogue_generation"],
                "source_selection": manifest["selection"],
                "exported_identity_count": manifest["identity_count"],
                "last_session": prior["through"],
            }.items()
        ):
            raise ValueError("active selection does not apply to selected export")
        through, historical, active = prior["through"], prior["ranges"], selected["securities"]
        if "historical_listings" in manifest.get("extensions", ()):
            historical = scope_adopted_windows(Path(manifest_path), historical, active, through)
    else:
        calendar = json.loads(Path(calendar_path).read_text())
        sessions = [row["date"][:10] for row in calendar]
        if not sessions or sessions != sorted(set(sessions)):
            raise ValueError("calendar must contain increasing unique dates")
        through, historical, active = windows_from_export(
            Path(manifest_path), sessions, include_active=True, listing_scoped=True
        )
    plan = compile_plan(manifest, through, historical, active, job_size)
    handoff = {
        "schema": "cik.super_plan_handoff",
        "version": 2,
        "selector": selector,
        "plan_id": digest(plan),
        "plan": plan,
    }
    atomic_json(path, handoff)
    return handoff, path, False
