"""Deterministic historical plans selected by a completed metadata export."""

import gzip
import hashlib
import json
from pathlib import Path

from historical_plan import CALENDAR, GAP, group_windows, range_key, session_windows
from listing_spans import listing_spans
from lookup import ROOT, active_candidates, atomic_json, batch_request_for, cache_name

PLAN_VERSION = 1
EXPORT_BINDING_VERSION = 1


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)


def digest(value):
    return hashlib.sha256(canonical(value).encode()).hexdigest()


def export_binding(manifest):
    """Project the completed metadata selector carried across CIK boundaries."""
    return {
        "schema": "cik.metadata_export_binding",
        "version": EXPORT_BINDING_VERSION,
        "export_id": digest(manifest),
        "catalogue_generation": manifest["catalogue_generation"],
        "source_selection": manifest["selection"],
        "exported_identity_count": manifest["identity_count"],
    }


def workspace_path(value):
    path = Path(value).resolve()
    if not path.is_relative_to(ROOT.parent):
        raise ValueError("input files must remain within /data/alpaca")
    return path


def export_selector(meta_export):
    path = workspace_path(meta_export)
    manifest_path = path.parent / "manifest.json" if path.name == "securities.jsonl.gz" else path
    manifest = json.loads(manifest_path.read_text())
    if (
        manifest.get("schema") != "alpaca.security_metadata"
        or manifest.get("version") not in {1, 2, 3, 4}
        or manifest.get("records_file") != "securities.jsonl.gz"
        or "asset_snapshots" not in manifest.get("extensions", [])
    ):
        raise ValueError(
            "--meta-export requires a completed enriched metadata export manifest or its securities.jsonl.gz"
        )
    return manifest_path, manifest


def listing_windows(security, row, *, active_session=None):
    result = []
    for first, last, exchange in listing_spans(security, row) or ():
        if active_session is not None and first <= active_session <= last:
            continue
        result.append(
            {
                **{key: value for key, value in row.items() if key != "range_id"},
                "eligible_first_session": first,
                "eligible_last_session": last,
                "listing_exchange": exchange,
                "date_rule": "attributed_listing_span",
            }
        )
    return result


def scope_adopted_windows(manifest_path, windows, active, through):
    """Add only the listing dimensions missing from a completed legacy plan."""
    existing = {range_key(row): [row] for row in windows}
    current = {(row["public_id"], row["ticker"]) for row in active}
    with gzip.open(
        workspace_path(manifest_path.parent / "securities.jsonl.gz"), "rt", encoding="utf-8"
    ) as stream:
        for line in stream:
            security = json.loads(line)
            for section in security["ticker_ranges"]:
                row = {"public_id": security["public_id"], **section}
                key = range_key(row)
                is_active = (row["public_id"], row["ticker"]) in current and row["last_session"] == through
                if key not in existing and not is_active:
                    continue
                projected = listing_windows(
                    security, existing.get(key, [row])[0], active_session=through if is_active else None
                )
                if projected:
                    existing[key] = projected
    return [row for windows in existing.values() for row in windows]


def windows_from_export(manifest_path, sessions, *, include_active=False, listing_scoped=False):
    compact = []
    through = None
    records_path = workspace_path(manifest_path.parent / "securities.jsonl.gz")
    with gzip.open(records_path, "rt", encoding="utf-8") as stream:
        for line in stream:
            security = json.loads(line)
            compact.append(
                {
                    key: security.get(key, [] if key == "asset_snapshots" else None)
                    for key in (
                        "public_id",
                        "coverage",
                        "ticker_ranges",
                        "asset_snapshots",
                        "historical_listings",
                    )
                }
            )
            last = security["coverage"]["last_session"]
            through = max(through or last, last)
    rows, active, scoped = [], [], []
    for security in compact:
        selected = active_candidates(security, through)
        active.extend(selected)
        current = {row["ticker"] for row in selected}
        for row in security["ticker_ranges"]:
            current_section = row["ticker"] in current and row["last_session"] == through
            label = {
                "public_id": security["public_id"],
                **row,
                "identity_partition": "active" if current else "remaining",
            }
            projected = (
                listing_windows(security, label, active_session=through if current_section else None)
                if listing_scoped
                else []
            )
            if projected:
                scoped.extend(projected)
            elif not current_section:
                rows.append(label)
    windows = [*session_windows(rows, sessions), *scoped]
    return (through, windows, active) if include_active else (through, windows)


def adopted_windows(directory, manifest):
    directory = Path(directory)
    selected = json.loads((directory / "summary.json").read_text())
    if (
        selected.get("schema_version") != 1
        or selected.get("edge_gap_sessions") != GAP
        or selected.get("catalogue_generation") != manifest["catalogue_generation"]
        or selected.get("source_selection") != manifest["selection"]
        or selected.get("exported_identity_count") != manifest["identity_count"]
        or selected.get("files") != {"batches": "batches.json", "reused": "reused.json"}
    ):
        raise ValueError("completed historical plan does not apply to this export")
    batches = json.loads((directory / "batches.json").read_text())["batches"]
    reused = json.loads((directory / "reused.json").read_text())["observations"]
    # These window decisions are completed. Cache-independent grouping is new
    # work, but session arithmetic and metadata classification must not repeat.
    windows = [row for batch in batches for row in batch["securities"]]
    windows.extend(row["security"] for row in reused)
    return selected["through"], windows


def compile_plan(manifest, through, windows, batch_size):
    if not 1 <= batch_size <= 400:
        raise ValueError("batch size must be between 1 and 400")
    ranges = [{**row, "range_id": digest(range_key(row))} for row in sorted(windows, key=range_key)]
    batches = []
    for session, rows in sorted(group_windows(ranges).items()):
        by_ticker = {}
        for row in rows:
            by_ticker.setdefault(row["ticker"], []).append(row)
        tickers = sorted(by_ticker)
        for offset in range(0, len(tickers), batch_size):
            selected = tickers[offset : offset + batch_size]
            members = [row for ticker in selected for row in by_ticker[ticker]]
            if any(
                not row["eligible_first_session"] <= session <= row["eligible_last_session"] for row in members
            ):
                raise ValueError("new batch exceeds its accepted date windows")
            request = batch_request_for(selected, session=session)
            batches.append(
                {
                    "number": len(batches) + 1,
                    "batch_id": cache_name(request)[:-5],
                    "query_date": session,
                    "tickers": selected,
                    "range_ids": sorted(row["range_id"] for row in members),
                    "request": request,
                    "cache_file": cache_name(request),
                }
            )
    if sum(len(batch["range_ids"]) for batch in batches) != len(ranges):
        raise ValueError("new batch plan lost a range")
    if len({row["range_id"] for row in ranges}) != len(ranges):
        raise ValueError("new batch plan contains duplicate range identities")
    return {
        "schema": "cik.historical_batch_plan",
        "version": PLAN_VERSION,
        "catalogue_generation": manifest["catalogue_generation"],
        "source_selection": manifest["selection"],
        "exported_identity_count": manifest["identity_count"],
        "through": through,
        "edge_gap_sessions": GAP,
        "max_tickers_per_batch": batch_size,
        "ranges": ranges,
        "batches": batches,
    }


def ensure_plan(manifest_path, manifest, *, root=ROOT, calendar_path=CALENDAR, batch_size=400, adopt_plan=None):
    if not 1 <= batch_size <= 400:
        raise ValueError("batch size must be between 1 and 400")
    selector = {"manifest": manifest, "plan_version": PLAN_VERSION, "batch_size": batch_size}
    path = Path(root) / "plans" / (digest(selector) + ".json")
    try:
        handoff = json.loads(path.read_text())
    except FileNotFoundError:
        handoff = None
    if handoff is not None:
        if (
            handoff.get("schema") != "cik.plan_handoff"
            or handoff.get("version") != 1
            or handoff.get("selector") != selector
        ):
            raise ValueError("incompatible saved plan; no implicit source rebuild is allowed")
        return handoff, path, True
    if adopt_plan is not None:
        through, windows = adopted_windows(adopt_plan, manifest)
    else:
        calendar = json.loads(Path(calendar_path).read_text())
        sessions = [row["date"][:10] for row in calendar]
        if not sessions or sessions != sorted(set(sessions)):
            raise ValueError("calendar must contain increasing unique session dates")
        through, windows = windows_from_export(Path(manifest_path), sessions)
    plan = compile_plan(manifest, through, windows, batch_size)
    handoff = {
        "schema": "cik.plan_handoff",
        "version": 1,
        "selector": selector,
        "plan_id": digest(plan),
        "plan": plan,
    }
    # One atomic handoff publishes the plan and its selector together. There is
    # no second-file acknowledgement gap and no downstream output rehash.
    atomic_json(path, handoff)
    return handoff, path, False
