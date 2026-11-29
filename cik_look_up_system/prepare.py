"""Prepare complete current/remaining CIK lists and dated batch plans, offline."""

import argparse
import gzip
import json
from collections import defaultdict
from datetime import date
from pathlib import Path

from lookup import (
    ROOT,
    SCHEMA_VERSION,
    VERSION,
    active_candidates,
    atomic_json,
    batch_request_for,
    cache_name,
    local_path,
)


def source_fields(manifest_path, manifest):
    return {
        "schema_version": SCHEMA_VERSION,
        "source_manifest": str(manifest_path),
        "catalogue_generation": manifest["catalogue_generation"],
        "source_selection": manifest["selection"],
        "exported_identity_count": manifest["identity_count"],
    }


def batches(rows, size, source, through, *, session=None):
    """Carry all identities per label while sharing a sorted HTTP range request."""
    grouped = defaultdict(list)
    for row in rows:
        grouped[row["ticker"]].append(row)
    tickers = sorted(grouped)
    result = []
    for offset in range(0, len(tickers), size):
        selected = tickers[offset : offset + size]
        request = batch_request_for(selected, session=session)
        result.append(
            {
                **source,
                "kind": "active_batch" if session is None else "dated_batch_plan",
                "last_session": through,
                "query_date": session,
                "active_filter": True,
                "tickers": selected,
                "securities": sorted(
                    (row for ticker in selected for row in grouped[ticker]),
                    key=lambda row: (
                        row["ticker"],
                        row["public_id"],
                        row.get("first_session", ""),
                        row["last_session"],
                    ),
                ),
                "request": request,
                "cache_file": cache_name(request),
                "pagination": "first page only; inspect next_url before claiming complete coverage",
            }
        )
    return result


def prepare_lists(manifest_path, through, output, *, accepted_feed=None, batch_size=100):
    """Read one completed export and publish derived lists, with the summary last."""
    manifest_path, output = Path(manifest_path), Path(output)
    if date.fromisoformat(through).isoformat() != through:
        raise ValueError("through date must use YYYY-MM-DD")
    if not 1 <= batch_size <= 1000:
        raise ValueError("batch size must be between 1 and 1000")
    if output.exists():
        raise FileExistsError(f"output already exists: {output}")
    manifest = json.loads(manifest_path.read_text())
    if (
        manifest.get("schema") != "alpaca.security_metadata"
        or manifest.get("version") not in {1, 2, 3}
        or manifest.get("records_file") != "securities.jsonl.gz"
        or "asset_snapshots" not in manifest.get("extensions", [])
    ):
        raise ValueError("requires a completed metadata export with asset_snapshots")
    source = source_fields(manifest_path, manifest)
    accepted = defaultdict(list)
    if accepted_feed is not None:
        prior = json.loads(Path(accepted_feed).read_text())
        if (
            prior.get("schema_version") != SCHEMA_VERSION
            or prior.get("kind") != "active_batch"
            or prior.get("source_manifest") != str(manifest_path)
            or prior.get("catalogue_generation") != source["catalogue_generation"]
            or prior.get("last_session") != through
        ):
            raise ValueError("accepted selection does not apply to this export/date")
        for row in prior["securities"]:
            accepted[row["public_id"]].append(row)

    active, remaining, current_rows = [], [], []
    dated = defaultdict(list)
    no_ranges = []
    adopted = 0
    historical_from_active = 0
    with gzip.open(manifest_path.parent / manifest["records_file"], "rt", encoding="utf-8") as stream:
        for line in stream:
            security = json.loads(line)
            public_id = security["public_id"]
            if public_id in accepted:
                adopted += 1
            selected = active_candidates(security, through, accepted_candidates=accepted.get(public_id, ()))
            ranges = security["ticker_ranges"]
            last_session = security.get("coverage", {}).get("last_session")
            labels = sorted({r["ticker"] for r in ranges if r["last_session"] == last_session})
            record = {
                "public_id": public_id,
                "latest_tickers": labels,
                "coverage": security.get("coverage", {}),
                "ticker_ranges": ranges,
                "asset_snapshots": security.get("asset_snapshots", []),
            }
            if selected:
                active.append({**record, "active_labels": selected})
                current_rows.extend(selected)
            else:
                remaining.append(
                    {
                        **record,
                        "reason": "last_session_differs"
                        if last_session != through
                        else "no_qualifying_active_tradable_label",
                    }
                )
            current_labels = {row["ticker"] for row in selected}
            if not ranges:
                no_ranges.append(public_id)
            for ticker_range in ranges:
                if ticker_range["last_session"] == through and ticker_range["ticker"] in current_labels:
                    continue
                dated[ticker_range["last_session"]].append(
                    {
                        "public_id": public_id,
                        **ticker_range,
                        "identity_partition": "active" if selected else "remaining",
                    }
                )
                if selected:
                    historical_from_active += 1

    def order(row):
        return tuple(row["latest_tickers"]), row["public_id"]

    active.sort(key=order)
    remaining.sort(key=order)
    # Validate the new partition at its producer boundary; never reopen source
    # receipts, prices or selectors to reauthenticate the export.
    ids = [row["public_id"] for row in active + remaining]
    if len(ids) != source["exported_identity_count"] or len(set(ids)) != len(ids):
        raise ValueError("constructed identity partition is incomplete or duplicated")
    current_batches = batches(current_rows, batch_size, source, through)
    date_groups = []
    for session, rows in sorted(dated.items()):
        planned = batches(rows, batch_size, source, through, session=session)
        date_groups.append(
            {
                "date": session,
                "identity_count": len({row["public_id"] for row in rows}),
                "ticker_count": len({row["ticker"] for row in rows}),
                "range_count": len(rows),
                "batch_count": len(planned),
                "batches": planned,
            }
        )
    active_tickers = sorted({row["ticker"] for row in current_rows})
    remaining_tickers = sorted({ticker for row in remaining for ticker in row["latest_tickers"]})
    dated_count = sum(group["batch_count"] for group in date_groups)
    summary = {
        **source,
        "runtime_version": VERSION,
        "through": through,
        "batch_size": batch_size,
        "active_identity_count": len(active),
        "active_ticker_count": len(active_tickers),
        "remaining_identity_count": len(remaining),
        "remaining_latest_ticker_count": len(remaining_tickers),
        "accepted_selection_identities_reused": adopted,
        "current_batch_count": len(current_batches),
        "dated_group_count": len(date_groups),
        "dated_batch_count": dated_count,
        "dated_range_count": sum(group["range_count"] for group in date_groups),
        "earlier_or_other_ranges_from_active_identities": historical_from_active,
        "identities_without_ranges": sorted(no_ranges),
        "planned_first_page_requests": len(current_batches) + dated_count,
        "http_requests_made": 0,
        "limits": [
            "active/tradable describes exported asset observation times, not historical status",
            "remaining is a complementary identity list, not an assertion that every member is inactive",
            "dated active=true is an untested provider filter, not an inferred historical status",
            "one endpoint observation does not establish a CIK throughout its entire ticker range",
            "range requests may include extra labels or require pagination; planned requests are first pages only",
            "cached CIKs, provider spelling differences and missing CIK fields are not resolved by preparation",
        ],
        "files": {
            "active": "active.json",
            "remaining": "remaining.json",
            "current_batches": "current_batches.json",
            "dated_batches": "dated_batches.json",
        },
    }
    output.mkdir(parents=True, exist_ok=False)
    atomic_json(
        output / "active.json", {**source, "through": through, "tickers": active_tickers, "securities": active}
    )
    atomic_json(output / "remaining.json", {**source, "tickers": remaining_tickers, "securities": remaining})
    atomic_json(output / "current_batches.json", {**source, "batches": current_batches})
    atomic_json(output / "dated_batches.json", {**source, "groups": date_groups})
    atomic_json(output / "summary.json", summary)
    return summary


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", default=ROOT / "lineage_export" / "manifest.json")
    parser.add_argument("--through", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--accepted-feed", help="reuse an applicable completed active-feed selection")
    parser.add_argument("--batch-size", type=int, default=100)
    args = parser.parse_args(argv)
    try:
        summary = prepare_lists(
            local_path(args.manifest),
            args.through,
            local_path(args.output),
            accepted_feed=local_path(args.accepted_feed) if args.accepted_feed else None,
            batch_size=args.batch_size,
        )
        print(json.dumps({"output": str(local_path(args.output)), **summary}))
        return 0
    except (OSError, ValueError, KeyError, TypeError) as error:
        print(f"Preparation failed: {error}")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
