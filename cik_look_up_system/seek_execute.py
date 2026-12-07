"""Use full dated response pages and seek past irrelevant alphabetical gaps."""

import json
import sqlite3
from collections import Counter, defaultdict
from pathlib import Path
from urllib.parse import parse_qsl, urlencode

from batch_execute import Pages, State, emit
from lookup import ROOT, Client, atomic_json, batch_request_for
from meta_plan import canonical, export_binding


def dated_cursor(request, session):
    path, query = request.split("?", 1)
    pairs = parse_qsl(query, keep_blank_values=True)
    dates = [value for key, value in pairs if key == "date"]
    if dates and dates != [session]:
        raise ValueError("pagination date conflicts with the selected date")
    if not dates:
        pairs.append(("date", session))
    return path + "?" + urlencode(sorted(pairs))


def seek_request(rows, session):
    tickers = sorted({row["ticker"] for row in rows})
    return batch_request_for(tickers, session=session), {
        "lower": tickers[0],
        "upper": tickers[-1],
        "frontier": None,
        "boundary": None,
    }


def merge_fragments(left, right):
    """Combine newly available normalized evidence without re-parsing old rows."""
    ciks = sorted(set(left["cik_candidates"]) | set(right["cik_candidates"]))
    return {
        **right,
        "cik": ciks[0] if len(ciks) == 1 else None,
        "cik_candidates": ciks,
        "disposition": "cik_found" if len(ciks) == 1 else "ambiguous_cik" if ciks else "matched_without_cik",
        "provider_matches": left["provider_matches"] + right["provider_matches"],
        "cache_files": left["cache_files"] + right["cache_files"],
        "requests": left["requests"] + right["requests"],
    }


def advance(cohort, pending, page, context):
    """Produce observations and the next request from one accepted ordered page."""
    if page.get("version") != 2 or page.get("ordered_tickers") is not True:
        raise ValueError("seek execution requires a completed ascending-order page boundary")
    first, last = page["first_ticker"], page["last_ticker"]
    if first is not None and (first < context["lower"] or last > context["upper"]):
        raise ValueError("provider page exceeds its selected alphabetical bounds")
    if first is not None and context["frontier"] is not None and first < context["frontier"]:
        raise ValueError("pagination moved behind the completed alphabetical frontier")
    session = cohort["query_date"]
    observed = {
        row["ticker"]: {
            **row,
            "query_date": session,
            "retrieved_at": page["retrieved_at"],
            "request": page["request"],
            "cache_file": page["cache_file"],
            "cache_files": [page["cache_file"]],
            "requests": [page["request"]],
        }
        for row in page["observations"]
    }
    held = context["boundary"]
    if held is not None:
        ticker = held["ticker"]
        observed[ticker] = merge_fragments(held, observed[ticker]) if ticker in observed else held
    terminal = page["next_request"] is None
    frontier = None if terminal else last or context["frontier"]
    complete = {
        ticker: row
        for ticker, row in observed.items()
        if terminal or (frontier is not None and ticker < frontier)
    }
    for ticker, observation in complete.items():
        closing = page["request"] not in observation["requests"]
        complete[ticker] = {
            **observation,
            "completion_request": page["request"],
            "completed_at": page["retrieved_at"],
            "requests": observation["requests"] + ([page["request"]] if closing else []),
            "cache_files": observation["cache_files"] + ([page["cache_file"]] if closing else []),
        }
    additions = {}
    by_ticker = defaultdict(list)
    for identifier, row in pending.items():
        by_ticker[row["ticker"]].append(identifier)
    for ticker, observation in complete.items():
        for identifier in by_ticker.get(ticker, ()):
            additions[identifier] = observation
    for ticker, identifiers in by_ticker.items():
        traversed = context["lower"] <= ticker <= context["upper"] and (
            terminal or (frontier is not None and ticker < frontier)
        )
        if traversed and ticker not in complete:
            missing = {
                "ticker": ticker,
                "cik": None,
                "cik_candidates": [],
                "provider_matches": [],
                "disposition": "ticker_not_returned",
                "query_date": session,
                "retrieved_at": page["retrieved_at"],
                "request": page["request"],
                "cache_file": page["cache_file"],
                "cache_files": [page["cache_file"]],
                "requests": [page["request"]],
            }
            for identifier in identifiers:
                additions[identifier] = missing
    remaining = {key: row for key, row in pending.items() if key not in additions}
    if not remaining:
        return additions, None, None
    if terminal:
        raise ValueError("exhausted query left targets outside its accepted bounds")
    boundary = observed.get(frontier) if frontier in by_ticker else None
    if boundary is not None or first is None:
        return (
            additions,
            dated_cursor(page["next_request"], session),
            {
                **context,
                "frontier": frontier,
                "boundary": boundary or held,
            },
        )
    following, continuation = seek_request(remaining.values(), session)
    if following == page["request"]:
        raise ValueError("seek request made no forward progress")
    return additions, following, continuation


def comparison(plan, observed, baseline):
    old_history = {
        row["range"]["range_id"]: row["observation"] for row in baseline.get("historical", {}).get("results", [])
    }
    old_active = {row["ticker"]: row for row in baseline.get("active", {}).get("results", [])}
    counts = Counter()
    differences = []
    for row in plan["ranges"]:
        identifier = row["range_id"]
        if identifier not in observed:
            continue
        old = old_active.get(row["ticker"]) if row["selection_kind"] == "active" else old_history.get(identifier)
        if old is None:
            continue
        new = observed[identifier]
        same_date = old.get("query_date") == new["query_date"]
        same_cik = old["cik_candidates"] == new["cik_candidates"]
        same_presence = bool(old["provider_matches"]) == bool(new["provider_matches"])
        counts["compared_ranges"] += 1
        counts["same_explicit_date" if same_date else "different_or_previously_unspecified_date"] += 1
        counts["same_cik_candidates" if same_cik else "different_cik_candidates"] += 1
        counts["same_ticker_presence" if same_presence else "different_ticker_presence"] += 1
        if not same_cik or not same_presence:
            differences.append(
                {
                    "range_id": identifier,
                    "ticker": row["ticker"],
                    "previous_date": old.get("query_date"),
                    "new_date": new["query_date"],
                    "previous_ciks": old["cik_candidates"],
                    "new_ciks": new["cik_candidates"],
                    "previous_disposition": old["disposition"],
                    "new_disposition": new["disposition"],
                }
            )
    return {
        "schema": "cik.run_comparison",
        "version": 1,
        "counts": dict(counts),
        "differences": differences,
        "note": "Changed or unspecified query dates are retained; a difference is not automatically an error.",
    }


def seed_carried_observations(handoff, state, by_id):
    """Install one accepted carry selection into the run transactionally."""
    selection = handoff.get("carry_selection")
    if selection is None:
        return 0
    carry_id = handoff.get("carry_id")
    carried = selection.get("carried_observations")
    if (
        selection.get("schema") != "cik.current_cik_carry_selection"
        or selection.get("version") != 1
        or not isinstance(carry_id, str)
        or not isinstance(carried, list)
    ):
        raise ValueError("incompatible current-CIK carry selection")
    marker = "current-cik-carry:" + carry_id
    identifiers = [row.get("range_id") for row in carried]
    if len(set(identifiers)) != len(identifiers):
        raise ValueError("current-CIK carry selection repeats a range")
    batched = {identifier for cohort in handoff["plan"]["batches"] for identifier in cohort["range_ids"]}
    if set(identifiers) & batched or set(identifiers) | batched != set(by_id):
        raise ValueError("current-CIK carry and HTTP scopes do not partition the plan")
    if marker in state.imported:
        if not set(identifiers) <= state.done:
            raise ValueError("current-CIK carry acknowledgement is incomplete")
        return 0

    additions = []
    for item in carried:
        selected = by_id.get(item["range_id"])
        observed = item.get("observation")
        if selected is None or not isinstance(observed, dict):
            raise ValueError("current-CIK carry references an unknown range")
        if (
            observed.get("ticker") != selected["ticker"]
            or observed.get("query_date") != item.get("query_date")
            or observed.get("cik") != item.get("cik")
            or observed.get("cik") is None
            or observed.get("disposition") != "cik_found"
            or not selected["first_session"] <= observed["query_date"] <= selected["last_session"]
            or (
                "listing_exchange" in selected
                and (
                    not selected["eligible_first_session"]
                    <= observed["query_date"]
                    <= selected["eligible_last_session"]
                    or item.get("primary_exchange") != selected["listing_exchange"]
                    or item.get("security_type") in (None, "", "unknown")
                )
            )
        ):
            raise ValueError("current-CIK carry exceeds its dated ticker section")
        additions.append((item["range_id"], observed))
    state.commit(additions, imported=marker)
    return len(additions)


def execute(
    handoff, *, root=ROOT, output=None, baseline=None, client_factory=None, on_progress=emit, after_commit=None
):
    root = Path(root)
    plan, plan_id = handoff["plan"], handoff["plan_id"]
    metadata_export = export_binding(handoff["selector"]["manifest"])
    output = Path(output) if output is not None else root / "runs" / ("seek_" + plan_id)
    state = State(output, plan_id)
    if state.saved_summary and state.saved_summary["complete"]:
        summary = {
            **state.saved_summary,
            "network_requests_this_run": 0,
            "http_cache_hits_this_run": 0,
            "interpreted_cache_hits_this_run": 0,
            "rate_limits_this_run": 0,
            "completed_run_reused": True,
            "interrupted": False,
            "failure": None,
        }
        state.close()
        return summary, output
    by_id = {row["range_id"]: row for row in plan["ranges"]}
    client = pages = None
    interrupted, failure = False, None
    try:
        seeded = seed_carried_observations(handoff, state, by_id)
        if seeded:
            on_progress(
                json.dumps(
                    {
                        "event": "current_cik_carry",
                        "carried_ranges": seeded,
                        "completed_ranges": len(state.done),
                        "total_ranges": len(plan["ranges"]),
                    }
                )
            )
        for cohort in plan["batches"]:
            pending = {key: by_id[key] for key in cohort["range_ids"] if key not in state.done}
            if not pending:
                continue
            progress = state.progress.get(cohort["batch_id"])
            if progress:
                request = progress["next_request"]
                context = state.continuations.get(cohort["batch_id"])
                if request is None or context is None:
                    raise ValueError("unfinished seek cohort requires its owning continuation")
            else:
                request, context = seek_request(pending.values(), cohort["query_date"])
            while pending:
                if (cohort["batch_id"], request) in state.seen:
                    raise ValueError("repeated seek request or pagination cursor")
                if pages is None:
                    client = (
                        client_factory(state)
                        if client_factory
                        else Client(root, rpm=5, transport=state.tracked_transport)
                    )
                    pages = Pages(client, root)
                page = pages.get(request)
                if page["error"]:
                    failure = {
                        "cohort": cohort["number"],
                        "request": request,
                        "http_status": page["http_status"],
                        "message": page["error"],
                    }
                    break
                additions, following, continuation = advance(cohort, pending, page, context)
                state.commit(
                    additions.items(),
                    batch_id=cohort["batch_id"],
                    request=request,
                    following=following,
                    complete=following is None,
                    continuation=continuation,
                )
                pending = {key: row for key, row in pending.items() if key not in additions}
                if after_commit:
                    after_commit(state, cohort, page)
                on_progress(
                    json.dumps(
                        {
                            "event": "seek_progress",
                            "cohort": cohort["number"],
                            "cohorts": len(plan["batches"]),
                            "query_date": cohort["query_date"],
                            "completed_ranges": len(state.done),
                            "total_ranges": len(plan["ranges"]),
                            "new_ranges_this_page": len(additions),
                            "provider_records": page["returned_records"],
                            "remaining_cohort_ranges": len(pending),
                            "counts": dict(state.counts),
                            "network_requests_this_run": client.network_requests,
                            "http_cache_hits": client.cache_hits,
                            "interpreted_cache_hits": pages.receipt_hits,
                            "next_request": following,
                        }
                    )
                )
                request, context = following, continuation
            if failure:
                break
    except KeyboardInterrupt:
        interrupted = True
    except (OSError, ValueError, KeyError, TypeError, sqlite3.Error) as error:
        failure = {"message": str(error)}
    finally:
        try:
            attempts = state.db.execute("SELECT count(*) FROM attempts").fetchone()[0]
            observed = {
                key: json.loads(value)
                for key, value in state.db.execute("SELECT range_id,result FROM observations")
            }
            summary = {
                "schema": "cik.seek_execution",
                "version": 2,
                "plan_id": plan_id,
                "metadata_export": metadata_export,
                "total_ranges": len(plan["ranges"]),
                "carried_ranges": plan.get("carried_range_count", 0),
                "http_selected_ranges": plan.get("http_selected_range_count", len(plan["ranges"])),
                "completed_ranges": len(state.done),
                "pending_ranges": len(plan["ranges"]) - len(state.done),
                "counts": dict(state.counts),
                "cohorts_completed": sum(row["complete"] for row in state.progress.values()),
                "cohorts_total": len(plan["batches"]),
                "network_attempts_total": attempts,
                "network_requests_this_run": client.network_requests if client else 0,
                "http_cache_hits_this_run": client.cache_hits if client else 0,
                "interpreted_cache_hits_this_run": pages.receipt_hits if pages else 0,
                "rate_limits_this_run": client.rate_limits if client else 0,
                "interrupted": interrupted,
                "failure": failure,
                "complete": len(state.done) == len(plan["ranges"]),
                "files": {"results": "results.json", "state": "state.sqlite3", "comparison": "comparison.json"},
            }
            atomic_json(
                output / "results.json",
                {
                    "schema": "cik.range_observations",
                    "version": 2,
                    "plan_id": plan_id,
                    "metadata_export": metadata_export,
                    "results": [
                        {"range": row, "observation": observed[row["range_id"]]}
                        for row in plan["ranges"]
                        if row["range_id"] in observed
                    ],
                },
            )
            if baseline is not None:
                atomic_json(output / "comparison.json", comparison(plan, observed, baseline))
            atomic_json(output / "summary.json", summary)
            with state.db:
                state.db.execute("INSERT OR REPLACE INTO metadata VALUES('summary',?)", (canonical(summary),))
        finally:
            state.close()
    return summary, output
