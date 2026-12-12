"""Carry a matched, already-covered price source to its pending lineage owner."""

import re

from libs.alpaca_pricing_download.contract import HISTORY_START
from libs.alpaca_pricing_download.endpoints import HistoryComparison

from .context import HistoryScope
from .contract import LineageError
from .work_contract import acquisition_fingerprint, pricing_target


def publication(source, generation):
    return {
        "symbol": source["symbol"],
        "source_sha256": generation,
        "request": source["latest_request"],
        "history_start": source.get("history_start", HISTORY_START),
        **{key: source[key] for key in ("history_changes", "latest_session_correction") if key in source},
    }


def checkpoint(store, entry, control, scope, decision, route):
    return {
        "version": 1,
        "obligation_id": scope.covered_obligation_id,
        "store": str(store),
        "entry": dict(entry),
        "publication": control,
        "target": scope.target,
        "acquisition_fingerprint": scope.acquisition_fingerprint,
        "correction_id": scope.correction_id,
        "route_generation": route,
        "live_all": decision.live_all,
    }


def checkpoint_appends(policy, context, publications, entries, index, scopes):
    """Keep installed children whose group has not yet reached lineage."""
    from . import universe_state

    approvals = {}
    for entry in entries:
        symbol = entry["symbol"]
        row = publications.get(symbol)
        if row is None or row.get("mode") != "append":
            continue
        item = policy.work.get(symbol, {})
        indexed = index["symbols"].get(symbol, {})
        generation = row["source_sha256"]
        scope = scopes[symbol]
        if (
            not item.get("required_history_check")
            or entry.get("source_sha256") != generation
            or indexed.get("source_sha256") == generation
            or not scope.permits(policy.end, item)
            or pricing_target(item) != policy.end
            or policy.approved_history_generation(symbol, indexed) != generation
        ):
            continue
        prior = context.history_checks.get(symbol)
        route = context.check_route(symbol, prior) if prior else None
        if route is not None and indexed.get("sha256") != route:
            continue
        # The comparison was consumed by the append. The new source carries
        # its own accepted observations, never the parent's comparison rows.
        control = {k: row[k] for k in ("symbol", "request", "history_start", "source_sha256", "history_changes")}
        saved = {
            "version": 2,
            "obligation_id": item["obligation_id"],
            "store": str(policy.store),
            "entry": dict(entry),
            "publication": control,
            "target": policy.end,
            "acquisition_fingerprint": scope.acquisition_fingerprint,
            "correction_id": item.get("correction_id"),
            "route_generation": route,
        }
        validate(saved)
        approvals[symbol] = item["obligation_id"], saved
    if approvals:
        universe_state.accept_covered_history(policy.store, approvals)
        for symbol, (_, saved) in approvals.items():
            policy.work[symbol]["covered_history"] = saved


def validate(saved):
    if (
        not isinstance(saved, dict)
        or type(saved.get("version")) is not int
        or saved["version"] not in (1, 2)
        or not isinstance(saved.get("entry"), dict)
        or not isinstance(saved.get("publication"), dict)
        or saved["version"] == 1
        and not isinstance(saved.get("live_all"), (tuple, list))
        or saved["version"] == 2
        and ("live_all" in saved or not saved["publication"].get("history_changes"))
        or not isinstance(saved.get("obligation_id"), str)
        or not saved["obligation_id"]
        or not {"store", "target", "correction_id", "route_generation", "acquisition_fingerprint"}
        <= saved.keys()
        or not {"symbol", "source_sha256", "request", "history_start"} <= saved["publication"].keys()
    ):
        raise LineageError("invalid covered history checkpoint; owning recovery required")
    entry, plan = saved["entry"], saved["publication"]
    request, generation, symbol = plan["request"], plan["source_sha256"], plan["symbol"]
    if (
        not isinstance(symbol, str)
        or not re.fullmatch(r"[A-Z][A-Z0-9.-]*", symbol)
        or not isinstance(generation, str)
        or not re.fullmatch(r"[0-9a-f]{64}", generation)
        or not isinstance(request, dict)
        or not all(
            isinstance(request.get(k), str) and request[k]
            for k in ("start", "asof", "feed", "currency", "timeframe")
        )
        or not isinstance(plan["history_start"], str)
        or not plan["history_start"]
        or not isinstance(saved["target"], str)
        or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", saved["target"])
        or entry.get("symbol") != symbol
        or request.get("symbol") != symbol
        or entry.get("source_sha256") != generation
        or entry.get("asof") != request["asof"]
        or entry.get("end_exclusive") != saved["target"] + "T00:00:00Z"
        or request.get("end_exclusive") != entry["end_exclusive"]
    ):
        raise LineageError("invalid covered history checkpoint binding; owning recovery required")


def applicable(item, store, symbol, end, indexed):
    saved = item.get("covered_history")
    if saved is None:
        return None
    required = acquisition_fingerprint(item) if item.get("invalidate_pricing") else None
    route = saved["route_generation"]
    if (
        saved["store"] != str(store)
        or saved["obligation_id"] != item.get("obligation_id")
        or saved["publication"]["symbol"] != symbol
        or saved["target"] != end
        or saved["correction_id"] != item.get("correction_id")
        or item.get("invalidate_pricing")
        and (not required or required != saved["acquisition_fingerprint"])
        or route is not None
        and route != (indexed or {}).get("sha256")
    ):
        return None
    return saved


def carry_renewed(
    prior, renewed, store, symbol, end, indexed, *, request=None, entry=None, new_route_input=False
):
    """Carry one lookup's pricing result after its owner established the same identity mapping."""
    if (
        not prior.get("covered_history")
        or prior.get("obligation_id") == renewed["obligation_id"]
        or renewed.get("invalidate_pricing")
        or not renewed.get("required_history_check")
        or pricing_target(renewed) != end
        or acquisition_fingerprint(prior) != acquisition_fingerprint(renewed)
        or any(
            prior.get(key) != renewed.get(key)
            for key in ("correction_id", "pricing_start", "required_numerical_mapping")
        )
        or renewed.get("acquire")
        and not prior.get("acquire")
    ):
        return
    saved = applicable(prior, store, symbol, end, indexed)
    if (
        saved
        and (not new_route_input or saved["route_generation"] is None)
        and (request == saved["publication"]["request"] or entry == saved["entry"])
    ):
        renewed["covered_history"] = {**saved, "obligation_id": renewed["obligation_id"]}


def restore(context, saved, entry):
    symbol, generation = entry["symbol"], saved["publication"]["source_sha256"]
    scope = HistoryScope(
        saved["target"],
        saved["acquisition_fingerprint"],
        saved["correction_id"],
        covered_publication=saved["publication"],
        covered_obligation_id=saved["obligation_id"],
    )
    route = (saved["route_generation"],) if saved["route_generation"] is not None else ()
    if saved["version"] == 1:
        decision = HistoryComparison("unchanged", (), tuple(tuple(row) for row in saved["live_all"]))
        context.cache_history("comparison", symbol, (dict(entry), generation, decision, *route), scope)
    context.cache_history("check", symbol, (dict(entry), generation, saved["correction_id"], *route), scope)


def pending_plans(store, locked, index, policy, snapshot):
    """Lend only current planning controls to an interrupted lineage publication."""
    from libs.alpaca_pricing_download.check_summary import selected_source_generations

    if policy is None:
        return {}
    plans = {}
    for symbol in locked:
        item = policy.work.get(symbol, {})
        if item.get("covered_history"):
            indexed = index["symbols"].get(symbol, {})
            saved = applicable(item, store, symbol, policy.end, indexed)
            if saved and saved["publication"]["source_sha256"] != indexed.get("source_sha256"):
                plans[symbol] = saved["publication"]
    current = selected_source_generations(store, plans, snapshot=snapshot) if plans else {}
    return {symbol: plan for symbol, plan in plans.items() if current.get(symbol) == plan["source_sha256"]}
