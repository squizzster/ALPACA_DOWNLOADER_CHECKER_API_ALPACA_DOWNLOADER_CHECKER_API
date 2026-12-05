"""Carry a completed full mapping replacement into its independently requested suffix."""

import re
from dataclasses import replace
from datetime import date
from pathlib import Path

from libs.alpaca_pricing_download.adaptive import POLICY
from libs.alpaca_pricing_download.contract import ADJUSTMENTS, COLUMNS, timestamp
from libs.alpaca_pricing_download.download import acquisition_asof
from libs.alpaca_pricing_download.endpoints import TAIL_SIZE, EndpointSelection


def independent(item):
    return item.get("invalidate_pricing") and not any(
        item.get(key)
        for key in (
            "required_history_check",
            "correction_id",
            "required_numerical_mapping",
            "required_numerical_completion",
        )
    )


def applicable_requirement(item, saved):
    from .work_contract import acquisition_fingerprint, pricing_target

    return (
        independent(item)
        and acquisition_fingerprint(item) == saved["acquisition_fingerprint"]
        and pricing_target(item) == saved["target"]
        and (not item.get("pricing_start") or item["pricing_start"] >= saved["history_start"][:10])
    )


def bind(context, symbol, item, previous_end):
    from .work_contract import pricing_target

    target = pricing_target(item)
    if not context or not context._pricing or previous_end >= target or not item.get("invalidate_pricing"):
        return
    pricing = context.pricing()
    proof = pricing.full_publications.get(symbol)
    selected = pricing.endpoint_selections.get(symbol)
    if (
        proof is None
        or selected is None
        or proof.store != pricing.store
        or proof.symbol != symbol
        or not proof.acquisition_fingerprint
        or proof.end_exclusive[:10] != previous_end
        or not selected.applies(pricing.store, symbol, proof.generation, proof.end_exclusive, proof.asof)
    ):
        return
    end = target + "T00:00:00Z"
    request = {"latest_request": {"asof": proof.asof, "end_exclusive": proof.end_exclusive}}
    saved = {
        "version": 1,
        "obligation_id": item["obligation_id"],
        "history_start": proof.history_start,
        "source_end_exclusive": proof.end_exclusive,
        "source_asof": proof.asof,
        "acquisition_fingerprint": proof.acquisition_fingerprint,
        "target": target,
        "selection": replace(selected, end=end, asof=acquisition_asof(request, timestamp(end))).document(),
    }
    if applicable_requirement(item, saved):
        item["mapping_advance"] = saved


def target(item):
    saved = item.get("mapping_advance")
    if saved and saved["obligation_id"] == item.get("obligation_id") and applicable_requirement(item, saved):
        return saved["target"]
    return None


def select(item, store, root, source, generation, end):
    if target(item) != end:
        return None
    saved = item["mapping_advance"]
    request = source["latest_request"]
    selection = EndpointSelection.from_document(saved["selection"])
    if (
        root != store / "end_of_day/pricing" / source["symbol"]
        or source.get("acquisition_evidence_sha256") != saved["acquisition_fingerprint"]
        or source.get("history_start") != saved["history_start"]
        or request["end_exclusive"] != saved["source_end_exclusive"]
        or request["asof"] != saved["source_asof"]
        or not selection.applies(
            store,
            source["symbol"],
            generation,
            end + "T00:00:00Z",
            acquisition_asof(source, timestamp(end + "T00:00:00Z")),
        )
    ):
        return None
    return selection


def owes(item, generation, end):
    return bool(end) and target(item) == end and item["mapping_advance"]["selection"]["generation"] == generation


def legacy_empty(policy, symbol, source, generation, end):
    """A pending exact suffix can join the full-range receipt of its published generation."""
    from .dependency_suffixes import applicable_empty_suffix, group_empty_suffixes
    from .work_contract import acquisition_fingerprint, covers_pricing_start, pricing_target

    item = policy.work.get(symbol, {})
    if item.get("mapping_advance") or not independent(item) or pricing_target(item) != end or not generation:
        return False
    fingerprint = acquisition_fingerprint(item)
    indexed = policy.index["symbols"].get(symbol, {})
    projection = indexed.get("projection", {})
    proof = source.get("latest_adjustment_acquisition") or {}
    request = source["latest_request"]
    published = projection.get("pricing_request") or {}
    if (
        not fingerprint
        or source.get("acquisition_evidence_sha256") != fingerprint
        or projection.get("acquisition_evidence_sha256") != fingerprint
        or indexed.get("source_sha256") != generation
        or not source.get("history_start")
        or request.get("symbol") != symbol
        or source.get("symbol") != symbol
        or request.get("start") != source["history_start"]
        or not covers_pricing_start(item, source)
        or request["end_exclusive"][:10] >= end
        or any(
            published.get(key) != request.get(key)
            for key in ("symbol", "start", "end_exclusive", "asof", "feed", "currency", "timeframe")
        )
        or not isinstance(proof, dict)
        or proof.get("policy") != POLICY
        or proof.get("asof") != request["asof"]
        or proof.get("start") != timestamp(request["start"]).isoformat()
        or proof.get("end_exclusive") != timestamp(request["end_exclusive"]).isoformat()
        or not isinstance(proof.get("source_adjustments"), dict)
        or proof["source_adjustments"].keys() != set(ADJUSTMENTS)
    ):
        return False
    group = policy.graph.closure({symbol})
    return applicable_empty_suffix(
        group_empty_suffixes(group, policy.work).get(symbol, ()), generation, source, end
    )


def _day(value):
    if not isinstance(value, str) or not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value):
        return False
    try:
        date.fromisoformat(value)
    except ValueError:
        return False
    return True


def _midnight(value):
    return isinstance(value, str) and value.endswith("T00:00:00Z") and _day(value[:-10])


def _digest(value):
    return isinstance(value, str) and re.fullmatch(r"[0-9a-f]{64}", value)


def _rows(value, limit):
    return (
        isinstance(value, (list, tuple))
        and len(value) <= limit
        and all(isinstance(row, (list, tuple)) and len(row) == len(COLUMNS) for row in value)
    )


def validate(saved):
    from .contract import LineageError

    if (
        not isinstance(saved, dict)
        or type(saved.get("version")) is not int
        or saved["version"] != 1
        or not isinstance(saved.get("obligation_id"), str)
        or not saved["obligation_id"]
        or not _digest(saved.get("acquisition_fingerprint"))
        or not _midnight(saved.get("history_start"))
        or not _midnight(saved.get("source_end_exclusive"))
        or not _day(saved.get("source_asof"))
        or not _day(saved.get("target"))
        or not saved["history_start"] < saved["source_end_exclusive"]
        or not saved["source_end_exclusive"][:10] < saved["target"]
        or not isinstance(saved.get("selection"), dict)
    ):
        raise LineageError("invalid mapping replacement advance; owning pricing recovery required")
    selection = saved["selection"]
    points = selection.get("points")
    expected_asof = (
        saved["target"] if saved["source_asof"] == saved["source_end_exclusive"][:10] else saved["source_asof"]
    )
    if (
        type(selection.get("schema_version")) is not int
        or selection["schema_version"] != 1
        or not isinstance(selection.get("store"), str)
        or not Path(selection["store"]).is_absolute()
        or not isinstance(selection.get("symbol"), str)
        or not re.fullmatch(r"[A-Z][A-Z0-9.-]*", selection["symbol"])
        or not _digest(selection.get("generation"))
        or selection.get("end") != saved["target"] + "T00:00:00Z"
        or selection.get("asof") != expected_asof
        or "lineage_generation" in selection
        or any(selection.get(key) is not None for key in ("comparison", "matched", "comparison_asof"))
        or not _rows(selection.get("tail_all"), TAIL_SIZE)
        or not isinstance(points, (list, tuple))
        or len(points) != len(ADJUSTMENTS)
        or not all(
            isinstance(point, (list, tuple))
            and len(point) == 2
            and isinstance(point[0], str)
            and _rows(point[1], 2)
            for point in points
        )
        or {name for name, rows in points} != set(ADJUSTMENTS)
    ):
        raise LineageError("invalid mapping replacement source binding; owning pricing recovery required")
