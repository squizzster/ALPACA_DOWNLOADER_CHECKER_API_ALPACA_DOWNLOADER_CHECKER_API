"""Project a clean accepted numerical suffix after completed ownership narrows."""

from alpaca_end_of_day._history_coverage import coverage_sources
from libs.alpaca_pricing_download.contract import ADJUSTMENTS

from .contract import policy


def select(group, previous, inputs, offsets, completed):
    """Reuse unchanged sole-source values without reopening or checking prices.

    The new lineage publication owns its corrected assignments. This boundary
    selects only the exact same labelled suffix of a completed, aligned source;
    it does not infer which removed rows should have an owner.
    """
    from .reuse import _identity_prefix

    result = {}
    for prior in previous:
        if prior["policy"] != policy():
            continue
        history = prior["history_validation"]
        for record in history["prefix_records"]:
            public_id = record["public_id"]
            if (
                public_id in completed
                or public_id in result
                or record["price_reasons"]
                or record.get("dated_price_token")
            ):
                continue
            coverage = history["identities"][public_id]
            sources = set().union(*(coverage_sources(view) for view in coverage.values()))
            if len(sources) != 1:
                continue
            source = next(iter(sources))
            old = history["inputs"][source]
            current = inputs.get(source)
            if current is None or current["pricing_generation"] != old["pricing_generation"]:
                continue
            cut, size = None, record["coverage"]["session_count"]
            for mode in ADJUSTMENTS:
                before, after = old["views"][mode], current["views"][mode]
                accepted = _identity_prefix(before["ownership"], before["rows"], public_id)
                selected = _identity_prefix(after["ownership"], after["rows"], public_id)
                if (
                    before["rows"] != size
                    or after["rows"] != size
                    or len(accepted) != 1
                    or accepted[0][:2] != (0, size)
                    or len(selected) != 1
                    or selected[0][1:] != accepted[0][1:]
                    or not 0 < selected[0][0] < size
                    or cut is not None
                    and cut != selected[0][0]
                ):
                    break
                cut = selected[0][0]
            else:
                if any(
                    any(run["owner"][0] == public_id for run in view["ownership"])
                    for name, item in inputs.items()
                    if name != source
                    for view in item["views"].values()
                ):
                    continue
                dates = record.get("session_dates")
                if dates is None:
                    raise ValueError(
                        "accepted suffix lacks its completed date projection; owning recovery required"
                    )
                dates = dates[cut:]
                first, last = dates[0], dates[-1]
                projected = {
                    **record,
                    "first_session": first,
                    "session_dates": dates,
                    "ticker_ranges": [
                        {**run, "first_session": max(first, run["first_session"])}
                        for run in record["ticker_ranges"]
                        if run["last_session"] >= first
                    ],
                    "coverage": {
                        **record["coverage"],
                        "session_count": len(dates),
                        "explained_missing_sessions": [
                            day for day in record["coverage"]["explained_missing_sessions"] if first < day < last
                        ],
                    },
                    **{
                        key: [day for day in record[key] if first < day < last]
                        for key in ("missing_sessions", "source_sessions_in_gaps")
                    },
                    "gap_bars": [bar for bar in record["gap_bars"] if first <= bar["session"] <= last],
                    "before_last_raw_bar": record.get("before_last_raw_bar") if len(dates) > 1 else None,
                }
                result[public_id] = {
                    "rows": {source: dict.fromkeys(ADJUSTMENTS, size)},
                    "offsets": offsets,
                    "coverage": coverage,
                    "last_session": record["validated_through"],
                    "record": projected,
                    "refresh_gap_sources": False,
                    "previous_publication": prior["decision_generation"],
                    "retained_owned_suffix": True,
                }
    return result
