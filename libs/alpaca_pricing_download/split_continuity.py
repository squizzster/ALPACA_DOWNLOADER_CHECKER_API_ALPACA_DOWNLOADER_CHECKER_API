"""Extend a witnessed share basis across disjoint, already owned price sources."""

from decimal import Decimal
from itertools import pairwise

from libs.alpaca_end_of_day_security_correlation.uuid_lineage import _positive_rate
from libs.alpaca_lineage_build.metadata import action_symbols
from libs.common.us_equity_market_session_calendar import next_market_session_after

from .carried_rename import _carried, _traded
from .contract import ADJUSTMENTS
from .dated_rename import UnsupportedInterval, _basis_jump, _matches, _scope
from .rename_split_basis import _SPLITS, _day, _factor, _prices, _single_rename, successor_basis
from .shifted_split import _PRICES, _quantum, _rounded


def _rename(actions, old, new, previous, day):
    """A delayed processing date needs an independent dated successor observation."""
    names = [
        a
        for a in actions
        if a.get("action_type") == "name_change" and a.get("old_symbol") == old and a.get("new_symbol") == new
    ]
    if len(names) != 1:
        raise UnsupportedInterval("ambiguous rename between selected price sources")
    name = names[0]
    if _day(name) == day:
        _single_rename(actions, previous, day, old, new)
        return
    code = name.get("new_cusip")
    units = [
        a
        for a in actions
        if a.get("action_type") == "unit_split"
        and a.get("effective_date") == day
        and a.get("old_symbol") not in (None, "", old, new)
        and a.get("new_symbol") == new
        and a.get("new_cusip") == code
    ]
    if (
        not code
        or name.get("old_cusip") != code
        or name.get("effective_date")
        or not name.get("process_date")
        or name["process_date"] <= day
        or len(units) != 1
        or any(
            a not in (name, units[0])
            and previous <= _day(a) <= name["process_date"]
            and action_symbols(a) & {old, new}
            for a in actions
        )
    ):
        raise UnsupportedInterval("no unique dated action supports the delayed ticker handoff")


def _check_join(actions, held, before, day, switch):
    raw = held["raw"]
    left, right = raw[before], raw[day]
    if len(left["tickers"]) != 1 or len(right["tickers"]) != 1 or not _traded(right):
        raise UnsupportedInterval("source change lacks an unambiguous traded successor")
    old, new = left["tickers"][0], right["tickers"][0]
    if switch[0] != old or next_market_session_after(before) != day:
        raise UnsupportedInterval("source handoff lacks an adjacent own-label predecessor")
    # A split can move the raw opening to new units, followed by a genuine
    # intraday loss or gain that puts the close back near the prior close.
    split = held["split"]
    opening = Decimal(split[day]["open"]) / Decimal(split[before]["close"])
    if Decimal("0.75") <= opening <= Decimal("1.25"):
        raise UnsupportedInterval("the split-adjusted opening already supports continuous share units")
    if old == new:
        # The dated ticker can precede the provider's mapping change. Require
        # its recorded arrival and the later mapped source, not a price jump alone.
        events = [a for a in actions if before <= _day(a) <= day and old in action_symbols(a)]
        if (
            len(events) != 1
            or events[0].get("action_type") != "name_change"
            or events[0].get("new_symbol") != old
            or _day(events[0]) != day
            or events[0].get("old_symbol") in (None, "", old)
        ):
            raise UnsupportedInterval("the same-label source change lacks a dated arrival")
    else:
        _rename(actions, old, new, before, day)
    if not _traded(left):
        # Preserve a flat, untraded mark as a mark. Never invent trades or
        # move its label. The old and new units need independent traded anchors.
        for d in reversed(raw):
            if d > before:
                continue
            row = raw[d]
            if row["tickers"] != [old] or Decimal(row["close"]) != Decimal(left["close"]):
                raise UnsupportedInterval("incompatible predecessor carry")
            if _traded(row):
                break
            if not _carried(row):
                raise UnsupportedInterval("invalid carried predecessor")
        else:
            raise UnsupportedInterval("missing traded predecessor")


def _terms(actions, ranges, cut):
    """Only terms during an actual dated occupation can set its share units."""
    terms = []
    last = ranges[-1]
    for a in sorted(actions, key=_day):
        if a["action_type"] not in _SPLITS:
            continue
        day, symbol = _day(a), a.get("symbol")
        if not any(r["ticker"] == symbol and r["first_session"] <= day <= r["last_session"] for r in ranges):
            # A split that changes ticker can terminate the last occupation.
            if not (
                symbol == last["ticker"]
                and a.get("new_symbol") not in (None, "", symbol)
                and day == next_market_session_after(last["last_session"])
                and terms
                and terms[-1].get("symbol") == symbol
                and a.get("old_cusip")
                and terms[-1].get("new_cusip") == a["old_cusip"]
            ):
                continue
        if day == cut:
            raise UnsupportedInterval("a genuine split competes at the source change")
        terms.append(a)
    return terms


def _displaced_cash(actions, path, days, cut, through, held):
    """A reused outgoing label can carry a later, different issue's dividends."""
    old = path[0]["ticker"]
    cash = [a for a in actions if a["action_type"] == "cash_dividend" and _day(a) <= through]
    later = [a for a in cash if a.get("symbol") == old]
    if not later or path[0]["last_session"] != days[-1]:
        return False
    rename = next(
        (
            a
            for a in actions
            if a.get("old_symbol") == old and a["action_type"] == "name_change" and _day(a) == cut
        ),
        None,
    )
    if (
        not rename
        or not rename.get("old_cusip")
        or rename["old_cusip"] != rename.get("new_cusip")
        or len({a.get("cusip") for a in later}) != 1
        or not later[0].get("cusip")
        or later[0]["cusip"] == rename["old_cusip"]
        or any(not a.get("ex_date") or a["ex_date"] <= cut or not _positive_rate(a.get("rate")) for a in later)
        or any(
            r["ticker"] == a.get("symbol") and r["first_session"] <= _day(a) <= r["last_session"]
            for r in path
            for a in cash
        )
    ):
        return False
    # A real in-scope dividend would introduce a second price basis. Every
    # field, including VWAP, must admit one common discount after rounding.
    low, high = Decimal(0), Decimal("Infinity")
    discounted = False
    for d in days:
        raw, paid = held["raw"][d], held["dividend"].get(d)
        if (
            paid is None
            or any(raw[k] != paid[k] for k in ("tickers", "timestamp", "volume", "trade_count"))
            or any(
                d not in held[m] or held[m][d]["tickers"] != raw["tickers"] or not _matches(held[m][d], paid)
                for m in ("split,dividend", "dividend,spin-off", "all")
            )
        ):
            raise UnsupportedInterval("cash views do not isolate one later issue")
        for field in _PRICES:
            value, observed = Decimal(raw[field]), Decimal(paid[field])
            discounted |= value != observed
            if not value and not observed:
                continue
            if value <= 0 or _rounded(observed) != observed:
                return False
            low = max(low, (observed - _quantum(observed.next_minus()) / 2) / value)
            high = min(high, (observed + _quantum(observed) / 2) / value)
    if not discounted:
        return False
    if not 0 < low < high < 1:
        raise UnsupportedInterval("cash observations do not establish one later discount")
    return True


def assess(inputs, cut):
    """Construct one atomic eight-view prefix, including any earlier source steps."""
    held = {m: {b["session"]: b for b in v["bars"]} for m, v in inputs["views"].items()}
    ranges = sorted(inputs["ranges"], key=lambda r: r["first_session"])
    switches = inputs["switches"]
    actions = inputs["actions"]
    if (
        not ranges
        or cut not in switches
        or len({r["ticker"] for r in ranges}) != len(ranges)
        or any(a["last_session"] >= b["first_session"] for a, b in pairwise(ranges))
    ):
        raise UnsupportedInterval("ambiguous dated ownership at the source switch")
    plan = _scope(
        held, ranges, cut, False, same_label=ranges[0]["first_session"] < cut <= ranges[0]["last_session"]
    )
    terms = _terms(actions, ranges, cut)
    future = [a for a in terms if _day(a) > cut]
    if not future or _day(future[0]) <= plan["witnesses"][-1]:
        raise UnsupportedInterval("successor share basis needs later split terms")
    through, share = successor_basis(future, plan["witnesses"], held.get)
    # A later ticker can supply mapped observations for a split that
    # occurred under its predecessor. Bind every intervening rename.
    mapped = {name for _, name in switches.values()}
    for r in ranges:
        if r["ticker"] in mapped:
            through = max(through, r["first_session"])
    path = [r for r in ranges if r["first_session"] <= through]
    for a, b in pairwise(path):
        day = b["first_session"]
        if day not in switches:
            if next_market_session_after(a["last_session"]) != day:
                raise UnsupportedInterval("gap in subsequent ticker history")
            _rename(actions, a["ticker"], b["ticker"], a["last_session"], day)
    days = plan["earlier"]
    joins = []
    for before, day in pairwise([*days, cut]):
        if day not in switches:
            continue
        if day != cut and not _basis_jump(held, before, day):
            raise UnsupportedInterval("earlier source change has a different price basis")
        _check_join(actions, held, before, day, switches[day])
        if switches[day][1] not in {r["ticker"] for r in path if r["last_session"] >= day}:
            raise UnsupportedInterval("unrelated source supplies the successor")
        joins.append(day)
    if not joins or set(joins) != switches.keys():
        raise UnsupportedInterval("incomplete source handoff")
    # Reconstruct from the original raw precision. Each old route applied its
    # own splits only. A split between two switches affects just the earlier
    # bars, and must already explain the intermediate source's observations.
    output = {m: {} for m in ADJUSTMENTS}
    earlier = [(_day(a), _factor(a)) for a in terms if _day(a) < cut]
    if len({day for day, _ in earlier}) != len(earlier):
        raise UnsupportedInterval("competing predecessor split terms")
    displaced = not earlier and len(joins) == 1 and _displaced_cash(actions, path, days, cut, through, held)
    stop = len(days)
    for start, end in reversed(list(pairwise([days[0], *joins]))):
        pos = days.index(start)
        local = [(d, f) for d, f in earlier if start <= d < end]
        part = _prices(
            dict(earlier=days[pos:stop], factor=share, earlier_terms=local), held.get, displaced_cash=displaced
        )
        for m, bars in part.items():
            output[m] = {**bars, **output[m]}
        for _, factor in local:
            share *= factor
        stop = pos
    return output, dict(
        repair_kind="split_continuity",
        first=days[0],
        cut=cut,
        witness_end=plan["witnesses"][-1],
        witnesses=plan["witnesses"],
        sessions=len(days),
        raw_revisions=[],
        displaced_cash=displaced,
        switches=switches,
        basis_action_scope=dict(symbols=sorted(r["ticker"] for r in path), through=through),
    )
