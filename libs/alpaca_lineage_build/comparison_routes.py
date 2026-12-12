"""Select a dated provider label from accepted lineage for a missing observation."""


def dated_price_scopes(indexed):
    """Lend closed own-label scopes directly from the accepted lineage selector."""
    return tuple(
        {**route, "lineage_generation": indexed["sha256"]}
        for route in indexed.get("projection", {}).get("historical_price_routes", ())
    )


def selected_route_source(store, *, sources=None, generations=None, work=None):
    """Borrow a held pricing receipt, selecting one only for a stale, relevant route."""
    from libs.alpaca_pricing_download.append import select_source_generations
    from libs.alpaca_pricing_download.contract import DownloadError

    sources = {} if sources is None else sources
    generations = {} if generations is None else generations
    work = work or {}

    def select(symbol, generation):
        item = work.get(symbol, {})
        if item.get("invalidate_pricing") or item.get("refresh_metadata"):
            return None
        if symbol not in generations:
            generations.update(select_source_generations(store, [symbol], selections=sources))
        if generations[symbol] != generation:
            raise DownloadError(f"{symbol}: pricing generation changed before dated comparison")
        return sources.get(symbol)

    return select


def _unchanged_scopes(indexed, scopes, source):
    """Pricing ancestry protects old rows. Lineage supplies their interpretation."""
    if not source:
        return ()
    projection = indexed["projection"]
    old, new = projection.get("pricing_request") or {}, source["latest_request"]
    evidence = projection.get("acquisition_evidence_sha256")
    if (
        not evidence
        or evidence != source.get("acquisition_evidence_sha256")
        or source.get("symbol") != old.get("symbol")
    ):
        return ()
    if any(not old.get(key) or new.get(key) != old[key] for key in ("symbol", "feed", "currency", "timeframe")):
        return ()
    old_end, new_end = old.get("end_exclusive"), new["end_exclusive"]
    if not old_end or not old.get("asof") or new_end < old_end:
        return ()
    # Current-label requests roll with coverage. A historical request pins its asof.
    old_pin = None if old["asof"] == old_end[:10] else old["asof"]
    new_pin = None if new["asof"] == new_end[:10] else new["asof"]
    if old_pin != new_pin:
        return ()
    for change in source.get("history_changes", ()):
        if change["source_sha256"] == indexed["source_sha256"]:
            changed = change["changed_from"]
            if changed is None:
                return scopes
            affected = [scope for scope in scopes if scope["end_exclusive"] > changed]
            # Never make an overlapping candidate unambiguous by dropping its peer.
            return tuple(
                scope
                for scope in scopes
                if scope["end_exclusive"] <= changed
                and all(other["start"] >= scope["end_exclusive"] for other in affected)
            )
    return ()


def dated_routes(index, entries, *, select_source=None):
    from libs.alpaca_pricing_download.contract import NEW_YORK, timestamp

    result = {}
    for entry in entries:
        symbol = entry["symbol"]
        selected = index["symbols"].get(symbol) or {}
        generation = entry.get("source_sha256")
        if not generation or not (scopes := dated_price_scopes(selected)):
            continue
        if selected.get("source_sha256") != generation:
            if select_source is None or entry.get("tail_all") is None:
                continue
            days = (
                timestamp(row[0]).astimezone(NEW_YORK).date().isoformat()
                for row in (entry["first_all"], *entry["tail_all"])
            )
            if not any(
                scope["start"] <= day < scope["end_exclusive"] and scope["asof"] != entry["asof"]
                for day in days
                for scope in scopes
            ):
                continue
            scopes = _unchanged_scopes(selected, scopes, select_source(symbol, generation))
        if scopes:
            result[symbol] = scopes
    return result


def dated_route_selector(index, *, work=None):
    work = work or {}

    def select(symbol, source_generation, source=None):
        entry = index["symbols"].get(symbol) or {}
        if not source_generation or not (scopes := dated_price_scopes(entry)):
            return ()
        if entry.get("source_sha256") == source_generation:
            return scopes
        item = work.get(symbol, {})
        if item.get("invalidate_pricing") or item.get("refresh_metadata"):
            return ()
        return _unchanged_scopes(entry, scopes, source)

    return select


def assert_current_dated_routes(root, index, generations):
    """Bind selected routes again only if the compact lineage selector advanced."""
    from . import storage
    from .contract import LineageError

    with storage.publication_lock(root):
        if (root / ".pending.json").exists():
            raise LineageError("pending lineage publication; recover it before dated pricing correction")
        if storage.index_state(root) == index.get("projection_state"):
            return
        for symbol, generation in generations.items():
            entry = storage.read_index(root, symbol)["symbols"].get(symbol, {})
            if entry.get("sha256") != generation:
                raise LineageError(f"{symbol}: dated pricing route changed before correction")


def _retired_source_asset_id(receipt, lookups, current):
    """Use the producer's last positive own-label handoff after an exact 404."""
    unavailable = [
        lookup for lookup in lookups if lookup.get("lookup_kind") == "symbol" and lookup.get("lookup") == current
    ]
    if len(unavailable) != 1 or (
        unavailable[0].get("found"),
        unavailable[0].get("outcome"),
        unavailable[0].get("http_status"),
        unavailable[0].get("asset"),
    ) != (False, "not_found", 404, None):
        return None
    held = receipt.get("last_observed_symbol_lookup")
    asset = held.get("asset") if isinstance(held, dict) else None
    if (
        not isinstance(held, dict)
        or held.get("lookup_kind") != "symbol"
        or held.get("lookup") != current
        or (held.get("found"), held.get("outcome"), held.get("http_status")) != (True, "found", 200)
        or not isinstance(asset, dict)
        or asset.get("symbol") != current
        or asset.get("class") != "us_equity"
        or not isinstance(asset.get("id"), str)
        or not asset["id"]
    ):
        return None
    return asset["id"]


def historical_route(receipt, day, source_generation):
    """A renamed/reused label is a mapping choice, never a history replacement.

    Consume published UUID membership, an exact current or held own-label lookup and
    exact positive CUSIP observations. Missing or ambiguous membership supplies no
    alternative request. No correlation, price comparison, assignment construction
    or fresh metadata lookup happens here.
    """
    if receipt is None or receipt.get("source_sha256") != source_generation:
        return None
    evidence = receipt.get("evidence", {})
    lookups = evidence.get("asset_lookups", ())
    current = receipt["symbol"]
    current_ids = {
        lookup["asset"]["id"]
        for lookup in lookups
        if lookup.get("lookup_kind") == "symbol"
        and lookup.get("lookup") == current
        and lookup.get("found")
        and lookup.get("asset")
    }
    if len(current_ids) == 1:
        asset_id = next(iter(current_ids))
    else:
        asset_id = _retired_source_asset_id(receipt, lookups, current)
        if current_ids or asset_id is None:
            return None
    memberships = [
        member
        for member in receipt.get("identity_memberships", ())
        if asset_id in member["member_alpaca_asset_ids"] and current in member.get("member_tickers", ())
    ]
    if len(memberships) != 1:
        return None
    membership = memberships[0]
    owner = membership["security_id"]
    label, seen, before = current, {current}, None
    # Only completed same-CUSIP rename observations bound to this positive
    # owner select a route. Unlike exchanges and competing predecessors do not.
    while True:
        changes = [
            event
            for event in evidence.get("symbol_changes", ())
            if event["new_symbol"] == label
            and day < event["process_date"]
            and (before is None or event["process_date"] < before)
        ]
        if not changes:
            break
        if len(changes) != 1:
            return None
        event = changes[0]
        cusip = event.get("old_cusip")
        if not cusip or cusip != event.get("new_cusip"):
            return None
        ids = {
            lookup["asset"]["id"]
            for lookup in lookups
            if lookup.get("lookup_kind") == "cusip"
            and lookup.get("lookup") == cusip
            and lookup.get("found")
            and lookup.get("asset")
        }
        if (
            ids != {asset_id}
            or event["old_symbol"] in seen
            or event["old_symbol"] not in membership.get("member_tickers", ())
        ):
            return None
        label, before = event["old_symbol"], event["process_date"]
        seen.add(label)
    if label == current:
        return None
    return {"symbol": label, "asof": day, "owner": owner, "asset_id": asset_id}


def _successor_scope(receipt, asof):
    """Select an equivalent provider request for retained dates before a direct rename."""
    request = receipt.get("pricing_request") or {}
    source = receipt["symbol"]
    start = (request.get("history_start") or request.get("start") or "")[:10]
    end = (request.get("end_exclusive") or "")[:10]
    if not start or not asof or request.get("symbol") != source or request.get("asof") != asof or asof > end:
        return None
    evidence = receipt.get("evidence", {})
    changes = [event for event in evidence.get("symbol_changes", ()) if start <= event["process_date"] <= asof]
    outgoing = [event for event in changes if event["old_symbol"] == source]
    if len(outgoing) != 1:
        return None
    rename = outgoing[0]
    successor, effective, cusip = rename["new_symbol"], rename["process_date"], rename.get("old_cusip")
    labels = {source, successor}
    if len(labels) != 2 or not successor or not cusip or rename.get("new_cusip") != cusip:
        return None
    for event in changes:
        if event is rename:
            continue
        if event["process_date"] >= effective and labels.intersection(
            (event["old_symbol"], event["new_symbol"])
        ):
            return None
        if (event["old_symbol"] == successor and event.get("old_cusip") != cusip) or (
            event["new_symbol"] == successor and event.get("new_cusip") != cusip
        ):
            return None
    memberships = [
        member
        for member in receipt.get("identity_memberships", ())
        if labels.intersection(member["member_tickers"])
    ]
    if len(memberships) != 1 or not labels.issubset(memberships[0]["member_tickers"]):
        return None
    membership = memberships[0]
    # The CUSIP's canonical response names the successor. The two exact ticker
    # responses must select that same UUID, even when the old spelling is still active.
    required = {("symbol", source): labels, ("symbol", successor): {successor}, ("cusip", cusip): {successor}}
    ids = {}
    for lookup in evidence.get("asset_lookups", ()):
        key = (lookup.get("lookup_kind"), lookup.get("lookup"))
        if key not in required:
            continue
        asset = lookup.get("asset") or {}
        if key in ids or lookup.get("found") is not True or asset.get("symbol") not in required[key]:
            return None
        ids[key] = asset.get("id")
    if ids.keys() != required.keys() or len(set(ids.values())) != 1:
        return None
    asset_id = ids[("symbol", source)]
    if (
        not asset_id
        or asset_id not in membership["member_alpaca_asset_ids"]
        or not membership.get("security_id")
    ):
        return None
    return (
        start,
        effective,
        {"symbol": successor, "asof": asof, "owner": membership["security_id"], "asset_id": asset_id},
    )


def _own_label_mapping(receipt, asof):
    """Identify the same-label owner and whether its prior rolling date is usable."""
    request = receipt.get("pricing_request") or {}
    prior = request.get("asof")
    symbol = receipt["symbol"]
    evidence = receipt.get("evidence", {})
    if (
        not prior
        or not asof
        or prior > asof
        or prior != (request.get("end_exclusive") or "")[:10]
        or request.get("symbol") != symbol
        or any(
            symbol in (change["old_symbol"], change["new_symbol"])
            for change in evidence.get("symbol_changes", ())
        )
    ):
        return None
    exact = [
        item
        for item in evidence.get("asset_lookups", ())
        if item.get("lookup_kind") == "symbol" and item.get("lookup") == symbol
    ]
    if len(exact) != 1 or exact[0].get("found") is not True:
        return None
    asset = exact[0].get("asset") or {}
    members = [m for m in receipt.get("identity_memberships", ()) if symbol in m["member_tickers"]]
    if (
        asset.get("symbol") != symbol
        or asset.get("class") != "us_equity"
        or asset.get("status") not in ("inactive", "active")
        or not asset.get("id")
        or len(members) != 1
        or not members[0].get("security_id")
        or asset["id"] not in members[0]["member_alpaca_asset_ids"]
    ):
        return None
    mapping = {"symbol": symbol, "asof": prior, "owner": members[0]["security_id"], "asset_id": asset["id"]}
    return mapping, asset["status"] == "inactive" and prior < asof


def _before_split(receipt, day, previous):
    """Select the pre-split UUID's mapping for an already assigned session."""
    from libs.alpaca_end_of_day_security_correlation.action_identity import exact_cusip_lookup_asset
    from libs.alpaca_security_lineage.inference_evidence import provider_actions
    from libs.common.us_equity_market_session_calendar import surrounding_market_sessions

    evidence = receipt["evidence"]
    symbol = previous["symbol"]
    splits = [
        action
        for action in provider_actions(evidence)
        if action.get("action_type") in {"reverse_split", "forward_split"}
        and action.get("symbol") == symbol
        and day < (action.get("ex_date") or "") < previous["asof"]
    ]
    if len(splits) != 1:
        return None
    split = splits[0]
    old, new = split.get("old_cusip"), split.get("new_cusip")
    if not old or not new or old == new:
        return None
    before = exact_cusip_lookup_asset(evidence, old)
    after = exact_cusip_lookup_asset(evidence, new)
    if (
        not before
        or not after
        or before.get("symbol") != symbol
        or after.get("symbol") != symbol
        or after["id"] != previous["asset_id"]
        or before["id"] == after["id"]
        or [
            member["security_id"]
            for member in receipt["identity_memberships"]
            if before["id"] in member["member_alpaca_asset_ids"]
        ]
        != [previous["owner"]]
    ):
        return None
    sessions = surrounding_market_sessions(split["ex_date"])
    if not sessions or day >= sessions[0]:
        return None
    return {**previous, "asof": sessions[0], "asset_id": before["id"]}


def route_selector(root, index):
    """Lend selected receipt facts lazily and once per selected lineage generation."""
    from . import storage

    receipts = {}
    successors = {}
    own_labels = {}

    def select(symbol, day, source_generation, asof):
        indexed = index["symbols"].get(symbol)
        if (
            not source_generation
            or indexed is None
            or indexed.get("source_sha256") != source_generation
            or not isinstance(indexed.get("sha256"), str)
            or not indexed["sha256"]
        ):
            return None
        receipt_key = symbol, indexed["sha256"]
        if receipt_key not in receipts:
            receipts[receipt_key] = storage.read_receipt(root, symbol, index)
        receipt = receipts[receipt_key]
        if not receipt or receipt.get("source_sha256") != source_generation:
            return None
        key = receipt_key, asof
        if key not in successors:
            successors[key] = _successor_scope(receipt, asof)
        scope = successors[key]
        route = (
            scope[2]
            if scope is not None and scope[0] <= day < scope[1]
            else historical_route(receipt, day, source_generation)
        )
        if route is None:
            if key not in own_labels:
                own_labels[key] = _own_label_mapping(receipt, asof)
            if own_labels[key] is None:
                return None
            previous, allow_rolling = own_labels[key]
            if day < previous["asof"]:
                owners = {
                    item["security_id"]
                    for item in receipt.get("identity_intervals", ())
                    if item["from"] <= day <= item["to"]
                }
                if owners == {previous["owner"]}:
                    # A split independently dates the earlier UUID. Today's
                    # status matters only for the ordinary rolling fallback.
                    route = _before_split(receipt, day, previous)
                    if route is None and allow_rolling:
                        route = previous
        if route is not None:
            return {**route, "lineage_generation": indexed["sha256"]}
        return None

    return select


def missing_summary_route(root, index):
    select = route_selector(root, index)

    def missing(entry, day):
        return select(entry["symbol"], day, entry.get("source_sha256"), entry["asof"])

    return missing
