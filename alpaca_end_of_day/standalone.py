"""Read the standalone twins' published assignments and prices, without a catalogue.

This is a resolved-data interface, not DataLibrary's online-availability contract.
The source symbol scopes a published dependency group; it never becomes an ID.
"""

import fcntl
import re
from collections import defaultdict
from contextlib import ExitStack, contextmanager
from copy import deepcopy
from datetime import date
from pathlib import Path, PurePosixPath

from libs.alpaca_end_of_day_reader.errors import EndOfDayReaderError
from libs.alpaca_end_of_day_reader.history import require_unique_observation
from libs.alpaca_lineage_build.acquisition import check_unavailable_pricing, unavailable_pricing
from libs.alpaca_lineage_build.contract import (
    LineageBusyError,
    document_digest,
    reusable_decision,
    selected_document,
)
from libs.alpaca_lineage_build.storage import (
    check_store,
    publication_lock,
    read_assignment_projection,
    read_boundaries,
    read_index,
    read_receipt,
    reader_snapshot,
    select_inputs,
)
from libs.alpaca_pricing_download.contract import (
    ADJUSTMENTS,
    COLUMNS,
    NEW_YORK,
    SUPPORTED_VERSIONS,
    decode_csv,
    json_bytes,
    symbol_label,
    timestamp,
)
from libs.alpaca_pricing_download.storage import (
    load_source,
    published_path,
    read_artifact,
    read_document,
    read_update,
)

from ._standalone_cache import GenerationCache


class StandaloneReaderError(RuntimeError):
    """A completed, consistent standalone publication cannot be read."""


class ReaderBusyError(StandaloneReaderError):
    """A producer owns a required lock; retry later or explicitly wait."""


class AmbiguousTickerError(StandaloneReaderError):
    """The ticker has multiple published identities; select a public ID."""


class UnservableHistoryError(StandaloneReaderError):
    """Completed assignments select conflicting or duplicate daily observations."""


class HistoryPrefixChanged(StandaloneReaderError):
    """An extension changes earlier source selection; select the affected history."""


def _date(value, name):
    if value is None or type(value) is date:
        return value
    if isinstance(value, str):
        try:
            parsed = date.fromisoformat(value)
            if parsed.isoformat() == value:
                return parsed
        except ValueError:
            pass
    raise ValueError(f"{name} must be a date or YYYY-MM-DD")


def _public_id(value):
    if not isinstance(value, str) or re.fullmatch(r"[0-9a-fA-F]{64}", value) is None:
        raise ValueError("public_id must be a 64-hex ID")
    return value.lower()


def _symbol(value):
    if not isinstance(value, str) or re.fullmatch(r"[A-Z][A-Z0-9.-]*", value.strip().upper()) is None:
        raise ValueError("symbol must be a ticker label")
    return symbol_label(value)


def _assignments(boundaries, receipt, *, include_unresolved=False):
    for kind in ("completed_years", "current_year", "current_month"):
        for entry in boundaries[kind]["adjustments"]:
            for segment in entry["segments"]:
                if kind == "current_year" and segment["from"][:7] >= receipt["anchor_month"]:
                    continue
                if include_unresolved or segment["branch"] == "correlated":
                    yield entry["adjustment"], kind, segment


def _identity(segment):
    return segment["security_identity"]["security_id"]


def _matches(assignments, symbol=None):
    selected = {
        _identity(segment)
        for source_symbol, items in assignments.items()
        for _, _, segment in items
        if symbol is None or source_symbol == symbol or segment.get("historical_symbol") == symbol
    }
    results = []
    for public_id in sorted(selected):
        matching = [
            (adjustment, segment)
            for items in assignments.values()
            for adjustment, _, segment in items
            if _identity(segment) == public_id
        ]
        results.append(
            {
                "public_id": public_id,
                "tickers": sorted({s["historical_symbol"] for _, s in matching}),
                "first_session": min(s["from"] for _, s in matching),
                "last_session": max(s["to"] for _, s in matching),
                "adjustments": [name for name in ADJUSTMENTS if any(a == name for a, _ in matching)],
            }
        )
    for result in results:
        label = getattr(assignments, "historical_labels", {}).get(result["public_id"])
        if label:
            result["tickers"] = sorted(set(result["tickers"]) | {label["change"]["new"]})
    return results


def _group_securities(assignments):
    securities = _matches(assignments)
    for security in securities:
        matching = [
            (source, segment)
            for source, items in assignments.items()
            for _, _, segment in items
            if _identity(segment) == security["public_id"]
        ]
        security["read_symbol"] = min(source for source, _ in matching)
        security["latest_tickers"] = sorted(
            {
                segment["historical_symbol"]
                for _, segment in matching
                if segment["to"] == security["last_session"]
            }
        )
    return securities


def _group_evidence(assignments, sources, receipts, generations, generation):
    """Project published evidence, without inferring metadata or action ownership.

    A dependency group can contain unrelated securities. Action symbols, current
    asset lookups and the request's asof are evidence, not historical ownership,
    dated listing metadata or an adjustment-calculation timestamp.
    """
    securities = _group_securities(assignments)
    projected = {}
    for symbol, items in assignments.items():
        compact = {}
        for adjustment, _, segment in items:
            value = {
                name: segment.get(name)
                for name in (
                    "from",
                    "to",
                    "historical_symbol",
                    "canonical_security",
                    "security_identity",
                    "ticker_ownership_interval",
                )
            }
            key = json_bytes(value)
            if key not in compact:
                compact[key] = {**value, "adjustments": []}
            if adjustment not in compact[key]["adjustments"]:
                compact[key]["adjustments"].append(adjustment)
        projected[symbol] = {
            "lineage_generation": generations[symbol],
            "pricing_generation": receipts[symbol]["source_sha256"],
            **(
                {
                    "pricing_request": sources[symbol]["latest_request"],
                    "history_start": sources[symbol]["history_start"],
                }
                if sources is not None
                else {"pricing_request": receipts[symbol].get("pricing_request")}
            ),
            "processed_through": receipts[symbol]["processed_through"],
            "evidence": receipts[symbol]["evidence"],
            "assignments": list(compact.values()),
        }
    return deepcopy(
        {
            "generation": generation,
            "source_symbols": sorted(receipts),
            "securities": securities,
            "provider_split_relations": next(
                (r["provider_split_relations"] for r in receipts.values() if r.get("provider_split_relations")),
                [],
            ),
            "security_relations": next(
                (
                    receipt["security_relations"]
                    for receipt in receipts.values()
                    if "security_relations" in receipt
                ),
                None,
            ),
            "sources": projected,
        }
    )


def _selected_path(cache, root, relative):
    # Only reused inside one locked read call. A later snapshot starts fresh.
    key = "selected_path", root, relative
    if key not in cache:
        cache[key] = published_path(root, relative)
    return cache[key]


def _pricing_manifest(root, source, kind, cache, retained=None):
    """Borrow the selected pricing producer's compact payload descriptors."""
    from libs.alpaca_lineage_build.recovery_handoffs import recall

    boundary = source["boundaries"][kind]
    # The legacy date projection lends this exact manifest and its raw rows to
    # lineage. Form the existing path-bound key even when the document is held.
    manifest_key = "selected_manifest", root / boundary["manifest"], source["symbol"], kind, boundary["sha256"]
    if manifest_key not in cache:
        held = recall(
            Path(root).parent.parent.parent,
            "pricing_partition_document",
            (source["symbol"], kind, boundary["sha256"]),
        )
        if held is not None:
            cache[manifest_key] = held
            return held
        manifest_path = _selected_path(cache, root, boundary["manifest"])
        manifest = (
            retained.document(manifest_path, boundary["sha256"])
            if retained is not None
            else read_document(manifest_path)
        )
        if (
            manifest.get("schema_version") not in SUPPORTED_VERSIONS
            or manifest.get("symbol") != source["symbol"]
            or manifest.get("boundary") != "alpaca_pricing_" + kind
        ):
            raise StandaloneReaderError("pricing boundary has a different owner or version")
        cache[manifest_key] = manifest
    elif retained is not None:
        retained.ledger.record("manifest_reuses")
    return cache[manifest_key]


def _rows(root, source, kind, adjustment, cache, retained=None):
    # Only the selected physical payload is opened. Alias equality and source
    # validation belong to the downloader, not to this consumer.
    boundary = source["boundaries"][kind]
    binding = source["symbol"], kind, boundary["sha256"]
    rows_key = "selected_rows", str(root), binding, adjustment
    if rows_key in cache:
        return cache[rows_key]
    from libs.alpaca_lineage_build.recovery_handoffs import recall

    # The handoff covers the whole partition. Resolve it once for this
    # locked assembly, including when no producer rows were carried.
    held_key = "held_partition", str(root), binding
    if held_key not in cache:
        cache[held_key] = recall(Path(root).parent.parent.parent, "pricing_partition", binding)
    held = cache[held_key]
    if held is not None:
        cache[rows_key] = held[adjustment]
        return cache[rows_key]
    manifest = _pricing_manifest(root, source, kind, cache, retained)
    entry = next(item for item in manifest["adjustments"] if item["adjustment"] == adjustment)
    if entry["storage"] == "empty":
        cache[rows_key] = ()
        return cache[rows_key]
    if entry["storage"] not in {"file", "exact_copy"}:
        raise StandaloneReaderError("unsupported pricing storage selection")
    relative = str(PurePosixPath(boundary["manifest"]).parent / entry["file"])
    payload = _selected_path(cache, root, relative)
    payload_key = "selected_payload", payload, entry["sha256"]
    if payload_key not in cache:
        cache[payload_key] = (
            retained.rows(payload, entry["sha256"])
            if retained is not None
            else decode_csv(
                read_artifact(payload, purpose="reader_selected_payload", selector_sha256=entry["sha256"])
            )
        )
    elif retained is not None:
        retained.ledger.record("payload_reuses")
    cache[rows_key] = cache[payload_key]
    return cache[rows_key]


def _extension_segments(segments, skip, offset, additions):
    """Yield newly selected positions without opening an accepted-only partition."""
    from bisect import bisect_right

    for segment in segments:
        start = segment["row_start"] - 1 + offset
        end = segment["row_end"] + offset
        index = bisect_right(additions, start, key=lambda run: run[1])
        while index < len(additions) and additions[index][0] < end:
            left, right = additions[index]
            yield {**segment, "row_start": max(left, start) - offset + 1, "row_end": min(right, end) - offset}
            index += 1
        if skip < end:
            yield {**segment, "row_start": max(start, skip) - offset + 1}


def _history(
    assignments,
    sources,
    store,
    public_id,
    adjustment,
    cache,
    retained=None,
    *,
    prefix=None,
    coverage_out=None,
    io_cache=None,
    minimum_session=None,
    maximum_session=None,
):
    from bisect import bisect_left, bisect_right

    from ._history_coverage import extend_coverage

    def session_day(row):
        key = "session", row[0]
        if key not in cache:
            cache[key] = timestamp(row[0]).astimezone(NEW_YORK).date().isoformat()
        return cache[key]

    selected = []
    for symbol, items in assignments.items():
        by_boundary = defaultdict(list)
        for view, kind, segment in items:
            if view == adjustment and _identity(segment) == public_id:
                # DO NOT REMOVE WITHOUT USER AUTH!#
                # Numerical source choice belongs to the lineage producer. Read
                # its completed choice; never reselect a winner from windowed
                # coverage, current labels, price magnitudes or filesystem state.
                selection = segment.get("observation_selection")
                if selection == "superseded":
                    continue
                if selection == "conflict":
                    raise UnservableHistoryError("producer could not establish an observation source")
                if (minimum_session is None or segment["to"] >= minimum_session) and (
                    maximum_session is None or segment["from"] <= maximum_session
                ):
                    by_boundary[kind].append(segment)
        for kind, segments in by_boundary.items():
            if prefix is not None:
                skip = prefix["rows"].get(symbol, {}).get(adjustment, 0)
                offset = prefix["offsets"][symbol][adjustment][kind]
                additions = prefix.get("added_positions", {}).get(symbol, {}).get(adjustment, ())
                segments = list(_extension_segments(segments, skip, offset, additions))
                if not segments:
                    continue
            root = _selected_path(cache, store, f"end_of_day/pricing/{symbol}")
            row_cache = io_cache.setdefault(symbol, {}) if io_cache is not None else cache
            rows = _rows(root, sources[symbol], kind, adjustment, row_cache, retained)
            for segment in segments:
                start, end = segment["row_start"], segment["row_end"]
                if not 1 <= start <= end <= len(rows):
                    raise StandaloneReaderError("lineage row selection exceeds its pricing boundary")
                # DO NOT REMOVE WITHOUT USER AUTH!#
                # Numerical selection and dated labels are independent producer
                # decisions. Preserve every accepted label, including ambiguity.
                labels = tuple(segment.get("observation_tickers", [segment["historical_symbol"]]))
                if minimum_session is not None and segment["from"] < minimum_session:
                    start = 1 + bisect_left(rows, minimum_session, start - 1, end, key=session_day)
                if maximum_session is not None and segment["to"] > maximum_session:
                    end = bisect_right(rows, maximum_session, start - 1, end, key=session_day)
                selected.append((symbol, kind, rows, start, end, labels))
    # Exact physical aliases with identical accepted row and label selections
    # need only one assembly. All views consume the same producer decision.
    # Decoded rows remain alive in this call's cache, so their object IDs are stable.
    key = (
        "assembled_history",
        public_id,
        tuple((symbol, kind, id(rows), start, end, label) for symbol, kind, rows, start, end, label in selected),
    )
    if key in cache:
        if coverage_out is not None:
            # Only the newly selected sources are shared. Each view extends
            # its own accepted coverage, even for an identical fresh suffix.
            if prefix is None:
                coverage_out.update(cache[("coverage_order", key)])
            else:
                coverage_out.update(
                    extend_coverage(cache[("fresh_sources", key)], prefix["coverage"][adjustment])
                )
            return cache[key]
        # Export and serving borrow read-only bars inside this one assembly.
        if io_cache is not None:
            return cache[key]
        # Public view results remain independently mutable.
        return [{**bar, "tickers": list(bar["tickers"])} for bar in cache[key]]
    observations, coverage = {}, set()
    for symbol, _, rows, start, end, label in selected:
        for row in rows[start - 1 : end]:
            if prefix is not None:
                day = session_day(row)
                span = prefix.get("accepted_span")
                overlaps = span[0] <= day <= span[1] if span else day <= prefix["last_session"]
                if overlaps and day not in prefix.get("fillable_sessions", ()):
                    raise HistoryPrefixChanged("new assigned observations overlap the approved history")
            if coverage_out is not None:
                coverage.add(symbol)
            if row[0] in observations:
                # A completed choice identifies one complete source bundle.
                # Encountering two selected observations selects owning recovery,
                # never another comparison, coverage rank or label preference.
                try:
                    require_unique_observation(row[0], 2)
                except EndOfDayReaderError as error:
                    raise UnservableHistoryError(str(error)) from error
            observations[row[0]] = row, symbol, label
    if coverage_out is not None:
        old_coverage = prefix["coverage"][adjustment] if prefix is not None else None
        order = extend_coverage(coverage, old_coverage)
        coverage_out.update(order)
        if prefix is None:
            cache[("coverage_order", key)] = order
        else:
            cache[("fresh_sources", key)] = coverage
    chosen = ((row, list(label)) for _, (row, _, label) in sorted(observations.items()))
    if retained is not None:
        retained.ledger.record("uncontested_observations", len(observations))
    result, sessions, session_reuses = [], set(), 0
    for row, tickers in chosen:
        if ("session", row[0]) in cache:
            session_reuses += 1
        session = session_day(row)
        if session in sessions:
            raise UnservableHistoryError("multiple observations for one daily session")
        sessions.add(session)
        record = {"session": session, "tickers": tickers}
        record.update(zip(COLUMNS, row))
        result.append(record)
    cache[key] = result
    if retained is not None:
        retained.ledger.record("session_reuses", session_reuses)
    return result


def _read_views(
    assignments,
    sources,
    store,
    public_id,
    adjustments,
    start,
    end,
    retained=None,
    *,
    prefix=None,
    coverage_out=None,
    io_cache=None,
    dated_interval=None,
    minimum_session=None,
    maximum_session=None,
    project_labels=True,
):
    def labels(views):
        interval = getattr(assignments, "historical_labels", {}).get(public_id)
        if (
            project_labels
            and interval
            and coverage_out is None
            and not (
                start
                and start.isoformat() > interval["change"]["last"]
                or end
                and end.isoformat() < interval["change"]["first"]
            )
        ):
            from libs.alpaca_lineage_build.historical_labels import project_views

            return project_views(views, interval["change"])
        return views

    if dated_interval is not None and coverage_out is None:
        from libs.alpaca_pricing_download.dated_publication import assemble

        def suffix(first, last):
            return _read_views(
                assignments,
                sources,
                store,
                public_id,
                adjustments,
                first,
                last,
                retained,
                io_cache=io_cache,
                minimum_session=first.isoformat() if first else None,
                maximum_session=last.isoformat() if last else None,
                project_labels=False,
            )

        return labels(assemble(store, dated_interval, adjustments, start, end, suffix))
    views, cache = {}, {}
    for adjustment in adjustments:
        selected_coverage = {} if coverage_out is not None else None
        incremental = (
            {"prefix": prefix, "coverage_out": selected_coverage}
            if prefix is not None or coverage_out is not None
            else {}
        )
        if minimum_session is not None:
            incremental["minimum_session"] = minimum_session
        if maximum_session is not None:
            incremental["maximum_session"] = maximum_session
        if io_cache is not None:
            incremental["io_cache"] = io_cache
        bars = _history(
            assignments,
            sources,
            store,
            public_id,
            adjustment,
            cache,
            retained,
            **incremental,
        )
        if coverage_out is not None:
            coverage_out[adjustment] = selected_coverage
        # Bounds follow source selection, never change the winning source.
        if start is not None or end is not None:
            first = start.isoformat() if start else None
            last = end.isoformat() if end else None
            bars = [
                bar
                for bar in bars
                if (first is None or bar["session"] >= first) and (last is None or bar["session"] <= last)
            ]
        views[adjustment] = {"bar_count": len(bars), "bars": bars}
    return labels(views)


class StandaloneReader:
    """Credential-free resolved pricing from an explicit standalone store.

    Each method pins its selected group with sorted pricing shared locks.
    A brief publication handshake leaves unrelated groups free to publish.
    No persistent index, cache, catalogue, download or acknowledgement is created.
    Results are snapshots of one completed group, not promises of online status.
    """

    def __init__(self, store: Path | str, *, wait: bool = False, cache_bytes: int = 0):
        from . import _validate_api_change_log

        _validate_api_change_log()
        if type(wait) is not bool:
            raise ValueError("wait must be a boolean")
        self.store = Path(store).absolute()
        self.wait = wait
        self._cache = GenerationCache(cache_bytes)

    def cache_info(self) -> dict:
        """Return bounded RAM-cache accounting; the cache is never a source selector."""
        return self._cache.info()

    @contextmanager
    def _snapshot(
        self,
        symbol,
        *,
        include_assignments=True,
        reuse_documents=False,
        expected=None,
        include_unresolved=False,
        before_payloads=None,
        wait=None,
        writer_view=None,
        export_selection=False,
    ):
        try:
            if export_selection:
                with self._export_snapshot(
                    expected, **({"borrow_receipts": True} if export_selection == "acquisition" else {})
                ) as snapshot:
                    yield snapshot
                return
            if writer_view is not None and expected is None:
                raise StandaloneReaderError("accepted lineage view requires selected generation references")
            loader = self._cache.document if self._cache.maximum_bytes else None
            if reuse_documents:
                # Private to this lock handshake: parse each selected document
                # once, with no serialization merely to cache it. Nothing from
                # this private dictionary is exposed to callers.
                documents = {}

                def loader(path, generation):
                    key = path, generation
                    if key not in documents:
                        documents[key] = selected_document(path, generation)
                        self._cache.ledger.record("selected_document_reads")
                    else:
                        self._cache.ledger.record("selected_document_reuses")
                    return documents[key]

            def select(root):
                if expected is None:
                    return select_inputs(root, symbol, selected_loader=loader)
                # Serving passes its worker-owned index view through this boundary.
                # That owner prevents lineage publication throughout consumption;
                # DO NOT discard the view and reopen the index for each member.
                # Ordinary readers instead select around the pricing-lock handshake.
                selected = (
                    {name: read_index(root, name)["symbols"].get(name) for name in expected["lineage"]}
                    if writer_view is None
                    else writer_view.select(self.store, expected["lineage"])
                )
                if any(
                    (entry["sha256"] if entry is not None else None) != expected["lineage"][name]
                    for name, entry in selected.items()
                ):
                    raise StandaloneReaderError("selected lineage generation changed")
                return selected

            with reader_snapshot(
                self.store,
                select,
                wait=self.wait if wait is None else wait,
                selected_loader=loader,
                include_boundaries=False,
                writer_view=writer_view,
            ) as snap:
                seed = snap["receipts"][symbol]
                selected_sources = seed["input_sources"]
                if expected is not None and selected_sources != expected["pricing"]:
                    raise StandaloneReaderError("selected pricing generations changed")
                absent = unavailable_pricing(seed)
                check_unavailable_pricing(self.store, absent, snap["locked"])
                sources, assignments, generations, all_assignments = {}, {}, {}, {}
                for name in sorted(selected_sources):
                    # Lineage and pricing have separate publication owners. Even a
                    # pinned lineage view cannot establish current pricing after
                    # an independent downloader ran. Carry a prepared source only
                    # if its selector identity is unchanged under this lock;
                    # otherwise select it afresh, without checking payloads.
                    pricing = published_path(self.store, f"end_of_day/pricing/{name}")
                    if name not in snap["locked"] or published_path(pricing, ".pending.json").exists():
                        raise StandaloneReaderError("pricing publication incomplete; resume downloader first")
                    from libs.alpaca_lineage_build.recovery_handoffs import selected_source

                    held = selected_source(self.store, name)
                    if held is None:
                        source = load_source(pricing, name)
                        source_generation = document_digest(source) if source is not None else None
                    else:
                        source, source_generation = held
                    if (
                        source is None
                        or read_update(pricing) is not None
                        or source_generation != selected_sources[name]
                    ):
                        raise StandaloneReaderError("lineage awaits changed pricing; run lineage first")
                    receipt = snap["receipts"][name]
                    entry = snap["entries"].get(name)
                    if (
                        receipt is None
                        or entry is None
                        or not reusable_decision(entry)
                        or not reusable_decision(receipt)
                        or entry["correlation_policy"] != receipt["correlation_policy"]
                    ):
                        raise StandaloneReaderError("lineage is missing or uses older rules; run lineage first")
                    if (
                        receipt["input_sources"] != selected_sources
                        or unavailable_pricing(receipt) != absent
                        or receipt["source_sha256"] != selected_sources[name]
                        or receipt["pricing_boundaries"] != source["boundaries"]
                        or receipt["anchor_month"] != source["anchor_month"]
                    ):
                        raise StandaloneReaderError("lineage group selects different input generations")
                    sources[name] = source
                    generations[name] = snap["entries"][name]["sha256"]
                receipts = {name: snap["receipts"][name] for name in selected_sources}
                if before_payloads is not None:
                    before_payloads()
                if include_assignments:
                    root = self.store / "end_of_day/lineage"
                    for name, receipt in receipts.items():
                        from libs.alpaca_lineage_build.assignment_handoff import selected

                        # Serving consumes the lineage producer's shared-view
                        # projection. Legacy selected boundaries still require
                        # assembly; a completed handoff never reopens its body.
                        handoffs = (
                            {kind: selected(receipt, kind) for kind in receipt["boundaries"]}
                            if include_unresolved
                            else {}
                        )
                        boundaries = {
                            kind: read_assignment_projection(
                                root, receipt, kind, handoff, selected_loader=loader
                            )
                            for kind, handoff in handoffs.items()
                            if handoff is not None
                        }
                        missing = receipt["boundaries"].keys() - boundaries.keys()
                        if missing:
                            boundaries.update(
                                read_boundaries(root, receipt, selected_loader=loader, kinds=missing)
                            )
                        assignments[name] = tuple(_assignments(boundaries, receipt))
                        if include_unresolved:
                            all_assignments[name] = tuple(
                                _assignments(boundaries, receipt, include_unresolved=True)
                            )
                if any(r.get("historical_label_intervals") for r in receipts.values()):
                    from libs.alpaca_lineage_build.historical_labels import with_labels

                    assignments = with_labels(assignments, receipts, absent)
                values = assignments, sources, document_digest(generations), receipts, generations
                yield (*values, all_assignments) if include_unresolved else values
        except LineageBusyError as error:
            raise ReaderBusyError(str(error)) from error
        except StandaloneReaderError:
            raise
        except (OSError, RuntimeError, ValueError, KeyError, TypeError, StopIteration) as error:
            raise StandaloneReaderError(f"cannot read standalone publication: {error}") from error

    @contextmanager
    def _export_snapshot(self, expected, *, borrow_receipts=False):
        """Consume catalogue-selected bodies once while the export holds the store gate.

        The completed serving selector guarantees membership, generations and
        compatibility. The exporter holds the shared operation lock for this lifetime;
        writers must take its exclusive side. Do not reopen the lineage index,
        inspect pending/update paths, authenticate upstream generations, or
        repeat store acceptance here. Only selected bodies and payloads are work.
        Selected pricing locks retain the reader's nonblocking busy contract.
        """
        root = self.store / "end_of_day/lineage"
        index = {"symbols": {name: {"sha256": token} for name, token in expected["lineage"].items()}}
        sources, assignments, selections = {}, {}, {}
        with ExitStack() as locks:
            for name in sorted(expected["pricing"]):
                pricing = published_path(self.store, f"end_of_day/pricing/{name}")
                stream = locks.enter_context((pricing / ".download.lock").open("rb"))
                try:
                    fcntl.flock(stream.fileno(), fcntl.LOCK_SH | fcntl.LOCK_NB)
                except BlockingIOError as error:
                    raise ReaderBusyError("CSV export source is busy; retry later") from error
            for name in sorted(expected["pricing"]):
                pricing = published_path(self.store, f"end_of_day/pricing/{name}")
                source = load_source(pricing, name)
                if source is None:
                    raise StandaloneReaderError("selected pricing publication is missing")
                receipt = read_receipt(root, name, index)
                boundaries = read_boundaries(root, receipt)
                sources[name] = source
                selections[name] = (
                    receipt
                    if borrow_receipts
                    else {
                        f: receipt[f]
                        for f in ("dated_price_intervals", "historical_label_intervals", "price_basis_limits")
                        if f in receipt
                    }
                )
                assignments[name] = tuple(_assignments(boundaries, receipt))
            from ._standalone_group import dated_intervals

            if any(r.get("historical_label_intervals") for r in selections.values()):
                from libs.alpaca_lineage_build.historical_labels import with_labels

                assignments = with_labels(assignments, selections, set(expected["lineage"]) - set(sources))
            yield (
                assignments,
                sources,
                dated_intervals(selections, set(expected["lineage"]) - set(sources)),
                selections,
            )

    def resolve_ticker(self, symbol: str) -> dict:
        """List IDs assigned to this source or bearing its historical label in the group.

        Source aliases need not equal the dated trading label. This lookup selects
        existing assignments; it never creates an identity from the request label.
        No price payload is read.
        """
        from . import API_VERSION

        symbol = _symbol(symbol)
        with self._snapshot(symbol) as (assignments, _, generation, _, _):
            return {
                "api_version": API_VERSION,
                "boundary": "standalone_ticker_resolution",
                "generation": generation,
                "symbol": symbol,
                "matches": _matches(assignments, symbol),
            }

    def list_published_sources(self) -> dict:
        """List existing indexed source publications, without opening prices.

        This is a roster of publication locators, not an online catalogue or a
        promise that each source is currently readable. Resolve groups through
        get_evidence/get_histories; compare generations to detect changed inputs.
        """
        from . import API_VERSION

        try:
            check_store(self.store)
            root = published_path(self.store, "end_of_day/lineage")
            with publication_lock(root, wait=self.wait):
                if published_path(root, ".pending.json").exists():
                    raise StandaloneReaderError("lineage publication incomplete; resume lineage first")
                index = read_index(root)
                generations = {symbol: entry["sha256"] for symbol, entry in index["symbols"].items()}
            # This roster certifies indexed publications only. Readability and
            # freshness belong to a later selected-group read; DO NOT turn listing
            # into a universe-wide receipt, pricing or pending-marker inspection.
            return {
                "api_version": API_VERSION,
                "boundary": "standalone_published_sources",
                "generation": document_digest(generations),
                "sources": [
                    {"symbol": symbol, "generation": generation} for symbol, generation in generations.items()
                ],
            }
        except LineageBusyError as error:
            raise ReaderBusyError(str(error)) from error
        except StandaloneReaderError:
            raise
        except (OSError, RuntimeError, ValueError, KeyError, TypeError) as error:
            raise StandaloneReaderError(f"cannot read standalone publication: {error}") from error

    def get_evidence(self, symbol: str) -> dict:
        """Read a completed group's published evidence and resolved assignments.

        Securities include a source locator and all latest observed labels; a
        tie is not silently broken. No prices are decoded and no rules replayed.
        Asset metadata is a provider lookup snapshot, not a dated listing fact.
        Corporate actions remain group evidence, not assigned security events.
        """
        from . import API_VERSION

        symbol = _symbol(symbol)
        with self._snapshot(symbol) as (assignments, sources, generation, receipts, generations):
            return {
                "api_version": API_VERSION,
                "boundary": "standalone_group_evidence",
                "symbol": symbol,
                **_group_evidence(assignments, sources, receipts, generations, generation),
            }

    def open_published_evidence(self):
        """Select completed lineage metadata once, without consulting pricing.

        The context holds the lineage publication gate while the caller consumes
        its selected groups. No freshness pass, upstream verification, pricing
        locks, source manifests or directory discovery are involved.
        """
        from ._published_evidence import open_published_evidence

        return open_published_evidence(self.store, wait=self.wait)

    def get_generation(self, symbol: str) -> str:
        """Check current receipts/pricing/pending work without loading assignment boundaries.

        Uses the same lock handshake and freshness gates as a history read. This
        checks a previously consumed boundary; it does not reconstruct its content.
        """
        symbol = _symbol(symbol)
        with self._snapshot(symbol, include_assignments=False) as (_, _, generation, _, _):
            return generation

    @contextmanager
    def open_group(self, symbol: str):
        """Consume a completed group's full histories under one lock handshake.

        The returned snapshot exposes a compact summary and explicit-ID history
        reads. Closing releases all working data and pricing locks; its small
        freshness token can still check_current() before downstream publication.
        """
        with self._open_group(symbol) as group:
            yield group

    @contextmanager
    def _open_group(
        self,
        symbol,
        *,
        expected=None,
        include_unresolved=False,
        shared_cache=False,
        before_payloads=None,
        wait=None,
        writer_view=None,
        export_selection=False,
    ):
        """Shared locked consumption for inspection, serving production and reads."""
        from ._standalone_group import ExportGroup, GroupSnapshot

        symbol = _symbol(symbol)
        options = {"reuse_documents": True}
        if export_selection:
            options["export_selection"] = export_selection
        if writer_view is not None:
            options["writer_view"] = writer_view
        if wait is not None:
            options["wait"] = wait
        if expected is not None:
            options["expected"] = expected
        if include_unresolved:
            options["include_unresolved"] = True
        if before_payloads is not None:
            options["before_payloads"] = before_payloads
        manager = self._snapshot(symbol, **options)
        snapshot = manager.__enter__()
        group = None
        try:
            if export_selection:
                group = ExportGroup(self.store, *snapshot)
            else:
                group = GroupSnapshot(self, symbol, *snapshot, shared_cache=shared_cache)
            yield group
        finally:
            if group is not None:
                group.close()
            # Do not inject consumer exceptions into _snapshot's owner-error
            # translation. A downstream publication failure must retain its type.
            manager.__exit__(None, None, None)

    def get_history(self, symbol: str, adjustment: str = "raw", *, public_id=None, start=None, end=None) -> dict:
        """Read a resolved continuation, with inclusive session bounds.

        The symbol locates the publication group. If reused, an explicit public ID
        is required. Bounds filter values, never guess which identity was intended.
        Numeric CSV values remain exact strings; no float conversion occurs.
        """
        result = self.get_histories(symbol, (adjustment,), public_id=public_id, start=start, end=end)
        return {
            "api_version": result["api_version"],
            "boundary": "standalone_resolved_pricing",
            "generation": result["generation"],
            "symbol": result["symbol"],
            "security": result["security"],
            "adjustment": adjustment,
            "range": result["range"],
            **result["views"][adjustment],
        }

    def get_histories(
        self,
        symbol: str,
        adjustments=ADJUSTMENTS,
        *,
        public_id=None,
        start=None,
        end=None,
        include_evidence=False,
    ) -> dict:
        """Read distinct requested views from one snapshot, in first-requested order.

        adjustments is a nonempty list/tuple of exact view names; commas belong
        to compound names. Physical aliases share decoded rows within the call;
        optional bounded RAM caching also retains them across calls. Selection,
        overlap policy and inclusive bounds match get_history.
        include_evidence adds the published group evidence from this same locked
        snapshot, never an independently selected or reacquired metadata view.
        """
        from . import API_VERSION

        symbol = _symbol(symbol)
        if type(include_evidence) is not bool:
            raise ValueError("include_evidence must be a boolean")
        if not isinstance(adjustments, (tuple, list)) or not adjustments:
            raise ValueError("adjustments must be a nonempty list or tuple")
        if any(adjustment not in ADJUSTMENTS for adjustment in adjustments):
            raise ValueError("unsupported adjustment")
        adjustments = tuple(dict.fromkeys(adjustments))
        public_id = _public_id(public_id) if public_id is not None else None
        start, end = _date(start, "start"), _date(end, "end")
        if start is not None and end is not None and start > end:
            raise ValueError("start must not be after end")
        with self._snapshot(symbol) as (assignments, sources, generation, receipts, generations):
            matches = _matches(assignments, symbol)
            if public_id is None:
                if len(matches) > 1:
                    raise AmbiguousTickerError("ticker has multiple public IDs; use --resolve then --public-id")
                if not matches:
                    raise StandaloneReaderError("no resolved pricing identity for this ticker")
                public_id = matches[0]["public_id"]
            selected = next((item for item in matches if item["public_id"] == public_id), None)
            if selected is None:
                raise StandaloneReaderError("public ID is unavailable for this ticker")
            if any(adjustment not in selected["adjustments"] for adjustment in adjustments):
                raise StandaloneReaderError("adjustment is unavailable for this public ID")
            from libs.alpaca_lineage_build.acquisition import unavailable_pricing

            from ._standalone_group import dated_intervals

            intervals = dated_intervals(receipts, unavailable_pricing(receipts[symbol]))
            views = _read_views(
                assignments,
                sources,
                self.store,
                public_id,
                adjustments,
                start,
                end,
                self._cache if self._cache.maximum_bytes else None,
                **({"dated_interval": intervals[public_id]} if public_id in intervals else {}),
            )
            return {
                "api_version": API_VERSION,
                "boundary": "standalone_resolved_pricing_views",
                "generation": generation,
                "symbol": symbol,
                "security": selected,
                "range": {
                    "start": start.isoformat() if start else None,
                    "end": end.isoformat() if end else None,
                    "inclusive": True,
                },
                "views": views,
                **(
                    {"evidence": _group_evidence(assignments, sources, receipts, generations, generation)}
                    if include_evidence
                    else {}
                ),
            }
