"""Accepted update obligations and restrictions shared by every processing phase."""

from uuid import uuid4

from libs.alpaca_pricing_download.contract import HISTORY_START
from libs.alpaca_security_lineage.lineage import compact_asset
from libs.common.debug_trace import event, traced

from . import mapping_advances
from .contract import LineageError, document_digest, failure_outcome, reusable_decision
from .selection import DependencyGraph


def obligation(item, previous=None):
    """An unfinished contract survives reselection, including catalogue absence."""
    previous = previous or {}
    if item.get("required_sourced_facts"):
        raise LineageError("authored fact requirements need explicit generic lineage recovery")
    keys = (
        "end_exclusive",
        "evidence_fingerprint",
        "acquisition_evidence_fingerprint",
        "pricing_start",
        "pricing_end_exclusive",
        "acquire",
        "required_pricing_acquisition",
        "invalidate_pricing",
        "refresh_metadata",
        "listing_date_after_utc",
        "required_history_check",
        "correction_id",
        "pricing_correction",
        "required_group",
        "required_numerical_completion",
        "required_numerical_mapping",
    )
    prior_id = previous.get("obligation_id")
    same = prior_id and all(item.get(k) == previous.get(k) for k in keys)
    result = {**item, "obligation_id": prior_id if same else uuid4().hex}
    mapped = previous.get("mapping_advance")
    if (
        mapped
        and mapped["obligation_id"] == prior_id
        and previous.get("status") != "complete"
        and mapping_advances.applicable_requirement(item, mapped)
    ):
        result["mapping_advance"] = {**mapped, "obligation_id": result["obligation_id"]}
    else:
        result.pop("mapping_advance", None)
    if same and previous.get("covered_history") and previous.get("status") != "complete":
        result["covered_history"] = previous["covered_history"]
    else:
        result.pop("covered_history", None)
    if previous.get("retired_uuid_observation") and previous.get("status") != "complete":
        # Group expansion can renew the workflow ID while the old label and
        # its retained UUID observation still describe the very same request.
        # The metadata owner checks cutoff, current label and UUID on use.
        result["retired_uuid_observation"] = previous["retired_uuid_observation"]
    if previous.get("dependency_suffixes"):
        # A metadata refinement can renew the workflow ID while the same
        # dependency request remains unfinished. Transfer its exact pricing
        # result. The consuming pricing owner still binds the peer, source,
        # dates and mapping; completing the work releases its receipts.
        if previous.get("status") == "complete":
            result["dependency_suffixes"] = {}
        elif same:
            result["dependency_suffixes"] = previous["dependency_suffixes"]
        else:
            own_request_continues = (
                (
                    pricing_target(item) == pricing_target(previous)
                    or conditional_dependency(item)
                    and conditional_dependency(previous)
                )
                and item.get("correction_id") == previous.get("correction_id")
                and not item.get("invalidate_pricing")
            )
            result["dependency_suffixes"] = {
                name: {**receipt, "obligation_id": result["obligation_id"]}
                for name, receipt in previous["dependency_suffixes"].items()
                if receipt.get("obligation_id") == prior_id
                and (name != receipt["owner"] or own_request_continues)
            }
    return result


def acquisition_fingerprint(item):
    """Older accepted obligations used one fingerprint for both requirements."""
    return item.get("acquisition_evidence_fingerprint", item.get("evidence_fingerprint"))


def pending_append(item, symbol, end):
    """Select a producer-approved advance held back by an unfinished lineage group."""
    outcome = item.get("outcome") or {}
    held = outcome.get("completion") or {}
    if (
        outcome.get("stage") == "completion"
        and held.get("approved_history_generation")
        and held.get("published_source_generation")
        and held["published_source_generation"] != held["approved_history_generation"]
        and symbol in held.get("pending_lineage_symbols", ())
        and item.get("obligation_id")
        and held.get("obligation_id") == item["obligation_id"]
        and held.get("required_history_check")
        and item.get("required_history_check")
        and held.get("required_end_exclusive") == end == pricing_target(item)
        and held.get("required_history_start") == item.get("pricing_start")
        and held.get("required_correction_id") == item.get("correction_id")
        and not item.get("invalidate_pricing")
        and held.get("published_through_exclusive")
        and held["published_through_exclusive"][:10] < end
    ):
        return held
    return None


def renewed_append(prior, renewed, symbol, end):
    """Carry an installed append across metadata-only refinement of its own obligation."""
    held = pending_append(prior, symbol, end)
    if (
        not held
        or not renewed.get("required_history_check")
        or renewed.get("invalidate_pricing")
        or pricing_target(renewed) != end
        or acquisition_fingerprint(prior) != acquisition_fingerprint(renewed)
        or any(
            prior.get(k) != renewed.get(k)
            for k in (
                "pricing_start",
                "correction_id",
                "pricing_correction",
                "required_numerical_mapping",
                "required_pricing_acquisition",
                "acquire",
            )
        )
    ):
        return None
    for label, before in prior.get("required_lookups", {}).items():
        after = renewed.get("required_lookups", {}).get(label)
        if not after or any(
            (before.get("asset") or {}).get(k) != (after.get("asset") or {}).get(k) for k in ("id", "symbol")
        ):
            return None
    return held["approved_history_generation"]


def correction_satisfied(item, generation, recorded_id=None):
    if not item.get("correction_id") or recorded_id == item["correction_id"]:
        return True
    completed = item.get("correction_completion") or {}
    return bool(generation) and (completed.get("correction_id"), completed.get("source_sha256")) == (
        item["correction_id"],
        generation,
    )


def numerical_satisfied(item, projection):
    """A pricing approval cannot stand in for a completed numerical repair."""
    return numerical_mapping_satisfied(item, projection) and numerical_completion_satisfied(item, projection)


def numerical_mapping_satisfied(item, projection):
    mapping = item.get("required_numerical_mapping")
    if mapping is not None:
        if (
            not isinstance(mapping, dict)
            or type(mapping.get("version")) is not int
            or mapping.get("version") != 1
        ):
            return False
        identifier = mapping.get("request", {}).get("numerical_mapping", {}).get("candidate_id")
        capability = (projection or {}).get("numerical_mapping_completed")
        if capability is not None:
            if (
                not isinstance(capability, dict)
                or type(capability.get("version")) is not int
                or capability.get("version") != 1
            ):
                return False
            completed = capability.get("candidate_ids", ())
        else:
            completed = [
                decision["candidate_id"]
                for decision in (projection or {}).get("numerical_mapping_assessments", {}).get("decisions", ())
            ]
        if not identifier or identifier not in completed:
            return False
    return True


def numerical_completion_satisfied(item, projection):
    """Recognize the completed numerical operation independently of mapping work."""
    required = item.get("required_numerical_completion")
    if required is None:
        return True
    return bool(
        isinstance(required, dict)
        and required.get("version") == 1
        and required.get("operation_id")
        and (projection or {}).get("retained_recovery")
        == {"version": 1, "operation_id": required["operation_id"]}
    )


def acknowledge_numerical_completions(store, work, entries, symbols):
    from . import universe_state

    # The published lineage selector owns the completed operation. Consume
    # that proof while it is still current, without extending its marker to
    # a later receipt or discarding the rest of the workflow obligation.
    completed = {
        symbol: work[symbol]
        for symbol in sorted(symbols)
        if work.get(symbol, {}).get("required_numerical_completion") is not None
        and numerical_completion_satisfied(work[symbol], entries.get(symbol, {}).get("projection"))
    }
    universe_state.acknowledge_numerical_completions(store, completed)
    for symbol, item in completed.items():
        current = dict(item)
        current.pop("required_numerical_completion")
        current["reasons"] = [
            reason for reason in current.get("reasons", ()) if reason != "numerical_selection_incomplete"
        ]
        work[symbol] = current


def replacement_fingerprint(lookups):
    """Bind a group's replacement to mappings, independently of mutable metadata."""
    # DO NOT REMOVE WITHOUT USER AUTH!#
    # A replacement is caused by the accepted label-to-identity mapping of the
    # complete group. Status/name edits and retry timing cannot renew that work;
    # a later mapping change must renew it even for an unchanged sibling source.
    # Bind this at handoff creation so consumers only compare the accepted token.
    return document_digest(
        {
            "identity_mappings": {
                label: [(value.get("asset") or {}).get(key) for key in ("id", "symbol")]
                for label, value in lookups.items()
            }
        }
    )


def evidence_requirement(item):
    """Approval/coverage changes do not renew an accepted evidence requirement."""
    baseline = item.get("evidence_fingerprint") or item["obligation_id"]
    if due := item.get("listing_date_after_utc"):
        return document_digest({"evidence": baseline, "listing_date_after_utc": due})
    return baseline


def conditional_dependency(item, *, published_correction=None):
    """A lineage retry may need a suffix probe before pricing selects acquisition.

    Older rows recorded an attempted delegation as acquire=True even with no
    pricing client. Only recognize that legacy route for lineage-only causes.
    An inherited correction ID on a dependency does not demand another
    acquisition once this source records it. An independent correction
    contract still owns its selected advance.
    """
    reasons = set(item.get("reasons", ()))
    return (
        bool(
            reasons
            & {"unfinished_lineage", "dependency_reconciliation", "unfinished_dependency_suffix_selection"}
        )
        and reasons
        <= {
            "unfinished_lineage",
            "dependency_reconciliation",
            "unfinished_work",
            "pending_lineage",
            "lineage_evidence",
            "changed_metadata",
            "changed_rules",
            "explicit_lineage_refresh",
            "legacy_membership_overlap",
            "unfinished_dependency_suffix_selection",
        }
        and (not item.get("correction_id") or item["correction_id"] == published_correction)
        and not any(
            item.get(key)
            for key in (
                "required_pricing_acquisition",
                "invalidate_pricing",
                "required_history_check",
                "pricing_correction",
                "required_numerical_mapping",
                "required_numerical_completion",
            )
        )
    )


def pricing_target(item, *, lineage_coverage=None):
    if lineage_coverage is not None and conditional_dependency(item):
        return lineage_coverage
    return item.get("pricing_end_exclusive", item["end_exclusive"])


def correction_advance_target(item):
    contract = item.get("pricing_correction") or {}
    if (
        not item.get("correction_id")
        or item.get("invalidate_pricing")
        or contract.get("scope") != "full_history"
        or contract.get("cause") != "selected_all_rows_changed"
        or contract.get("advance_end_exclusive") != pricing_target(item)
    ):
        return None
    return contract["advance_end_exclusive"]


def covers_pricing_start(item, request):
    """Coverage includes the accepted inclusive start, even for an empty source."""
    start = item.get("pricing_start")
    return start is None or (
        request is not None and (request.get("history_start") or HISTORY_START)[:10] <= start
    )


def lookup_fact(lookup):
    """Catalogue and exact lookup provenance do not change the identity fact."""
    return lookup.get("outcome"), compact_asset(lookup["asset"]) if lookup.get("asset") else None


def symbol_lookups(evidence):
    result = {}
    for value in evidence.values():
        for lookup in value["asset_lookups"]:
            if lookup.get("lookup_kind") != "symbol":
                continue
            label = lookup["lookup"]
            if label in result and lookup_fact(result[label]) != lookup_fact(lookup):
                raise LineageError(f"{label}: conflicting symbol evidence in selected group")
            result[label] = {k: lookup[k] for k in ("outcome", "http_status", "asset", "source") if k in lookup}
    return result


def work_graph(entries, work):
    """Accepted, unfinished relationships survive changes in provider evidence."""
    selected = {s: {**entry, "dependencies": set(entry["dependencies"])} for s, entry in entries.items()}
    for symbol, item in work.items():
        if item.get("status") == "complete":
            continue
        group = set(item.get("required_group", [])) | {symbol}
        for member in group:
            selected.setdefault(member, {"dependencies": set(), "asset_ids": []})["dependencies"].update(group)
    return DependencyGraph(selected)


def satisfied(item, entry, pending, *, approved=False, empty_through=None):
    # A matching publication stamp is one proof of completion. approved is only
    # supplied by the operation's generation-bound producer handoff below; it
    # must never be inferred from work.status, elapsed time or matching last rows.
    if not entry or not item.get("obligation_id"):
        return False
    projection = entry.get("projection") or {}
    stamped = projection.get("update_obligation_id") == item["obligation_id"]
    return (
        not pending
        and (
            not item.get("listing_date_after_utc")
            or projection.get("listing_date_after_utc") != item["listing_date_after_utc"]
        )
        and numerical_satisfied(item, projection)
        and covers_pricing_start(item, projection.get("pricing_request"))
        and (
            projection.get("processed_through", "")[:10] >= pricing_target(item)
            or (stamped or empty_through is not None and empty_through >= pricing_target(item))
            and conditional_dependency(item, published_correction=projection.get("history_correction_id"))
        )
        and (approved or stamped)
        and (
            not item.get("invalidate_pricing")
            or projection.get("acquisition_evidence_sha256") == acquisition_fingerprint(item)
        )
        and correction_satisfied(item, entry.get("source_sha256"), projection.get("history_correction_id"))
    )


def auxiliary_work(item):
    """Only dependency acquisition may finish with recorded missing pricing."""
    reasons = set(item.get("reasons", ()))
    return "dependency_reconciliation" in reasons and not reasons.intersection(
        {"initial_acquisition", "explicit_pricing_acquisition"}
    )


def satisfying_entry(symbol, item, entries, pending, *, approved=False):
    """Select completion from either the own receipt or its published auxiliary outcome."""
    entry = entries.get(symbol)
    if satisfied(item, entry, symbol in pending, approved=approved):
        return entry
    if entry or not item.get("obligation_id") or not auxiliary_work(item):
        return None
    group = set(item.get("required_group", ()))
    if group.intersection(pending):
        return None
    for member in sorted(group):
        entry = entries.get(member)
        published = (entry or {}).get("projection", {}).get("unavailable_obligations", {})
        if published.get(symbol) == item["obligation_id"]:
            return entry
    return None


def restriction(item, end, *, retry_blocked=False):
    from .universe_state import now_utc

    if item.get("status") == "complete":
        return None
    if item.get("required_sourced_facts"):
        return "generic_lineage_recovery_required"
    if max(item.get("end_exclusive", end), item.get("pricing_end_exclusive", end)) > end:
        return "pending_target_exceeds_requested_cutoff"
    if not retry_blocked:
        if item.get("status") == "blocked":
            return "blocked"
        if (item.get("retry_after_utc") or "") > now_utc():
            return "retry"
    return None


class WorkDeferred(LineageError):
    pass


class RegistrationIncomplete(LineageError):
    """Local union recovery is pending; no provider retry was attempted."""


class WorkPolicy:
    """One invocation's restrictions; the database owns intentions, never prices."""

    def __init__(self, store, index, work, deferred, end, *, context=None, completed_work=None):
        self.store, self.end = store, end
        self.index = index
        self.context = context
        self.completed_corrections = {
            s: item
            for s, item in (work if completed_work is None else completed_work).items()
            if item.get("correction_completion")
            and item.get("pricing_correction")
            and item["correction_completion"].get("correction_id") == item.get("correction_id")
        }
        self.work = {s: item for s, item in work.items() if item.get("status") != "complete"}
        self.graph = work_graph(index["symbols"], self.work)
        self.required_groups = {}
        for symbol, item in self.work.items():
            group = set(item.get("required_group", [])) | {symbol}
            for member in group:
                self.required_groups.setdefault(member, set()).update(group)
        self.blocked = {item["symbol"] for item in deferred}
        self.blocked.update(
            symbol
            for symbol, item in self.work.items()
            if item.get("required_sourced_facts") and not satisfied(item, index["symbols"].get(symbol), False)
        )
        self.failures = []
        self.command_failures = []
        self.history_approved = {}
        self.completed_decisions = {}
        self.empty_suffixes = set()
        self.numerical_selections = {}
        self.restricted_identifiers = {
            identifier
            for symbol in self.blocked
            for identifier in work.get(symbol, {}).get("outcome", {}).get("request_identifiers", [])
        }
        self.current_group = set()

    def update_index(self, entries):
        self.index["symbols"].update(entries)
        self.graph.update(self._group_entries(entries))

    def approved_history_generation(self, symbol, indexed):
        """A price comparison that used a substitute label also owns a lineage selection."""
        approved = self.history_approved.get(symbol)
        if isinstance(approved, tuple):
            generation, route_generation = approved
            return generation if indexed.get("sha256") == route_generation else None
        return approved

    def history_approval(self, symbol, selected_generation, indexed):
        """Bind the accepted check to the pricing source selected by this owner."""
        item = self.work[symbol]
        saved = item.get("covered_history")
        approved = self.approved_history_generation(symbol, indexed)
        if approved is not None and (not saved or saved["publication"]["source_sha256"] != approved):
            return approved == selected_generation
        if saved is None:
            held = pending_append(item, symbol, self.end)
            return bool(
                approved is None
                and held
                and held["published_source_generation"] == (indexed or {}).get("source_sha256")
                and held["approved_history_generation"] == selected_generation
            )
        from .covered_history import applicable

        saved = applicable(item, self.store, symbol, self.end, indexed)
        return bool(saved and saved["publication"]["source_sha256"] == selected_generation)

    def satisfying_entry(self, symbol, entries, pending):
        """Consume published facts and this operation's producer approvals, without I/O."""
        item = self.work[symbol]
        if not self.allowed({symbol}):
            return None
        completed = self.completed_decisions.get(symbol)
        if completed is not None:
            obligation_id, owner, references = completed
            if (
                obligation_id == item["obligation_id"]
                and numerical_satisfied(item, (entries.get(owner) or {}).get("projection"))
                and not pending.keys() & references.keys()
                and all((entries.get(s) or {}).get("sha256") == token for s, token in references.items())
                and (
                    not item.get("required_history_check")
                    or symbol in entries
                    and self.history_approval(symbol, entries[symbol]["source_sha256"], entries[symbol])
                )
            ):
                return entries[owner]
        entry = entries.get(symbol)
        # DO NOT restore approval-only republication. A successful check of the
        # selected pricing generation changes workflow state, not lineage data.
        # Selection already owns whether metadata needs refreshing; the index
        # owns coverage/group membership. Consume those handoffs in memory, not
        # by reopening receipts or repeating upstream checks. A covered approval
        # awaiting acknowledgement survives under the pending obligation.
        approved = bool(
            entry
            and (
                item.get("required_history_check")
                or correction_satisfied(item, entry["source_sha256"])
                and item.get("correction_completion")
            )
            and not item.get("refresh_metadata")
            and (
                not item.get("required_history_check")
                or self.history_approval(symbol, entry["source_sha256"], entry)
            )
            and reusable_decision(entry)
            and set(item.get("required_group", ())) <= set(entry["group_members"])
            and not pending.keys() & set(entry["group_members"])
        )
        return satisfying_entry(symbol, item, entries, pending, approved=approved)

    @traced("lineage_completion")
    def accept_completion(self, receipts, entries, completed):
        """Keep the producer's input approval bound to its selected complete group."""
        # The caller already checked inputs under group locks and selected any
        # changed outputs. Keep that proof, including absent auxiliary members;
        # DO NOT reopen their receipts when a later live approval arrives.
        # This in-memory proof is operation-local. After a crash, only an owning
        # publication carrying the exact obligation may bypass a fresh check.
        unavailable = next(iter(receipts.values())).get("unavailable_pricing", {})
        references = {s: (entries.get(s) or {}).get("sha256") for s in receipts.keys() | unavailable.keys()}
        for symbol, owner in completed.items():
            self.completed_decisions[symbol] = (self.work[symbol]["obligation_id"], owner, references)

    def _group_entries(self, symbols):
        return {
            s: {
                "dependencies": set(self.index["symbols"].get(s, {}).get("dependencies", []))
                | self.required_groups.get(s, set()),
                "asset_ids": self.index["symbols"].get(s, {}).get("asset_ids", []),
                "group_members": self.index["symbols"].get(s, {}).get("group_members", []),
            }
            for s in symbols
        }

    def require(
        self,
        symbol,
        target,
        *,
        reason,
        acquire=False,
        refresh=False,
        group=(),
        history_check=False,
        start=None,
        _pending=None,
    ):
        """Persist an obligation before its first request, independently of registration."""
        from libs.alpaca_pricing_download.contract import timestamp
        from libs.alpaca_pricing_download.download import request_start

        request_start(start, timestamp(target + "T00:00:00Z"))
        prior = self.work.get(symbol, {})
        required = max(target, pricing_target(prior, lineage_coverage=target)) if prior else target
        item = obligation(
            {
                **prior,
                "reasons": sorted(set(prior.get("reasons", [])) | {reason}),
                "end_exclusive": max(prior.get("end_exclusive", target), target),
                "pricing_start": min(filter(None, (prior.get("pricing_start"), start)), default=None),
                "pricing_end_exclusive": required,
                "status": prior.get("status", "pending"),
                "attempts": prior.get("attempts", 0),
                "acquire": prior.get("acquire", False) or acquire,
                **({"required_pricing_acquisition": True} if acquire else {}),
                "invalidate_pricing": prior.get("invalidate_pricing", False),
                "refresh_metadata": prior.get("refresh_metadata", False) or refresh,
                "required_history_check": prior.get("required_history_check", False) or history_check,
                "required_group": sorted(set(prior.get("required_group", [])) | set(group)),
                "evidence_fingerprint": prior.get("evidence_fingerprint"),
            },
            prior,
        )
        if item != prior:
            if prior and not item.get("mapping_advance"):
                mapping_advances.bind(self.context, symbol, item, pricing_target(prior))
            if _pending is None:
                self._accept_requirements({symbol: item})
            else:
                _pending[symbol] = item
        return item

    def _store_requirements(self, items):
        from . import universe_state

        updated = universe_state.put_work_group(self.store, items)
        for symbol, item in updated.items():
            prior = self.work.get(symbol, {}).get("covered_history")
            if (
                prior
                and not item.get("covered_history")
                and self.approved_history_generation(symbol, self.index["symbols"].get(symbol, {}))
                == prior["publication"]["source_sha256"]
            ):
                self.history_approved.pop(symbol, None)
        self.work.update(updated)
        return updated

    def _accept_requirements(self, items):
        if not items:
            return
        self._store_requirements(items)
        changed = set()
        for symbol, item in items.items():
            linked = set(item["required_group"]) | {symbol}
            for member in linked:
                self.required_groups.setdefault(member, set()).update(linked)
            changed.update(linked)
            if pricing_target(item) > self.end:
                self.blocked.update(linked)
        self.graph.update(self._group_entries(changed))

    def require_dependencies(self, group, target, required=(), *, start=None, discovered=()):
        """Persist only selected acquisition while retaining its complete group."""
        group = self.graph.closure(set(group))
        required = set(required)
        selected = required | set(discovered) or group
        pending = {}
        for symbol in sorted(selected):
            self.require(
                symbol,
                target,
                reason="dependency_reconciliation",
                acquire=symbol in required,
                refresh=symbol not in self.index["symbols"],
                group=group,
                start=start,
                _pending=pending,
            )
        self._accept_requirements(pending)

    def require_mappings(self, requests):
        """Persist the selected producer requirement before its first observation."""
        pending = {}
        for symbol, request in requests.items():
            if "numerical_mapping" not in request:
                continue
            prior = self.work[symbol]
            requirement = {"version": 1, "request": request}
            if prior.get("required_numerical_mapping") != requirement:
                pending[symbol] = obligation(
                    {
                        **prior,
                        "required_numerical_mapping": requirement,
                        "status": "pending",
                        "reasons": sorted(set(prior.get("reasons", ())) | {"numerical_mapping_selection"}),
                    },
                    prior,
                )
        self._accept_requirements(pending)

    def pending_mappings(self, group, sources, generations, *, completed=None):
        """A missing workflow acknowledgement cannot erase selected mapping work."""
        required = {}
        for symbol in group:
            item = self.work.get(symbol, {})
            value = item.get("required_numerical_mapping")
            if value is None or numerical_satisfied(
                item, self.index["symbols"].get(symbol, {}).get("projection")
            ):
                continue
            if not isinstance(value, dict) or type(value.get("version")) is not int or value.get("version") != 1:
                raise LineageError("unsupported pending numerical mapping; owning recovery required")
            request = value["request"]
            need = request["numerical_mapping"]
            original = need["binding"]["pricing_generations"]
            decision = (completed or {}).get(need["candidate_id"])
            if decision is not None:
                expected = {**original, symbol: decision["result_generation"]}
                if all(generations.get(name) == generation for name, generation in expected.items()):
                    continue
            if any(
                generations.get(name) != generation
                and not (
                    name == symbol
                    and (sources.get(name) or {}).get("history_correction_id") == need["candidate_id"]
                    and sources[name]["latest_request"]["asof"] == request["mapping_asof"]
                )
                for name, generation in original.items()
            ):
                raise LineageError("pending numerical mapping changed source binding; owning recovery required")
            required[symbol] = request
        return required

    def require_maintenance(self, entries, target, *, covered_stale=()):
        pending = {}
        for entry in entries:
            symbol = entry["symbol"]
            if target and entry["end_exclusive"][:10] < target:
                self.require(
                    symbol,
                    target,
                    reason="advance_summary_coverage",
                    history_check=True,
                    _pending=pending,
                )
            elif symbol in covered_stale and not self.work.get(symbol, {}).get("required_history_check"):
                self.require(
                    symbol,
                    target,
                    reason="covered_pricing_awaiting_lineage",
                    history_check=True,
                    _pending=pending,
                )
        self._accept_requirements(pending)

    @traced("work_completion")
    def acknowledge(self):
        """Acknowledge selected publications or fresh producer approvals, never workflow status alone."""
        from libs.alpaca_pricing_download.update_checks import read_checks

        from . import storage, universe_state

        root = self.store / "end_of_day/lineage"
        self.pending_work = set(self.work)
        if not root.exists():
            return
        with storage.publication_lock(root):
            if (root / ".pending.json").exists():
                return
            index = (
                self.context.select_index(root)
                if self.context is not None
                else storage.refresh_index(root, self.index)
            )
            pending = read_checks(self.store)["checks"]
        acknowledged = set()
        with universe_state.outcome_batch(self.store, work=self.work) as batch:
            for symbol, item in self.work.items():
                entry = self.satisfying_entry(symbol, index["symbols"], pending)
                if symbol not in self.blocked and entry:
                    universe_state.record_outcome(
                        self.store,
                        symbol,
                        batch=batch,
                        expected=item,
                        status="complete",
                        outcome={
                            "lineage_generation": entry["sha256"],
                            "source_generation": entry["source_sha256"],
                        }
                        if symbol in index["symbols"]
                        else {"lineage_generation": entry["sha256"], "outcome": "unavailable_auxiliary_pricing"},
                    )
                    acknowledged.add(symbol)
        self.pending_work.difference_update(acknowledged)

    def allowed(self, symbols):
        visited = set()
        for symbol in symbols:
            if symbol in visited:
                continue
            group = self.graph.closure({symbol})
            if group.intersection(self.blocked):
                return False
            visited.update(group)
        return True

    def check(self, symbols):
        if not self.allowed(symbols):
            raise WorkDeferred("affected group has deferred or failed update work")

    def needs_refresh(self, group, previous):
        unavailable = {
            symbol: obligation_id
            for receipt in previous.values()
            if receipt
            for symbol, obligation_id in receipt.get("unavailable_obligations", {}).items()
        }
        evidence_requirements = {
            symbol: requirement
            for receipt in previous.values()
            if receipt
            for symbol, requirement in receipt.get("evidence_requirements", {}).items()
        }
        return any(
            symbol in self.work
            and self.work[symbol].get("refresh_metadata")
            and (previous.get(symbol) or {}).get("update_obligation_id") != self.work[symbol]["obligation_id"]
            and unavailable.get(symbol) != self.work[symbol]["obligation_id"]
            and evidence_requirements.get(symbol) != evidence_requirement(self.work[symbol])
            for symbol in group
        )

    def needs_full_metadata(self, group, previous):
        """Classify acquired endpoint changes before selecting the action window."""
        prior_lookups = symbol_lookups(
            {symbol: receipt["evidence"] for symbol, receipt in previous.items() if receipt}
        )
        for symbol in group:
            if not self.needs_refresh({symbol}, previous):
                continue
            item = self.work.get(symbol, {})
            if "explicit_lineage_refresh" in item.get("reasons", ()):
                return True
            for label, after in item.get("required_lookups", {}).items():
                before = prior_lookups.get(label)
                if (
                    before is None
                    or before.get("outcome") != after.get("outcome")
                    or any(
                        (before.get("asset") or {}).get(key) != (after.get("asset") or {}).get(key)
                        for key in ("id", "symbol", "class", "exchange")
                    )
                ):
                    return True
        return False

    def _covers_group_input(self, symbol, item, source, generation, group_end):
        covered = source["latest_request"]["end_exclusive"][:10]
        if group_end is not None and conditional_dependency(
            item, published_correction=source.get("history_correction_id")
        ):
            if item.get("correction_id") and group_end < pricing_target(item):
                return covered >= pricing_target(item)
            return covered >= group_end or (symbol, generation, group_end) in self.empty_suffixes
        return covered >= pricing_target(item)

    def accept_indexed_dependencies(self, group, end, entries, pending, publications):
        """Finish scheduling from an unchanged group and its accepted empty suffixes."""
        if group & pending.keys() or not self.allowed(group):
            return False
        completed = []
        for name in group:
            entry = entries.get(name)
            if not entry or set(entry["group_members"]) != group or not reusable_decision(entry):
                return False
            empty = (name, entry["source_sha256"], end) in self.empty_suffixes
            if entry["projection"]["processed_through"][:10] < end and not empty:
                return False
            if name in publications and publications[name]["source_sha256"] != entry["source_sha256"]:
                return False
            item = self.work.get(name)
            if item is None:
                continue
            if not conditional_dependency(
                item, published_correction=entry["projection"].get("history_correction_id")
            ):
                if not self.satisfying_entry(name, entries, pending):
                    return False
                continue
            if (
                not empty
                or item.get("refresh_metadata")
                or not set(item.get("required_group", ())) <= group
                or not satisfied(item, entry, False, approved=True, empty_through=end)
            ):
                return False
            required = item.get("required_lookups", {})
            published = {lookup["lookup"]: lookup for lookup in entry["projection"]["symbol_lookups"]}
            if any(
                label not in published or lookup_fact(published[label]) != lookup_fact(expected)
                for label, expected in required.items()
            ):
                return False
            completed.append(name)
        if not completed:
            return False
        references = {name: entries[name]["sha256"] for name in group}
        for name in completed:
            self.completed_decisions[name] = self.work[name]["obligation_id"], name, references
        return True

    def decision_inputs_satisfied(self, sources, selected=None, group_end=None):
        """Outstanding approval does not invalidate an otherwise completed decision."""
        for symbol, source in sources.items():
            item = self.work.get(symbol)
            if item is not None and not (
                numerical_satisfied(item, self.index["symbols"].get(symbol, {}).get("projection"))
                and covers_pricing_start(item, source)
                and self._covers_group_input(symbol, item, source, (selected or {}).get(symbol), group_end)
                and (
                    not item.get("invalidate_pricing")
                    or source.get("acquisition_evidence_sha256") == acquisition_fingerprint(item)
                )
                and (
                    correction_satisfied(item, (selected or {}).get(symbol), source.get("history_correction_id"))
                )
            ):
                return False
        return True

    def acknowledge_numerical_completions(self, symbols):
        acknowledge_numerical_completions(self.store, self.work, self.index["symbols"], symbols)

    def numerical_selection(self, symbol):
        """Accept a selected repair once, then lend that exact scope to its owner."""
        item = self.work.get(symbol, {})
        required = item.get("required_numerical_completion")
        if required is None:
            return None
        entry = self.index["symbols"].get(symbol) or {}
        self.acknowledge_numerical_completions(entry.get("group_members", (symbol,)))
        required = self.work[symbol].get("required_numerical_completion")
        if required is None:
            return None
        if not isinstance(required, dict) or required.get("version") != 1:
            raise LineageError("invalid required numerical completion")
        operation_id = required.get("operation_id")
        if not operation_id:
            raise LineageError("required numerical completion lacks its operation binding")
        if operation_id not in self.numerical_selections:
            from .numerical_recovery import accept_selection

            accepted = accept_selection(required.get("selection"), self.store)
            if len(accepted.groups) != 1 or accepted.groups[0].operation_id != operation_id:
                raise LineageError("required numerical completion differs from its accepted scope")
            self.numerical_selections[operation_id] = accepted
        return self.numerical_selections[operation_id]

    def reconcile_evidence(self, evidence, sources, previous, *, group=None, target=None, partial=False):
        """Bind newly acquired evidence before pricing delegation or lineage publication."""
        from . import covered_history

        group = set(sources) if group is None else set(group)
        self.check(group)
        observed = symbol_lookups(evidence)
        retired = {
            name: lookup["lookup"]
            for name, facts in evidence.items()
            for lookup in facts["asset_lookups"]
            if lookup.get("lookup_kind") == "asset_id" and lookup.get("retained_symbol_lookup")
        }
        lookups, changed, new_lookups, known_sources, mapping = {}, set(), set(), set(), False
        for symbol in sorted(group):
            prior = self.work.get(symbol, {})
            old = symbol_lookups({symbol: previous[symbol]["evidence"]}) if previous.get(symbol) else {}
            old.update(prior.get("required_lookups", {}))
            own = (
                symbol_lookups({symbol: evidence[symbol]})
                if symbol in evidence
                else {symbol: observed[symbol]}
                if symbol in observed
                else {}
            )
            labels = own.keys() | prior.get("required_lookups", {}).keys()
            if labels - observed.keys():
                if partial:
                    continue  # Newly expanded members supply their evidence on the next group pass.
                raise WorkDeferred(f"{symbol}: accepted symbol evidence is absent from the selected group")
            lookups[symbol] = {label: observed[label] for label in sorted(labels)}
            if symbol in old and symbol in lookups[symbol]:
                known_sources.add(symbol)
            for label, current in lookups[symbol].items():
                if label not in old:
                    new_lookups.add(symbol)
                    continue
                if lookup_fact(old[label]) == lookup_fact(current):
                    continue
                changed.add(symbol)
                before, after = old[label].get("asset") or {}, current.get("asset") or {}
                if (
                    label in retired
                    and before.get("id") == retired[label]
                    and current.get("outcome") == "not_found"
                    and current.get("http_status") == 404
                ):
                    continue
                mapping |= (before.get("id"), before.get("symbol")) != (after.get("id"), after.get("symbol"))
        updates = {}
        group_fingerprint = replacement_fingerprint(observed)
        for symbol in sorted(group):
            source = sources.get(symbol)
            prior = self.work.get(symbol, {})
            # DO NOT REMOVE WITHOUT USER AUTH!#
            # Older pending work can lack a replacement token. Bind that existing
            # obligation to the accepted group once, without replacing siblings
            # whose completed receipts already satisfy their own requirements.
            unbound_replacement = prior.get("invalidate_pricing") and acquisition_fingerprint(prior) is None
            if symbol not in lookups:
                continue
            if not (
                mapping
                or unbound_replacement
                or symbol in changed
                or prior
                and lookups[symbol].keys() - prior.get("required_lookups", {}).keys()
            ):
                continue
            covered = source["latest_request"]["end_exclusive"][:10] if source else target
            fingerprint = document_digest({"lookups": lookups[symbol]})
            updates[symbol] = obligation(
                {
                    **prior,
                    "reasons": sorted(
                        set(prior.get("reasons", []))
                        | {"changed_identity_mapping" if mapping else "lineage_evidence"}
                    ),
                    "end_exclusive": max(prior.get("end_exclusive", covered), covered),
                    "pricing_end_exclusive": max(pricing_target(prior, lineage_coverage=covered), covered)
                    if prior
                    else covered,
                    "status": prior.get("status", "pending"),
                    "attempts": prior.get("attempts", 0),
                    "required_lookups": lookups[symbol],
                    "evidence_fingerprint": fingerprint,
                    "acquisition_evidence_fingerprint": group_fingerprint
                    if mapping or unbound_replacement
                    else acquisition_fingerprint(prior) or (fingerprint if source is None else None),
                    "acquire": mapping or prior.get("acquire", False),
                    "invalidate_pricing": mapping or prior.get("invalidate_pricing", False),
                    "refresh_metadata": mapping or symbol in changed or prior.get("refresh_metadata", False),
                    "required_group": sorted(set(prior.get("required_group", [])) | group),
                },
                prior,
            )
            # New group or descriptive metadata requirements can renew the work
            # ID while preserving this source's accepted pricing lookup. Carry
            # that scope only. A group mapping change invalidates all affected
            # prices, and a new route input cannot inherit a dated comparison.
            if not mapping and symbol in known_sources and source is not None:
                generation = renewed_append(prior, updates[symbol], symbol, self.end)
                if generation and symbol not in self.history_approved:
                    self.history_approved[symbol] = generation
            if prior.get("covered_history") and symbol in known_sources and not mapping and source is not None:
                covered_history.carry_renewed(
                    prior,
                    updates[symbol],
                    self.store,
                    symbol,
                    self.end,
                    self.index["symbols"].get(symbol),
                    request=source["latest_request"],
                    new_route_input=symbol in new_lookups,
                )
        if updates:
            self._store_requirements(updates)
            for symbol, item in updates.items():
                for member in item["required_group"]:
                    self.required_groups.setdefault(member, set()).update(item["required_group"])
                if pricing_target(item) > self.end:
                    self.blocked.add(symbol)
            self.graph.update(self._group_entries(group))
        self.check(group)
        return {
            symbol
            for symbol, source in sources.items()
            if self.work.get(symbol, {}).get("invalidate_pricing")
            and source.get("acquisition_evidence_sha256") != acquisition_fingerprint(self.work[symbol])
        }

    def stamp(self, receipts, sources, group_end=None):
        """Check new completion once under group locks; return its owning receipts."""
        self.check(receipts)
        unavailable = next(iter(receipts.values())).get("unavailable_pricing", {}) if receipts else {}
        observed = symbol_lookups(
            {s: receipt["evidence"] for s, receipt in receipts.items()}
            | {s: value["evidence"] for s, value in unavailable.items()}
        )
        group = receipts.keys() | unavailable.keys()
        for symbol in group:
            item = self.work.get(symbol)
            if item and any(
                label not in observed or lookup_fact(expected) != lookup_fact(observed[label])
                for label, expected in item.get("required_lookups", {}).items()
            ):
                raise WorkDeferred(f"{symbol}: lineage evidence differs from its accepted obligation")
        accepted = {}
        for symbol, receipt in receipts.items():
            item = self.work.get(symbol)
            if item is None:
                continue
            if not numerical_completion_satisfied(item, receipt):
                raise LineageError(f"{symbol}: required numerical completion is incomplete")
            if not numerical_mapping_satisfied(item, receipt):
                raise WorkDeferred(f"{symbol}: required numerical completion is incomplete")
            if set(item.get("required_group", [])) - group:
                continue
            source = sources[symbol]
            if item.get("invalidate_pricing") and source.get(
                "acquisition_evidence_sha256"
            ) != acquisition_fingerprint(item):
                raise WorkDeferred(f"{symbol}: required identity-related pricing replacement is incomplete")
            if not covers_pricing_start(item, source) or not self._covers_group_input(
                symbol, item, source, receipt["source_sha256"], group_end
            ):
                continue  # Maintenance still owes the remaining interval.
            if not correction_satisfied(item, receipt["source_sha256"], source.get("history_correction_id")):
                continue
            accepted[symbol] = symbol
            # Input acceptance is not history approval. The latter is a separate
            # source-bound handoff; keep the receipt's producer token, do not hash
            # the already accepted source document again to manufacture one.
            if item.get("required_history_check") and not self.history_approval(
                symbol, receipt["source_sha256"], self.index["symbols"].get(symbol)
            ):
                continue
            receipt["update_obligation_id"] = item["obligation_id"]
        # Record only accepted refresh requirements, independently of pricing and
        # approval obligations. Their existing fingerprints suffice; no new IDs or
        # work-state fields are needed. Generation/group guards remain mandatory.
        evidence_requirements = {
            member: evidence_requirement(self.work[member])
            for member in sorted(group)
            if self.work.get(member, {}).get("refresh_metadata")
        }
        for symbol, receipt in receipts.items():
            owned = {s: value for s, value in evidence_requirements.items() if s == symbol or s in unavailable}
            if owned:
                receipt["evidence_requirements"] = owned
            else:
                receipt.pop("evidence_requirements", None)
        # The group must have accepted its priced inputs. A priced sibling can
        # still owe a live history check after its group publishes the auxiliary's
        # exact rejection; that check belongs to the sibling's own obligation.
        if any(
            s in self.work
            and s not in accepted
            and receipt.get("update_obligation_id") != self.work[s]["obligation_id"]
            for s, receipt in receipts.items()
        ):
            return accepted
        completed = {}
        for symbol, value in unavailable.items():
            item = self.work.get(symbol)
            if not item or not auxiliary_work(item) or set(item.get("required_group", ())) - group:
                continue
            request = value["request"]
            if (
                value["outcome"] == "invalid_symbol"
                and request["end_exclusive"][:10] >= pricing_target(item)
                and (not item.get("pricing_start") or request["start"][:10] <= item["pricing_start"])
            ):
                completed[symbol] = item["obligation_id"]
        if completed:
            for receipt in receipts.values():
                receipt["unavailable_obligations"] = completed
            accepted.update({s: next(iter(receipts)) for s in completed})
        return accepted

    def require_correction(self, prepared, *, require_check=True):
        """Persist the completed correction scope and usable handoff before acquisition."""
        from libs.alpaca_pricing_download.correction import merge_observations, observations

        changed = {}
        for request in prepared:
            symbol = request["symbol"]
            prior = self.work.get(symbol, {})
            if request.get("completed_correction") and request.get("required_correction_id") == prior.get(
                "correction_id"
            ):
                # The selected pricing publication completed this requirement.
                # Pending lineage/acknowledgement does not renew acquisition.
                continue
            target = request["end_exclusive"][:10]
            correction = prior.get("correction_id")
            if correction is None or request.get("history_correction_id") == correction:
                correction = uuid4().hex
            selection = request.get("endpoint_selection")
            contract = {
                "schema_version": 3,
                "store": str(self.store),
                "symbol": symbol,
                "scope": (
                    prior.get("pricing_correction", {}).get("scope", "full_history")
                    if request.get("correction_scope") == "unchanged"
                    else request.get("correction_scope", "full_history")
                ),
                "cause": request.get("correction_cause", "retained_replacement_required"),
                "source_sha256": request["source_sha256"],
                "asof": request["asof"],
                "start": request["start"],
                "end_exclusive": request["end_exclusive"],
                "selection": selection.document() if selection is not None else None,
                "comparison_end_exclusive": request.get("comparison_end_exclusive", request["end_exclusive"]),
                "comparison_asof": request.get("comparison_asof", request["asof"]),
                "observations": merge_observations(observations(request)),
            }
            if "advance_end_exclusive" in request:
                contract["advance_end_exclusive"] = request["advance_end_exclusive"]
            previous_contract = prior.get("pricing_correction") or {}
            binding = (
                "store",
                "symbol",
                "source_sha256",
                "asof",
                "start",
                "end_exclusive",
                "comparison_end_exclusive",
                "comparison_asof",
            )
            previous_selection = previous_contract.get("selection") or {}
            previous_route = previous_selection.get("lineage_generation")
            route = selection.lineage_generation if selection is not None else None
            if (
                correction == prior.get("correction_id")
                and previous_route == route
                and all(previous_contract.get(key) == contract.get(key) for key in binding)
            ):
                contract["observations"] = merge_observations(
                    previous_contract.get("observations", {}), contract["observations"]
                )
                if previous_contract.get("scope") == "full_history":
                    contract["scope"] = "full_history"
                    if (
                        previous_contract.get("cause") != "provider_late_observations"
                        and contract["cause"] == "provider_late_observations"
                    ):
                        # A missing-session witness adds evidence; it cannot
                        # replace an already-selected historical correction.
                        contract["cause"] = previous_contract["cause"]
                if (
                    "advance_end_exclusive" not in contract
                    and "advance_end_exclusive" in previous_contract
                    and all(
                        contract[key] == previous_contract.get(key) for key in ("cause", "scope", "observations")
                    )
                ):
                    # Retrying the identical pending selection through another
                    # pricing entry point preserves its original append target.
                    contract["advance_end_exclusive"] = previous_contract["advance_end_exclusive"]
            # A correction ID names one exact requirement. Renewing evidence or
            # binding must invalidate both source stamps and equal-price receipts.
            requirement = (*binding, "scope", "observations", "advance_end_exclusive")
            if correction == prior.get("correction_id") and (
                previous_route != route
                or any(contract.get(key) != previous_contract.get(key) for key in requirement)
            ):
                correction = uuid4().hex
            item = obligation(
                {
                    **prior,
                    "reasons": sorted(set(prior.get("reasons", [])) | {"retained_history_correction"}),
                    "end_exclusive": max(prior.get("end_exclusive", target), target),
                    "pricing_end_exclusive": max(pricing_target(prior), target) if prior else target,
                    "status": prior.get("status", "pending"),
                    "required_history_check": require_check or prior.get("required_history_check", False),
                    "correction_id": correction,
                    "correction_completion": prior.get("correction_completion")
                    if correction == prior.get("correction_id")
                    else None,
                    "pricing_correction": contract,
                    "acquire": prior.get("acquire", False),
                    "refresh_metadata": prior.get("refresh_metadata", False),
                    "invalidate_pricing": prior.get("invalidate_pricing", False),
                    "evidence_fingerprint": prior.get("evidence_fingerprint"),
                },
                prior,
            )
            if item != prior:
                changed[symbol] = item
            request["required_correction_id"] = correction
            if correction == prior.get("correction_id"):
                request["recover_correction"] = True
                if prior.get("correction_completion"):
                    request["correction_completion"] = prior["correction_completion"]
            request["correction_observations"] = contract["observations"]
            request["correction_cause"] = contract["cause"]
            if request.get("correction_scope") != "unchanged":
                request["correction_scope"] = contract["scope"]
        if changed:
            self._store_requirements(changed)
        return prepared

    def accept_correction_completions(self, results):
        from . import universe_state

        for result in results:
            completed = result.get("correction_completion")
            item = self.work.get(result["symbol"])
            if not completed or item is None:
                continue
            if (completed["correction_id"], completed["source_sha256"]) != (
                item.get("correction_id"),
                result["source_sha256"],
            ):
                raise LineageError("correction completion does not match its obligation")
            if item.get("correction_completion") == completed:
                continue
            # Completion is workflow bookkeeping, not a new obligation or a data generation.
            self.work[result["symbol"]] = universe_state.accept_correction_completion(
                self.store, result["symbol"], item, completed
            )
            event(
                "correction_completion_accepted",
                symbol=result["symbol"],
                correction_id=completed["correction_id"],
                source_generation=completed["source_sha256"],
            )

    def correction_completion_for(self, symbol, generation, source):
        """Carry a completed correction across certified unchanged retained history.

        The pricing producer's ancestry is authoritative. A later append cannot
        revoke a completed correction of the earlier span. This also recovers an
        interruption after append publication but before workflow acknowledgement;
        no receipt, payload or provider observation is opened again here.
        """
        item = self.work.get(symbol, {})
        completed = item.get("correction_completion") or {}
        if completed.get("correction_id") != item.get("correction_id") or not completed:
            return None
        if completed.get("source_sha256") == generation:
            return completed
        contract = item.get("pricing_correction") or {}
        end = contract.get("end_exclusive")
        request = source.get("latest_request") or {}
        if not generation or not end or item.get("invalidate_pricing") or request.get("start", "") < end:
            return None
        for ancestor in source.get("history_changes", ()):
            if ancestor.get("source_sha256") != completed.get("source_sha256"):
                continue
            changed = ancestor.get("changed_from")
            if changed is None or changed >= end[:10]:
                return {**completed, "source_sha256": generation}
        return None

    def owes_mapping_advance(self, symbol, source, generation, end):
        item = self.work.get(symbol, {})
        return mapping_advances.owes(item, generation, end) or mapping_advances.legacy_empty(
            self, symbol, source, generation, end
        )

    def accept_independent_empty_suffixes(self, results):
        from .dependency_suffixes import accept_empty_suffixes

        groups = {row["symbol"]: self.graph.closure({row["symbol"]}) for row in results}
        accept_empty_suffixes(self, groups, results)

    def continued_mapping_advance(self, root, source, generation, target):
        """Carry a full mapping replacement to its independently requested cutoff."""
        from libs.alpaca_pricing_download.full_publication import MappingAppendApproval

        from .dependency_suffixes import applicable_empty_suffix, group_empty_suffixes

        symbol = source["symbol"]
        item = self.work.get(symbol, {})
        selected = mapping_advances.select(item, self.store, root, source, generation, target)
        if selected is not None:
            group = self.graph.closure({symbol})
            receipts = group_empty_suffixes(group, self.work).get(symbol, ())
            observed = applicable_empty_suffix(receipts, generation, source, target)
            return MappingAppendApproval(selected, observed)
        if root == self.store / "end_of_day/pricing" / symbol and mapping_advances.legacy_empty(
            self, symbol, source, generation, target
        ):
            return MappingAppendApproval(None, True)
        return None

    def continued_correction_advance(self, root, source, generation, target):
        """Select the unfinished suffix of the exact advance that produced a full correction."""
        from libs.alpaca_pricing_download.refresh import recover_selected_correction

        from .completed_corrections import covers_selected_advance
        from .dependency_suffixes import applicable_empty_suffix, group_empty_suffixes

        symbol = source["symbol"]
        item = self.work.get(symbol, {})
        if correction_advance_target(item) != target:
            return None
        publication = recover_selected_correction(
            root,
            source,
            generation,
            item["correction_id"],
            completion=item.get("correction_completion"),
            needs_notice=False,
        )
        request = source["latest_request"]
        if not publication or not covers_selected_advance(
            item["pricing_correction"],
            store=self.store,
            entry={**request, "source_sha256": generation},
            publication=publication,
            target=target,
            invalidated=False,
        ):
            return None
        self.accept_correction_completions([publication])
        group = self.graph.closure({symbol})
        receipts = group_empty_suffixes(group, self.work).get(symbol, ())
        if receipts and applicable_empty_suffix(receipts, generation, source, target):
            return "completed_empty_suffix"
        return "acquire_missing_suffix"

    def carry_correction_completions(self, results):
        """Accept already-published append ancestry before lineage consumes it."""
        carried = []
        for result in results:
            if result.get("mode") != "append" or not result.get("source_sha256"):
                continue
            completed = self.correction_completion_for(
                result["symbol"],
                result["source_sha256"],
                {"latest_request": result.get("request"), "history_changes": result.get("history_changes", ())},
            )
            if completed and completed != self.work[result["symbol"]].get("correction_completion"):
                carried.append({**result, "correction_completion": completed})
        self.accept_correction_completions(carried)

    def accept_continued_advances(self, results):
        continued = [row for row in results if row.get("continued_correction_advance")]
        self.carry_correction_completions(continued)
        self.history_approved.update((row["symbol"], row["source_sha256"]) for row in continued)

    def recover_continued_advances(self, sources, generations):
        """Recover an installed correction and its exact append from the pricing owner's ancestry."""
        from libs.alpaca_pricing_download.contract import timestamp
        from libs.alpaca_pricing_download.download import acquisition_asof

        for symbol in self.work.keys() & sources.keys():
            generation = generations[symbol]
            target = correction_advance_target(self.work[symbol])
            if (
                not target
                or self.approved_history_generation(symbol, self.index["symbols"].get(symbol, {})) == generation
            ):
                continue
            item, source = self.work[symbol], sources[symbol]
            contract = item["pricing_correction"]
            request = source["latest_request"]
            changes = source.get("history_changes", ())
            if (
                not changes
                or contract.get("store") != str(self.store)
                or contract.get("symbol") != symbol
                or source.get("history_start") != contract["start"]
                or request["start"] != contract["end_exclusive"]
                or request["end_exclusive"] != target + "T00:00:00Z"
                or contract.get("comparison_end_exclusive") != contract["end_exclusive"]
                or contract.get("comparison_asof") != contract["asof"]
                or request["asof"]
                != acquisition_asof({"latest_request": contract}, timestamp(request["end_exclusive"]))
                or changes[0]["changed_from"] is not None
                and changes[0]["changed_from"] < request["start"][:10]
            ):
                continue
            if source.get("history_correction_id") == item["correction_id"]:
                # The correction made one child of its selected input and the
                # append made one child of that correction. An inherited old
                # correction ID alone cannot approve another generation.
                if len(changes) < 2 or changes[1]["source_sha256"] != contract["source_sha256"]:
                    continue
            else:
                # An equal-price correction left its selected input in place.
                completion = self.correction_completion_for(symbol, generation, source)
                if not completion or changes[0]["source_sha256"] != contract["source_sha256"]:
                    continue
                self.accept_correction_completions(
                    [{"symbol": symbol, "source_sha256": generation, "correction_completion": completion}]
                )
            self.history_approved[symbol] = generation

    def fail_unfinished(self, symbols, entries, pending):
        """Report the selected requirement and publication that failed to complete it."""
        facts = {}
        for symbol in symbols:
            item = self.work[symbol]
            entry = entries.get(symbol) or {}
            projection = entry.get("projection") or {}
            request = projection.get("pricing_request") or {}
            group = set(item.get("required_group", ())) | {symbol}
            facts[symbol] = {
                "obligation_id": item.get("obligation_id"),
                "required_history_start": item.get("pricing_start"),
                "required_end_exclusive": item.get("pricing_end_exclusive", item.get("end_exclusive")),
                "required_history_check": bool(item.get("required_history_check")),
                "required_correction_id": item.get("correction_id"),
                "published_obligation_id": projection.get("update_obligation_id"),
                "published_history_start": request.get("history_start"),
                "published_through_exclusive": projection.get("processed_through"),
                "published_correction_id": projection.get("history_correction_id"),
                "published_source_generation": entry.get("source_sha256"),
                "approved_history_generation": self.approved_history_generation(symbol, entry),
                "pending_lineage_symbols": sorted(name for name in group if name in pending),
            }
            if self.blocked:
                blocked_peers = self.blocked.intersection(group.union(entry.get("group_members", ())))
                if blocked_peers:
                    facts[symbol]["blocked_group_symbols"] = sorted(blocked_peers)
        self.fail(
            facts, {"reason": "required pricing or lineage not complete"}, stage="completion", completion=facts
        )

    def fail(self, symbols, outcome, *, stage, completion=None):
        """Include maintenance and newly discovered dependencies in durable retries."""
        from . import universe_state

        if isinstance(outcome, WorkDeferred):
            return
        if isinstance(outcome, RegistrationIncomplete):
            self.blocked.update(symbols)
            self.failures.append({"symbols": sorted(symbols), "stage": stage, "error": str(outcome)})
            return
        if isinstance(outcome, Exception):
            outcome = {
                "error": str(outcome),
                "outcome": failure_outcome(outcome),
                "request_identifiers": getattr(outcome, "request_identifiers", []),
            }
        detail = outcome.get("outcome", {})
        classification = detail.get("outcome") if isinstance(detail, dict) else detail
        status = (
            "blocked"
            if classification in {"access_denied", "symbol_unavailable", "invalid_symbol", "recovery_required"}
            or outcome.get("status") == "blocked"
            else "retry"
        )
        requirements = {}
        for symbol in sorted(set(symbols)):
            if symbol in self.blocked:
                continue
            item = self.work.get(symbol)
            if item is None:
                covered = self.index["symbols"].get(symbol, {}).get("projection", {}).get("processed_through")
                item = obligation(
                    {
                        "reasons": ["unfinished_" + stage],
                        "end_exclusive": self.end,
                        **(
                            {"pricing_end_exclusive": covered[:10]}
                            if stage in {"lineage", "dependency_suffix_selection"} and covered
                            else {}
                        ),
                        "status": "pending",
                        "attempts": 0,
                        "acquire": stage
                        not in {"lineage", "selection", "late_bar_check", "dependency_suffix_selection"},
                        "invalidate_pricing": False,
                        "refresh_metadata": stage in {"lineage", "selection"},
                        "evidence_fingerprint": None,
                    }
                )
            if stage in {"history_check", "history_correction", "append"}:
                item = {**item, "required_history_check": True, "obligation_id": uuid4().hex}
            requirements[symbol] = item
        reports = {
            symbol: outcome if completion is None else {**outcome, "completion": completion[symbol]}
            for symbol in requirements
        }
        if requirements:
            accepted = self._store_requirements(requirements)
            outcomes = {}
            with universe_state.outcome_batch(self.store) as batch:
                for symbol, item in accepted.items():
                    outcomes[symbol] = universe_state.record_outcome(
                        self.store,
                        symbol,
                        status=status,
                        outcome={**reports[symbol], "stage": stage},
                        attempts=1,
                        batch=batch,
                        expected=item,
                    )
            self.work.update(outcomes)
        self.blocked.update(requirements)
        self.failures.extend({"symbol": symbol, "stage": stage, **report} for symbol, report in reports.items())
        self.restricted_identifiers.update(outcome.get("request_identifiers", []))

    def record_results(self, value, *, stage):
        for item in value.get("results", []):
            if item["status"] in {"failed", "blocked", "waiting_for_pricing"}:
                owner = (
                    "dependency_suffix_selection"
                    if stage == "dependency_acquisition" and item.get("stage") == "dependency_suffix_selection"
                    else stage
                )
                self.fail(item.get("affected", [item["symbol"]]), item, stage=owner)
