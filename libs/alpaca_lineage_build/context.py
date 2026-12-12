"""Accepted package contracts and coherent selectors for one operation."""

from dataclasses import dataclass
from pathlib import Path

from libs.alpaca_pricing_download.check_summary import refresh_snapshot
from libs.alpaca_pricing_download.context import accept_context as pricing_context
from libs.common.debug_trace import traced

from . import storage
from .contract import LineageError, validate_version


@dataclass(frozen=True)
class HistoryScope:
    """The actual request requirements under which an owner completed work."""

    target: str | None
    acquisition_fingerprint: str | None
    correction_id: str | None
    producer: object = None
    covered_publication: dict | None = None
    covered_obligation_id: str | None = None

    def applies(self, target, acquisition_fingerprint=None, correction_id=None):
        return (
            self.target == target
            and (acquisition_fingerprint is None or self.acquisition_fingerprint == acquisition_fingerprint)
            and (correction_id is None or self.correction_id == correction_id)
        )

    def permits(self, target, requirement):
        from .work_contract import acquisition_fingerprint

        if self.covered_obligation_id and requirement.get("obligation_id") != self.covered_obligation_id:
            return False
        fingerprint = acquisition_fingerprint(requirement) if requirement.get("invalidate_pricing") else None
        if requirement.get("invalidate_pricing") and fingerprint is None:
            return False
        return self.applies(target, fingerprint, requirement.get("correction_id"))


class OperationContext:
    # TRUST BOUNDARY: these are accepted producer selectors for one operation,
    # not a second source of truth. Refresh their compact revisions after a
    # publication; DO NOT authenticate all receipts/payloads to refresh a view.
    # Ordinary pipeline handoffs restore their accepted fields without __init__.
    # Only an explicit, process-local owner recovery supplies a group scope.
    owner_recovery_members: tuple[str, ...] | None = None

    def __init__(self, store, *, owner_recovery_members=None):
        validate_version()
        self.store = Path(store).absolute()
        # Explicit accepted-owner recovery is bound to one fully priced group.
        # Ordinary operations keep their existing complete selector.
        self.owner_recovery_members = owner_recovery_members
        self._accepted_store = None
        self._ruleset = None
        self._correlation_policy = None
        self._authorized_policy = None
        self._lineage_recovery_complete = False
        self.index = None
        self.summary = None
        self.serving = None
        self._pricing = None
        # Live comparisons and append approvals have separate producer boundaries.
        # Pending workflow can restore a checkpointed match into this operation
        # after binding its selected summary, source and original request scope.
        self.history_comparisons = {}
        self.history_checks = {}
        self._history_scopes = {}
        self.sourced_operations = {}
        self.completed_membership_plans = {}
        self.group_completions = {}
        self.dated_label_serving_groups = {}

    def cache_history(self, kind, symbol, record, scope):
        cache = self.history_checks if kind == "check" else self.history_comparisons
        cache[symbol] = record
        self._history_scopes[kind, symbol] = record, scope

    def check_route(self, symbol, check):
        """Use only the lineage binding that belongs to this accepted pricing check."""
        if len(check) > 3:
            return check[3]
        comparison = self.history_comparisons.get(symbol)
        if (
            comparison
            and len(comparison) > 3
            and comparison[:2] == check[:2]
            and self.history_scope("comparison", symbol, comparison)
            is self.history_scope("check", symbol, check)
        ):
            return comparison[3]
        return None

    def history_scope(self, kind, symbol, record):
        selected = self._history_scopes.get((kind, symbol))
        if selected is None or selected[0] is not record:
            raise LineageError("completed history acceptance lacks its required request-scope handoff")
        return selected[1]

    def dependency_comparison(self, symbol, source, generation, target, requirement, lineage_generation):
        """Lend the daily decision for this source's already selected advance."""
        prior = self.history_comparisons.get(symbol)
        if prior is None or len(prior) > 4 or prior[1] != generation or not prior[2].matched:
            return None
        entry, _, decision = prior[:3]
        route = prior[3] if len(prior) == 4 else None
        request = source["latest_request"]
        if (
            entry["asof"] != request["asof"]
            or entry["end_exclusive"] != request["end_exclusive"]
            or (route is not None and route != lineage_generation)
            or not self.history_scope("comparison", symbol, prior).permits(target, requirement)
        ):
            return None
        return decision, route

    @traced("accept_store")
    def accept_store(self):
        # Store format and ancestor-path compatibility are immutable for this
        # operation. Lend that acceptance to each owning stage; ticker pricing
        # generations and publication selectors retain their own checks.
        if self._accepted_store is None:
            self._accepted_store = storage.accept_store(self.store, pricing=self._pricing)
        return self._accepted_store

    @traced("accept_policy")
    def accept_correlation_policy(self):
        # Import the YAML compiler only after the caller has completed frozen
        # journal recovery. Receipt readers and recovery stay independent of
        # PyYAML and the executable policy engine.
        from .correlation_policy import authorize_production_policy
        from .ruleset import load_ruleset

        if self._authorized_policy is None:
            if self._correlation_policy is None:
                self._ruleset = load_ruleset(authorize=True)
                self._correlation_policy = self._ruleset.policy
                self._authorized_policy = self._correlation_policy
            else:
                self._authorized_policy = authorize_production_policy(self._correlation_policy)
        return self._authorized_policy

    def accept_ruleset(self):
        """Lend the single accepted configuration; restore never reloads it."""
        self.accept_correlation_policy()
        if self._ruleset is None:
            # Explicit compiled-policy injection still needs its selected fact
            # registry. Accept that configuration once, retaining the authorized
            # injected policy rather than authorizing or compiling it again.
            from dataclasses import replace

            from .ruleset import load_ruleset

            self._ruleset = replace(load_ruleset(), policy=self._authorized_policy)
        return self._ruleset

    @traced("lineage_recovery")
    def recover_lineage(self, root):
        # Recovery belongs to the journal owner and precedes new policy work.
        # Reusing this completed handoff must not reopen the journal per group.
        if self._lineage_recovery_complete:
            return False
        if Path(root).absolute() != self.accept_store().root:
            raise LineageError("lineage context belongs to another store")
        recovered = storage.recover(self.store, root)
        self._lineage_recovery_complete = True
        if recovered:
            self.index = None
        return recovered

    def pricing(self):
        self._pricing = pricing_context(self.store, self._pricing, accepted_store=self._accepted_store)
        return self._pricing

    @traced("select_index")
    def select_index(self, root):
        # The caller holds the existing publication gate.
        if Path(root).absolute() != self.accept_store().root:
            raise LineageError("lineage context belongs to another store")
        if self.owner_recovery_members:
            self.index = storage.refresh_index(root, self.index, symbol=self.owner_recovery_members[0])
        else:
            self.index = storage.refresh_index(root, self.index)
        return self.index

    @traced("select_summary")
    def select_summary(self):
        # Pricing baselines and lineage membership are already joined by their
        # owners; downstream code must not rediscover eligible ticker paths.
        self.accept_store()
        self.summary = refresh_snapshot(self.store, self.summary)
        return self.summary

    @traced("select_serving")
    def select_serving(self, *, recover=False):
        from libs.alpaca_serving_catalogue.storage import refresh_controls

        self.accept_store()
        if self.owner_recovery_members:
            self.serving = refresh_controls(
                self.store, self.serving, recover=recover, symbols=self.owner_recovery_members
            )
        else:
            self.serving = refresh_controls(self.store, self.serving, recover=recover)
        return self.serving


def accept_context(store, context=None, work_policy=None):
    # A caller-supplied context carries completed acceptance, not an invitation
    # to rerun it. The store binding prevents lending facts across stores.
    if context is None and work_policy is not None:
        context = work_policy.context
    if context is None:
        context = OperationContext(store)
    if context.store != Path(store).absolute():
        raise LineageError("lineage context belongs to another store")
    return context


def recover_and_accept_correlation_policy(store, context):
    """Finish a frozen lineage journal, then authorize all new live work."""
    if not context._lineage_recovery_complete:
        with storage.writer_lock(Path(store).absolute(), accepted_store=context.accept_store()) as root:
            context.recover_lineage(root)
    return context.accept_correlation_policy()
