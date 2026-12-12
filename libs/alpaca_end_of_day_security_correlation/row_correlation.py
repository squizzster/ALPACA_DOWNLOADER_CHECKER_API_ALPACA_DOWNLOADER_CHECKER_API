from bisect import bisect_right
from copy import deepcopy
from dataclasses import dataclass, replace
from datetime import date, datetime, timedelta, timezone
from operator import attrgetter, itemgetter
from typing import Any, Callable
from zoneinfo import ZoneInfo

from libs.alpaca_security_lineage import EXCHANGE_TEST_SYMBOL, HISTORICAL_MARKET_DATA_ONLY

from . import (
    due_bill_cash,
    public_common_continuation,
    rename_gap_prefix,
    rename_trading_episode,
    same_ticker_distribution,
    security_relations,
    sourced_rename,
    split_predecessor_candidate,
    unit_origin_episode,
)
from .closed_departure import (
    BoundedSourceOwnership,
    DatedCurrentAnchorOwnership,
    IndependentPeerSplitOwnership,
    ObservedCurrentSessionOwnership,
    ResumedDepartureOwnership,
    assess_current_source,
    continue_current_source,
    extend_split_ownership,
)
from .current_symbol_reuse import (
    CURRENT_SYMBOL_REUSE_RULE_NAME,
    CurrentSymbolReuseAssessment,
    assess_current_symbol_reuse,
)
from .errors import SecurityCorrelationError
from .evidence import (
    TickerOwnershipInterval,
    build_ticker_ownership_intervals,
    identity_candidates_for_symbol,
)
from .former_ticker import NAME as FORMER_TICKER_METHOD
from .former_ticker import FormerTickerPeriods
from .identity_partition import OneSessionDistinctUuidTransition
from .mapped_rename_chain import SPLIT_ADJUSTED_RENAME_TAPE
from .name_change import (
    CLOSED_SUCCESSOR_RENAME_METHOD,
    HISTORICAL_SUCCESSOR_METHOD,
    PRE_ENTRY_CARRY_FORWARD_REASON,
    NameChangeAssessment,
    NameChangeHistory,
    _grid,
    action_labels,
    assess_name_change_history,
    name_change_dates,
)
from .occupancy_anchor import dated_occupancy_anchors
from .ownership_interval_rules import prepare_ticker_ownership
from .predecessor_prefix import (
    INDEPENDENT_HISTORY_WARNING,
    MAPPED_CONTINUATION_RULE_NAME,
    MAPPED_CONTINUATION_WARNING,
    PREDECESSOR_PREFIX_RULE_NAME,
    IndependentHistoricalInterval,
    MappedContinuation,
    PredecessorPrefix,
)
from .retired_continuation import RETIRED_CONTINUATION_RULE, RetiredContinuation
from .security_identity import security_identity_for_alpaca_assets
from .settings import CORRELATED_BRANCH, UNCORRELATED_BRANCH
from .source_continuity import (
    cash_acquiree_intervals_outside_source,
    retired_source_identity,
    same_symbol_continuation_ids,
)
from .sourced_succession import certify_sourced_successions
from .split_rename_ownership import literal_source_conflict, occupation_conflict
from .split_source_candidate import NAME as EXPLICIT_SPLIT_SOURCE_RULE
from .terminal_episode import (
    VACANT_TICKER_BRIDGE_REASON,
    DatedDeparturePrefix,
    HistoricalAsOfGap,
    TerminalTradedEpisode,
    VacantTickerBridge,
)
from .terminal_fallback import (
    TERMINAL_FALLBACK_RULE_NAME,
    apply_terminal_continuous_ticker_fallback,
)
from .ticker_reuse_gap import (
    COMPLETE_CURRENT_SUFFIX_RULE_NAME,
    DATED_TERMINAL_SUFFIX_RULE_NAME,
    INACTIVE_CURRENT_SUFFIX_RULE_NAME,
    AdjustmentSessionConsensus,
    TickerReuseGapAssessment,
    adjustment_session_consensus,
    assess_ticker_reuse_gap,
)
from .uuid_lineage import (
    IDENTITY_PRESERVING_SPLIT_EDGE_TYPES,
    UuidLineageEdge,
    build_uuid_lineage_edges,
    certify_name_change_edges,
    predecessor_uuid_branch,
)

NEW_YORK_TIME_ZONE = ZoneInfo("America/New_York")
LATEST_DATED_OWNERSHIP_INTERVAL_RULE_NAME = "latest_dated_ownership_interval_overlapping_claims"


@dataclass(frozen=True)
class _RowDecision:
    branch: str
    rule_order: int = 0
    rule_name: str = ""
    asset_id: str | None = None
    cusip: str | None = None
    interval: TickerOwnershipInterval | None = None
    identity_confidence: str = ""
    warning_codes: tuple[str, ...] = ()
    reason_codes: tuple[str, ...] = ()
    candidates: tuple[tuple[str, str | None], ...] = ()
    ticker_reuse_gap: TickerReuseGapAssessment | None = None
    distinct_uuid_transition: OneSessionDistinctUuidTransition | None = None
    current_symbol_reuse: CurrentSymbolReuseAssessment | None = None
    historical_symbol: str | None = None
    use_rule_identity_basis: bool = False
    component_only: bool = False
    correlation_method: str | None = None
    former_ticker_raw_agreement: str | None = None

    def grouping_key(self) -> tuple:
        if self.branch == CORRELATED_BRANCH:
            return (
                self.branch,
                self.rule_order,
                self.rule_name,
                self.asset_id,
                self.cusip,
                self.interval.interval_key() if self.interval is not None else None,
                self.identity_confidence,
                self.warning_codes,
                self.ticker_reuse_gap,
                self.distinct_uuid_transition,
                self.current_symbol_reuse,
                self.historical_symbol,
                self.use_rule_identity_basis,
                self.component_only,
                self.correlation_method,
                self.former_ticker_raw_agreement,
            )
        return (
            self.branch,
            self.rule_order,
            self.rule_name,
            self.warning_codes,
            self.reason_codes,
            self.candidates,
            self.ticker_reuse_gap,
            self.distinct_uuid_transition,
            self.current_symbol_reuse,
            self.historical_symbol,
            self.use_rule_identity_basis,
        )


@dataclass(frozen=True)
class _RowRuleContext:
    session_date: date
    requested_symbol: str
    selected_asof_interval: TickerOwnershipInterval | None
    selected_asof_identity_chain_asset_ids: frozenset[str]
    intervals: list[TickerOwnershipInterval]
    lineage: dict[str, Any]
    ticker_reuse_gap: TickerReuseGapAssessment | None
    distinct_uuid_transition: OneSessionDistinctUuidTransition | None
    current_symbol_reuse: CurrentSymbolReuseAssessment | None = None
    dated_same_symbol_predecessors: frozenset[tuple] = frozenset()
    predecessor_prefixes: tuple[PredecessorPrefix, ...] = ()
    mapped_continuations: tuple[MappedContinuation, ...] = ()
    occupancy_anchors: tuple[tuple[tuple, date], ...] = ()
    same_symbol_continuation_ids: frozenset[str] = frozenset()
    terminal_episode: TerminalTradedEpisode | None = None
    bridged_episodes: tuple[TerminalTradedEpisode, ...] = ()
    vacant_ticker_bridges: tuple[VacantTickerBridge, ...] = ()
    unrelated_cash_acquiree_intervals: frozenset[tuple] = frozenset()
    departure_prefix: DatedDeparturePrefix | None = None
    historical_asof_gap: HistoricalAsOfGap | None = None
    independent_history: tuple[IndependentHistoricalInterval, ...] = ()
    adopted_target_pairs: frozenset[tuple[str, str]] = frozenset()
    retired_source_selection: bool = False
    retired_lower_bound: date | None = None
    retired_continuation: RetiredContinuation | None = None
    retired_label_observation: tuple[str, date] | None = None
    bounded_aliases: frozenset[tuple] = frozenset()
    name_change_date_conflicts: tuple[tuple[str | None, date, date], ...] = ()
    main_component_arrivals: tuple[NameChangeHistory, ...] = ()
    terminal_carry_forward_exclusions: tuple = ()
    pre_entry_carry_forward_exclusions: tuple = ()
    closed_prior_action_anchored_suffixes: bool = False
    current_source_ownership: BoundedSourceOwnership | None = None
    split_predecessor_interval: TickerOwnershipInterval | None = None
    unit_episode: unit_origin_episode.UnitOriginEpisodeBounds | None = None
    rename_episode: rename_trading_episode.RenameTradingEpisode | None = None
    rename_prefix: rename_gap_prefix.RenameGapPrefix | None = None
    sourced_rename_mapping: sourced_rename.RenameCertificate | sourced_rename.DisputedMapping | None = None
    former_occupation: tuple[FormerTickerPeriods, ...] = ()
    due_bill_intervals: tuple[TickerOwnershipInterval, ...] = ()


RowRuleFunction = Callable[[_RowRuleContext], _RowDecision | None]


@dataclass(frozen=True)
class RowCorrelationRule:
    name: str
    apply: RowRuleFunction


@dataclass(frozen=True)
class _CorrelatedRow:
    row_number: int
    timestamp: str
    session_date: date
    decision: _RowDecision


def _dated_membership(periods, day):
    """Return the local accepted component and the last day of this selection."""
    stop = bisect_right(periods, day, key=itemgetter(0))
    if stop:
        _, last, identity = periods[stop - 1]
        if day <= last:
            return identity, last
    return None, periods[stop][0] - timedelta(days=1) if stop < len(periods) else None


def _parse_session_date(timestamp: object, row_number: int) -> tuple[str, date]:
    if not isinstance(timestamp, str):
        raise SecurityCorrelationError(f"row {row_number}: timestamp is not a string")
    normalized_timestamp = timestamp[:-1] + "+00:00" if timestamp.endswith("Z") else timestamp
    try:
        parsed_timestamp = datetime.fromisoformat(normalized_timestamp)
    except ValueError as error:
        raise SecurityCorrelationError(f"row {row_number}: invalid timestamp {timestamp!r}") from error
    if parsed_timestamp.tzinfo is None:
        raise SecurityCorrelationError(f"row {row_number}: timestamp has no timezone: {timestamp!r}")
    utc_timestamp = parsed_timestamp.astimezone(timezone.utc)
    return timestamp, utc_timestamp.astimezone(NEW_YORK_TIME_ZONE).date()


def _parse_download_rows(
    rows: list[dict], *, session_cache: dict[str, date] | None = None
) -> list[tuple[int, str, date]]:
    parsed_rows = []
    previous_session_date = None
    for row_number, row in enumerate(rows, start=1):
        if not isinstance(row, dict):
            raise SecurityCorrelationError(f"row {row_number}: expected an object")
        timestamp = row.get("t")
        session_date = (
            session_cache.get(timestamp) if session_cache is not None and isinstance(timestamp, str) else None
        )
        if session_date is None:
            timestamp, session_date = _parse_session_date(timestamp, row_number)
            if session_cache is not None:
                session_cache[timestamp] = session_date
        if previous_session_date is not None and session_date <= previous_session_date:
            raise SecurityCorrelationError(f"row {row_number}: session dates are not strictly increasing")
        previous_session_date = session_date
        parsed_rows.append((row_number, timestamp, session_date))
    return parsed_rows


def download_session_dates(rows: list[dict]) -> tuple[date, ...]:
    """Return validated, ordered New York session dates for one authenticated download."""
    return tuple(session_date for _, _, session_date in _parse_download_rows(rows))


class CorrelationCache:
    """Reuse computation within one immutable input group, including its rule passes.

    Keep input rows alive so object IDs cannot be recycled. Discard this cache on
    reload/publication; it is never a cross-run or whole-universe cache.
    """

    def __init__(
        self,
        *,
        ownership_interval_rules=None,
        row_correlation_rules=None,
        exact_same_symbol_handoffs=True,
        bounded_entry_same_symbol_handoffs=True,
        partial_shared_uuid_suffixes=True,
        single_session_shared_uuid_histories=True,
        early_successor_source_bridges=True,
        complete_certificate_conflicts=True,
        completed_event_scope=True,
        terminal_carry_forward_exclusions=True,
        post_padding_shared_uuid_suffixes=True,
        split_adjusted_post_padding_aliases=True,
        vacant_ticker_bridge_exclusions=True,
        action_anchored_vacant_ticker_bridges=True,
        pre_entry_carry_forward_exclusions=True,
        component_anchored_early_successors=True,
        extended_component_handoffs=True,
        internal_component_handoffs=True,
        mapped_successor_prefixes=True,
        mapped_successor_split_chains=True,
        active_successor_prefixes=True,
        split_adjusted_rename_prefixes=True,
        bounded_rename_prefixes=True,
        bound_split_renames=True,
        closed_prior_action_anchored_suffixes=True,
        stable_phase_handoffs=True,
        sourced_succession_certificates=False,
        sourced_rename_certificates=False,
        public_common_certificates=False,
        new_public_parent_continuations=False,
        closed_departure_current_sources=True,
        retired_label_observations=True,
        same_ticker_distributions=True,
        processing_date_successor_seams=False,
        historical_successor_seams=False,
        closed_terminal_departures=False,
        prior_claim_current_sources=False,
        split_suffix_current_sources=False,
        split_continuity=False,
        dated_current_anchor_sources=False,
        independent_split_peers=False,
        bounded_split_predecessors=False,
        unit_origin_episodes=False,
        resumed_departure_episodes=False,
        rename_gap_prefixes=False,
        retained_symbol_observations=None,
        resumed_current_sources=False,
        observed_current_sessions=False,
        cross_label_stock_merger_occupation=False,
        stock_merger_departure=False,
        former_ticker_occupation=False,
        cash_due_bill_continuations=False,
        main_component_arrivals=False,
        closed_successor_processing_date_bridges=False,
    ):
        if any(
            (
                sourced_succession_certificates,
                sourced_rename_certificates,
                public_common_certificates,
                new_public_parent_continuations,
            )
        ):
            from .errors import SecurityCorrelationError

            raise SecurityCorrelationError(
                "researched assertion certificates are inadmissible for new inference"
            )
        self.ownership_interval_rules = ownership_interval_rules
        self.retired_label_observations = retired_label_observations
        self.same_ticker_distributions = same_ticker_distributions
        self.processing_date_successor_seams = processing_date_successor_seams
        self.historical_successor_seams = historical_successor_seams
        self.closed_terminal_departures = closed_terminal_departures
        self.prior_claim_current_sources = prior_claim_current_sources
        self.split_suffix_current_sources = split_suffix_current_sources
        self.split_continuity = split_continuity
        self.dated_current_anchor_sources = dated_current_anchor_sources
        self.independent_split_peers = independent_split_peers
        self.bounded_split_predecessors = bounded_split_predecessors
        self.unit_origin_episodes = unit_origin_episodes
        self.resumed_departure_episodes = resumed_departure_episodes
        self.rename_gap_prefixes = rename_gap_prefixes
        self.retained_symbol_observations = retained_symbol_observations or {}
        self._rename_gap_prefixes = {}
        self.resumed_current_sources = resumed_current_sources
        self.observed_current_sessions = observed_current_sessions
        self.cross_label_stock_merger_occupation = cross_label_stock_merger_occupation
        self.stock_merger_departure = stock_merger_departure
        self.former_ticker_occupation = former_ticker_occupation
        self.cash_due_bill_continuations = cash_due_bill_continuations
        self._due_bill_intervals = {}
        self._former_occupations = None
        self.former_source_generations = {}
        self.main_component_arrivals = main_component_arrivals
        self.closed_successor_processing_date_bridges = closed_successor_processing_date_bridges
        self._retired_labels = {}
        self.row_correlation_rules = row_correlation_rules
        self.rename_trading_episodes = any(
            rule.name == rename_trading_episode.NAME for rule in row_correlation_rules or ()
        )
        self.exact_same_symbol_handoffs = exact_same_symbol_handoffs
        self.bounded_entry_same_symbol_handoffs = bounded_entry_same_symbol_handoffs
        self.partial_shared_uuid_suffixes = partial_shared_uuid_suffixes
        self.single_session_shared_uuid_histories = single_session_shared_uuid_histories
        self.early_successor_source_bridges = early_successor_source_bridges
        self.complete_certificate_conflicts = complete_certificate_conflicts
        self.completed_event_scope = completed_event_scope
        self.terminal_carry_forward_exclusions = terminal_carry_forward_exclusions
        self.post_padding_shared_uuid_suffixes = post_padding_shared_uuid_suffixes
        self.split_adjusted_post_padding_aliases = split_adjusted_post_padding_aliases
        self.vacant_ticker_bridge_exclusions = vacant_ticker_bridge_exclusions
        self.action_anchored_vacant_ticker_bridges = action_anchored_vacant_ticker_bridges
        self.pre_entry_carry_forward_exclusions = pre_entry_carry_forward_exclusions
        self.component_anchored_early_successors = component_anchored_early_successors
        self.extended_component_handoffs = extended_component_handoffs
        self.internal_component_handoffs = internal_component_handoffs
        self.mapped_successor_prefixes = mapped_successor_prefixes
        self.mapped_successor_split_chains = mapped_successor_split_chains
        self.active_successor_prefixes = active_successor_prefixes
        self.split_adjusted_rename_prefixes = split_adjusted_rename_prefixes
        self.bounded_rename_prefixes = bounded_rename_prefixes
        self.closed_prior_action_anchored_suffixes = closed_prior_action_anchored_suffixes
        self.bound_split_renames = bound_split_renames
        self.stable_phase_handoffs = stable_phase_handoffs
        self.sourced_succession_certificates = sourced_succession_certificates
        self.sourced_rename_certificates = sourced_rename_certificates
        self.public_common_certificates = public_common_certificates
        self.new_public_parent_continuations = new_public_parent_continuations
        self.accepted_public_common_membership = None
        self.accepted_security_relations = None
        self._public_common_membership = None
        self._security_relations = None
        self._public_common_sources = {}
        self.accepted_common_bounds = {}
        self.accepted_common_routes = ()
        self.accepted_common_sources = {}
        self._rename_group = None
        self._rename_sources = {}
        self._rename_mappings = {}
        self._rename_histories = {}
        self.accepted_rename_sources = {}
        self.accepted_rename_membership = None
        self._rename_membership_report = None
        self.emit_empty_rename_membership = True
        self.selected_evidence = None
        self.rename_scope_complete = True
        self.closed_departure_current_sources = closed_departure_current_sources
        self._sessions = {}
        self._downloads = {}
        self._decisions = {}
        self._lineage = {}
        self._provider_evidence_acceptance = {}
        self._name_change_sources = {}
        self._name_change_grids = {}
        self._split_rename_conflicts = {}
        self._name_changes = {}
        self._continuity = {}
        self._uuid_candidates = {}
        self._sourced_successions = {}
        self._source_work = {}
        self.accepted_identity_memberships = {}
        self.accepted_dated_identity_memberships = {}
        self.accepted_current_source_ownership = {}
        self.retained_split_suffixes = set()
        self.accepted_same_ticker_distributions = {}
        self._current_source_ownership = {}
        self._split_predecessor_intervals = {}
        self._unit_origin_episodes = {}
        self._rename_trading_episodes = {}
        self._session_consensus = {}

    def provider_evidence(self, lineage):
        """Accept fresh evidence once; every phase consumes the same object."""
        from libs.alpaca_security_lineage.inference_evidence import ProviderEvidence, accept_provider_evidence

        if isinstance(lineage, ProviderEvidence):
            return lineage
        key = id(lineage)
        if key not in self._provider_evidence_acceptance:
            self._provider_evidence_acceptance[key] = (lineage, accept_provider_evidence(lineage))
        # Chronology caches are bound to this exact producer input identity.
        # Acceptance is retained by the owner; do not replace that identity.
        return lineage

    def common_membership(self, lineage):
        if self._public_common_membership is None:
            self._public_common_membership = self.accepted_public_common_membership or (
                public_common_continuation.certify_group(
                    (self.selected_evidence or {"selected": lineage}).values(),
                    complete=self.rename_scope_complete,
                    new_public_parent=self.new_public_parent_continuations,
                )
                if self.public_common_certificates
                else {"version": 1, "certificates": [], "issues": []}
            )
        return self._public_common_membership

    def relation_certificate(self, lineage):
        if self._security_relations is None:
            self._security_relations = self.accepted_security_relations or (
                security_relations.certify_group(
                    (self.selected_evidence or {"selected": lineage}).values(),
                    complete=self.rename_scope_complete,
                    extended_terms=self.new_public_parent_continuations,
                )
                if self.public_common_certificates
                else {"version": 1, "relations": [], "issues": []}
            )
        return self._security_relations

    def common_source(self, symbol, lineage, *args, **kwargs):
        if symbol in self.accepted_common_sources:
            if symbol not in self._public_common_sources:
                handoff = self.accepted_common_sources[symbol]
                self._public_common_sources[symbol] = (
                    handoff,
                    public_common_continuation.histories(handoff, self.common_membership(lineage)),
                )
            return self._public_common_sources[symbol]
        if symbol not in self._public_common_sources:
            self._public_common_sources[symbol] = (
                public_common_continuation.source_history(
                    symbol,
                    lineage,
                    self.common_membership(lineage),
                    *args,
                    accepted_bounds=self.accepted_common_bounds,
                    accepted_routes=self.accepted_common_routes,
                    **kwargs,
                )
                if self.public_common_certificates and self.common_membership(lineage)["certificates"]
                else (None, ())
            )
        return self._public_common_sources[symbol]

    def rename_certificates(self, lineage):
        if not self.sourced_rename_certificates:
            return (), ()
        if self._rename_group is None:
            if self.accepted_rename_membership is not None:
                self._rename_group = (
                    tuple(
                        sourced_rename.RenameCertificate.from_report(v)
                        for v in self.accepted_rename_membership["certificates"]
                    ),
                    tuple(self.accepted_rename_membership["issues"]),
                )
            else:
                self._rename_group = sourced_rename.certify_group(
                    (self.selected_evidence or {"selected": lineage}).values(),
                    complete=self.rename_scope_complete,
                    relations=self.relation_certificate(lineage) if self.public_common_certificates else None,
                )
        return self._rename_group

    def rename_membership_report(self, lineage):
        if not self.sourced_rename_certificates:
            if self.emit_empty_rename_membership:
                return {"version": 1, "certificates": [], "issues": []}
            return None
        if self._rename_membership_report is None:
            certificates, issues = self.rename_certificates(lineage)
            self._rename_membership_report = self.accepted_rename_membership or {
                "version": 1,
                "certificates": [c.to_report() for c in certificates],
                "issues": list(issues),
            }
        return self._rename_membership_report

    def rename_source(self, symbol, lineage, *args, **kwargs):
        if not self.sourced_rename_certificates:
            return None
        if symbol not in self._rename_sources:
            accepted = self.accepted_rename_sources.get(symbol)
            self._rename_mappings[symbol] = (
                next(c for c in self.rename_certificates(lineage)[0] if c.action_id == accepted[0]["action_id"])
                if accepted is not None
                else sourced_rename.mapped_certificate(
                    symbol, lineage, self.rename_certificates(lineage)[0], args[0]
                )
            )
            self._rename_sources[symbol] = (
                accepted[0]
                if accepted is not None
                else sourced_rename.source_history(symbol, self._rename_mappings[symbol], *args, **kwargs)
            )
            self._rename_histories[symbol] = sourced_rename.histories(
                self._rename_sources[symbol], self._rename_mappings[symbol]
            )
        return self._rename_sources[symbol]

    def source_session_consensus(self, items):
        ordered = sorted(items, key=lambda item: item[0].path.name)
        key = tuple(id(item[0]) for item in ordered)
        if key not in self._session_consensus:
            self._session_consensus[key] = adjustment_session_consensus(
                (f"{source['adjustment']}:{download.path.name}", sessions)
                for download, source, sessions in ordered
            )
        return self._session_consensus[key]

    def current_source_ownership(self, symbol, lineage, intervals, edges, work_items, consensus, **kwargs):
        if not self.closed_departure_current_sources:
            return None
        # The selected group and its source/evidence bindings are immutable.
        # Preserve even a completed negative assessment across views and phases.
        if symbol not in self._current_source_ownership:
            accepted = self.accepted_current_source_ownership.get(symbol)
            ownership = (
                continue_current_source(accepted[0], lineage, accepted[1])
                if accepted is not None
                else assess_current_source(
                    symbol,
                    lineage,
                    intervals,
                    edges,
                    work_items,
                    consensus,
                    complete_sources=self._name_change_sources,
                    source_consensus=self.source_session_consensus,
                    allow_terminal_departure=self.closed_terminal_departures,
                    allow_prior_claim=self.prior_claim_current_sources,
                    allow_split_suffix=self.split_suffix_current_sources,
                    allow_split_continuity=self.split_continuity,
                    allow_dated_current_anchor=self.dated_current_anchor_sources,
                    allow_resumed_current_source=self.resumed_current_sources,
                    allow_observed_current_session=self.observed_current_sessions,
                    independent_split_peers=self.independent_split_peers,
                    allow_resumed_departure=self.resumed_departure_episodes,
                    retained_symbol_observation=self.retained_symbol_observations.get(symbol),
                    selected_sources=self.selected_evidence if self.rename_scope_complete else None,
                    **kwargs,
                )
            )
            if self.split_continuity and symbol in self.retained_split_suffixes:
                ownership = extend_split_ownership(ownership, lineage, work_items)
            self._current_source_ownership[symbol] = ownership
        return self._current_source_ownership[symbol]

    def prepared_source(self, items):
        from .terminal_episode import PreparedSource

        key = tuple(id(download) for download, _, _ in items)
        if key not in self._source_work:
            self._source_work[key] = PreparedSource(items)
        return self._source_work[key]

    def split_predecessor_interval(self, symbol, lineage, edges, work, consensus, current, **kwargs):
        if not self.bounded_split_predecessors:
            return None
        if symbol not in self._split_predecessor_intervals:
            self._split_predecessor_intervals[symbol] = split_predecessor_candidate.assess(
                symbol,
                lineage,
                edges,
                work,
                consensus,
                current,
                complete_sources=self._name_change_sources,
                peer_lineages=tuple((self.selected_evidence or {}).values()),
                **kwargs,
            )
        return self._split_predecessor_intervals[symbol]

    def unit_origin_episode(self, symbol, lineage, work, consensus, *, complete):
        if not self.unit_origin_episodes:
            return None
        if symbol not in self._unit_origin_episodes:
            self._unit_origin_episodes[symbol] = unit_origin_episode.assess(
                symbol,
                lineage,
                work,
                consensus,
                complete=complete,
                complete_sources=self._name_change_sources,
            )
        return self._unit_origin_episodes[symbol]

    def _name_change_grid(self, symbol):
        if symbol not in self._name_change_grids:
            self._name_change_grids[symbol] = _grid(self._name_change_sources[symbol])
        return self._name_change_grids[symbol]

    def rename_trading_episode(self, symbol):
        if not self.rename_scope_complete or not self.rename_trading_episodes:
            return None
        if symbol in self._rename_trading_episodes:
            return self._rename_trading_episodes[symbol]
        selected = self.selected_evidence or {}
        evidence = selected.get(symbol) or {}
        renames = [
            action
            for action in evidence.get("corporate_actions", ())
            if action.get("action_type") == "name_change"
            and symbol in (action.get("old_symbol"), action.get("new_symbol"))
        ]
        if len(renames) != 1:
            self._rename_trading_episodes[symbol] = None
            return None
        rename = renames[0]
        former, successor = rename.get("old_symbol"), rename.get("new_symbol")
        if (
            former == successor
            or not {former, successor} <= self._name_change_sources.keys()
            or former not in selected
            or not any(
                action.get("action_type") == "unit_split" and action.get("new_symbol") == former
                for action in selected[former].get("corporate_actions", ())
            )
        ):
            self._rename_trading_episodes[symbol] = None
            return None
        lineage = selected[former]
        _, _, edges, *_ = self.lineage_analysis(lineage)
        episode = rename_trading_episode.assess(
            rename,
            lineage,
            edges,
            self.prepared_source(self._name_change_sources[former]),
            self._name_change_sources[successor],
            self._name_change_grid(former),
            self._name_change_grid(successor),
            tuple({id(peer): peer for peer in selected.values()}.values()),
        )
        self._rename_trading_episodes.update(dict.fromkeys((former, successor), episode))
        return episode

    def former_occupation(self, symbol):
        if not self.former_ticker_occupation or not self.rename_scope_complete:
            return (), ()
        if self._former_occupations is None:
            from .former_ticker import select

            self._former_occupations = select(
                self._name_change_sources,
                self.selected_evidence or {},
                pricing_generations=self.former_source_generations,
            )
        intervals, limits = self._former_occupations
        return intervals.get(symbol, ()), limits.get(symbol, ())

    def due_bill_intervals(self, symbol, lineage, intervals, edges, consensus):
        if not self.cash_due_bill_continuations or symbol not in self._name_change_sources:
            return ()
        if symbol not in self._due_bill_intervals:
            self._due_bill_intervals[symbol] = due_bill_cash.traded_intervals(
                symbol,
                lineage,
                intervals,
                edges,
                self._name_change_sources[symbol],
                consensus,
                peers=(item for name, item in (self.selected_evidence or {}).items() if name != symbol),
            )
        return self._due_bill_intervals[symbol]

    def rename_gap_prefix(self, symbol, lineage, intervals, edges, gap):
        if not self.rename_gap_prefixes or not self.rename_scope_complete:
            return None
        if symbol not in self._rename_gap_prefixes:
            work = self._name_change_sources.get(symbol)
            self._rename_gap_prefixes[symbol] = (
                rename_gap_prefix.assess(symbol, lineage, intervals, edges, self.prepared_source(work), gap)
                if work is not None
                else None
            )
        return self._rename_gap_prefixes[symbol]

    def inherit_continuity(self, established):
        # Same selected inputs and established rules; only the certified fourth
        # rule changes. Reuse the completed chronology and continuity authorities.
        self._public_common_membership = established._public_common_membership
        self._security_relations = established._security_relations
        self._public_common_sources = dict(established._public_common_sources)
        self.accepted_common_bounds = established.accepted_common_bounds
        self.accepted_common_routes = established.accepted_common_routes
        self._rename_group = established._rename_group
        self._rename_membership_report = established._rename_membership_report
        self._rename_sources = dict(established._rename_sources)
        self._rename_mappings = dict(established._rename_mappings)
        self._rename_histories = dict(established._rename_histories)
        self._provider_evidence_acceptance = dict(established._provider_evidence_acceptance)
        self._continuity = dict(established._continuity)
        self._uuid_candidates = dict(established._uuid_candidates)
        self._split_rename_conflicts = established._split_rename_conflicts
        self._sourced_successions = dict(established._sourced_successions)
        self._source_work = dict(established._source_work)
        self._current_source_ownership = dict(established._current_source_ownership)
        self._split_predecessor_intervals = dict(established._split_predecessor_intervals)
        self._unit_origin_episodes = dict(established._unit_origin_episodes)
        self._rename_trading_episodes = dict(established._rename_trading_episodes)
        self._name_change_grids = dict(established._name_change_grids)
        self._rename_gap_prefixes = dict(established._rename_gap_prefixes)
        self.retained_symbol_observations = established.retained_symbol_observations
        self.cash_due_bill_continuations = established.cash_due_bill_continuations
        self._due_bill_intervals = established._due_bill_intervals
        self._session_consensus = dict(established._session_consensus)
        self.former_ticker_occupation = established.former_ticker_occupation
        self.former_source_generations = established.former_source_generations
        self._former_occupations = established._former_occupations
        if self.former_ticker_occupation and self._former_occupations is None:
            self.selected_evidence = established.selected_evidence

    def register_name_change_source(self, symbol, downloads, *, complete):
        if not complete:
            return
        self._name_change_sources[symbol] = tuple(
            (download, download.manifest, self.session_dates(download.rows)) for download in downloads
        )

    def split_rename_conflict(self, occupation, lineage):
        key = (occupation, None if self.selected_evidence else id(lineage))
        if key not in self._split_rename_conflicts:
            peers = (
                {id(value): value for value in self.selected_evidence.values()}.values()
                if self.selected_evidence
                else (lineage,)
            )
            reason = next((issue for facts in peers if (issue := occupation_conflict(occupation, facts))), None)
            if reason is None and literal_source_conflict(occupation, self._name_change_sources):
                reason = "split_rename_contrary_literal_trading"
            self._split_rename_conflicts[key] = reason
        return self._split_rename_conflicts[key]

    def name_change_assessment(self, lineage, *, include_action_anchored_current_suffix=False):
        self.lineage_analysis(
            lineage,
            include_action_anchored_current_suffix=include_action_anchored_current_suffix,
        )
        return self._name_changes[(id(lineage), include_action_anchored_current_suffix)]

    def lineage_analysis(self, lineage, *, include_action_anchored_current_suffix=False):
        """Build immutable evidence structure once for the complete rule group."""
        lineage = self.provider_evidence(lineage)
        # Cache identity is safe only while the caller retains these immutable
        # inputs and the bound rules. DO NOT add filesystem freshness probes or
        # replay the analysis for each adjustment view; discard on input reload.
        key = (id(lineage), include_action_anchored_current_suffix)
        cached = self._lineage.get(key)
        if cached is None:
            shared = self._continuity.get(id(lineage)) if self.stable_phase_handoffs else None
            if shared is None:
                if id(lineage) not in self._uuid_candidates:
                    candidates, edge_issues = build_uuid_lineage_edges(lineage, candidates_only=True)
                    # The completed graph is authoritative even when later
                    # preparation fails. Retain immutable producer values and
                    # copy only their containers before adding sourced edges.
                    self._uuid_candidates[id(lineage)] = (lineage, tuple(candidates), tuple(edge_issues))
                _, accepted_candidates, accepted_issues = self._uuid_candidates[id(lineage)]
                candidates, edge_issues = list(accepted_candidates), list(accepted_issues)
                if id(lineage) not in self._sourced_successions:
                    successions, succession_issues = (
                        certify_sourced_successions(lineage)
                        if self.sourced_succession_certificates
                        else ((), ())
                    )
                    # Retain the completed certificate immediately. A peer or
                    # later chronology failure cannot authorize its proof again.
                    self._sourced_successions[id(lineage)] = (lineage, successions, succession_issues)
                _, successions, succession_issues = self._sourced_successions[id(lineage)]
                renames, rename_issues = self.rename_certificates(lineage)
                if renames:
                    renamed_actions = {certificate.action_id for certificate in renames}
                    candidates = [edge for edge in candidates if edge.action_id not in renamed_actions]
                    candidates.extend(certificate.identity_edge() for certificate in renames)
                candidates.extend(edge for c in renames for edge in c.label_edges())
                edge_issues.extend(rename_issues)
                common = self.common_membership(lineage)
                candidates.extend(
                    public_common_continuation.CommonCertificate(**item).identity_edge()
                    for item in common["certificates"]
                )
                edge_issues.extend(common["issues"])
                candidates.extend(successions)
                edge_issues.extend(succession_issues)
            else:
                _, candidates, edges, edge_issues, assessment, prepared = shared
            # DO NOT REMOVE WITHOUT USER AUTH!#
            # Build each evidence authority once. Interval construction consumes
            # accepted split edges; cross-UUID name candidates still require the
            # subsequent full-group history certificate before membership use.
            if self.stable_phase_handoffs:
                # Chronology and continuity are produced once, before either row
                # phase. A dated later occupant may disambiguate a historical
                # rename; that does NOT authorize fallback row allocation early.
                # The established view still exposes only the first three rules.
                prepared = (
                    prepared.with_fallback(self.ownership_interval_rules[3])
                    if shared is not None
                    else prepare_ticker_ownership(
                        lineage,
                        uuid_lineage_edges=candidates,
                        rules=self.ownership_interval_rules,
                        include_action_anchored_current_suffix=True,
                        allow_closed_prior_action_anchored_suffix=self.closed_prior_action_anchored_suffixes,
                        closed_prior_terminal_conflicts=self.completed_event_scope,
                        allow_cross_label_stock_merger_occupation=self.cross_label_stock_merger_occupation,
                        allow_stock_merger_departure=self.stock_merger_departure,
                        sourced_successions=successions,
                        bound_split_renames=self.bound_split_renames,
                        split_rename_conflict=self.split_rename_conflict,
                    )
                )
                if shared is None and renames:
                    prepared = replace(
                        prepared,
                        established=sourced_rename.apply_chronology(prepared.established, renames),
                        complete=sourced_rename.apply_chronology(prepared.complete, renames),
                    )
                intervals = list(prepared.complete)
            else:
                intervals, interval_issues = build_ticker_ownership_intervals(
                    lineage,
                    uuid_lineage_edges=candidates,
                    rules=self.ownership_interval_rules,
                    include_action_anchored_current_suffix=include_action_anchored_current_suffix,
                    allow_closed_prior_action_anchored_suffix=self.closed_prior_action_anchored_suffixes,
                    closed_prior_terminal_conflicts=self.completed_event_scope,
                    allow_cross_label_stock_merger_occupation=self.cross_label_stock_merger_occupation,
                    allow_stock_merger_departure=self.stock_merger_departure,
                    sourced_successions=successions,
                    bound_split_renames=self.bound_split_renames,
                    split_rename_conflict=self.split_rename_conflict,
                )
                phase_intervals = {include_action_anchored_current_suffix: (intervals, interval_issues)}
            assessment = (
                assessment
                if shared is not None
                else assess_name_change_history(
                    lineage,
                    intervals,
                    [edge for edge in candidates if edge.action_id not in {c.action_id for c in renames}],
                    self._name_change_sources,
                    exact_same_symbol_handoffs=self.exact_same_symbol_handoffs,
                    bounded_entry_same_symbol_handoffs=self.bounded_entry_same_symbol_handoffs,
                    partial_shared_uuid_suffixes=self.partial_shared_uuid_suffixes,
                    single_session_shared_uuid_histories=self.single_session_shared_uuid_histories,
                    early_successor_source_bridges=self.early_successor_source_bridges,
                    complete_certificate_conflicts=self.complete_certificate_conflicts,
                    completed_event_scope=self.completed_event_scope,
                    terminal_carry_forward_exclusions=self.terminal_carry_forward_exclusions,
                    post_padding_shared_uuid_suffixes=self.post_padding_shared_uuid_suffixes,
                    split_adjusted_post_padding_aliases=self.split_adjusted_post_padding_aliases,
                    pre_entry_carry_forward_exclusions=(self.pre_entry_carry_forward_exclusions),
                    component_anchored_early_successors=(self.component_anchored_early_successors),
                    extended_component_handoffs=self.extended_component_handoffs,
                    internal_component_handoffs=self.internal_component_handoffs,
                    processing_date_successor_seams=self.processing_date_successor_seams,
                    historical_successor_seams=self.historical_successor_seams,
                    main_component_arrivals=self.main_component_arrivals,
                    grid_for=self._name_change_grid if self.rename_trading_episodes else None,
                    closed_successor_evidence=(
                        self.selected_evidence
                        if self.closed_successor_processing_date_bridges and self.rename_scope_complete
                        else None
                    ),
                )
            )
            if shared is None:
                if renames:
                    assessment = replace(
                        assessment, accepted=assessment.accepted | frozenset(c.action_id for c in renames)
                    )
                edges, continuity_issues = certify_name_change_edges(candidates, assessment.accepted)
                edge_issues.extend(continuity_issues)
                if self.stable_phase_handoffs:
                    if self.same_ticker_distributions and prepared.context is not None:
                        prepared = self._install_distribution(lineage, prepared, candidates, edges, edge_issues)
                    self._continuity[id(lineage)] = (
                        lineage,
                        candidates,
                        edges,
                        tuple(edge_issues),
                        assessment,
                        prepared,
                    )
            if self.stable_phase_handoffs:
                phase_intervals = {
                    False: (prepared.established, prepared.established_issues),
                    True: (prepared.complete, prepared.complete_issues),
                }
            independent = {
                edge.action_id: edge
                for edge in candidates
                if edge.action_id in assessment.independent_successors
            }
            for enabled, (intervals, interval_issues) in phase_intervals.items():
                selected_key = (id(lineage), enabled)
                intervals = [
                    replace(
                        interval,
                        start_date_inclusive=self._name_change_sources[interval.historical_symbol][0][2][0],
                    )
                    if any(
                        interval.identity_key()
                        == (edge.successor_symbol, edge.successor_cusip, edge.successor_asset_id)
                        and interval.start_date_inclusive == edge.effective_date
                        for edge in independent.values()
                    )
                    else interval
                    for interval in intervals
                ]
                self._name_changes[selected_key] = assessment
                self._lineage[selected_key] = (
                    lineage,
                    intervals,
                    tuple(interval_issues),
                    edges,
                    tuple(edge_issues),
                )
            cached = self._lineage[key]
        _, intervals, interval_issues, edges, edge_issues = cached
        return intervals, list(interval_issues), edges, list(edge_issues)

    def _install_distribution(self, lineage, prepared, candidates, edges, issues):
        query = lineage.get("query")
        symbol = query.get("input_symbol") if isinstance(query, dict) else None
        edge = self.accepted_same_ticker_distributions.get(symbol)
        if edge is None:
            edge, issue = same_ticker_distribution.assess(lineage, prepared.context.corporate_actions)
            if issue is not None:
                issues.append(issue)
            if edge is None:
                return prepared
            if prepared.conflicts_with_distribution(edge, candidates):
                issues.append(
                    {
                        "reason_code": "existing_distribution_ownership_or_membership",
                        "symbol": edge.predecessor_symbol,
                        "action_id": edge.action_id,
                    }
                )
                return prepared
        edges.append(edge)
        return prepared.with_same_ticker_distribution(edge)

    def _prepare(self, rows):
        key = id(rows)
        if key not in self._downloads:
            parsed = _parse_download_rows(rows, session_cache=self._sessions)
            self._downloads[key] = (rows, parsed, tuple(day for _, _, day in parsed))
        return self._downloads[key]

    def parsed_rows(self, rows):
        return self._prepare(rows)[1]

    def session_dates(self, rows):
        return self._prepare(rows)[2]

    def decisions_for(self, context):
        # Compare every non-date rule input once per view/pass. Adjustment-specific
        # assessments and changed cross-source evidence therefore get separate maps.
        candidates = self._decisions.setdefault(context["requested_symbol"], [])
        for previous, decisions in candidates:
            if previous == context:
                return decisions
        decisions = {}
        candidates.append((deepcopy(context), decisions))
        return decisions

    def retired_label(self, symbol, lineage):
        if not self.retired_label_observations:
            return None
        key = symbol, id(lineage)
        if key not in self._retired_labels:
            self._retired_labels[key] = (lineage, _retired_label_observation(symbol, lineage))
        return self._retired_labels[key][1]


def _interval_matches(
    intervals: list[TickerOwnershipInterval],
    session_date: date,
    *,
    asset_id: str | None = None,
    historical_symbol: str | None = None,
) -> list[TickerOwnershipInterval]:
    return [
        interval
        for interval in intervals
        if interval.contains(session_date)
        and (asset_id is None or interval.asset_id == asset_id)
        and (historical_symbol is None or interval.historical_symbol == historical_symbol)
    ]


def _unique_interval_or_none(
    intervals: list[TickerOwnershipInterval],
) -> TickerOwnershipInterval | None:
    if len(intervals) != 1:
        return None
    return intervals[0]


def _selected_asof_interval(
    requested_symbol: str,
    asof: str,
    intervals: list[TickerOwnershipInterval],
) -> TickerOwnershipInterval | None:
    try:
        asof_date = date.fromisoformat(asof[:10])
    except (TypeError, ValueError):
        return None
    matching_intervals = _interval_matches(
        intervals,
        asof_date,
        historical_symbol=requested_symbol,
    )
    return _unique_interval_or_none(matching_intervals)


def _certified_predecessor_intervals(context: _RowRuleContext):
    return {item.interval for item in context.predecessor_prefixes if item.contains(context.session_date)} | {
        item.interval for item in context.independent_history if item.first <= context.session_date <= item.last
    }


def _apply_predecessor_prefix_rule(context: _RowRuleContext) -> _RowDecision | None:
    matches = {item.interval for item in context.predecessor_prefixes if item.contains(context.session_date)}
    independent = [
        item for item in context.independent_history if item.first <= context.session_date <= item.last
    ]
    matches.update(item.interval for item in independent)
    mapped = [item for item in context.mapped_continuations if item.contains(context.session_date)]
    matches.update(item.interval for item in mapped)
    if len(matches) != 1:
        return None
    interval = next(iter(matches))
    mapped_match = bool(mapped)
    method = next(
        (
            item.method
            for item in independent
            if item.method in (CLOSED_SUCCESSOR_RENAME_METHOD, HISTORICAL_SUCCESSOR_METHOD)
        ),
        None,
    )
    return _RowDecision(
        branch=CORRELATED_BRANCH,
        asset_id=interval.asset_id,
        cusip=interval.cusip,
        interval=interval,
        historical_symbol=interval.historical_symbol if mapped_match else None,
        identity_confidence=(
            "accepted_continuity_and_independent_source" if mapped_match else "action_supported"
        ),
        warning_codes=(
            *(("inferred_lower_ownership_boundary",) if interval.start_date_inclusive is None else ()),
            *((INDEPENDENT_HISTORY_WARNING,) if independent else ()),
            *(("observed_trading_dates_only", "effective_rename_date_unknown") if method else ()),
            *((MAPPED_CONTINUATION_WARNING,) if mapped_match else ()),
            *((SPLIT_ADJUSTED_RENAME_TAPE,) if any(item.split_adjusted_rename for item in mapped) else ()),
            *dict.fromkeys(item.scope_reason for item in mapped if item.scope_reason),
        ),
        correlation_method=MAPPED_CONTINUATION_RULE_NAME if mapped_match else method,
    )


def _apply_name_change_boundary_conflict_rule(context: _RowRuleContext) -> _RowDecision | None:
    conflicts = [
        action_id
        for action_id, first, last in context.name_change_date_conflicts
        if first <= context.session_date < last
    ]
    if not conflicts:
        return None
    if len(conflicts) == 1:
        arrivals = [
            item
            for item in context.main_component_arrivals
            if item.action_id == conflicts[0] and item.first <= context.session_date <= item.last
        ]
        if len(arrivals) == 1:
            interval = arrivals[0].interval
            return _RowDecision(
                branch=CORRELATED_BRANCH,
                asset_id=interval.asset_id,
                cusip=interval.cusip,
                interval=interval,
                historical_symbol=interval.historical_symbol,
                identity_confidence="action_supported",
                warning_codes=("same_issue_main_component_observation",),
            )
    return _RowDecision(
        branch=UNCORRELATED_BRANCH,
        reason_codes=("conflicting_name_change_boundary_dates",),
    )


def _apply_asof_selected_identity_rule(context: _RowRuleContext) -> _RowDecision | None:
    if (
        isinstance(context.sourced_rename_mapping, sourced_rename.DisputedMapping)
        and context.session_date < context.sourced_rename_mapping.boundary_date
    ):
        return _RowDecision(
            branch=UNCORRELATED_BRANCH, reason_codes=("sourced_rename_disputed_predecessor_membership",)
        )
    historical_gap = context.historical_asof_gap
    if historical_gap is not None and historical_gap.contains_unresolved_tail(context.session_date):
        mapped = [item for item in context.mapped_continuations if item.contains(context.session_date)]
        if mapped:
            mapped_decision = _apply_predecessor_prefix_rule(context)
            if (
                mapped_decision is not None
                and mapped_decision.correlation_method == MAPPED_CONTINUATION_RULE_NAME
            ):
                return mapped_decision
        return _RowDecision(
            branch=UNCORRELATED_BRANCH,
            reason_codes=("post_mapping_asof_gap_requires_dated_owner",),
            candidates=(
                (historical_gap.interval.asset_id, historical_gap.interval.cusip),
                (historical_gap.successor_asset_id, historical_gap.successor_cusip),
            ),
        )
    if context.selected_asof_interval is not None:
        if (
            context.retired_source_selection
            and context.retired_lower_bound is not None
            and context.session_date < context.retired_lower_bound
        ):
            return None
        if context.retired_source_selection and any(
            item.historical_symbol == context.requested_symbol
            and item.asset_id == context.selected_asof_interval.asset_id
            and item.contains(context.session_date)
            for item in context.intervals
        ):
            # Preserve the existing direct requested-label decisions and donor
            # provenance inside its established epoch. Supplement its missing history.
            return None
        selected_asset_ids = context.selected_asof_identity_chain_asset_ids
        selected_matches = _interval_matches(
            context.intervals,
            context.session_date,
        )
        selected_matches = [interval for interval in selected_matches if interval.asset_id in selected_asset_ids]
        exact_matches = [
            interval
            for interval in selected_matches
            if interval.asset_id == context.selected_asof_interval.asset_id
        ]
        if len(exact_matches) == 1 and exact_matches[0].start_date_inclusive is not None:
            # asof selects an entity, not a price vintage. Its exact dated UUID
            # outranks another predecessor branch connected only by a later
            # action. Undated starts and competing aliases gain no preference.
            selected_matches = exact_matches
            selected_asset_ids = frozenset((context.selected_asof_interval.asset_id,))
        elif context.same_symbol_continuation_ids:
            continuing = [
                interval
                for interval in selected_matches
                if interval.historical_symbol == context.requested_symbol
                and interval.asset_id in context.same_symbol_continuation_ids
            ]
            if len(continuing) == 1:
                selected_matches = continuing
                selected_asset_ids = context.same_symbol_continuation_ids
        independent = False
        if len({interval.asset_id for interval in selected_matches}) > 1:
            proven = {
                item.interval
                for item in context.independent_history
                if item.first <= context.session_date <= item.last
            }
            if len(proven) == 1 and next(iter(proven)) in selected_matches:
                selected_matches = list(proven)
                selected_asset_ids = frozenset((selected_matches[0].asset_id,))
                independent = True
        selected_interval = _unique_interval_or_none(selected_matches)
        if selected_interval is not None:
            if (
                selected_interval.historical_symbol != context.requested_symbol
                and selected_interval.interval_key() not in context.bounded_aliases
                and not any(
                    item.historical_symbol == context.requested_symbol
                    and item.asset_id in selected_asset_ids
                    and item.end_date_exclusive is not None
                    and item.end_date_exclusive <= context.session_date
                    for item in context.intervals
                )
                and selected_interval not in _certified_predecessor_intervals(context)
            ):
                return None
            contested_adoption = selected_interval.historical_symbol != context.requested_symbol and any(
                acquirer == context.selected_asof_interval.asset_id
                and any(
                    item.asset_id == target
                    and item.historical_symbol == context.requested_symbol
                    and item.contains(context.session_date)
                    for item in context.intervals
                )
                for target, acquirer in context.adopted_target_pairs
            )
            if contested_adoption:
                proofs = {
                    item.interval
                    for item in context.independent_history
                    if item.first <= context.session_date <= item.last
                }
                if proofs != {selected_interval}:
                    return None
                independent = True
            requested_symbol_matches = _interval_matches(
                context.intervals,
                context.session_date,
                historical_symbol=context.requested_symbol,
            )
            competing_requested_symbol_occupant = any(
                interval.asset_id not in selected_asset_ids for interval in requested_symbol_matches
            )
            warning_codes = []
            if context.retired_source_selection:
                warning_codes.append("retired_source_same_uuid_continuity")
            if independent:
                warning_codes.append(INDEPENDENT_HISTORY_WARNING)
            if (
                selected_interval.historical_symbol != context.requested_symbol
                or competing_requested_symbol_occupant
            ):
                warning_codes.append("asof_uuid_lineage_overrode_requested_symbol_occupancy")
            if selected_interval.start_date_inclusive is None:
                warning_codes.append("inferred_lower_ownership_boundary")
            return _RowDecision(
                branch=CORRELATED_BRANCH,
                asset_id=selected_interval.asset_id,
                cusip=selected_interval.cusip,
                interval=selected_interval,
                identity_confidence="action_supported",
                warning_codes=tuple(warning_codes),
            )
        if len(selected_matches) > 1:
            if len({interval.asset_id for interval in selected_matches}) > 1:
                # A successor can have concurrent predecessor branches. Neither
                # global recency nor requested-label fallback proves which branch
                # supplied these historical rows. Same-UUID aliases still defer.
                return _RowDecision(
                    branch=UNCORRELATED_BRANCH,
                    reason_codes=("ambiguous_asof_uuid_lineage_intervals",),
                )
            return None
    return None


def _apply_exchange_test_symbol_exclusion_rule(
    context: _RowRuleContext,
) -> _RowDecision | None:
    disposition = context.lineage.get("symbol_disposition")
    if not isinstance(disposition, dict) or disposition.get("classification") != EXCHANGE_TEST_SYMBOL:
        return None
    candidates = identity_candidates_for_symbol(
        context.lineage,
        context.requested_symbol,
        context.intervals,
        context.session_date,
    )
    return _RowDecision(
        branch=UNCORRELATED_BRANCH,
        reason_codes=("exchange_test_symbol_excluded",),
        candidates=tuple((str(candidate["asset_id"]), candidate.get("cusip")) for candidate in candidates),
    )


def _dated_same_symbol_predecessors(
    requested_symbol: str,
    lineage: dict[str, Any],
    intervals: list[TickerOwnershipInterval],
    edges: list[UuidLineageEdge],
) -> frozenset[tuple]:
    """Recognize a dated handoff chain, never an undirected identity component."""
    occupants = [interval for interval in intervals if interval.historical_symbol == requested_symbol]
    if len(occupants) < 2 or len({interval.asset_id for interval in occupants}) != len(occupants):
        return frozenset()
    # No interval filter: an additional undated current/occupancy UUID is still
    # a competitor, even if the dated subset alone looks like a clean chain.
    known_ids = {
        candidate["asset_id"]
        for candidate in identity_candidates_for_symbol(lineage, requested_symbol, [], date.min)
    }
    if known_ids - {interval.asset_id for interval in occupants}:
        return frozenset()
    occupants.sort(key=lambda interval: interval.start_date_inclusive or date.min)
    if occupants[0].start_date_inclusive is not None:
        return frozenset()
    for predecessor, successor in zip(occupants, occupants[1:]):
        boundary = predecessor.end_date_exclusive
        if boundary is None or successor.start_date_inclusive != boundary:
            return frozenset()
        predecessor_actions = {
            action for rule in predecessor.applied_rules for action in rule.supporting_action_ids
        }
        successor_actions = {action for rule in successor.applied_rules for action in rule.supporting_action_ids}
        predecessor_facts = {fact for rule in predecessor.applied_rules for fact in rule.supporting_fact_ids}
        successor_facts = {fact for rule in successor.applied_rules for fact in rule.supporting_fact_ids}
        if not any(
            edge.edge_type in ("name_change", "stock_merger", "holding_company_succession")
            and edge.effective_date == boundary
            and (edge.predecessor_symbol, edge.predecessor_cusip, edge.predecessor_asset_id)
            == predecessor.identity_key()
            and (edge.successor_symbol, edge.successor_cusip, edge.successor_asset_id)
            == successor.identity_key()
            and (
                edge.action_id in predecessor_actions & successor_actions
                if edge.source_fact_id is None
                else edge.source_fact_id in predecessor_facts & successor_facts
            )
            for edge in edges
        ):
            return frozenset()
    # Only the original predecessor gains permission to retain its inferred
    # lower bound. A split-only link, recurrence, unrelated reuse, foreign-label
    # path or a common future successor cannot establish this handoff chain.
    return frozenset((occupants[0].interval_key(),))


def _apply_requested_symbol_interval_rule(context: _RowRuleContext) -> _RowDecision | None:
    if (
        context.sourced_rename_mapping is not None
        and context.session_date < context.sourced_rename_mapping.boundary_date
    ):
        # A current entity mapping cannot fall back to an unrelated previous
        # occupant of its request label. Only source-certified prior intervals
        # may allocate this mapped prefix; membership alone does not own rows.
        return _RowDecision(
            branch=UNCORRELATED_BRANCH, reason_codes=("sourced_rename_mapped_history_requires_source_scope",)
        )
    requested_symbol_matches = _interval_matches(
        context.intervals,
        context.session_date,
        historical_symbol=context.requested_symbol,
    )
    requested_interval = _unique_interval_or_none(requested_symbol_matches)
    if requested_interval is not None:
        undated_reuse = (
            requested_interval.start_date_inclusive is None
            and requested_interval.interval_key() not in context.dated_same_symbol_predecessors
            and any(
                interval.historical_symbol == context.requested_symbol
                and interval.asset_id != requested_interval.asset_id
                and not (
                    context.closed_prior_action_anchored_suffixes
                    and requested_interval.end_date_exclusive is not None
                    and interval.start_date_inclusive is not None
                    and interval.start_date_inclusive >= requested_interval.end_date_exclusive
                    and any(
                        rule.name == "action_anchored_current_ticker_occupancy"
                        for rule in interval.applied_rules
                    )
                )
                for interval in context.intervals
            )
        )
        occupancy_anchored = undated_reuse and any(
            key == requested_interval.interval_key() and anchor <= context.session_date
            for key, anchor in context.occupancy_anchors
        )
        if undated_reuse and not occupancy_anchored:
            # Another occupant ending does not date this occupant's beginning.
            # Proven reuse/as-of rules above can establish the source episode;
            # this fallback cannot fill an unknown reuse boundary retrospectively.
            return _RowDecision(
                branch=UNCORRELATED_BRANCH,
                reason_codes=("undated_requested_ticker_reuse_boundary",),
            )
        warning_codes = (
            ("dated_action_occupancy",)
            if occupancy_anchored
            else (
                ("inferred_lower_ownership_boundary",) if requested_interval.start_date_inclusive is None else ()
            )
        )
        return _RowDecision(
            branch=CORRELATED_BRANCH,
            asset_id=requested_interval.asset_id,
            cusip=requested_interval.cusip,
            interval=requested_interval,
            identity_confidence="action_supported",
            warning_codes=warning_codes,
        )
    if len(requested_symbol_matches) > 1:
        return _RowDecision(
            branch=UNCORRELATED_BRANCH,
            reason_codes=("conflicting_requested_ticker_intervals",),
        )
    return None


def _retired_label_observation(symbol, lineage):
    """An observed old spelling dates its source evidence, never a rename boundary."""
    lookups = lineage.get("asset_lookups", ())
    observation = next((item for item in lookups if item.get("lookup_kind") == "asset_id"), None)
    if observation is None:
        return None
    previous = observation.get("retained_symbol_lookup") or {}
    old, current = previous.get("asset") or {}, observation.get("asset") or {}
    identifier = observation.get("lookup")
    if not (
        previous.get("lookup") == symbol == old.get("symbol")
        and old.get("id") == identifier == current.get("id")
        and old.get("class") == current.get("class") == "us_equity"
        and current.get("symbol")
        and current["symbol"] != symbol
        and previous.get("outcome") == observation.get("outcome") == "found"
        and previous.get("http_status") == observation.get("http_status") == 200
        and any(
            item.get("lookup_kind") == "symbol"
            and item.get("lookup") == symbol
            and item.get("outcome") == "not_found"
            and item.get("http_status") == 404
            for item in lookups
        )
    ):
        return None
    # A dated route has its own ordered rules. An unresolved structural endpoint
    # is a genuine alternative owner and cannot be silently overridden here.
    if any(
        item.get("symbol") == symbol and item.get("asset_id") != identifier
        for field in ("input_symbol_occupants", "symbol_occupancy_evidence")
        for item in lineage.get(field, ())
    ) or any(
        action.get("action_type")
        in {
            "name_change",
            "merger",
            "cash_merger",
            "stock_and_cash_merger",
            "stock_merger",
            "reorganization",
            "unit_split",
            "unit_separation",
            "spin_off",
            "worthless_removal",
        }
        and symbol in action_labels(action)
        for action in lineage.get("corporate_actions", ())
    ):
        return None
    observed_at = previous.get("observed_at_utc") or previous.get("catalogue_observed_at_utc")
    if not isinstance(observed_at, str):
        return None
    try:
        instant = datetime.fromisoformat(observed_at)
        if instant.tzinfo is not None:
            return identifier, instant.astimezone(NEW_YORK_TIME_ZONE).date()
    except (ValueError, OverflowError):
        return None
    return None


def _carry_forward_disposition(context: _RowRuleContext) -> _RowDecision | None:
    if any(
        item.symbol == context.requested_symbol and item.first <= context.session_date <= item.last
        for item in context.pre_entry_carry_forward_exclusions
    ):
        return _RowDecision(
            branch=UNCORRELATED_BRANCH,
            reason_codes=(PRE_ENTRY_CARRY_FORWARD_REASON,),
        )
    excluded = [
        item
        for item in context.terminal_carry_forward_exclusions
        if item.symbol == context.requested_symbol and item.first <= context.session_date <= item.last
    ]
    excluded_candidates = {(item.asset_id, item.cusip) for item in excluded}
    if len(excluded_candidates) == 1:
        return _RowDecision(
            branch=UNCORRELATED_BRANCH,
            reason_codes=("terminal_nontrading_carry_forward",),
            candidates=tuple(sorted(excluded_candidates)),
        )
    return None


def _apply_unique_uuid_candidate_rule(context: _RowRuleContext) -> _RowDecision | None:
    excluded = _carry_forward_disposition(context)
    if excluded is not None:
        return excluded
    own_intervals = [item for item in context.intervals if item.historical_symbol == context.requested_symbol]
    current = _bounded_current_candidate(context.current_source_ownership, context.session_date)
    if current is not None:
        return current
    if any(
        rule.name == "name_change_ticker_transition" for item in own_intervals for rule in item.applied_rules
    ) and not any(item.contains(context.session_date) for item in own_intervals):
        for interval in context.due_bill_intervals:
            if interval.contains(context.session_date):
                return _RowDecision(
                    branch=CORRELATED_BRANCH,
                    asset_id=interval.asset_id,
                    cusip=interval.cusip,
                    interval=interval,
                    identity_confidence="action_supported",
                    warning_codes=(
                        "observed_trading_dates_only",
                        "cash_merger_effective_date_matches_distribution_ex_date",
                    ),
                    correlation_method=due_bill_cash.METHOD,
                )
        return _RowDecision(
            branch=UNCORRELATED_BRANCH,
            reason_codes=("outside_supported_name_change_history",),
        )
    candidate_objects = identity_candidates_for_symbol(
        context.lineage,
        context.requested_symbol,
        context.intervals,
        context.session_date,
    )
    candidate_keys = tuple(
        (str(candidate["asset_id"]), candidate.get("cusip")) for candidate in candidate_objects
    )
    retired = context.retired_label_observation
    if retired and context.session_date <= retired[1] and not own_intervals and not candidate_keys:
        return _RowDecision(
            branch=CORRELATED_BRANCH,
            asset_id=retired[0],
            historical_symbol=context.requested_symbol,
            identity_confidence="retained_own_label_and_current_uuid",
            warning_codes=("effective_rename_date_unknown",),
        )
    if len(candidate_keys) != 1:
        return None
    asset_id, cusip = candidate_keys[0]
    return _RowDecision(
        branch=CORRELATED_BRANCH,
        asset_id=asset_id,
        cusip=cusip,
        identity_confidence="unique_candidate",
        warning_codes=("missing_dated_ticker_ownership_interval",),
    )


def _apply_complete_current_suffix_rule(
    context: _RowRuleContext,
) -> _RowDecision | None:
    assessment = context.ticker_reuse_gap
    if (
        assessment is None
        or not (assessment.complete_current_suffix_eligible or assessment.active_current_suffix_eligible)
        or context.session_date < assessment.right_observed_session
    ):
        return None
    return _RowDecision(
        branch=CORRELATED_BRANCH,
        asset_id=assessment.current_asset_id,
        cusip=assessment.current_asset_cusip,
        identity_confidence=(
            "complete_current_identity_suffix"
            if assessment.complete_current_suffix_eligible
            else "bounded_active_current_identity_suffix"
        ),
        ticker_reuse_gap=assessment,
        use_rule_identity_basis=True,
    )


def _apply_inactive_current_suffix_rule(
    context: _RowRuleContext,
) -> _RowDecision | None:
    assessment = context.ticker_reuse_gap
    if (
        assessment is None
        or not assessment.inactive_current_suffix_eligible
        or context.session_date < assessment.right_observed_session
    ):
        return None
    return _RowDecision(
        branch=CORRELATED_BRANCH,
        asset_id=assessment.current_asset_id,
        cusip=assessment.current_asset_cusip,
        identity_confidence="inactive_current_identity_suffix",
        ticker_reuse_gap=assessment,
        use_rule_identity_basis=True,
    )


def _apply_dated_terminal_suffix_rule(
    context: _RowRuleContext,
) -> _RowDecision | None:
    if any(bridge.contains(context.session_date) for bridge in context.vacant_ticker_bridges):
        return _RowDecision(
            branch=UNCORRELATED_BRANCH,
            reason_codes=(VACANT_TICKER_BRIDGE_REASON,),
        )
    if any(
        episode.preceding_inert_first is not None
        and episode.preceding_inert_first <= context.session_date <= episode.preceding_inert_last
        for episode in context.bridged_episodes
    ):
        # A dated process event can lag the actual departure. Once unrelated
        # reuse is established, never publish its shared synthetic bridge as trades.
        return _RowDecision(
            branch=UNCORRELATED_BRANCH,
            reason_codes=("synthetic_carry_forward_between_unrelated_issues",),
        )
    matches = [
        episode
        for episode in (*context.bridged_episodes, context.terminal_episode)
        if episode is not None and episode.first <= context.session_date <= episode.last
    ]
    if len({(episode.asset_id, episode.cusip) for episode in matches}) > 1:
        return _RowDecision(branch=UNCORRELATED_BRANCH, reason_codes=("conflicting_traded_episode_owners",))
    if matches:
        episode = matches[0]
        return _RowDecision(
            branch=CORRELATED_BRANCH,
            asset_id=episode.asset_id,
            cusip=episode.cusip,
            historical_symbol=context.requested_symbol,
            identity_confidence="dated_terminal_traded_episode",
            warning_codes=(
                "complete_initial_terminal_episode"
                if episode.initial_before_reuse_gap
                else "synthetic_carry_forward_boundary",
                *(("terminal_action_inside_later_reuse_gap",) if episode.terminated_during_reuse_gap else ()),
                *(("bounded_traded_episode",) if episode.bounded_by_inert_bridges else ()),
            ),
        )
    assessment = context.ticker_reuse_gap
    if (
        assessment is None
        or not assessment.dated_terminal_suffix_eligible
        or context.session_date < assessment.right_observed_session
    ):
        return None
    identity = assessment.dated_terminal_suffix_identity
    if identity is None:
        return None
    warning_codes = (
        ("undated_symbol_lookup_uuid_differs_from_dated_suffix_identity",)
        if identity.undated_symbol_lookup_uuid_conflict
        else ()
    )
    return _RowDecision(
        branch=CORRELATED_BRANCH,
        asset_id=identity.interval.asset_id,
        cusip=identity.interval.cusip,
        interval=identity.interval,
        identity_confidence="dated_terminal_identity_suffix",
        warning_codes=warning_codes,
        ticker_reuse_gap=assessment,
        use_rule_identity_basis=True,
    )


def _apply_ticker_reuse_gap_guard(
    context: _RowRuleContext,
) -> _RowDecision | None:
    assessment = context.ticker_reuse_gap
    if assessment is None:
        return None
    certificates = _certified_predecessor_intervals(context)
    if len(certificates) == 1:
        owner = next(iter(certificates)).asset_id
        # A physical gap cannot erase certified ownership. Release only these
        # dates, and do not expose them to a contradictory earlier row decision.
        earlier = (
            _apply_one_session_distinct_uuid_transition_rule(context),
            _apply_current_symbol_reuse_rule(context),
            _apply_asof_selected_identity_rule(context),
        )
        if all(
            decision is None or decision.branch == CORRELATED_BRANCH and decision.asset_id == owner
            for decision in earlier
        ):
            return None
    candidates = (
        ((assessment.current_asset_id, assessment.current_asset_cusip),)
        if assessment.current_asset_id is not None
        else ()
    )
    return _RowDecision(
        branch=UNCORRELATED_BRANCH,
        reason_codes=(
            (
                "prior_pricing_run_before_ticker_reuse_gap"
                if context.session_date < assessment.right_observed_session
                else ("post_gap_pricing_run_requires_dated_identity")
            ),
        ),
        candidates=candidates,
        ticker_reuse_gap=assessment,
    )


def _apply_one_session_distinct_uuid_transition_rule(
    context: _RowRuleContext,
) -> _RowDecision | None:
    transition = context.distinct_uuid_transition
    if transition is None or context.requested_symbol not in {
        transition.predecessor.symbol,
        transition.successor.symbol,
    }:
        return None
    identity = (
        transition.predecessor
        if context.session_date < transition.right_observed_session
        else transition.successor
    )
    return _RowDecision(
        branch=CORRELATED_BRANCH,
        asset_id=identity.asset_id,
        cusip=identity.cusip,
        historical_symbol=identity.symbol,
        identity_confidence="authenticated_distinct_uuid_transition",
        distinct_uuid_transition=transition,
        use_rule_identity_basis=True,
    )


def _apply_current_symbol_reuse_rule(
    context: _RowRuleContext,
) -> _RowDecision | None:
    assessment = context.current_symbol_reuse
    if assessment is None:
        return None
    return _RowDecision(
        branch=CORRELATED_BRANCH,
        asset_id=assessment.current_asset_id,
        cusip=assessment.current_cusip,
        historical_symbol=assessment.symbol,
        identity_confidence="authenticated_current_symbol_reuse",
        current_symbol_reuse=assessment,
        use_rule_identity_basis=True,
    )


def _apply_latest_dated_ownership_interval_rule(
    context: _RowRuleContext,
) -> _RowDecision | None:
    prefix = context.departure_prefix
    if prefix is not None and prefix.first <= context.session_date <= prefix.last:
        return _RowDecision(
            branch=CORRELATED_BRANCH,
            asset_id=prefix.interval.asset_id,
            cusip=prefix.interval.cusip,
            interval=prefix.interval,
            identity_confidence="action_supported_complete_prefix",
            warning_codes=("dated_departure_before_synthetic_carry_forward",),
        )
    # Stronger as-of lineage and reuse rules have already had their turn. This
    # fallback compares competing occupants of this dated label, not every branch
    # discovered through a later corporate relationship. A later start on another
    # predecessor's label cannot supersede this source's historical ownership.
    all_matching_intervals = _interval_matches(context.intervals, context.session_date)
    matching_intervals = [
        interval for interval in all_matching_intervals if interval.historical_symbol == context.requested_symbol
    ]
    if not matching_intervals and len({interval.asset_id for interval in all_matching_intervals}) > 1:
        if all(
            interval.interval_key() in context.unrelated_cash_acquiree_intervals
            for interval in all_matching_intervals
        ):
            # These intervals terminate other securities bought for cash. Their
            # relationship to the buyer cannot veto its own identity evidence.
            return None
        # Do not turn unscoped competing branches into a current-UUID guess merely
        # by excluding their labels from the latest-start comparison.
        return _RowDecision(
            branch=UNCORRELATED_BRANCH,
            reason_codes=("overlapping_ownership_intervals_without_source_scope",),
        )
    if len(matching_intervals) < 2:
        return None
    if len({interval.asset_id for interval in matching_intervals}) == 1:
        return None

    dated_intervals = [interval for interval in matching_intervals if interval.start_date_inclusive is not None]
    if not dated_intervals:
        return _RowDecision(
            branch=UNCORRELATED_BRANCH,
            reason_codes=("overlapping_ownership_intervals_without_unique_latest_start",),
        )

    latest_start = max(
        interval.start_date_inclusive
        for interval in dated_intervals
        if interval.start_date_inclusive is not None
    )
    latest_intervals = [
        interval for interval in dated_intervals if interval.start_date_inclusive == latest_start
    ]
    if len(latest_intervals) != 1:
        return _RowDecision(
            branch=UNCORRELATED_BRANCH,
            reason_codes=("overlapping_ownership_intervals_without_unique_latest_start",),
        )

    selected_interval = latest_intervals[0]
    return _RowDecision(
        branch=CORRELATED_BRANCH,
        asset_id=selected_interval.asset_id,
        cusip=selected_interval.cusip,
        interval=selected_interval,
        identity_confidence="action_supported",
        warning_codes=("older_overlapping_ownership_claim_superseded",),
    )


def _apply_retired_continuation_rule(context: _RowRuleContext) -> _RowDecision | None:
    episode = context.retired_continuation
    if episode is None or not episode.first <= context.session_date <= episode.last:
        return None
    return _RowDecision(
        branch=CORRELATED_BRANCH,
        asset_id=episode.anchor_asset_id,
        historical_symbol=context.requested_symbol,
        identity_confidence="action_and_observed_handoff_supported_continuity",
        warning_codes=("historical_uuid_unknown_successor_component_supported",),
        use_rule_identity_basis=True,
        component_only=True,
    )


def _apply_unresolved_uuid_candidates_rule(context: _RowRuleContext) -> _RowDecision:
    candidate_objects = identity_candidates_for_symbol(
        context.lineage,
        context.requested_symbol,
        context.intervals,
        context.session_date,
    )
    candidate_keys = tuple(
        (str(candidate["asset_id"]), candidate.get("cusip")) for candidate in candidate_objects
    )
    if not candidate_keys:
        disposition = context.lineage.get("symbol_disposition")
        classification = disposition.get("classification") if isinstance(disposition, dict) else None
        if classification == EXCHANGE_TEST_SYMBOL:
            reason_codes = ("exchange_test_symbol_excluded",)
        elif classification == HISTORICAL_MARKET_DATA_ONLY:
            reason_codes = ("historical_market_data_without_alpaca_asset",)
        else:
            reason_codes = ("no_security_identity_evidence",)
    else:
        reason_codes = ("ambiguous_security_identity_candidates",)
    return _RowDecision(
        branch=UNCORRELATED_BRANCH,
        reason_codes=reason_codes,
        candidates=candidate_keys,
    )


ROW_CORRELATION_RULES = (
    RowCorrelationRule(
        name="exchange_test_symbol_exclusion",
        apply=_apply_exchange_test_symbol_exclusion_rule,
    ),
    RowCorrelationRule(
        name="name_change_boundary_conflict",
        apply=_apply_name_change_boundary_conflict_rule,
    ),
    RowCorrelationRule(
        name=COMPLETE_CURRENT_SUFFIX_RULE_NAME,
        apply=_apply_complete_current_suffix_rule,
    ),
    RowCorrelationRule(
        name=INACTIVE_CURRENT_SUFFIX_RULE_NAME,
        apply=_apply_inactive_current_suffix_rule,
    ),
    RowCorrelationRule(
        name=DATED_TERMINAL_SUFFIX_RULE_NAME,
        apply=_apply_dated_terminal_suffix_rule,
    ),
    RowCorrelationRule(
        name="ticker_reuse_gap_guard",
        apply=_apply_ticker_reuse_gap_guard,
    ),
    RowCorrelationRule(
        name="one_session_distinct_uuid_transition",
        apply=_apply_one_session_distinct_uuid_transition_rule,
    ),
    RowCorrelationRule(
        name=CURRENT_SYMBOL_REUSE_RULE_NAME,
        apply=_apply_current_symbol_reuse_rule,
    ),
    RowCorrelationRule(
        name="asof_selected_uuid_lineage_interval",
        apply=_apply_asof_selected_identity_rule,
    ),
    RowCorrelationRule(
        name=PREDECESSOR_PREFIX_RULE_NAME,
        apply=_apply_predecessor_prefix_rule,
    ),
    RowCorrelationRule(
        name=LATEST_DATED_OWNERSHIP_INTERVAL_RULE_NAME,
        apply=_apply_latest_dated_ownership_interval_rule,
    ),
    RowCorrelationRule(
        name="requested_symbol_dated_uuid_interval",
        apply=_apply_requested_symbol_interval_rule,
    ),
    RowCorrelationRule(
        name="unique_uuid_candidate_with_warnings",
        apply=_apply_unique_uuid_candidate_rule,
    ),
    RowCorrelationRule(
        name=RETIRED_CONTINUATION_RULE,
        apply=_apply_retired_continuation_rule,
    ),
    RowCorrelationRule(
        name="unresolved_uuid_candidates",
        apply=_apply_unresolved_uuid_candidates_rule,
    ),
)


def _apply_explicit_split_source_rule(context):
    if isinstance(
        context.current_source_ownership, IndependentPeerSplitOwnership
    ) and context.current_source_ownership.contains(context.session_date):
        # Completed non-observation dispositions retain precedence inside the
        # candidate's newly supported source bounds as well as outside them.
        return _apply_unique_uuid_candidate_rule(context)
    return None


def _apply_explicit_split_predecessor_rule(context):
    interval = context.split_predecessor_interval
    if interval is None or not interval.contains(context.session_date):
        return None
    excluded = _carry_forward_disposition(context)
    if excluded is not None:
        return excluded
    return _RowDecision(
        branch=CORRELATED_BRANCH,
        asset_id=interval.asset_id,
        cusip=interval.cusip,
        interval=interval,
        identity_confidence="action_supported",
        correlation_method=split_predecessor_candidate.NAME,
        warning_codes=("bounded_predecessor_own_cusip_evidence", "earlier_history_not_established"),
    )


def _apply_unit_origin_episode_rule(context):
    episode = context.unit_episode
    if episode is None:
        return None
    excluded = _carry_forward_disposition(context)
    if excluded is not None:
        return excluded
    if context.session_date < episode.first:
        return _RowDecision(
            branch=UNCORRELATED_BRANCH,
            reason_codes=(unit_origin_episode.NON_OBSERVATION_REASON,)
            if episode.inert_first <= context.session_date <= episode.inert_last
            else ("earlier_traded_episode_owner_not_established",),
            correlation_method=unit_origin_episode.NAME,
        )
    if context.session_date <= episode.last:
        return _RowDecision(
            branch=CORRELATED_BRANCH,
            asset_id=episode.asset_id,
            cusip=episode.cusip,
            historical_symbol=episode.symbol,
            identity_confidence="action_supported",
            correlation_method=unit_origin_episode.NAME,
            warning_codes=("bounded_unit_component_traded_episode",),
        )
    return None


def _apply_rename_gap_prefix_rule(context):
    prefix = context.rename_prefix
    if prefix is None or not prefix.contains(context.session_date):
        return None
    excluded = _carry_forward_disposition(context)
    if excluded is not None:
        return excluded
    return _RowDecision(
        branch=CORRELATED_BRANCH,
        asset_id=prefix.asset_id,
        cusip=prefix.cusip,
        interval=prefix.interval,
        identity_confidence="dated_same_issue_rename_before_reuse",
        correlation_method=rename_gap_prefix.NAME,
        warning_codes=("traded_prefix_only_no_intervening_coverage",),
    )


def _apply_resumed_departure_rule(context):
    proof = context.current_source_ownership
    if not isinstance(proof, ResumedDepartureOwnership):
        return None
    day = context.session_date.isoformat()
    if proof.inert_first <= day <= proof.inert_last:
        return _RowDecision(
            branch=UNCORRELATED_BRANCH,
            reason_codes=("inert_carry_after_former_label_departure",),
            correlation_method=proof.method,
        )
    if proof.contains(context.session_date):
        return _carry_forward_disposition(context) or _bounded_current_candidate(proof, context.session_date)
    return None


def _apply_rename_trading_episode_rule(context):
    episode = context.rename_episode
    if episode is None:
        return None
    excluded = _carry_forward_disposition(context)
    if excluded is not None:
        return excluded
    day = context.session_date
    if context.requested_symbol == episode.former:
        if day < episode.first:
            return _RowDecision(
                branch=UNCORRELATED_BRANCH,
                reason_codes=("rename_pre_entry_carry_non_observation",)
                if day >= episode.carry_first
                else ("earlier_traded_episode_owner_not_established",),
            )
        supported = day <= episode.former_last
    else:
        supported = episode.successor_first <= day < episode.process_date
    if not supported:
        return None
    return _RowDecision(
        branch=CORRELATED_BRANCH,
        asset_id=episode.asset_id,
        historical_symbol=context.requested_symbol,
        identity_confidence="action_and_observed_handoff_supported_continuity",
        warning_codes=("observed_trading_dates_only", "historical_uuid_not_established"),
        component_only=True,
    )


CANDIDATE_ROW_CORRELATION_RULES = (
    RowCorrelationRule(EXPLICIT_SPLIT_SOURCE_RULE, _apply_explicit_split_source_rule),
    RowCorrelationRule(split_predecessor_candidate.NAME, _apply_explicit_split_predecessor_rule),
    RowCorrelationRule(unit_origin_episode.NAME, _apply_unit_origin_episode_rule),
    RowCorrelationRule(rename_gap_prefix.NAME, _apply_rename_gap_prefix_rule),
    RowCorrelationRule(ResumedDepartureOwnership.method, _apply_resumed_departure_rule),
    RowCorrelationRule(rename_trading_episode.NAME, _apply_rename_trading_episode_rule),
)


def row_correlation_rule_order(*, rules: tuple[RowCorrelationRule, ...] | None = None) -> list[dict[str, Any]]:
    rules = ROW_CORRELATION_RULES if rules is None else rules
    row_rules = [{"order": rule_order, "name": rule.name} for rule_order, rule in enumerate(rules, start=1)]
    return [
        *row_rules,
        {
            "order": len(row_rules) + 1,
            "name": TERMINAL_FALLBACK_RULE_NAME,
        },
    ]


def _bounded_current_candidate(source, session):
    if source is not None and source.contains(session):
        return _RowDecision(
            branch=CORRELATED_BRANCH,
            asset_id=source.asset_id,
            cusip=source.cusip if isinstance(source, DatedCurrentAnchorOwnership) else None,
            identity_confidence="source_bound_current_candidate",
            warning_codes=("missing_dated_ticker_ownership_interval",),
            historical_symbol=source.symbol,
            correlation_method=source.method_for_session(session),
        )
    return None


def _decide_row(
    context: _RowRuleContext,
    *,
    rules: tuple[RowCorrelationRule, ...] | None = None,
) -> _RowDecision:
    rules = ROW_CORRELATION_RULES if rules is None else rules
    for rule_order, rule in enumerate(rules, start=1):
        decision = rule.apply(context)
        if decision is not None:
            for occupation in context.former_occupation:
                former = occupation.interval_on(context.session_date)
                if former is None:
                    continue
                replaceable = (
                    decision.asset_id == former.asset_id
                    and decision.interval is None
                    and decision.cusip in (None, former.cusip)
                    and decision.identity_confidence == "unique_candidate"
                ) or decision.reason_codes in {
                    ("prior_pricing_run_before_ticker_reuse_gap",),
                    ("outside_supported_name_change_history",),
                    ("ambiguous_security_identity_candidates",),
                    ("undated_requested_ticker_reuse_boundary",),
                }
                if replaceable:
                    decision = _RowDecision(
                        branch=CORRELATED_BRANCH,
                        asset_id=former.asset_id,
                        cusip=former.cusip,
                        interval=former,
                        identity_confidence="dated_cusip_and_traded_history",
                        correlation_method=FORMER_TICKER_METHOD,
                        former_ticker_raw_agreement=(
                            ("partial" if context.session_date in occupation.partial_dates else "equal")
                            if occupation.terminal == context.requested_symbol
                            else None
                        ),
                        warning_codes=("observed_trading_dates_only", "effective_rename_date_unknown"),
                    )
                break
            if isinstance(
                context.current_source_ownership, (DatedCurrentAnchorOwnership, ObservedCurrentSessionOwnership)
            ) and decision.reason_codes in {
                ("undated_requested_ticker_reuse_boundary",),
                ("overlapping_ownership_intervals_without_unique_latest_start",),
                ("overlapping_ownership_intervals_without_source_scope",),
                ("conflicting_requested_ticker_intervals",),
            }:
                # Resolve only the ambiguous row inside its independently
                # observed source bound. Established rows and positive rival
                # decisions keep their own rules and precedence.
                decision = (
                    _bounded_current_candidate(context.current_source_ownership, context.session_date)
                    or decision
                )
            return replace(
                decision,
                rule_order=rule_order,
                rule_name=rule.name,
                warning_codes=tuple(
                    dict.fromkeys((*decision.warning_codes, "response_symbol_label_not_preserved"))
                ),
            )
    raise SecurityCorrelationError("row correlation rule registry produced no decision")


def _canonical_security(
    security_id: str,
    asset_id: str | None,
    cusip: str | None,
) -> dict[str, Any]:
    return {
        "security_id": security_id,
        "alpaca_asset_id": asset_id,
        "cusip": cusip,
    }


def _candidate_report_objects(
    decision: _RowDecision,
    lineage: dict[str, Any],
    requested_symbol: str,
    intervals: list[TickerOwnershipInterval],
    session_date: date,
) -> list[dict[str, Any]]:
    candidates = identity_candidates_for_symbol(
        lineage,
        requested_symbol,
        intervals,
        session_date,
    )
    expected_keys = set(decision.candidates)
    return [
        candidate
        for candidate in candidates
        if (str(candidate["asset_id"]), candidate.get("cusip")) in expected_keys
    ]


def _segment_source(
    source: dict[str, Any],
    first_row: _CorrelatedRow,
    last_row: _CorrelatedRow,
) -> dict[str, Any]:
    return {
        "segment_id": (f"{source['data_file']}:rows:{first_row.row_number}-{last_row.row_number}"),
        "data_file": source["data_file"],
        "download_manifest": source["download_manifest"],
        "download_sha256": source["download_sha256"],
        "adjustment": source["adjustment"],
        "row_start": first_row.row_number,
        "row_end": last_row.row_number,
        "row_count": last_row.row_number - first_row.row_number + 1,
        "first_timestamp": first_row.timestamp,
        "last_timestamp": last_row.timestamp,
        "first_session_date": first_row.session_date.isoformat(),
        "last_session_date": last_row.session_date.isoformat(),
        "requested_symbol": source["requested_symbol"],
        "response_symbol_label": None,
        "response_symbol_label_preserved": False,
        "asof": source["asof"],
        "request_from": source["request_from"],
        "request_to": source["request_to"],
        "feed": source["feed"],
        "timeframe": source["timeframe"],
        "pipeline_state": source["pipeline_state"],
        "validation_pipeline_version": source["validation_pipeline_version"],
        "recorded_integrity_failure": source["recorded_integrity_failure"],
    }


def correlate_download_rows(
    rows: list[dict],
    source: dict[str, Any],
    lineage: dict[str, Any],
    intervals: list[TickerOwnershipInterval],
    *,
    adjustment_consensus: AdjustmentSessionConsensus | None = None,
    evidence_issues: list[dict[str, Any]] | None = None,
    distinct_uuid_transition: OneSessionDistinctUuidTransition | None = None,
    predecessor_prefixes: tuple[PredecessorPrefix, ...] = (),
    mapped_continuations: tuple[MappedContinuation, ...] = (),
    terminal_episode: TerminalTradedEpisode | None = None,
    bridged_episodes: tuple[TerminalTradedEpisode, ...] = (),
    vacant_ticker_bridges: tuple[VacantTickerBridge, ...] = (),
    closed_history_evidence: bool | None = None,
    departure_prefix: DatedDeparturePrefix | None = None,
    historical_asof_gap: HistoricalAsOfGap | None = None,
    independent_history: tuple[IndependentHistoricalInterval, ...] = (),
    retired_lower_bound: date | None = None,
    retired_continuation: RetiredContinuation | None = None,
    cache: CorrelationCache | None = None,
    uuid_lineage_edges: list[UuidLineageEdge] | None = None,
    adopted_target_pairs: frozenset[tuple[str, str]] | None = None,
    name_change_assessment: NameChangeAssessment = NameChangeAssessment(),
    row_rules: tuple[RowCorrelationRule, ...] | None = None,
    established_segments: tuple[dict[str, Any], ...] = (),
    current_source_ownership: BoundedSourceOwnership | None = None,
    split_predecessor_interval: TickerOwnershipInterval | None = None,
    unit_episode=None,
    sourced_rename_histories=(),
    sourced_rename_mapping=None,
) -> dict[str, list[dict[str, Any]]]:
    from libs.alpaca_security_lineage.inference_evidence import accept_provider_evidence

    if sourced_rename_histories or sourced_rename_mapping is not None:
        raise SecurityCorrelationError("researched rename source recipes are inadmissible for fresh rows")
    lineage = cache.provider_evidence(lineage) if cache is not None else accept_provider_evidence(lineage)
    # This owner allocates rows from supplied intervals and bounded certificates.
    # Those proofs belong to the same selected group; DO NOT reacquire evidence
    # per row/view or promote a dependency link into identity membership. Output
    # remains explicitly unresolved where the ordered rules cannot assign it.
    if cache is not None:
        if row_rules is None:
            row_rules = cache.row_correlation_rules
        elif cache.row_correlation_rules is None:
            raise SecurityCorrelationError("explicit row rules require a policy-bound correlation cache")
    row_rules = ROW_CORRELATION_RULES if row_rules is None else row_rules
    if (
        cache is not None
        and cache.row_correlation_rules is not None
        and tuple(cache.row_correlation_rules) != tuple(row_rules)
    ):
        raise SecurityCorrelationError("correlation cache row policy does not match requested rules")
    requested_symbol = source["requested_symbol"]
    independent_history = (
        *independent_history,
        *(
            IndependentHistoricalInterval(item.first, item.last, item.interval, item.method)
            for item in (*name_change_assessment.histories, *sourced_rename_histories)
            if item.symbol == requested_symbol
        ),
    )
    selected_interval = _selected_asof_interval(requested_symbol, source["asof"], intervals)
    if uuid_lineage_edges is None or adopted_target_pairs is None:
        calculated_edges, uuid_lineage_issues = build_uuid_lineage_edges(lineage)
        if uuid_lineage_edges is None:
            uuid_lineage_edges = calculated_edges
        if adopted_target_pairs is None:
            adopted_target_pairs = frozenset(
                (issue["target_asset_id"], issue["acquirer_asset_id"])
                for issue in uuid_lineage_issues
                if issue.get("reason_code") == "acquirer_adopted_target_symbol"
            )
    retired_selection = False
    if selected_interval is None:
        selected_interval = retired_source_identity(
            requested_symbol, lineage, intervals, uuid_lineage_edges, source["asof"]
        )
        retired_selection = selected_interval is not None
    row_routing_edges = [
        edge for edge in uuid_lineage_edges if edge.edge_type not in IDENTITY_PRESERVING_SPLIT_EDGE_TYPES
    ]
    dated_same_symbol_predecessors = _dated_same_symbol_predecessors(
        requested_symbol, lineage, intervals, row_routing_edges
    )
    occupancy_anchors = tuple(dated_occupancy_anchors(requested_symbol, lineage, intervals).items())
    unrelated_cash_acquiree_intervals = cash_acquiree_intervals_outside_source(
        requested_symbol, lineage, intervals
    )
    selected_identity_chain_asset_ids = (
        predecessor_uuid_branch(selected_interval.asset_id, row_routing_edges)
        if selected_interval is not None
        else frozenset()
    )
    continuation_ids = same_symbol_continuation_ids(
        requested_symbol,
        lineage,
        intervals,
        selected_interval,
        dated_same_symbol_predecessors,
        selected_identity_chain_asset_ids,
    )
    parsed_rows = cache.parsed_rows(rows) if cache is not None else _parse_download_rows(rows)
    bounded_aliases = frozenset(
        interval.interval_key()
        for interval in intervals
        if interval.historical_symbol != requested_symbol
        and interval.start_date_inclusive is not None
        and interval.end_date_exclusive is not None
        and any(
            edge.edge_type == "name_change"
            and edge.predecessor_symbol == requested_symbol
            and edge.successor_symbol == interval.historical_symbol
            and edge.successor_asset_id == interval.asset_id
            and edge.effective_date == interval.start_date_inclusive
            for edge in uuid_lineage_edges
        )
        and any(
            edge.edge_type == "name_change"
            and edge.successor_symbol == requested_symbol
            and edge.predecessor_symbol == interval.historical_symbol
            and edge.predecessor_asset_id == edge.successor_asset_id == interval.asset_id
            and edge.effective_date == interval.end_date_exclusive
            for edge in uuid_lineage_edges
        )
    )

    suppress_unscoped_reuse = current_source_ownership is not None and not isinstance(
        current_source_ownership, DatedCurrentAnchorOwnership
    )
    ticker_reuse_gap = (
        None
        if suppress_unscoped_reuse
        else assess_ticker_reuse_gap(
            tuple(session_date for _, _, session_date in parsed_rows),
            source,
            lineage,
            intervals,
            adjustment_consensus,
            evidence_issues,
        )
    )
    current_symbol_reuse = (
        None
        if suppress_unscoped_reuse
        else assess_current_symbol_reuse(
            tuple(session_date for _, _, session_date in parsed_rows),
            source,
            lineage,
            intervals,
            adjustment_consensus,
            evidence_issues,
        )
    )
    # Pricing gaps and ticker occupancy cannot revoke an accepted continuation.
    # Unrelated reused-symbol occupants already have no edge to the prior lineage.
    context = dict(
        requested_symbol=requested_symbol,
        former_occupation=cache.former_occupation(requested_symbol)[0] if cache is not None else (),
        due_bill_intervals=cache.due_bill_intervals(
            requested_symbol, lineage, intervals, uuid_lineage_edges, adjustment_consensus
        )
        if cache is not None
        else (),
        rename_prefix=cache.rename_gap_prefix(
            requested_symbol, lineage, intervals, uuid_lineage_edges, ticker_reuse_gap
        )
        if cache is not None
        else None,
        selected_asof_interval=selected_interval,
        selected_asof_identity_chain_asset_ids=selected_identity_chain_asset_ids,
        intervals=intervals,
        lineage=lineage,
        ticker_reuse_gap=ticker_reuse_gap,
        distinct_uuid_transition=distinct_uuid_transition,
        current_symbol_reuse=current_symbol_reuse,
        current_source_ownership=current_source_ownership,
        split_predecessor_interval=split_predecessor_interval,
        unit_episode=unit_episode,
        rename_episode=cache.rename_trading_episode(requested_symbol) if cache is not None else None,
        sourced_rename_mapping=sourced_rename_mapping,
        dated_same_symbol_predecessors=dated_same_symbol_predecessors,
        predecessor_prefixes=predecessor_prefixes,
        mapped_continuations=mapped_continuations,
        occupancy_anchors=occupancy_anchors,
        same_symbol_continuation_ids=continuation_ids,
        terminal_episode=terminal_episode,
        bridged_episodes=bridged_episodes,
        vacant_ticker_bridges=vacant_ticker_bridges,
        unrelated_cash_acquiree_intervals=unrelated_cash_acquiree_intervals,
        departure_prefix=departure_prefix,
        historical_asof_gap=historical_asof_gap,
        independent_history=independent_history,
        adopted_target_pairs=adopted_target_pairs,
        retired_source_selection=retired_selection,
        retired_lower_bound=retired_lower_bound,
        retired_continuation=retired_continuation,
        retired_label_observation=cache.retired_label(requested_symbol, lineage)
        if cache is not None
        else _retired_label_observation(requested_symbol, lineage),
        bounded_aliases=bounded_aliases,
        terminal_carry_forward_exclusions=name_change_assessment.terminal_carry_forward_exclusions,
        pre_entry_carry_forward_exclusions=(name_change_assessment.pre_entry_carry_forward_exclusions),
        closed_prior_action_anchored_suffixes=(
            cache.closed_prior_action_anchored_suffixes if cache is not None else True
        ),
        name_change_date_conflicts=tuple(
            (action.get("id"), dates[0], dates[-1]) if dates else (action.get("id"), date.min, date.max)
            for action in lineage.get("corporate_actions", [])
            if action.get("action_type") == "name_change"
            and requested_symbol in (action.get("old_symbol"), action.get("new_symbol"))
            for dates, issue in (name_change_dates(action, lineage.get("corporate_actions", [])),)
            if issue
        ),
        main_component_arrivals=tuple(
            item for item in name_change_assessment.component_arrivals if item.symbol == requested_symbol
        ),
    )
    decisions = cache.decisions_for(context) if cache is not None else {}
    correlated_rows = []
    # The caller supplies this phase's immutable, same-input allocation. Reserve
    # its exact segments before invoking rules. Do not reconstruct membership or
    # coalesce these segments with newly resolved neighbours.
    established = iter(sorted(established_segments, key=lambda item: item["row_start"]))
    protected = next(established, None)
    for row_number, timestamp, session_date in parsed_rows:
        while protected is not None and row_number > protected["row_end"]:
            protected = next(established, None)
        if protected is not None and row_number >= protected["row_start"]:
            continue
        decision = decisions.get(session_date)
        if decision is None:
            decision = decisions[session_date] = _decide_row(
                _RowRuleContext(session_date=session_date, **context),
                rules=row_rules,
            )
        correlated_rows.append(
            _CorrelatedRow(
                row_number=row_number,
                timestamp=timestamp,
                session_date=session_date,
                decision=decision,
            )
        )

    branches = {CORRELATED_BRANCH: list(established_segments), UNCORRELATED_BRANCH: []}
    uniform_memberships = cache.accepted_identity_memberships.get(requested_symbol, {}) if cache else {}
    dated_memberships = cache.accepted_dated_identity_memberships.get(requested_symbol, {}) if cache else {}
    segment_start = 0
    while segment_start < len(correlated_rows):
        first_row = correlated_rows[segment_start]
        decision = first_row.decision
        grouping_key = decision.grouping_key()
        segment_end = segment_start + 1
        stop = len(correlated_rows)
        accepted_identity = uniform_memberships.get(decision.asset_id)
        if periods := dated_memberships.get(decision.asset_id):
            accepted_identity, through = _dated_membership(periods, first_row.session_date)
            if through is not None and through < correlated_rows[-1].session_date:
                stop = bisect_right(correlated_rows, through, lo=segment_end, key=attrgetter("session_date"))
        while (
            segment_end < stop
            and correlated_rows[segment_end].row_number == correlated_rows[segment_end - 1].row_number + 1
            and correlated_rows[segment_end].decision.grouping_key() == grouping_key
        ):
            segment_end += 1
        last_row = correlated_rows[segment_end - 1]
        segment = _segment_source(source, first_row, last_row)
        segment["correlation_rule"] = {
            "order": decision.rule_order,
            "name": decision.rule_name,
        }
        segment["warnings"] = list(decision.warning_codes)
        if decision.ticker_reuse_gap is not None:
            segment["ticker_reuse_gap"] = decision.ticker_reuse_gap.as_report_object()
        if decision.distinct_uuid_transition is not None:
            segment["identity_partition"] = decision.distinct_uuid_transition.as_report_object()
        elif decision.current_symbol_reuse is not None:
            segment["identity_partition"] = decision.current_symbol_reuse.as_report_object()
        if decision.branch == CORRELATED_BRANCH:
            if decision.asset_id is None:
                raise SecurityCorrelationError("correlated row decision has no Alpaca asset UUID")
            identity_basis = (
                "explicit_uuid_lineage"
                if any(
                    decision.asset_id in (edge.predecessor_asset_id, edge.successor_asset_id)
                    for edge in uuid_lineage_edges
                )
                else "single_alpaca_asset_id"
            )
            identity_basis = (
                decision.rule_name
                if decision.use_rule_identity_basis
                and not (
                    decision.distinct_uuid_transition is not None and identity_basis == "explicit_uuid_lineage"
                )
                else identity_basis
            )
            historical_symbol = decision.historical_symbol or (
                decision.interval.historical_symbol if decision.interval is not None else requested_symbol
            )
            # A dated UUID selection does not revoke that UUID's completed public
            # membership. The continuation owner supplied this applicable handoff;
            # consume it without rebuilding or hashing the accepted identity.
            identity = (
                accepted_identity
                or security_identity_for_alpaca_assets(
                    (decision.asset_id,), uuid_lineage_edges, tickers=(historical_symbol,), basis=identity_basis
                ).as_report_object()
            )
            segment.update(
                {
                    "historical_symbol": historical_symbol,
                    "canonical_security": _canonical_security(
                        identity["security_id"],
                        None if decision.component_only else decision.asset_id,
                        decision.cusip,
                    ),
                    "security_identity": identity,
                    "identity_confidence": decision.identity_confidence,
                    "correlation_method": decision.correlation_method or decision.rule_name,
                    **(
                        {"former_ticker_raw_agreement": decision.former_ticker_raw_agreement}
                        if decision.former_ticker_raw_agreement
                        else {}
                    ),
                    "ticker_ownership_interval": (
                        {
                            **replace(
                                decision.interval,
                                start_date_inclusive=(
                                    first_row.session_date
                                    if decision.interval.start_date_inclusive is None
                                    and any(
                                        rule.name == "name_change_ticker_transition"
                                        for rule in decision.interval.applied_rules
                                    )
                                    else decision.interval.start_date_inclusive
                                ),
                            ).as_report_object(),
                            "cusip": decision.interval.cusip,
                            "asset_id": decision.interval.asset_id,
                        }
                        if decision.interval is not None
                        else None
                    ),
                }
            )
        else:
            symbol_disposition = lineage.get("symbol_disposition")
            series_identity = (
                symbol_disposition.get("market_data_series_identity")
                if isinstance(symbol_disposition, dict)
                else None
            )
            segment.update(
                {
                    "reason_codes": list(decision.reason_codes),
                    "candidate_securities": _candidate_report_objects(
                        decision,
                        lineage,
                        requested_symbol,
                        intervals,
                        first_row.session_date,
                    ),
                    "market_data_series_identity": (
                        series_identity if isinstance(series_identity, dict) else None
                    ),
                }
            )
        branches[decision.branch].append(segment)
        segment_start = segment_end

    partitioned_row_count = sum(
        segment["row_count"] for branch_segments in branches.values() for segment in branch_segments
    )
    if partitioned_row_count != len(rows):
        raise SecurityCorrelationError(f"row partition invariant failed: {partitioned_row_count} != {len(rows)}")
    branches[CORRELATED_BRANCH].sort(key=lambda item: item["row_start"])
    return apply_terminal_continuous_ticker_fallback(
        branches,
        tuple(session_date for _, _, session_date in parsed_rows),
        source,
        lineage,
        uuid_lineage_edges,
        source_rows=rows,
        adjustment_consensus=adjustment_consensus,
        closed_history_evidence=closed_history_evidence,
        rule_order=len(row_rules) + 1,
    )
