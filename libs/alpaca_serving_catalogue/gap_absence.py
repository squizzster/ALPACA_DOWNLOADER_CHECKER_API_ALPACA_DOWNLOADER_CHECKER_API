"""Select physical absence from completed source observation-choice handoffs."""

from copy import deepcopy
from dataclasses import dataclass
from pathlib import Path

from alpaca_end_of_day._history_coverage import coverage_sources
from libs.alpaca_pricing_download.contract import ADJUSTMENTS

from .contract import CatalogueError

_AUTHORITY = object()


@dataclass(frozen=True)
class CompletedAbsence:
    store: str
    group_key: str
    decision_generation: str
    references: dict
    public_id: str
    coverage: dict
    contributors: frozenset
    missing_sessions: frozenset
    absent_sessions: frozenset
    _authority: object

    def __deepcopy__(self, memo):
        # Operation-local transport lends this accepted capability unchanged.
        return self


def narrowed_operation_result(store, previous, public_id, coverage, inputs, missing):
    """Lend completed physical absence to an already accepted ownership suffix."""
    from libs.alpaca_lineage_build.recovery_handoffs import recall

    if store is None:
        return None
    completed = recall(store, "serving_absence", (previous["decision_generation"], public_id))
    if completed is None:
        return None
    contributors = frozenset().union(*(coverage_sources(view) for view in coverage.values()))
    if (
        not isinstance(completed, CompletedAbsence)
        or completed._authority is not _AUTHORITY
        or completed.store != str(Path(store).absolute())
        or completed.decision_generation != previous["decision_generation"]
        or completed.references != previous["references"]
        or completed.public_id != public_id
        or completed.contributors != contributors
        or not missing <= completed.missing_sessions
        or any(
            inputs.get(name, {}).get("pricing_generation")
            != previous["history_validation"]["inputs"][name]["pricing_generation"]
            for name in contributors
        )
    ):
        raise CatalogueError("completed absence does not apply to the narrowed serving scope")
    return completed.absent_sessions.intersection(missing)


def accept_completed_result(store, group_key, previous, result):
    """Restore this owner's recorded result against its held accepted group.

    The result must be an actual completed ``absent_sessions`` output, including
    a negative result, not a caller-authored assertion. This ingress binds the
    recorded answer; it never repeats source-choice or physical absence work.
    """
    public_id = result.get("public_id")
    validation = previous["history_validation"]
    records = [item for item in validation["prefix_records"] if item["public_id"] == public_id]
    decisions = [item for item in previous["decisions"] if item["public_id"] == public_id]
    if len(records) != 1 or len(decisions) != 1:
        raise CatalogueError("completed absence has no unique accepted identity")
    record, decision = records[0], decisions[0]
    missing = set(record["missing_sessions"]) - set(decision["explained_missing_sessions"])
    absent = result.get("all_view_contributor_absence")
    coverage = validation["identities"][public_id]
    if (
        result.get("group") != group_key
        or not previous.get("decision_generation")
        or result.get("decision_generation") != previous["decision_generation"]
        or result.get("missing_sessions") != sorted(missing)
        or result.get("source_sessions_in_gaps") != record["source_sessions_in_gaps"]
        or not isinstance(absent, list)
        or any(not _dated_bound(day) for day in absent)
        or absent != sorted(set(absent))
        or not set(absent) <= missing
        or set(coverage) != set(ADJUSTMENTS)
    ):
        raise CatalogueError("completed absence has different or incomplete accepted scope")
    contributors = frozenset().union(*(coverage_sources(coverage[mode]) for mode in ADJUSTMENTS))
    if not contributors:
        raise CatalogueError("completed absence has no accepted contributors")
    return CompletedAbsence(
        str(Path(store).absolute()),
        group_key,
        previous["decision_generation"],
        deepcopy(previous["references"]),
        public_id,
        deepcopy(coverage),
        contributors,
        frozenset(missing),
        frozenset(absent),
        _AUTHORITY,
    )


def selected_result(completed, *, store, group_key, previous, public_id, missing):
    """Lend the accepted answer after only its current scope-binding check."""
    if (
        not isinstance(completed, CompletedAbsence)
        or completed._authority is not _AUTHORITY
        or store is None
        or completed.store != str(Path(store).absolute())
        or completed.group_key != group_key
        or completed.decision_generation != previous["decision_generation"]
        or completed.references != previous["references"]
        or completed.public_id != public_id
        or completed.coverage != previous["history_validation"]["identities"][public_id]
        or completed.missing_sessions != missing
    ):
        raise CatalogueError("completed absence does not apply to the selected group")
    return completed.absent_sessions


def _dated_bound(value):
    return (
        isinstance(value, str)
        and len(value) == 10
        and value[4] == value[7] == "-"
        and value.replace("-", "").isdigit()
    )


def _source_absence(source, selected, missing):
    # This selects applicability and reads the producer's exhaustive run bounds;
    # it does not authenticate or reconstruct the accepted partition accounting.
    if (
        not source.get("pricing_generation")
        or selected.get("pricing_generation") != source["pricing_generation"]
    ):
        return set()
    projection = selected["projection"]
    month = projection["anchor_month"]
    if not isinstance(month, str) or len(month) != 7:
        return set()
    candidates = {day for day in missing if day[:7] == month}
    if not candidates:
        return set()
    choices = projection["assignment_handoffs"]["current_month"]["observation_choices"]
    views, partitions = choices["views"], choices["partitions"]
    if set(views) != set(ADJUSTMENTS):
        return set()
    positions = set()
    for mode in ADJUSTMENTS:
        position = views[mode]
        if type(position) is not int or not 0 <= position < len(partitions):
            return set()
        positions.add(position)
    for position in positions:
        partition = partitions[position]
        rows, runs = partition["rows"], partition["runs"]
        if type(rows) is not int or rows < 0 or not isinstance(runs, (list, tuple)):
            return set()
        if bool(rows) != bool(runs):
            return set()
        for run in runs:
            first, last = run["from"], run["to"]
            if not _dated_bound(first) or not _dated_bound(last) or first > last:
                return set()
            candidates.difference_update(day for day in tuple(candidates) if first <= day <= last)
    return candidates


def absent_sessions(validation, coverage, missing):
    """Return missing dates proven absent in every contributor and adjustment.

    The selected producer handoff already establishes exhaustive physical row
    partitions, including unassigned observations. Its dated runs can prove a
    bounded absence without reopening prices or revalidating those decisions.
    Only its selected current month is represented here. Unknown capabilities,
    changed source generations and other months remain inconclusive.
    """
    candidates = set(missing)
    if not candidates:
        return candidates
    try:
        if set(coverage) != set(ADJUSTMENTS):
            return set()
        sources = set().union(*(coverage_sources(coverage[mode]) for mode in ADJUSTMENTS))
        handoff = validation["observation_choice_handoffs"]
        if not sources or type(handoff.get("version")) is not int or handoff["version"] != 1:
            return set()
        for name in sources:
            candidates.intersection_update(
                _source_absence(validation["inputs"][name], handoff["sources"][name], candidates)
            )
            if not candidates:
                break
    except (KeyError, TypeError, ValueError, AttributeError, IndexError):
        return set()
    return candidates
