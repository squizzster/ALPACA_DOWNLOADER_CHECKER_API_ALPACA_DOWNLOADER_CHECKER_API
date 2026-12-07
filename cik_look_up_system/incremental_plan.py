"""Freeze current CIK reuse and optimize HTTP only over unresolved sections."""

import json
from pathlib import Path

from lookup import ROOT, atomic_json
from meta_plan import digest
from observation_store import DEFAULT_DATABASE, ObservationStore
from super_plan import compile_batches

CARRY_POLICY_VERSION = 2


def ensure_incremental_plan(base_handoff, *, database=DEFAULT_DATABASE, root=ROOT):
    """Select the current observation boundary once for one metadata plan."""
    if (
        base_handoff.get("schema") != "cik.super_plan_handoff"
        or base_handoff.get("version") != 2
        or base_handoff.get("plan", {}).get("version") not in {2, 3}
    ):
        raise ValueError("incremental CIK selection requires a supported base plan")
    database = Path(database).resolve()
    selector = {
        "base_plan_id": base_handoff["plan_id"],
        "carry_policy_version": CARRY_POLICY_VERSION,
        "database": str(database),
    }
    path = Path(root) / "plans" / ("incremental_" + digest(selector) + ".json")
    try:
        accepted = json.loads(path.read_text())
    except FileNotFoundError:
        accepted = None
    if accepted is not None:
        if (
            accepted.get("schema") != "cik.super_plan_handoff"
            or accepted.get("version") != 2
            or accepted.get("incremental_selector") != selector
            or accepted.get("base_plan_id") != base_handoff["plan_id"]
            or accepted.get("selector") != base_handoff["selector"]
        ):
            raise ValueError("incompatible completed incremental CIK plan")
        return accepted, path, True

    base_plan = base_handoff["plan"]
    with ObservationStore(database) as store:
        carry_selection = store.current_cik_carries(base_plan["ranges"])
    carried_ids = {row["range_id"] for row in carry_selection["carried_observations"]}
    if len(carried_ids) != len(carry_selection["carried_observations"]):
        raise ValueError("incremental CIK selection repeated a range")
    pending = [row for row in base_plan["ranges"] if row["range_id"] not in carried_ids]
    plan = {
        **base_plan,
        "strategy": base_plan["strategy"] + "_after_current_cik_carry",
        "execution_scope": "ranges_without_reusable_current_cik",
        "base_plan_id": base_handoff["plan_id"],
        "carry_policy_version": CARRY_POLICY_VERSION,
        "carried_range_count": len(carried_ids),
        "http_selected_range_count": len(pending),
        "batches": compile_batches(pending, base_plan["job_size"]),
    }
    carry_id = digest(carry_selection)
    handoff = {
        "schema": "cik.super_plan_handoff",
        "version": 2,
        "selector": base_handoff["selector"],
        "incremental_selector": selector,
        "base_plan_id": base_handoff["plan_id"],
        "carry_id": carry_id,
        "carry_selection": carry_selection,
        "plan_id": digest((plan, carry_id)),
        "plan": plan,
    }
    atomic_json(path, handoff)
    return handoff, path, False
