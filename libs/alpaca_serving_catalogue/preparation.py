"""Carry completed serving preparation under exact operation bindings."""

from dataclasses import dataclass, field

from libs.alpaca_lineage_build import recovery_handoffs

from .contract import CatalogueError, policy


@dataclass(frozen=True, slots=True)
class ValidatedGroup:
    """Exact SQLite values produced by validation for one selected decision."""

    body: str
    securities: tuple
    metadata: tuple | None


@dataclass
class Attempt:
    """Private to this operation. Only unfinished assessment needs its working rows."""

    binding: tuple
    prepared: dict | None = None
    histories: dict = field(default_factory=dict)
    revisions: dict = field(default_factory=dict)
    decision: dict | None = None
    selectors: dict | None = None
    validated: ValidatedGroup | None = None
    selection: str | None = None

    def evaluated(self, decision):
        self.decision = decision
        self.prepared = None
        self.histories.clear()
        self.revisions.clear()

    def on_failure(self, store, error):
        # Called while the original locks are still held. Successful components
        # need neither extra selector probes nor any duplicate publication work.
        if error is not None and self.decision is not None and for_publication(store, self.decision) is self:
            self.selectors = recovery_handoffs.pricing_selectors(store, self.decision["references"]["pricing"])


def begin(store, references, previous, rebuild):
    attempts = recovery_handoffs.serving_attempts(store)
    if attempts is None or any("decision_generation" not in value for value in previous):
        return None
    binding = (
        policy(),
        references,
        sorted(value["decision_generation"] for value in previous),
        rebuild,
    )
    locator = min(references["pricing"])
    attempt = attempts.get(locator)
    if attempt is None or attempt.binding != binding:
        attempt = attempts[locator] = Attempt(binding)
    return attempt


def for_publication(store, decision):
    attempts = recovery_handoffs.serving_attempts(store)
    attempt = attempts.get(decision["locator"]) if attempts else None
    return attempt if attempt is not None and attempt.decision is decision else None


def resume(locks, store, writer_view, attempt):
    """Reacquire the group locks and check only the selector bindings."""
    from libs.alpaca_lineage_build.acquisition import check_unavailable_pricing
    from libs.alpaca_lineage_build.storage import document_digest, reader_snapshot
    from libs.alpaca_pricing_download.storage import load_source, update_path

    references = attempt.decision["references"]
    snapshot = locks.enter_context(
        reader_snapshot(
            store,
            lambda root: writer_view.select(store, references["lineage"]),
            writer_view=writer_view,
            include_receipts=False,
            include_boundaries=False,
        )
    )
    # The worker pins the same index used to form the attempt binding. Pricing
    # remains independently mutable, including an originally absent source.
    check_unavailable_pricing(
        store, references["lineage"].keys() - references["pricing"].keys(), snapshot["locked"]
    )
    current = recovery_handoffs.pricing_selectors(store, references["pricing"])
    for name, selector in attempt.selectors.items():
        root = store / "end_of_day/pricing" / name
        if (
            current[name] is None
            or name not in snapshot["locked"]
            or (root / ".pending.json").exists()
            or update_path(root, published=True).exists()
        ):
            raise CatalogueError(
                "pricing selection changed before serving retry; resume the pricing or lineage owner"
            )
        if current[name] != selector:
            # A replaced selector may still name the same generation. Only
            # that source needs a new selection under these locks.
            source = load_source(root, name)
            if source is None or document_digest(source) != references["pricing"][name]:
                raise CatalogueError("pricing selection changed before serving retry; run lineage first")
            attempt.selectors[name] = current[name]
    if "metadata_evidence" not in attempt.decision:
        # Assessment completed but its following metadata projection failed.
        # The original locked reader already accepted these specific receipts.
        from .metadata_evidence import project_group_evidence

        receipts = {
            name: recovery_handoffs.recall(store, "receipt", (name, references["lineage"][name]))
            for name in references["pricing"]
        }
        if any(body is None for body in receipts.values()):
            raise CatalogueError("missing serving metadata inputs; resume the lineage owner")
        records = {row["public_id"]: row for row in attempt.decision["securities"]}
        attempt.decision["metadata_evidence"] = project_group_evidence(records, receipts)
    return attempt.decision


def scope(group, previous, rebuild):
    reader = getattr(group, "_reader", None)
    if reader is None or not hasattr(group, "references"):
        return None
    return begin(reader.store, group.references, previous, rebuild)


def selected(binding):
    return binding.prepared if binding is not None else None


def completed(binding, value):
    if binding is not None:
        binding.prepared = value
    return value


def histories(binding, group, public_id, prefix):
    if binding is None:
        return group.serving_histories(public_id, prefix=prefix)
    key = public_id, prefix is not None
    if key not in binding.histories:
        binding.histories[key] = group.serving_histories(public_id, prefix=prefix)
    return binding.histories[key]


def revised(binding, group, public_id, prefix, work):
    from .source_revision import finish_revision

    if binding is None:
        return finish_revision(group, public_id, prefix, work)
    if public_id not in binding.revisions:
        binding.revisions[public_id] = finish_revision(group, public_id, prefix, work)
    return binding.revisions[public_id]
