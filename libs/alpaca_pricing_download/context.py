"""Store and package compatibility accepted for one pricing operation."""

from dataclasses import dataclass, field
from pathlib import Path

from .contract import DownloadError, validate_version
from .storage import initialize_store


@dataclass(frozen=True)
class PricingContext:
    store: Path
    endpoint_selections: dict = field(default_factory=dict, compare=False)
    full_publications: dict = field(default_factory=dict, compare=False)
    approved_appends: dict = field(default_factory=dict, compare=False)
    correction_acquisitions: dict = field(default_factory=dict, compare=False)
    suffix_acquisitions: dict = field(default_factory=dict, compare=False)
    late_bar_observations: dict = field(default_factory=dict, compare=False)
    late_bar_requirements: dict = field(default_factory=dict, compare=False)


def accept_context(store, context=None, *, accepted_store=None):
    store = Path(store).absolute()
    if context is not None:
        if context.store != store:
            raise DownloadError("pricing context belongs to another store")
        # This operation already accepted this store and package contract.
        # DO NOT rerun initialization or ancestor-path checks in each worker;
        # publication generation checks remain with the selected ticker owner.
        return context
    validate_version()
    # Lineage already accepted the same store manifest and ancestor paths.
    # Standalone pricing still owns initialization on first entry.
    if accepted_store is None:
        initialize_store(store)
    elif accepted_store.store != store:
        raise DownloadError("store acceptance belongs to another store")
    return PricingContext(store)
