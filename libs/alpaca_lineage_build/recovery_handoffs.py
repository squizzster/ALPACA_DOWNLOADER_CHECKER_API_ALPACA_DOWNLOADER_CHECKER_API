"""Carry selected recovery metadata to later consumers in one operation."""

from contextlib import contextmanager
from contextvars import ContextVar
from copy import deepcopy
from pathlib import Path

from libs.common.debug_trace import traced

_selected = ContextVar("lineage_recovery_handoffs", default=None)
_SERVING_GROUPS = ("serving_groups_by_generation", None)


@contextmanager
def operation(store):
    token = _selected.set((Path(store).absolute(), {}))
    try:
        yield
    finally:
        _selected.reset(token)


def _retain(values, binding, value):
    if binding[0] == "serving_group":
        generation, locator = binding[1]
        values.setdefault(_SERVING_GROUPS, {}).setdefault(generation, {})[locator] = value
    else:
        values[binding] = value


def export_values(values):
    """Keep the flat stage wire format and the identity of every held body."""
    by_generation = values.get(_SERVING_GROUPS)
    if by_generation is None:
        return values
    flat = {key: value for key, value in values.items() if key != _SERVING_GROUPS}
    for generation, groups in by_generation.items():
        for locator, value in groups.items():
            flat["serving_group", (generation, locator)] = value
    return flat


def restore_values(values, flat):
    """Index incoming serving bodies once when installing the held stage inputs."""
    for binding, value in flat.items():
        _retain(values, binding, value)


def remember(store, kind, key, value):
    selected = _selected.get()
    if selected is not None and selected[0] == Path(store).absolute():
        _retain(selected[1], (kind, key), deepcopy(value))
    return value


def recall(store, kind, key):
    selected = _selected.get()
    if selected is None or selected[0] != Path(store).absolute():
        return None
    values = selected[1]
    if kind == "serving_group":
        generation, locator = key
        value = values.get(_SERVING_GROUPS, {}).get(generation, {}).get(locator)
    else:
        value = values.get((kind, key))
    return deepcopy(value) if value is not None else None


def _source_selector(store, symbol):
    # This is the selecting file itself, checked under the pricing lock. Its
    # identity is an applicability token, never payload authentication.
    path = Path(store) / "end_of_day" / "pricing" / symbol / "source.manifest.json"
    try:
        status = path.lstat()
    except FileNotFoundError:
        return None
    return status.st_dev, status.st_ino, status.st_size, status.st_mtime_ns, status.st_ctime_ns


def remember_source(store, symbol, source, generation):
    """Lend an already selected source and digest while its pricing lock is held."""
    active = _selected.get()
    if active is not None and active[0] == Path(store).absolute():
        remember(store, "pricing_source", symbol, (_source_selector(store, symbol), source, generation))


def selected_source(store, symbol):
    """Reuse selection only when the reacquired lock sees its unchanged selector."""
    held = recall(store, "pricing_source", symbol)
    if held is None or held[0] is None or held[0] != _source_selector(store, symbol):
        return None
    return held[1], held[2]


def remember_partition(store, source, kind, generation, views, *, document=None):
    """Lend producer-decoded immutable rows under their selected boundary token.

    Consumers still select the current source under their lock. A changed
    boundary cannot match this key. This is operation-local data assembly, with
    no payload authentication or historical acceptance calculation.
    """
    selected = _selected.get()
    if selected is None or selected[0] != Path(store).absolute():
        return views
    from .assignment_handoff import _FrozenDict

    key = "pricing_partition", (source, kind, generation)
    if key not in selected[1]:
        selected[1][key] = _FrozenDict(
            {view: rows if isinstance(rows, tuple) else tuple(rows) for view, rows in views.items()}
        )
    document_key = "pricing_partition_document", key[1]
    if document is not None and document_key not in selected[1]:
        selected[1][document_key] = deepcopy(document)
    return selected[1][key]


def append_partitions(store, symbols=(), *, source=None):
    """Lend already-materialized partitions and their publication documents.

    The append owner selects its current source under its lock and uses only an
    exact store/path/boundary-generation match. Changed boundaries require new
    assembly; a new consumer alone never authorizes rereading these held rows.
    """
    selected = _selected.get()
    store = Path(store).absolute()
    if selected is None or selected[0] != store:
        return {}
    if source is not None:
        # A dependency acquisition has already selected its exact generations.
        # Avoid scanning all other operation handoffs on every group expansion.
        keys = ((source["symbol"], kind, boundary["sha256"]) for kind, boundary in source["boundaries"].items())
    else:
        symbols = set(symbols)
        if not symbols:
            return {}
        keys = (key for kind, key in selected[1] if kind == "pricing_partition" and key[0] in symbols)
    result = {}
    for key in keys:
        views = selected[1].get(("pricing_partition", key))
        if views is None:
            continue
        symbol, kind, generation = key
        document = selected[1].get(("pricing_partition_document", key))
        if document is None:
            from .contract import LineageError

            raise LineageError(f"{symbol}: materialized pricing partition lacks its publication document")
        root = store / "end_of_day" / "pricing" / symbol
        result[str(root), kind, generation] = (views, document)
    return result


def lineage_published(store, journal, receipts=None):
    """Retain frozen journal output across recovery and serving in this operation."""
    selected = _selected.get()
    if selected is None or selected[0] != Path(store).absolute():
        return
    from .assignment_handoff import accept_observation_choices

    for name, entry in journal["index_updates"].items():
        receipt = (receipts or {}).get(name)
        if receipt is None:
            receipt = journal["documents"].get(f"{name}/lineage.manifest.json")
        if receipt is None:
            continue
        for kind, handoff in receipt.get("assignment_handoffs", {}).items():
            choices = recall(store, "choices", (name, kind, handoff["generation"]))
            if choices is not None:
                handoff["observation_choices"] = choices
        # Fresh output already carries immutable accepted choices. A recovered
        # JSON journal crosses this schema ingress once, before its consumers.
        accept_observation_choices(receipt)
        remember(store, "receipt", (name, entry["sha256"]), receipt)
        for kind, binding in receipt["boundaries"].items():
            body = journal["documents"].get(f"{name}/{binding['manifest']}")
            if body is not None:
                remember(store, "assignment", (name, kind, binding["sha256"]), body)


@traced("serving_handoff_advance")
def serving_published(store, before, after, replaced):
    """A committed selector advances unchanged selected bodies, retiring changed ones."""
    selected = _selected.get()
    if selected is None or selected[0] != Path(store).absolute():
        return
    values = selected[1]
    by_generation = values.get(_SERVING_GROUPS)
    if by_generation is None:
        return
    groups = by_generation.pop(before, None)
    if groups is None:
        return
    for locator in replaced:
        groups.pop(locator, None)
    if groups:
        if after in by_generation:
            by_generation[after].update(groups)
        else:
            by_generation[after] = groups
    if not by_generation:
        del values[_SERVING_GROUPS]
