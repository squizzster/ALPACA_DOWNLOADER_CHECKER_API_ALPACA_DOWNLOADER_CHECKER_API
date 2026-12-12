"""One worker, sorted pricing locks, roll-forward JSON publication, then acknowledgement."""

import fcntl
import json
import os
import sqlite3
from contextlib import ExitStack, closing, contextmanager, nullcontext
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from threading import get_ident

from libs.alpaca_pricing_download.contract import json_bytes, symbol_label
from libs.alpaca_pricing_download.storage import (
    STORE_DOCUMENT,
    acknowledge_update,
    load_source,
    read_document,
    read_update,
    regular_path,
    ticker_lock,
    write_file,
)
from libs.alpaca_pricing_download.update_checks import acknowledge_checks, read_checks
from libs.common.debug_trace import traced, traced_context
from libs.common.sqlite_connections import connect_sqlite
from libs.common.work_scope import check_path

from .acquisition import unavailable_pricing
from .contract import (
    MAX_CLOSURE,
    SUPPORTED_VERSIONS,
    VERSION,
    LineageBusyError,
    LineageError,
    document_digest,
    reusable_decision,
    selected_document,
)
from .correlation_policy_contract import POLICY_PROVENANCE_LINEAGE_VERSION


def path_at(root: Path, relative: str, *, published=False) -> Path:
    # Producer destinations need path validation. A published selector already
    # vouches for its paths: keep lexical containment, but DO NOT add filesystem
    # authentication to published=True reads. That would repeat the producer's job.
    parts = PurePosixPath(relative).parts
    if (
        not parts
        or len(parts) > 4
        or relative != "/".join(parts)
        or any(part in {".", ".."} for part in parts)
        or PurePosixPath(relative).is_absolute()
    ):
        raise LineageError(f"unsafe lineage path: {relative!r}")
    check_path(root / relative)
    path = root
    for part in parts:
        path = path / part
        if not published and path.is_symlink():
            raise LineageError(f"lineage cannot traverse a symlink: {path}")
    return path


def atomic_json(path: Path, value: dict, *, compare=True) -> None:
    data = json_bytes(value)
    if compare and path.exists() and path.read_bytes() == data:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path_at(path.parent, "." + path.name + ".writing")
    if temporary.exists():
        temporary.unlink()  # This writer's reserved, unpublished scratch file.
    write_file(temporary, data)
    os.replace(temporary, path)


def check_store(store: Path) -> None:
    for path in (store, *store.parents):
        if path.is_symlink():
            raise LineageError(f"store cannot traverse a symlink: {path}")
    # This first acceptance also serves pricing. The store manifest itself
    # has no upstream selector vouching for its path.
    if read_document(regular_path(store, "store.manifest.json")) != STORE_DOCUMENT:
        raise LineageError("lineage requires a standalone pricing store; no migration is performed")


@dataclass(frozen=True)
class AcceptedStore:
    # Immutable format/path acceptance may be lent inside the owning operation;
    # it does not certify a pricing generation or permit unlocked payload reads.
    store: Path
    root: Path


def accept_store(store, *, pricing=None):
    """Accept immutable store compatibility once for the owning operation."""
    store = Path(store).absolute()
    if pricing is None:
        check_store(store)
    elif pricing.store != store:
        raise LineageError("pricing acceptance belongs to another store")
    return AcceptedStore(store, regular_path(store, "end_of_day/lineage"))


class WriterIndexView:
    """A selected index whose writer lock remains held by this thread."""

    def __init__(self, accepted, context, selected_index=None):
        self.store, self.root = accepted.store, accepted.root
        self._context, self._index = context, selected_index
        self._process, self._thread, self._active = os.getpid(), get_ident(), True

    def require_active(self, store):
        # These lifetime/store guards replace a new selection handshake only
        # while the writer lock still excludes lineage changes. Keep them;
        # DO NOT replace them with repeated store/index authentication.
        if not self._active or self._process != os.getpid() or self._thread != get_ident():
            raise LineageError("accepted lineage view requires its active writer lock")
        if Path(store).absolute() != self.store:
            raise LineageError("accepted lineage view belongs to another store")

    def index(self):
        self.require_active(self.store)
        if self._index is None:
            with publication_lock(self.root):
                if (self.root / ".pending.json").exists():
                    raise LineageError("lineage publication incomplete; resume lineage first")
                self._index = (
                    read_index(self.root) if self._context is None else self._context.select_index(self.root)
                )
        return self._index

    def select(self, store, symbols):
        self.require_active(store)
        if self._index is None:
            raise LineageError("lineage index has not been accepted")
        return {name: self._index["symbols"].get(name) for name in symbols}


@contextmanager
def publication_lock(root: Path, *, exclusive=False, wait=True):
    """Protect only receipt/index installation or a short selection handshake."""
    descriptor = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
    try:
        try:
            fcntl.flock(
                descriptor, (fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH) | (0 if wait else fcntl.LOCK_NB)
            )
        except BlockingIOError as error:
            raise LineageBusyError("publication is busy; retry later or use --wait") from error
        yield
    finally:
        os.close(descriptor)


def _index_version(root: Path, *, readonly=True) -> int | None:
    path = path_at(root, "index.sqlite3")
    if not path.exists():
        return None
    try:
        with closing(connect_sqlite(path, readonly=readonly)) as connection:
            return connection.execute("PRAGMA user_version").fetchone()[0]
    except sqlite3.Error as error:
        raise LineageError("cannot load lineage dependency index") from error


@traced_context("lineage_writer_lock")
@contextmanager
def writer_lock(store: Path, *, accepted_store=None):
    accepted = accept_store(store) if accepted_store is None else accepted_store
    if accepted.store != Path(store).absolute():
        raise LineageError("accepted lineage store belongs to another store")
    root = accepted.root
    root.mkdir(parents=True, exist_ok=True)
    # One permanent inode per store, not per ticker. Readers never take it.
    with path_at(root, ".worker.lock").open("a+b") as worker:
        fcntl.flock(worker.fileno(), fcntl.LOCK_EX)
        with publication_lock(root, exclusive=True):
            # Drain v1/v2 writers/readers before activating the new lock order.
            # Older executables then reject the current protocol before taking pricing locks.
            # Only the protocol header changes: no receipt or prices are rebuilt.
            existing = _index_version(root, readonly=False)
            if existing is not None and existing not in SUPPORTED_VERSIONS:
                raise LineageError("unsupported lineage index")
            if existing != VERSION:
                _update_index(root, {})
        yield root


@contextmanager
def writer_snapshot(store, *, accepted_store=None, context=None, selected_index=None):
    """Own the writer lock and lend its coherent index only for that lifetime."""
    accepted = accept_store(store) if accepted_store is None else accepted_store
    if context is not None and context.store != accepted.store:
        raise LineageError("lineage context belongs to another store")
    if selected_index is not None and (context is None or selected_index is not context.index):
        raise LineageError("selected lineage index requires its accepted context binding")
    with writer_lock(store, accepted_store=accepted):
        # The stage already established applicability (or retained continuous
        # operation exclusion). Lend that exact accepted index; a consumer's
        # new writer-view lifetime does not authorize another selector read.
        # Ordinary callers omit this argument and retain their own selection.
        view = WriterIndexView(accepted, context, selected_index)
        try:
            yield view
        finally:
            view._active = False
            view._index = None
            view._context = None


class SelectedIndex(dict):
    """Membership accepted under the publication gate, retained across its lock handshake."""

    def __init__(self, entries, root, token):
        super().__init__(entries)
        self.root, self.token = root, token


def select_inputs(root: Path, symbol: str, *, selected_loader=None) -> dict:
    """The completed index owns membership; receipt bodies are only selected payloads."""
    index = read_index(root, symbol, group=True)
    entry = index["symbols"].get(symbol)
    if entry is None:
        raise LineageError(f"no published lineage for {symbol}")
    return SelectedIndex(
        {name: index["symbols"].get(name) for name in entry["group_members"]},
        root,
        index.get("projection_state"),
    )


@contextmanager
def reader_snapshot(
    store: Path,
    select,
    *,
    wait=True,
    selected_loader=None,
    include_boundaries=True,
    include_receipts=True,
    writer_view=None,
    accepted_store=None,
):
    """Snapshot selection, release gate, lock prices, reselect; never invert locks.

    select(root) returns symbol -> index entry (or None for offline discovery).
    Selected metadata is loaded under the brief gate, then pricing SH locks alone
    protect it throughout consumption. Unrelated groups can publish during reads.
    """
    if writer_view is None:
        if accepted_store is None:
            check_store(store)
            root = regular_path(store, "end_of_day/lineage")
        else:
            if (
                not isinstance(accepted_store, AcceptedStore)
                or Path(store).absolute() != accepted_store.store
                or accepted_store.root != accepted_store.store / "end_of_day/lineage"
            ):
                raise LineageError("accepted store belongs to another reader scope")
            root = accepted_store.root
    else:
        writer_view.require_active(store)
        root = writer_view.root

    def gate():
        return publication_lock(root, wait=wait) if writer_view is None else nullcontext()

    def selection(previous=None):
        if writer_view is not None:
            writer_view.require_active(store)
            return select(root)
        # New lock order must not overlap an executable using the old order.
        # The worker upgrades this header under the old shared/exclusive gate.
        if _index_version(root) not in {None, *range(6, VERSION + 1)}:
            raise LineageError("lineage lock protocol needs upgrade; run lineage first")
        if path_at(root, ".pending.json").exists():
            raise LineageError("lineage publication incomplete; resume lineage first")
        if (
            isinstance(previous, SelectedIndex)
            and previous.root == root
            and previous.token is not None
            and index_state(root) == previous.token
        ):
            # Reacquiring locks asks only whether the selecting revision changed.
            # The accepted membership and bodies need no second discovery pass.
            return previous
        return select(root)

    for _ in range(3):
        with gate():
            selected = selection()
        with ExitStack() as locks:
            locked = set()
            for symbol in sorted(selected):
                symbol_label(symbol)
                pricing = regular_path(store, f"end_of_day/pricing/{symbol}", published=True)
                try:
                    stream = locks.enter_context((pricing / ".download.lock").open("rb"))
                except FileNotFoundError:
                    if selected[symbol] is not None:
                        raise
                    continue
                try:
                    fcntl.flock(stream.fileno(), fcntl.LOCK_SH | (0 if wait else fcntl.LOCK_NB))
                except BlockingIOError as error:
                    raise LineageBusyError("pricing group is busy; retry later or use --wait") from error
                locked.add(symbol)
            with gate():
                if writer_view is not None:
                    writer_view.require_active(store)
                elif selection(selected) != selected:
                    continue  # Release every price lock before retrying a changed closure.
                index = {"symbols": {name: entry for name, entry in selected.items() if entry is not None}}
                receipts = (
                    {name: read_receipt(root, name, index, selected_loader=selected_loader) for name in selected}
                    if include_receipts
                    else {}
                )
                boundaries = (
                    {
                        name: read_boundaries(root, receipt, selected_loader=selected_loader)
                        for name, receipt in receipts.items()
                        if receipt
                    }
                    if include_boundaries
                    else {}
                )
            yield {
                "receipts": receipts,
                "boundaries": boundaries,
                "entries": selected,
                "locked": locked,
            }
            return
    raise LineageBusyError("lineage group changed during selection; retry later")


@traced_context("group_pricing_locks")
@contextmanager
def pricing_locks(store: Path, symbols, *, known=()):
    # Never nest consume_pricing_update: acquire the complete known set in one order.
    with ExitStack() as stack:
        locked = set()
        for symbol in sorted(set(symbols)):
            symbol_label(symbol)
            root = regular_path(store, f"end_of_day/pricing/{symbol}", published=True)
            try:
                stack.enter_context(ticker_lock(root, exclusive=True))
            except FileNotFoundError:
                if symbol in known:
                    raise
                continue
            locked.add(symbol)
        yield locked


def empty_index() -> dict:
    return {"schema_version": VERSION, "boundary": "alpaca_standalone_lineage_index", "symbols": {}}


@traced("lineage_index_read")
def read_index(root: Path, symbol: str | None = None, *, group=False) -> dict:
    # The transaction selects membership and generations together. Schema/shape
    # checks belong here; enumerating ticker directories or opening every receipt
    # does not strengthen this completed selector and must not be added here.
    path = path_at(root, "index.sqlite3")
    if not path.exists():
        return empty_index()
    index = empty_index()
    try:
        with closing(connect_sqlite(path, readonly=True)) as connection:
            connection.execute("BEGIN")
            if connection.execute("PRAGMA user_version").fetchone()[0] not in SUPPORTED_VERSIONS:
                raise LineageError("unsupported lineage index")
            statement = "SELECT symbol, receipt FROM symbols"
            parameters = () if symbol is None else (symbol,)
            statement += " ORDER BY symbol" if symbol is None else " WHERE symbol = ?"
            index["symbols"] = {
                label: json.loads(value) for label, value in connection.execute(statement, parameters)
            }
            if group and symbol in index["symbols"]:
                members = index["symbols"][symbol].get("group_members")
                if (
                    not isinstance(members, list)
                    or not 1 <= len(members) <= MAX_CLOSURE
                    or any(not isinstance(name, str) for name in members)
                    or members != sorted(set(members))
                    or symbol not in members
                ):
                    raise LineageError(
                        "lineage group membership incomplete; run alpaca-cli-eod lineage migrate-index"
                    )
                remaining = [name for name in members if name != symbol]
                if remaining:
                    placeholders = ",".join("?" for _ in remaining)
                    index["symbols"].update(
                        (label, json.loads(value))
                        for label, value in connection.execute(
                            f"SELECT symbol, receipt FROM symbols WHERE symbol IN ({placeholders})", remaining
                        )
                    )
            state = _projection_state(connection)
            if state is not None:
                index["projection_state"] = state
    except (sqlite3.Error, ValueError) as error:
        raise LineageError("cannot load lineage dependency index") from error
    for symbol, entry in index["symbols"].items():
        if symbol_label(symbol) != symbol or not isinstance(entry, dict):
            raise LineageError("invalid lineage index entry")
        if not isinstance(entry.get("dependencies"), list) or not isinstance(entry.get("asset_ids"), list):
            raise LineageError("lineage dependency index is incomplete")
    return index


@contextmanager
def selected_metadata_receipts(root, references):
    """Pin exact published receipt generations for a selected metadata migration.

    Price-export applicability covers numerical and label changes. A descriptive
    publication can replace a receipt without invalidating that price contract.
    Check this separate binding once, then load only the requested receipt bodies.
    """
    with publication_lock(root):
        if (root / ".pending.json").exists():
            raise LineageError("lineage publication incomplete; resume lineage recovery")
        with closing(connect_sqlite(path_at(root, "index.sqlite3"), readonly=True)) as db:
            if db.execute("PRAGMA user_version").fetchone()[0] not in SUPPORTED_VERSIONS:
                raise LineageError("unsupported lineage index")
            actual = dict(
                db.execute(
                    "SELECT symbol,json_extract(receipt,'$.sha256') FROM symbols "
                    "WHERE symbol IN (SELECT value FROM json_each(?))",
                    (json.dumps(sorted(references)),),
                )
            )
        if actual != {symbol: token for symbol, token in references.items() if token is not None}:
            raise LineageError(
                "selected lineage metadata changed; finish catalogue update before preparing metadata"
            )

        def read(symbol):
            return selected_document(
                path_at(root, f"{symbol}/lineage.manifest.json", published=True), references[symbol]
            )

        yield read


def _projection_state(connection):
    if connection.execute("SELECT 1 FROM sqlite_master WHERE name='projection_state'").fetchone():
        row = connection.execute(
            "SELECT schema_version, revision, complete FROM projection_state WHERE id=1"
        ).fetchone()
        if row is not None:
            version, revision, complete = row
            return {"schema_version": version, "revision": revision, "complete": bool(complete)}
    return None


def index_state(root):
    """Read only the selector token; caller holds the publication gate."""
    path = path_at(root, "index.sqlite3")
    if not path.exists():
        return None
    try:
        with closing(connect_sqlite(path, readonly=True)) as connection:
            connection.execute("BEGIN")
            if connection.execute("PRAGMA user_version").fetchone()[0] not in SUPPORTED_VERSIONS:
                raise LineageError("unsupported lineage index")
            return _projection_state(connection)
    except sqlite3.Error as error:
        raise LineageError("cannot read lineage projection state") from error


def assert_index_current(root, index):
    if (root / ".pending.json").exists():
        raise LineageError("pending lineage publication; recover it before selection")
    state = index_state(root)
    if state is None or state != index.get("projection_state"):
        raise LineageError("lineage changed during discovery; repeat update selection")


def refresh_index(root, index=None, *, symbol=None):
    """Retain accepted membership until its compact selector changes."""
    if (root / ".pending.json").exists():
        raise LineageError("pending lineage publication; recover it before selection")
    if index is not None:
        state = index_state(root)
        if state is not None and state == index.get("projection_state"):
            return index
    return read_index(root) if symbol is None else read_index(root, symbol, group=True)


def publish_membership_screens(root, index, updates):
    """Persist compact scheduling outcomes without publishing or invalidating accepted histories."""
    from .retained_membership import FIELD

    with (
        publication_lock(root, exclusive=True),
        closing(connect_sqlite(path_at(root, "index.sqlite3"))) as db,
        db,
    ):
        db.execute("BEGIN IMMEDIATE")
        previous = _projection_state(db)
        if previous != index["projection_state"]:
            # Across a real lock gap only the selected group generations govern
            # this assessment. Never stamp a changed peer's former disposition.
            expected = {s: g for item in updates.values() for s, g in item["lineage"].items()}
            current = {
                s: (generation, json.loads(marker) if marker else None)
                for s, generation, marker in db.execute(
                    f"SELECT symbol,json_extract(receipt,'$.sha256'),json_extract(receipt,'$.{FIELD}') FROM symbols "
                    "WHERE symbol IN (SELECT value FROM json_each(?))",
                    (json.dumps(sorted(expected)),),
                )
            }
            if any(current.get(s, (None,))[0] != g for s, g in expected.items()) or any(
                current[s][1] != index["symbols"][s].get(FIELD) for s in updates
            ):
                raise LineageError("selected lineage changed during legacy membership assessment")
        db.executemany(
            f"UPDATE symbols SET receipt=json_set(receipt, '$.{FIELD}', json(?)) WHERE symbol=?",
            [(json.dumps(item), name) for name, item in updates.items()],
        )
        db.execute("UPDATE projection_state SET revision=revision+1 WHERE id=1")
    for name, item in updates.items():
        index["symbols"][name][FIELD] = item
    if index["projection_state"] == previous:
        index["projection_state"] = {**previous, "revision": previous["revision"] + 1}


def _update_index(
    root: Path, entries: dict, *, projection_complete=False, serving_handoff=None, serving_handoffs=None
) -> dict:
    # One tiny indexed row per ticker, not a full-universe JSON rewrite on each
    # update. The chronological JSON boundaries remain the authoritative outputs.
    path = path_at(root, "index.sqlite3")
    path_at(root, "index.sqlite3-journal")
    try:
        with closing(connect_sqlite(path, create=True)) as connection:
            connection.execute("PRAGMA journal_mode=DELETE")
            with connection:
                connection.execute(
                    "CREATE TABLE IF NOT EXISTS symbols (symbol TEXT PRIMARY KEY, receipt TEXT NOT NULL)"
                )
                connection.execute(
                    "CREATE TABLE IF NOT EXISTS projection_state "
                    "(id INTEGER PRIMARY KEY CHECK(id=1), schema_version INTEGER, revision INTEGER, complete INTEGER)"
                )
                from .projection import PROJECTION_VERSION

                empty = connection.execute("SELECT NOT EXISTS(SELECT 1 FROM symbols)").fetchone()[0]
                from libs.alpaca_serving_catalogue.work import record_publication

                # The serving obligation commits with the lineage selector, before
                # upstream acknowledgement. Recovery can replay this transaction.
                record_publication(
                    connection, entries, empty=empty, handoff=serving_handoff, handoffs=serving_handoffs
                )
                from .occupation_pivots import record as record_occupation_pivots

                if serving_handoffs is None:
                    record_occupation_pivots(connection, entries)
                connection.execute(
                    "INSERT OR IGNORE INTO projection_state VALUES (1, ?, 0, ?)",
                    (PROJECTION_VERSION, int(empty)),
                )
                connection.execute(f"PRAGMA user_version={VERSION}")
                connection.executemany(
                    "INSERT OR REPLACE INTO symbols(symbol, receipt) VALUES (?, ?)",
                    [(symbol, json_bytes(entry).decode()) for symbol, entry in sorted(entries.items())],
                )
                if any(
                    entry.get("projection", {}).get("schema_version") != PROJECTION_VERSION
                    for entry in entries.values()
                ):
                    connection.execute("UPDATE projection_state SET complete=0 WHERE id=1")
                if projection_complete:
                    missing = connection.execute(
                        "SELECT COUNT(*) FROM symbols WHERE "
                        "COALESCE(json_extract(receipt, '$.projection.schema_version'), 0) != ?",
                        (PROJECTION_VERSION,),
                    ).fetchone()[0]
                    if missing:
                        raise LineageError("lineage projection migration is incomplete")
                    connection.execute(
                        "UPDATE projection_state SET complete=1, schema_version=? WHERE id=1",
                        (PROJECTION_VERSION,),
                    )
                connection.execute("UPDATE projection_state SET revision=revision+1 WHERE id=1")
                state = _projection_state(connection)
    except sqlite3.Error as error:
        raise LineageError("cannot publish lineage dependency index") from error
    return state


@traced("lineage_receipt_read")
def read_receipt(root: Path, symbol: str, index: dict, *, selected_loader=None) -> dict | None:
    # Read a selected body's contents only when the consumer needs them. Its
    # recorded digest identifies the generation; selected_document intentionally
    # does not rehash bytes or audit upstream pricing/assignment files.
    entry = index["symbols"].get(symbol)
    if entry is None:
        return None
    from .recovery_handoffs import recall

    carried = recall(root.parent.parent, "receipt", (symbol, entry["sha256"]))
    if carried is not None:
        return carried
    value = (selected_loader or selected_document)(
        path_at(root, f"{symbol}/lineage.manifest.json", published=True), entry["sha256"]
    )
    if value.get("symbol") != symbol or value.get("schema_version") not in SUPPORTED_VERSIONS:
        raise LineageError("invalid lineage receipt")
    from .assignment_handoff import accept_observation_choices
    from .continuation import validate_handoff

    validate_handoff(value)
    accept_observation_choices(value)
    from .numerical_mapping import accept_assessments

    accept_assessments(value)
    if "historical_label_intervals" in value or "historical_label_tokens" in entry:
        from .historical_labels import accept as accept_labels

        accept_labels(value, entry)
    if "dated_occupations" in value or "dated_occupation_tokens" in entry:
        from .occupation_storage import accept as accept_occupations

        accept_occupations(value, entry)
    if "price_basis_limits" in value or "price_basis_limit_tokens" in entry:
        from .price_basis_limits import accept as accept_limits

        accept_limits(value, entry)
    if "dated_price_intervals" in value or "dated_price_tokens" in entry:
        from .dated_price_publication import accept

        accept(value, entry)
    from .recovery_handoffs import remember

    remember(root.parent.parent, "receipt", (symbol, entry["sha256"]), value)
    return value


class ReceiptCache:
    """One selected generation per symbol, scoped to a single writer-lock lifetime."""

    def __init__(self, root, index, *, capacity=None):
        if capacity is not None and (type(capacity) is not int or capacity < 1):
            raise ValueError("receipt cache capacity must be positive")
        self.root = root
        self.index = index
        self.capacity = capacity
        self.receipts = {}

    def _remember(self, symbol, value):
        self.receipts.pop(symbol, None)
        self.receipts[symbol] = value
        while self.capacity is not None and len(self.receipts) > self.capacity:
            self.receipts.pop(next(iter(self.receipts)))

    def read(self, symbol):
        # The index token is the cache identity. A stat/mtime/hash cache key would
        # reauthenticate files on every hit instead of trusting the publisher.
        entry = self.index["symbols"].get(symbol)
        if entry is None:
            self.receipts.pop(symbol, None)
            return None
        generation = entry["sha256"]
        cached = self.receipts.get(symbol)
        if cached is None or cached[0] != generation:
            cached = generation, read_receipt(self.root, symbol, self.index)
        self._remember(symbol, cached)
        return cached[1]

    def published(self, receipts):
        for symbol, receipt in receipts.items():
            self._remember(symbol, (self.index["symbols"][symbol]["sha256"], receipt))


@traced("lineage_boundary_read")
def read_boundaries(root: Path, receipt: dict, *, selected_loader=None, kinds=None) -> dict:
    # The receipt selects these assignment documents. Consume only required
    # kinds; do not rerun correlation or pricing validation to trust their rows.
    return {
        kind: (selected_loader or selected_document)(
            path_at(root, f"{receipt['symbol']}/{entry['manifest']}", published=True), entry["sha256"]
        )
        for kind, entry in receipt["boundaries"].items()
        if kinds is None or kind in kinds
    }


@traced("lineage_boundary_read")
def read_assignment_projection(root, receipt, kind, handoff, *, selected_loader=None):
    """Consume the selected projection through the owning path/scope boundary."""
    from .assignment_handoff import assemble
    from .recovery_handoffs import recall

    projection_path = path_at(
        root,
        f"{receipt['symbol']}/{receipt['boundaries'][kind]['manifest']}.projection.json",
        published=True,
    )
    carried = recall(root.parent.parent, "assignment", (receipt["symbol"], kind, handoff["generation"]))
    if carried is not None:
        return carried

    return assemble(
        (selected_loader or selected_document)(
            projection_path,
            handoff["projection_sha256"],
        )
    )


def _install(root: Path, journal: dict, *, compare=True, policy_accepted=False) -> dict:
    # The journal and brief publication gate make multi-symbol visibility atomic to
    # cooperating readers. Index is the selector and is always installed last.
    if not policy_accepted:
        _validate_journal_policy(journal)
    from libs.alpaca_serving_catalogue.export_inputs import invalidate as invalidate_exports

    changes = journal.get("export_input_changes")
    if changes is None:
        changes = {s: entry["sha256"] for s, entry in journal["index_updates"].items()}
    invalidate_exports(root.parents[1], "lineage", changes)
    for relative, value in sorted(journal["documents"].items()):
        atomic_json(path_at(root, relative), value, compare=compare)
    for relative in journal["retire"]:
        path = path_at(root, relative, published=journal["schema_version"] >= 12)
        path.unlink(missing_ok=True)
        parent = path.parent
        while parent != root and parent.exists() and not any(parent.iterdir()):
            parent.rmdir()
            parent = parent.parent
    return _update_index(
        root,
        journal["index_updates"],
        serving_handoff=journal.get("serving_handoff"),
        serving_handoffs=journal.get("serving_handoffs"),
    )


def _validate_journal_policy(journal: dict) -> None:
    """Require each frozen output's applicable producer provenance."""
    from .correlation_policy_contract import valid_policy_provenance, valid_sha256

    if journal.get("historical_listing_publication") == 1:
        from .historical_listing_publication import validate_journal

        validate_journal(journal)
        return
    policy = journal.get("correlation_policy")
    schema_version = journal.get("schema_version")
    if (
        type(schema_version) is int
        and schema_version in SUPPORTED_VERSIONS
        and schema_version < POLICY_PROVENANCE_LINEAGE_VERSION
    ):
        if (
            any(
                isinstance(entry, dict) and entry.get("correlation_policy") is not None
                for entry in journal.get("index_updates", {}).values()
            )
            or any(
                isinstance(document, dict) and document.get("correlation_policy") is not None
                for relative, document in journal.get("documents", {}).items()
                if relative.endswith("/lineage.manifest.json")
            )
            or policy is not None
        ):
            raise LineageError("legacy lineage transaction has inconsistent policy provenance")
        return
    if (
        type(schema_version) is not int
        or schema_version not in SUPPORTED_VERSIONS
        or schema_version < POLICY_PROVENANCE_LINEAGE_VERSION
        or not valid_policy_provenance(policy)
    ):
        raise LineageError("lineage transaction has no frozen policy provenance")
    updates = journal.get("index_updates", {})
    policies = dict.fromkeys(updates, policy)
    mixed = journal.get("prepared_policy_provenance")
    if mixed is not None:
        borrowed = mixed.get("borrowed_sources") if isinstance(mixed, dict) else None
        if (
            not isinstance(mixed, dict)
            or type(mixed.get("version")) is not int
            or mixed["version"] != 1
            or not valid_sha256(mixed.get("operation_id"))
            or not isinstance(borrowed, dict)
            or not borrowed
            or not borrowed.keys() < updates.keys()
            or mixed.get("changed_sources") != sorted(updates.keys() - borrowed.keys())
        ):
            raise LineageError("lineage transaction has invalid borrowed policy scope")
        for name, item in borrowed.items():
            if (
                not isinstance(item, dict)
                or not valid_sha256(item.get("receipt_generation"))
                or not valid_sha256(item.get("source_generation"))
                or item["source_generation"] != journal.get("sources", {}).get(name)
                or item["source_generation"] != updates[name].get("source_sha256")
                or not valid_policy_provenance(item.get("correlation_policy"))
            ):
                raise LineageError("lineage transaction has invalid borrowed source provenance")
            policies[name] = item["correlation_policy"]
        if any(
            entry.get("projection", {}).get("retained_recovery")
            != {"version": 1, "operation_id": mixed["operation_id"]}
            for entry in updates.values()
        ):
            raise LineageError("lineage transaction has inconsistent prepared completion scope")
    if any(
        not isinstance(entry, dict) or entry.get("correlation_policy") != policies[name]
        for name, entry in updates.items()
    ):
        raise LineageError("lineage transaction index policy provenance is inconsistent")
    receipt_documents = [
        document
        for relative, document in journal.get("documents", {}).items()
        if relative.endswith("/lineage.manifest.json")
    ]
    if any(
        not isinstance(receipt, dict)
        or mixed is not None
        and receipt.get("symbol") not in policies
        or receipt.get("correlation_policy") != (policies[receipt["symbol"]] if mixed is not None else policy)
        for receipt in receipt_documents
    ):
        raise LineageError("lineage transaction receipt policy provenance is inconsistent")


def _prepared_policy_scope(store, index, receipts, boundaries, previous, selection):
    """Select mixed provenance only from the accepted prepared-publication owner."""
    from .prepared_recovery import PreparedCandidate
    from .retained_recovery import RecoverySelection

    if (
        not isinstance(selection, RecoverySelection)
        or selection.store != Path(store).absolute()
        or not isinstance(selection.prepared, PreparedCandidate)
        or len(selection.groups) != 1
        or previous is not selection.prepared.previous
    ):
        raise LineageError("mixed policy publication requires its accepted prepared selection")
    prepared, group = selection.prepared, selection.groups[0]
    borrowed = set(prepared.unchanged_sources)
    if (
        not borrowed
        or not borrowed < receipts.keys()
        or receipts.keys() != group.receipts.keys()
        or selection.policy_sha256 != prepared.policy.get("semantic_sha256")
    ):
        raise LineageError("prepared policy publication has different selected members")
    changed = receipts.keys() - borrowed
    if any(receipts[name].get("correlation_policy") != prepared.policy for name in changed):
        raise LineageError("prepared output has a different current policy")
    # The prepared owner lends its constructed bookkeeping wrapper by identity.
    # Its unchanged peer decisions remain closed; no deep semantic comparison
    # of accepted evidence, assignments or numerical choices belongs here.
    for name in borrowed:
        receipt, old = receipts[name], previous[name]
        entry = index["symbols"].get(name, {})
        if (
            entry.get("sha256") != group.receipts[name]
            or entry.get("source_sha256") != group.pricing[name]
            or entry.get("correlation_policy") != old.get("correlation_policy")
            or receipt.get("source_sha256") != group.pricing[name]
            or receipt.get("input_sources") != group.pricing
            or receipt.get("retained_recovery") != group.completion()
            or boundaries.get(name)
            or receipt is not prepared.receipts[name]
            or receipt.get("correlation_policy") != old.get("correlation_policy")
        ):
            raise LineageError(f"{name}: borrowed policy publication changed its accepted peer")
    return prepared.policy, {
        "version": 1,
        "operation_id": group.operation_id,
        "changed_sources": sorted(changed),
        "borrowed_sources": {
            name: {
                "receipt_generation": group.receipts[name],
                "source_generation": group.pricing[name],
                "correlation_policy": previous[name]["correlation_policy"],
            }
            for name in sorted(borrowed)
        },
    }


def _recovery_inputs(store, journal):
    """Select once after reacquiring the interrupted publication's pricing locks."""
    sources, notices = {}, {}
    for symbol in sorted(journal["sources"]):
        root = regular_path(store, f"end_of_day/pricing/{symbol}")
        if regular_path(root, ".pending.json").exists():
            continue  # Downloader recovery still owns that input.
        sources[symbol] = load_source(root, symbol)
        notices[symbol] = read_update(root)
    checks = read_checks(store, journal["sources"]) if journal.get("checks") else None
    return {"sources": sources, "notices": notices, "checks": checks}


def _acknowledge(store: Path, journal: dict, *, sources=None, recovered=None) -> None:
    expected_checks = journal.get("checks")
    if sources is not None and recovered is None:
        # Selection, publication and acknowledgement share the same pricing locks.
        # Only recovery can encounter a newer source or notice. Hint deletion still
        # compares epoch/revision in its transaction, since that database is disposable.
        for symbol, expected in journal["notices"].items():
            acknowledge_update(store / "end_of_day/pricing" / symbol, expected, selected=True)
        if expected_checks:
            acknowledge_checks(store, expected_checks, journal["sources"])
        return
    recovered = _recovery_inputs(store, journal) if recovered is None else recovered
    current_checks = recovered["checks"]
    acknowledged = []
    for symbol, source in recovered["sources"].items():
        if current_checks and (
            current_checks["epoch"] != expected_checks["epoch"]
            or (
                symbol in current_checks["checks"]
                and current_checks["checks"][symbol] != expected_checks["checks"].get(symbol)
            )
        ):
            continue  # Lost coverage or a newer hint cannot acknowledge an older snapshot.
        # A crash releases pricing locks. Never consume a newer notice merely
        # because it has exactly the same from/to dates as the older one.
        if source is not None and document_digest(source) == journal["sources"][symbol]:
            expected = journal["notices"].get(symbol)
            current = recovered["notices"][symbol]
            if expected is not None and current == expected:
                acknowledge_update(store / "end_of_day/pricing" / symbol, expected, selected=True)
                current = None
            if current is None:
                acknowledged.append(symbol)
    if expected_checks:
        acknowledge_checks(store, expected_checks, acknowledged)


def finish_publication(store: Path, root: Path, journal: dict, *, receipts=None, sources=None) -> dict:
    """Normal publication retains locked inputs; recovery must select them afresh."""
    from libs.alpaca_pricing_download.check_summary import invalidate, summary_path

    from .check_summary import refresh

    recovering = receipts is None
    independent = journal.get("projection_only") or journal.get("dated_price_publication")
    if recovering and not independent:
        invalidate(store, journal["sources"], owner="lineage")
    # A fresh journal contains only known changes. Recovery may already have
    # installed some of them, so compare existing files only on that path.
    state = _install(root, journal, compare=recovering, policy_accepted=not recovering)
    if independent:
        # Frozen representation and newly selected dated prices consume no upstream work.
        # Newer pricing notices/checks remain owned by ordinary maintenance.
        path_at(root, ".pending.json").unlink()
        return state
    recovered = _recovery_inputs(store, journal) if recovering else None
    if recovering:
        sources = recovered["sources"]
    if recovering and summary_path(store).exists():
        index = {"symbols": journal["index_updates"]}
        receipts = {}
        for symbol in sources:
            installed = journal["documents"].get(f"{symbol}/lineage.manifest.json")
            receipts[symbol] = installed if installed is not None else read_receipt(root, symbol, index)
    if receipts is not None:
        refresh(store, receipts, sources=sources)
    _acknowledge(store, journal, sources=sources, recovered=recovered)
    from .recovery_handoffs import lineage_published

    lineage_published(store, journal, receipts)
    path_at(root, ".pending.json").unlink()
    return state


def recover(store: Path, root: Path) -> bool:
    # Recovery scope comes from this owner's durable journal, never a ticker
    # census. Reacquire its named locks because the interrupted process lost them.
    pending = path_at(root, ".pending.json")
    if not pending.exists():
        return False
    return recover_journal(store, root, read_document(pending))


def recover_journal(store, root, journal):
    """Resume the owner's already selected pending transaction under its bound locks."""
    if (
        journal.get("schema_version") not in SUPPORTED_VERSIONS
        or journal.get("boundary") != "alpaca_lineage_transaction"
    ):
        raise LineageError("unsupported lineage recovery transaction")
    # Same order as publication/readers: price locks BEFORE the publication gate.
    group = (
        set(journal["index_updates"])
        if journal.get("historical_listing_publication") == 1
        else set(journal["sources"]) | set(journal.get("unavailable_pricing", ()))
    )
    with pricing_locks(store, group), publication_lock(root, exclusive=True):
        if journal.get("historical_listing_publication") == 1:
            from .historical_listing_publication import installed

            if installed(root, journal):
                # Receipt files and serving obligations both precede this selector.
                path_at(root, ".pending.json").unlink()
                return True
        finish_publication(store, root, journal)
    return True


@traced("lineage_publish")
def publish(
    store: Path,
    root: Path,
    index: dict,
    receipts: dict,
    boundaries: dict,
    notices: dict,
    *,
    checks=None,
    previous=None,
    sources=None,
    unchanged_decision=False,
    projection_only=False,
    source_envelope_recovery=False,
    membership_transfer_recovery=False,
    application_inventory_recovery=False,
    selection_inputs=None,
    continued=False,
    full_materialization=False,
    pricing_inputs=None,
    expanded_prefixes=(),
    completed_overlap=None,
    completed_occupation=None,
    prepared_selection=None,
    effects=None,
) -> None:
    if application_inventory_recovery:
        raise LineageError(
            "fresh researched application publication is inadmissible; use owning generic recovery"
        )
    if not receipts:
        raise LineageError("lineage publication requires at least one receipt")
    # The group engine lends these effects only for the original group,
    # pricing and lineage generations, evidence and policy.
    effects = {} if effects is None else effects
    staged = effects.setdefault("publication", {})
    if "journal" in staged:
        return _commit_publication(store, root, index, receipts, sources, notices, checks, effects)
    if application_inventory_recovery:
        if (
            not unchanged_decision
            or previous is None
            or notices
            or checks is not None
            or any(boundaries.values())
            or projection_only
            or source_envelope_recovery
            or membership_transfer_recovery
        ):
            raise LineageError(
                "application inventory recovery requires unchanged inputs and no upstream acknowledgement"
            )
        for symbol, receipt in receipts.items():
            old = previous[symbol]
            new_inventory = receipt["evidence"].get("sourced_fact_applications", {})
            old_inventory = old["evidence"].get("sourced_fact_applications", {})
            if (
                not isinstance(new_inventory, dict)
                or old_inventory.keys() - new_inventory.keys()
                or any(
                    not isinstance(name, str)
                    or not name
                    or not isinstance(value, str)
                    or len(value) != 64
                    or any(char not in "0123456789abcdef" for char in value)
                    for name, value in new_inventory.items()
                    if old_inventory.get(name) != value
                )
                or {key: value for key, value in receipt.items() if key != "evidence"}
                != {key: value for key, value in old.items() if key != "evidence"}
                or {
                    key: value
                    for key, value in receipt["evidence"].items()
                    if key != "sourced_fact_applications"
                }
                != {key: value for key, value in old["evidence"].items() if key != "sourced_fact_applications"}
            ):
                raise LineageError("application inventory recovery changed accepted lineage inputs")
    envelope_fields = {"current_source_ownership", "sourced_rename_ownership", "closed_source_handoff_version"}
    transfer_fields = {"membership_only_rebind", "membership_transfer_handoff_version"}
    if membership_transfer_recovery and any(boundaries.values()):

        def selection_free(document):
            return {
                **document,
                "adjustments": [
                    {
                        **view,
                        "segments": [
                            {
                                k: v
                                for k, v in segment.items()
                                if k not in {"observation_selection", "observation_tickers"}
                            }
                            for segment in view["segments"]
                        ],
                    }
                    for view in document["adjustments"]
                ],
            }

        if selection_inputs is None or any(
            kind not in selection_inputs.get(symbol, {})
            or selection_free(document) != selection_free(selection_inputs[symbol][kind])
            for symbol, documents in boundaries.items()
            for kind, document in documents.items()
        ):
            raise LineageError("membership recovery changed accepted row ownership or assignment dates")
        for symbol, documents in boundaries.items():
            receipt, old = receipts[symbol], previous[symbol]
            if (
                receipt["boundaries"].keys() != old["boundaries"].keys()
                or receipt["assignment_handoffs"].keys() != old["assignment_handoffs"].keys()
                or receipt.get("serving_ownership") != old.get("serving_ownership")
                or any(
                    (
                        {k: v for k, v in binding.items() if k != "sha256"}
                        != {k: v for k, v in old["boundaries"][kind].items() if k != "sha256"}
                        or receipt["assignment_handoffs"][kind]["generation"] != binding["sha256"]
                    )
                    if kind in documents
                    else (
                        binding != old["boundaries"][kind]
                        or receipt["assignment_handoffs"][kind] != old["assignment_handoffs"][kind]
                    )
                    for kind, binding in receipt["boundaries"].items()
                )
            ):
                raise LineageError("membership recovery changed an unselected assignment binding")
    if membership_transfer_recovery and (
        previous is None
        or notices
        or checks
        or unchanged_decision
        or projection_only
        or source_envelope_recovery
        or any(
            {
                k: v
                for k, v in receipt.items()
                if k
                not in (
                    transfer_fields
                    | (
                        {"boundaries", "assignment_handoffs", "serving_ownership"}
                        if boundaries[symbol]
                        else set()
                    )
                )
            }
            != {
                k: v
                for k, v in previous[symbol].items()
                if k
                not in (
                    transfer_fields
                    | (
                        {"boundaries", "assignment_handoffs", "serving_ownership"}
                        if boundaries[symbol]
                        else set()
                    )
                )
            }
            for symbol, receipt in receipts.items()
        )
    ):
        raise LineageError("membership transfer recovery changed accepted lineage decisions")
    if source_envelope_recovery and (
        not unchanged_decision
        or previous is None
        or notices
        or checks
        or any(boundaries.values())
        or any(
            {k: v for k, v in receipt.items() if k not in envelope_fields}
            != {k: v for k, v in previous[symbol].items() if k not in envelope_fields}
            or receipt != previous[symbol]
            and receipt.get("closed_source_handoff_version") != 1
            or any(
                receipt.get(key) != previous[symbol].get(key)
                for key in envelope_fields - {"closed_source_handoff_version"}
            )
            for symbol, receipt in receipts.items()
        )
    ):
        raise LineageError("source envelope recovery changed accepted lineage inputs")
    if "policy" not in staged and any(not reusable_decision(receipt) for receipt in receipts.values()):
        raise LineageError("lineage publication requires the authorized current policy")
    if projection_only and (
        not unchanged_decision
        or previous is None
        or notices
        or checks
        or any(receipt != previous.get(symbol) for symbol, receipt in receipts.items())
    ):
        raise LineageError("projection migration requires unchanged selected receipts and no upstream work")
    prepared_policy = None
    if "policy" in staged:
        frozen_policy, prepared_policy = staged["policy"]
    elif prepared_selection is not None:
        frozen_policy, prepared_policy = _prepared_policy_scope(
            store, index, receipts, boundaries, previous, prepared_selection
        )
    else:
        frozen_policy = next(iter(receipts.values())).get("correlation_policy")
        if not isinstance(frozen_policy, dict) or any(
            receipt.get("correlation_policy") != frozen_policy for receipt in receipts.values()
        ):
            raise LineageError("lineage publication receipts have inconsistent policy provenance")
    from . import occupation_storage

    staged["policy"] = frozen_policy, prepared_policy
    documents, retire = staged.setdefault("documents", {}), staged.setdefault("retire", [])
    overlap_marker = {}
    if completed_occupation is not None:
        item, rows = completed_occupation
        overlap_marker = {
            occupation_storage.MARKER: {
                "public_id": item["public_id"],
                "source_decision": item["source_decision"],
            }
        }
        if rows is not None:
            documents[occupation_storage.payload_name(item)] = {
                "boundary": "alpaca_dated_occupation_literal_rows",
                "token": item["token"],
                "raw": rows,
            }
    elif completed_overlap is not None:
        overlap_marker = {"selected_owner_repair": completed_overlap["source_decision"]}
    export_input_changes = staged.setdefault("export_input_changes", {})
    updated = staged.setdefault("index_updates", {})
    staged_projections = staged.setdefault("projections", [])
    listings = staged.setdefault("listings", {})
    from .projection import assignment_handoffs_complete, project_receipt

    for symbol, receipt in receipts.items():
        if symbol in updated:
            continue
        old = read_receipt(root, symbol, index) if previous is None else previous[symbol]
        if application_inventory_recovery:
            # The inventory-only producer established the sole changed field.
            # Carry the completed compact projection/assignments unchanged;
            # do not derive them or hash an unchanged peer again.
            entry = index["symbols"][symbol]
            inventory = receipt["evidence"].get("sourced_fact_applications", {})
            if inventory == old["evidence"].get("sourced_fact_applications", {}):
                updated[symbol] = entry
            else:
                updated[symbol] = {
                    **entry,
                    "sha256": document_digest(receipt),
                    "projection": {**entry["projection"], "sourced_fact_applications": inventory},
                }
                documents[f"{symbol}/lineage.manifest.json"] = receipt
            continue
        if projection_only and not boundaries[symbol]:
            entry = index["symbols"][symbol]
            # Older compact indexes predate this marker even when the selected
            # receipt already carries every completed handoff. Publish that
            # selecting fact once; do not rebuild the peer's projection/digest.
            updated[symbol] = (
                entry
                if entry["projection"].get("assignment_handoffs_complete")
                else {
                    **entry,
                    "projection": {
                        **entry["projection"],
                        "assignment_handoffs_complete": assignment_handoffs_complete(receipt),
                    },
                }
            )
            continue
        from . import historical_labels, historical_listing_publication, price_basis_limits
        from .dated_price_publication import FIELD as DATED_PRICES
        from .dated_price_publication import TOKENS as DATED_TOKENS
        from .dated_price_publication import retain
        from .split_timing import replace_rebuilt_timing

        source_continued = continued and symbol not in expanded_prefixes
        # A split timing retry must not replay assignment production or consume
        # an already applied occupation transfer a second time.
        if symbol not in listings:
            old_paths = {entry["manifest"] for entry in old["boundaries"].values()} if old else set()
            new_paths = {entry["manifest"] for entry in receipt["boundaries"].values()}
            old_paths.update(
                old["boundaries"][kind]["manifest"] + ".projection.json"
                for kind in (old or {}).get("assignment_handoffs", {})
            )
            for kind, value in boundaries[symbol].items():
                from .assignment_handoff import produce

                generation = receipt["boundaries"][kind]["sha256"]
                if receipt.get("assignment_handoffs", {}).get(kind, {}).get("generation") != generation:
                    receipt.setdefault("assignment_handoffs", {})[kind] = produce(value, generation)
                if old is None or old["boundaries"][kind] != receipt["boundaries"][kind]:
                    documents[f"{symbol}/{receipt['boundaries'][kind]['manifest']}"] = value
            new_paths.update(
                receipt["boundaries"][kind]["manifest"] + ".projection.json"
                for kind in receipt.get("assignment_handoffs", {})
            )
            if receipt.get("assignment_handoffs"):
                from .assignment_handoff import serving_ownership

                same = old and old["boundaries"] == receipt["boundaries"] and old.get("serving_ownership")
                projection = old["serving_ownership"] if same else serving_ownership(receipt)
                if projection is not None:
                    receipt["serving_ownership"] = projection
                else:
                    receipt.pop("serving_ownership", None)
                receipt["assignment_handoff_kinds"] = sorted(receipt["assignment_handoffs"])
            if old and old.get(occupation_storage.FIELD):
                occupation_storage.carry(old, receipt, continued=source_continued)
            if completed_occupation is not None:
                receipt[occupation_storage.FIELD] = {
                    **receipt.get(occupation_storage.FIELD, {}),
                    item["public_id"]: item,
                }
            price_basis_limits.retain(old, receipt, continued=source_continued)
            historical_labels.retain(old, receipt, continued=source_continued)
            listings[symbol] = historical_listing_publication.retain(old, receipt, index["symbols"].get(symbol))
            retire.extend(f"{symbol}/{path}" for path in sorted(old_paths - new_paths))
        retain(
            old,
            receipt,
            continued=source_continued,
            full_materialization=full_materialization or symbol in expanded_prefixes,
            source=(sources or {}).get(symbol),
            rebuild_timing=lambda pid, interval: replace_rebuilt_timing(
                store,
                old,
                receipt,
                (sources or {}).get(symbol),
                (pricing_inputs or {}).get(symbol),
                pid,
                interval,
            ),
        )
        if completed_overlap is not None:
            from .duplicate_history import retain_selected_fragments

            retain_selected_fragments(old, receipt, completed_overlap)
        if (
            old
            and old.get("provider_split_relations")
            and (source_continued or old["boundaries"] == receipt["boundaries"])
        ):
            receipt.setdefault("provider_split_relations", old["provider_split_relations"])
        # Keep each completed projection on the retryable group until the journal
        # owns it. Only the compact handoff belongs in the published receipt.
        compact = {}
        for kind, handoff in receipt.get("assignment_handoffs", {}).items():
            if "_projection" in handoff:
                compact[kind] = handoff.copy()
                path = receipt["boundaries"][kind]["manifest"]
                documents[f"{symbol}/{path}.projection.json"] = compact[kind].pop("_projection")
                staged_projections.append(handoff)
        if compact:
            receipt = {**receipt, "assignment_handoffs": {**receipt["assignment_handoffs"], **compact}}
        updated[symbol] = {
            **overlap_marker,
            **listings[symbol],
            **occupation_storage.index_fields(receipt, index["symbols"].get(symbol)),
            **(
                {"selected_owner_repair": completed_overlap["source_decision"]}
                if completed_overlap is not None
                else {}
            ),
            **(
                {
                    price_basis_limits.TOKENS: {
                        key: item["token"] for key, item in receipt[price_basis_limits.FIELD].items()
                    }
                }
                if receipt.get(price_basis_limits.FIELD)
                else {}
            ),
            **(
                {DATED_TOKENS: {pid: item["token"] for pid, item in receipt[DATED_PRICES].items()}}
                if DATED_PRICES in receipt
                else {}
            ),
            "sha256": document_digest(receipt),
            "source_sha256": receipt["source_sha256"],
            "dependencies": receipt["dependencies"],
            "asset_ids": receipt["asset_ids"],
            "group_members": sorted(set(receipt["input_sources"]) | set(unavailable_pricing(receipt))),
            "versions": receipt["versions"],
            "computation_revision": receipt.get("computation_revision", 0),
            "correlation_policy": receipt["correlation_policy"],
            "projection": project_receipt(receipt),
        }
        if (
            old is None
            or old["boundaries"] != receipt["boundaries"]
            or old.get(DATED_PRICES) != receipt.get(DATED_PRICES)
            or old.get(price_basis_limits.FIELD) != receipt.get(price_basis_limits.FIELD)
            or old.get(historical_labels.FIELD) != receipt.get(historical_labels.FIELD)
        ):
            export_input_changes[symbol] = updated[symbol]["sha256"]
        if index["symbols"].get(symbol, {}).get("sha256") != updated[symbol]["sha256"]:
            documents[f"{symbol}/lineage.manifest.json"] = receipt
    # Published generation references already identify changed JSON; do not reopen
    # old payloads to repeat that comparison. Installation remains idempotent.
    journal = {
        "schema_version": VERSION,
        "boundary": "alpaca_lineage_transaction",
        **overlap_marker,
        "correlation_policy": frozen_policy,
        **({"prepared_policy_provenance": prepared_policy} if prepared_policy is not None else {}),
        "documents": documents,
        "retire": retire,
        "index_updates": updated,
        "sources": {symbol: receipt["source_sha256"] for symbol, receipt in receipts.items()},
        "unavailable_pricing": sorted(
            {name for receipt in receipts.values() for name in unavailable_pricing(receipt)}
        ),
        "export_input_changes": export_input_changes,
    }
    if (
        projection_only
        or source_envelope_recovery
        or membership_transfer_recovery
        or application_inventory_recovery
    ):
        journal["projection_only"] = True
    if unchanged_decision:
        # The migration owner has established rule applicability once. This
        # publication guarantee covers the exact old/new outputs, so serving
        # can retain completed checks without rediscovering that proof.
        ignored = {
            "schema_version",
            "versions",
            "correlation_policy",
            "update_obligation_id",
            "evidence_requirements",
            "unavailable_obligations",
            "assignment_handoffs",
            "assignment_handoff_kinds",
            "serving_ownership",
        }
        if source_envelope_recovery:
            ignored.update(envelope_fields)
        if (
            previous is None
            or not application_inventory_recovery
            and any(
                {k: v for k, v in receipt.items() if k not in ignored}
                != {k: v for k, v in previous[symbol].items() if k not in ignored}
                for symbol, receipt in receipts.items()
            )
        ):
            raise LineageError("unchanged decision handoff changed serving inputs")
        members = sorted(set(receipts) | set(journal["unavailable_pricing"]))
        if any(updated[name]["sha256"] != index["symbols"][name]["sha256"] for name in receipts):
            journal["serving_handoff"] = {
                "version": 1,
                "lineage_before": {
                    name: index["symbols"][name]["sha256"] if name in receipts else None for name in members
                },
                "lineage_after": {
                    name: updated[name]["sha256"] if name in receipts else None for name in members
                },
                "pricing": journal["sources"],
            }
            # Metadata projections use the same unchanged receipt inputs and,
            # for competing owners, the observation choices on each boundary.
            # The boundary generations are already unchanged. Their accepted
            # choice capability suffices; do not traverse the runs again.
            if not application_inventory_recovery and all(
                receipt.get("assignment_handoffs", {}).get(kind, {}).get("observation_choices_version")
                == previous[symbol]
                .get("assignment_handoffs", {})
                .get(kind, {})
                .get("observation_choices_version")
                for symbol, receipt in receipts.items()
                for kind in receipt["boundaries"]
            ):
                journal["serving_handoff"]["unchanged_metadata_projection_version"] = 3
    _validate_journal_policy(journal)
    staged["journal"] = journal
    _commit_publication(store, root, index, receipts, sources, notices, checks, effects)


def _commit_publication(store, root, index, receipts, sources, notices, checks, effects):
    staged = effects["publication"]
    journal = staged["journal"]
    # A retry reacquires the pricing locks. Acknowledge only the currently
    # selected notices and checks, even when every output generation is held.
    journal["notices"] = notices
    if checks is not None:
        journal["checks"] = {
            "epoch": checks["epoch"],
            "checks": {symbol: revision for symbol, revision in checks["checks"].items() if symbol in receipts},
        }
    else:
        journal.pop("checks", None)
    # Caller already owns the complete pricing group and the worker-only lock.
    with publication_lock(root, exclusive=True):
        from libs.alpaca_pricing_download.check_summary import invalidate

        if not journal.get("projection_only"):
            invalidate(store, receipts, owner="lineage")
        atomic_json(path_at(root, ".pending.json"), journal)
        # From here the durable journal alone owns any interrupted install.
        del effects["publication"]
        for handoff in staged["projections"]:
            handoff.pop("_projection", None)
        state = finish_publication(store, root, journal, receipts=receipts, sources=sources)
        index["symbols"].update(journal["index_updates"])
        index["projection_state"] = state
