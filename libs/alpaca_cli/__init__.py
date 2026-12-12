"""One explicit CLI; domain operations remain in their owning packages."""

import argparse
import csv
import json
import os
from contextlib import ExitStack, nullcontext
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urlencode

from alpaca_end_of_day import ADJUSTMENTS, ReaderBusyError
from libs.alpaca_heartbeat import (
    LifecycleReporter,
    diagnostic,
)
from libs.alpaca_pricing_download.download import parse_date, pricing_session_end
from libs.alpaca_pricing_download.http import BarsClient
from libs.alpaca_recovery_registry import DEFAULT_REGISTRY, load_labels
from libs.alpaca_security_lineage.alpaca_http import AlpacaIdentityClient
from libs.common.debug_trace import DebugTrace, enabled, event, span, trace_http, traced
from libs.common.debug_trace import progress_callback as debug_progress
from libs.common.store_lock import StoreBusyError, operation_lock
from libs.common.work_scope import UnexpectedStoreWork

from .registry_commit import commit_registry

VERSION = 60
REPOSITORY = Path(__file__).resolve().parents[2]
# CLI defaults live here; acquisition consumes the parsed store and worker count.
DEFAULT_STORE = REPOSITORY / "data_pricing"
_PRICING_REPAIRS = {
    "project-displaced-label": (
        "displaced_label",
        "project a former ticker from an indexed earlier trading occupation",
        "first selected successor trading session",
    ),
    "project-historical-label": (
        "historical_label",
        "project a former trading ticker over its observed literal price history",
        "session of the accepted historical price-basis review",
    ),
    "review-historical-split-basis": (
        "review_historical_split_basis",
        "assess a dated price basis using independently identifiable historical ticker observations",
        "session with the observed adjustment step",
    ),
    "repair-former-label-basis": (
        "former_label_basis",
        "recover a historical price basis from its original ticker across a later rename",
        "first session under the successor ticker",
    ),
    "review-untraded-split": (
        "review_untraded_split",
        "assess a carried price interval across a change of share units",
        "session with the observed split",
    ),
    "review-product-quote": (
        "product_quote",
        "review whether the selected product supplies dollar prices or NAV-relative quotes",
        "session with the observed adjustment step",
    ),
    "review-split-basis": (
        "review_split_basis",
        "assess eligibility of a published price history across a reported split",
        "session with the observed adjustment step",
    ),
    "repair-rename": (
        None,
        "acquire and publish dated prices for a rename",
        "first session under the successor ticker",
    ),
    "repair-carried-rename": (
        "carried_rename",
        "assess and publish active successor prices across a carried ticker interval",
        "first session of the selected successor range",
    ),
    "repair-same-label-basis": (
        "same_label_basis",
        "acquire a dated price basis for the opening ticker of a published series",
        "session with the observed adjustment step",
    ),
    "repair-rename-split-basis": (
        "rename_split_basis",
        "assess and publish an action-derived split basis across a dated rename",
        "first session under the successor ticker",
    ),
    "repair-split-continuity": (
        "split_continuity",
        "apply a witnessed split basis across selected price sources without downloading history",
        "first session on the successor source, selecting the latest break for a chain",
    ),
    "repair-split-timing": (
        "split_timing",
        "assess and publish a bounded split timing correction",
        "session with the observed adjustment step",
    ),
    "repair-duplicate-split": (
        "duplicate_split",
        "assess a repeated split against the recorded changes of traded share units",
        "session with a suspected duplicate split adjustment",
    ),
    "repair-retired-unit": (
        "retired_unit",
        "restore a closed unit price basis affected by a split after its terminal separation",
        "session with the post-retirement share factor",
    ),
    "repair-conversion-timing": (
        "conversion_timing",
        "assess early split adjustment against a later same-label security conversion",
        "session with the observed adjustment step",
    ),
    "repair-split-carry": (
        "split_carry",
        "assess carried split-adjusted marks between two traded sessions",
        "session with the observed adjustment step",
    ),
}


class Parser(argparse.ArgumentParser):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs, allow_abbrev=False)


def _store(parser, default=DEFAULT_STORE, *, required=False):
    parser.add_argument("--store", type=Path, default=default, required=required)


def bounded_integer(lower, upper):
    def parse(value):
        try:
            parsed = int(value)
        except ValueError as error:
            raise argparse.ArgumentTypeError("must be an integer") from error
        if not lower <= parsed <= upper:
            raise argparse.ArgumentTypeError(f"must be between {lower} and {upper}")
        return parsed

    return parse


def _dates(parser, *, start=True, pricing=False):
    if start:
        parser.add_argument("--from", dest="start", help="inclusive first session, YYYY-MM-DD")
    parser.add_argument(
        "--through",
        dest="end",
        help="inclusive cutoff date, rounded back to a completed trading session, YYYY-MM-DD"
        if pricing
        else "inclusive last date, YYYY-MM-DD",
    )


def _selection(parser, *, required=False, recovery=False):
    group = parser.add_mutually_exclusive_group(required=required)
    group.add_argument("--symbol", action="append", help="exact ticker label; repeatable")
    group.add_argument("--symbols-file", type=Path, help="headerless CSV or one label per line")
    if recovery:
        group.add_argument("--recovery-universe", action="store_true", help="all additive recovery labels")


def _workers(parser):
    parser.add_argument("--workers", type=int, choices=(1, 2, 3), default=3)


def build_parser():
    parser = Parser(
        prog="alpaca-cli-eod", description="Maintain and read Alpaca EOD pricing and dated security identities."
    )
    commands = parser.add_subparsers(dest="command", required=True, parser_class=Parser)
    update = commands.add_parser(
        "update", help="discover, register, reconcile and update the standalone universe"
    )
    _store(update)
    _dates(update, start=False, pricing=True)
    _workers(update)
    update.add_argument(
        "--debug",
        type=Path,
        metavar="FILE.jsonl",
        help="write trace and compact native stage captures to FILE.jsonl.handoffs",
    )
    update.add_argument("--plan", action="store_true", help="read-only preview; may fetch current metadata")
    windows = update.add_mutually_exclusive_group()
    windows.add_argument(
        "--exact-late-bars",
        dest="coalesce_late_bars",
        action="store_false",
        help="probe selected sessions individually for provider-window diagnostics",
    )
    windows.add_argument(
        "--coalesce-late-bars",
        dest="coalesce_late_bars",
        action="store_true",
        help="group consecutive selected sessions with the same mapping (default)",
    )
    update.set_defaults(coalesce_late_bars=True)
    update.add_argument(
        "--retry-blocked", action="store_true", help="retry explicit rejections and access denials"
    )
    status = commands.add_parser("status", help="inspect compact local coverage and pending work")
    _store(status)
    for name in ("resolve", "read"):
        p = commands.add_parser(
            name,
            help="read published standalone identities"
            if name == "resolve"
            else "read resolved standalone pricing",
        )
        _store(p)
        p.add_argument("--symbol", required=True)
        p.add_argument("--wait", action="store_true")
        p.set_defaults(
            resolve=name == "resolve",
            public_id=None,
            adjustments=None,
            all_types=False,
            start=None,
            end=None,
            format="json",
        )
        if name == "read":
            p.add_argument("--public-id")
            g = p.add_mutually_exclusive_group()
            g.add_argument("--adjustment", dest="adjustments", choices=ADJUSTMENTS, nargs="+", action="extend")
            g.add_argument("--all-adjustments", dest="all_types", action="store_true")
            _dates(p)
            p.add_argument("--format", choices=("json", "csv"), default="json")
    audit = commands.add_parser("audit", help="check a published export offline").add_subparsers(
        dest="operation", required=True, parser_class=Parser
    )
    p = audit.add_parser("bloodhound", help="check a Bloodhound Parquet file against its conversion report")
    p.add_argument(
        "--parquet", type=Path, required=True, help="completed Parquet export with adjacent .report.json"
    )
    p.add_argument("--output", type=Path, help="new audit directory (default: <parquet>.audit)")
    p.add_argument("--threads", type=bounded_integer(1, 64), default=4, help="DuckDB workers (default: 4)")
    p.add_argument(
        "--series-id", type=bounded_integer(1, 2**63 - 1), help="include ticker-change details for this series"
    )
    export = commands.add_parser("export").add_subparsers(dest="operation", required=True, parser_class=Parser)
    p = export.add_parser("csv", help="export online public identities with distinct adjustment columns")
    _store(p)
    _dates(p)
    p.add_argument("--output", type=Path, default=REPOSITORY / "exports" / "csv")
    p.add_argument("--public-id", action="append", help="online public identity; repeatable; default all")
    p.add_argument(
        "--workers", type=int, choices=(1, 2, 3, 4), default=2, help="in-memory CSV encoding workers; default 2"
    )
    p.add_argument(
        "--memory-mib",
        type=bounded_integer(1, 5120),
        help="pending output budget; default half available RAM, minimum 1024 and maximum 5120 MiB",
    )
    p.add_argument(
        "--plan", action="store_true", help="offline catalogue scope preview; no payload reads or writes"
    )
    p = export.add_parser("metadata", help="export online security metadata keyed by public ID")
    _store(p)
    p.add_argument("--output", type=Path, help="new run directory (default: exports/metadata/<UTC timestamp>)")
    selection = p.add_mutually_exclusive_group()
    selection.add_argument("--public-id", action="append", help="select an online public ID (repeatable)")
    selection.add_argument(
        "--symbol", action="append", help="select every online match for a ticker (repeatable)"
    )
    selection.add_argument("--csv-manifest", type=Path, help="pair with a completed per-identity CSV manifest")
    selection.add_argument(
        "--bloodhound-report", type=Path, help="pair with a native Bloodhound conversion report"
    )
    p.add_argument(
        "--catalogue-only", action="store_true", help="export catalogue fields without lineage enrichment"
    )
    p.add_argument(
        "--plan", action="store_true", help="preview selection without opening receipts or writing output"
    )
    for name, help_text in (
        ("bloodhound", "export online catalogue histories directly to Bloodhound Parquet"),
        ("eod_stream", "export date-ordered Bloodhound events to gzip JSON Lines"),
    ):
        p = export.add_parser(name, help=help_text)
        _store(p)
        _dates(p)
        p.add_argument(
            "--output",
            required=name == "bloodhound",
            type=Path,
            help="output file"
            if name == "bloodhound"
            else "output file (default: a UTC run under exports/eod_stream/)",
        )
        p.add_argument("--symbol", action="append")
        p.add_argument("--public-id", action="append")
        if name == "bloodhound":
            p.add_argument("--wait", action="store_true")
        p.add_argument("--memory-mib", type=bounded_integer(256, 8192), default=8192)
        p.add_argument("--cache-mib", type=bounded_integer(0, 6144), default=2048)
        if name == "bloodhound":
            p.add_argument("--include-all-passed", action="store_true")
        p.add_argument("--replace", action="store_true")
    pricing = commands.add_parser("pricing").add_subparsers(dest="operation", required=True, parser_class=Parser)
    for operation, (_, help_text, session_help) in _PRICING_REPAIRS.items():
        repair = pricing.add_parser(operation, help=help_text)
        _store(repair)
        repair.add_argument(
            "--public-id",
            required=True,
            action="append",
            help="online public ID; repeat with a corresponding session",
        )
        repair.add_argument("--session", required=True, action="append", help=session_help + ", YYYY-MM-DD")
        if operation in ("repair-split-carry", "review-untraded-split"):
            repair.add_argument(
                "--from", dest="carry_first", required=True, action="append", help="preceding traded session"
            )
            repair.add_argument(
                "--through",
                dest="carry_last",
                required=True,
                action="append",
                help="resumed traded session or last stored session for review-untraded-split",
            )
    for name in ("acquire", "check", "refresh"):
        p = pricing.add_parser(name)
        _store(p, required=name == "acquire")
        _selection(p, required=name == "acquire", recovery=name == "acquire")
        if name == "acquire":
            p.add_argument(
                "--debug", type=Path, metavar="FILE.jsonl", help="write compact execution trace to a new file"
            )
            _dates(p, pricing=True)
            _workers(p)
        if name == "check":
            p.add_argument("--batch-size", type=int, default=4000)
    lineage = commands.add_parser("lineage").add_subparsers(dest="operation", required=True, parser_class=Parser)
    p = lineage.add_parser(
        "backfill-listings", help="recover dated SIP listing evidence over published ticker ranges"
    )
    _store(p)
    subset = p.add_mutually_exclusive_group(required=True)
    subset.add_argument(
        "--symbol", action="append", help="select complete online groups by dated ticker or source label"
    )
    subset.add_argument("--public-id", action="append")
    subset.add_argument("--all-published", action="store_true", help="all published online trading ranges")
    mode = p.add_mutually_exclusive_group(required=True)
    mode.add_argument("--plan", action="store_true", help="read selectors only")
    mode.add_argument(
        "--publish-staged",
        action="store_true",
        help="publish only whole groups whose selected assessments are already staged",
    )
    mode.add_argument("--stage-auctions", action="store_true", help="stage only missing native auction screens")
    mode.add_argument("--dry-run", action="store_true", help="acquire and retain evidence without publishing")
    mode.add_argument(
        "--apply", action="store_true", help="complete missing evidence and publish selected lineage"
    )
    p.add_argument("--workers", type=bounded_integer(1, 12), default=4)
    p.add_argument(
        "--limit", type=bounded_integer(1, 100000), help="maximum groups awaiting publication, in stable order"
    )
    for name in (
        "update",
        "refresh",
        "rebuild",
        "recover",
        "prepare-recovery",
        "inspect",
        "migrate-index",
        "migrate-policy",
        "migrate-assignments",
        "repair-overlap",
        "repair-occupation",
    ):
        p = lineage.add_parser(name)
        _store(p)
        if name == "recover":
            p.add_argument("--selection", type=Path, required=True)
            p.add_argument("--plan", action="store_true")
            p.add_argument("--debug", type=Path, metavar="FILE.jsonl")
        elif name == "prepare-recovery":
            p.add_argument("--symbol", required=True, help="one source in a published complete group")
            p.add_argument(
                "--output", type=Path, required=True, help="review packet outside the production store"
            )
            p.add_argument(
                "--observe-market-evidence",
                action="store_true",
                help="observe missing dated trades and literal endpoints selected by the canonical rules",
            )
        elif name == "rebuild":
            p.add_argument("--all-published", action="store_true", required=True)
            p.add_argument("--plan", action="store_true")
            p.add_argument("--debug", type=Path, metavar="FILE.jsonl")
        elif name in {"update", "refresh"}:
            p.add_argument(
                "--debug", type=Path, metavar="FILE.jsonl", help="write compact execution trace to a new file"
            )
            _selection(p)
            _dates(p, start=False, pricing=True)
            p.add_argument("--no-pricing-acquisition", action="store_true")
            p.add_argument("--retry-blocked", action="store_true", help="retry blocked work in selected groups")
        elif name == "repair-occupation":
            p.add_argument("--public-id", required=True, help="one published owner with suspected ticker reuse")
        elif name == "repair-overlap":
            p.add_argument("--group-key", required=True, help="one published serving group locator")
        elif name == "inspect":
            p.add_argument("--symbol", required=True)
        elif name == "migrate-index":
            p.add_argument("--batch-size", type=int, default=128)
        elif name == "migrate-assignments":
            p.add_argument("--limit", type=bounded_integer(1, 10000), default=128)
            group = p.add_mutually_exclusive_group(required=True)
            group.add_argument("--symbol", action="append")
            group.add_argument("--symbols-file", type=Path)
            group.add_argument("--all-published", action="store_true")
    universe = commands.add_parser("universe").add_subparsers(
        dest="operation", required=True, parser_class=Parser
    )
    for name in ("reconcile", "rebuild"):
        p = universe.add_parser(name)
        _store(p)
        if name == "reconcile":
            _dates(p, start=False, pricing=True)
    summary = commands.add_parser("summary").add_subparsers(dest="operation", required=True, parser_class=Parser)
    _store(summary.add_parser("rebuild"))
    catalogue = commands.add_parser(
        "catalogue", help="published serving catalogue over the standalone store"
    ).add_subparsers(dest="operation", required=True, parser_class=Parser)
    prepare = catalogue.add_parser(
        "prepare-metadata", help="publish missing identity metadata from selected lineage receipts"
    )
    _store(prepare)
    prepare.add_argument(
        "--plan", action="store_true", help="read only compact selectors and report missing work"
    )
    scope = prepare.add_mutually_exclusive_group()
    scope.add_argument("--symbol", action="append")
    scope.add_argument("--public-id", action="append")
    for name in ("bootstrap", "rebuild", "update", "status", "list", "search", "resolve", "read", "export"):
        p = catalogue.add_parser(name)
        _store(p)
        if name in {"bootstrap", "rebuild", "update"}:
            p.add_argument("--plan", action="store_true", help="offline scope preview; no writes or recovery")
        if name == "search":
            p.add_argument("query")
            p.add_argument("--limit", type=bounded_integer(1, 100000))
        if name == "resolve":
            p.add_argument("--symbol", required=True)
            p.add_argument("--on")
        if name in {"read", "export"}:
            _dates(p)
            p.add_argument("--wait", action="store_true")
            if name == "read":
                p.add_argument("--public-id", required=True)
                p.add_argument("--adjustment", choices=ADJUSTMENTS, default="raw")
            else:
                p.add_argument("--output", required=True, help="CSV destination or '-' for stdout")
    return parser


def symbols(args):
    from libs.alpaca_pricing_download.contract import symbol_label

    if getattr(args, "recovery_universe", False):
        return list(load_labels())
    if getattr(args, "symbols_file", None):
        with args.symbols_file.open(encoding="utf-8-sig", newline="") as stream:
            values = [v for row in csv.reader(stream, strict=True) for v in row if v.strip()]
    else:
        values = getattr(args, "symbol", None)
    if values is None:
        return None
    if not values:
        raise ValueError("symbol selection is empty")
    return list(dict.fromkeys(symbol_label(value) for value in values))


def end_exclusive(value):
    return pricing_session_end(value).date().isoformat()


def _pricing_end(args):
    end = end_exclusive(args.end)
    args.pricing_cutoff = {
        "requested_through": args.end,
        "pricing_through_session": (parse_date(end) - timedelta(days=1)).isoformat(),
        "end_exclusive": end,
    }
    diagnostic(
        getattr(args, "_lifecycle", None),
        "pricing cutoff: " + json.dumps(args.pricing_cutoff, separators=(",", ":")),
    )
    return end


def clients():
    key, secret = os.environ.get("ALPACA_API_KEY_ID", ""), os.environ.get("ALPACA_API_SECRET_KEY", "")
    if not key or not secret:
        raise ValueError("ALPACA_API_KEY_ID and ALPACA_API_SECRET_KEY are required")
    pricing, identity = BarsClient(key, secret), AlpacaIdentityClient(key, secret)
    # Wrap the provider boundary, never serialize URLs, headers or credentials.
    if enabled():
        from libs.alpaca_data_api_solver import BAR_URL

        pricing._get = traced("pricing_http")(
            trace_http(pricing._get, lambda params: BAR_URL + "?" + urlencode(params), pricing)
        )
        pricing.limiter.acquire = traced("pricing_rate_wait")(pricing.limiter.acquire)
        identity.request_json = traced("metadata_http")(
            trace_http(identity.request_json, lambda url, **kwargs: url, identity)
        )
    return pricing, identity


def _store_operation_mode(args):
    """Classify the complete command before any store or provider work begins."""
    # Keep the outer store gate ahead of owner locks and provider side effects.
    # Read-only selection/status must not acquire write authority by silently
    # repairing missing controls or bootstrapping a store.
    command, operation = args.command, getattr(args, "operation", None)
    if command == "export" and operation == "csv" and not args.plan:
        return "shared"
    writes = (
        (command == "update" and not args.plan)
        or (command == "pricing" and (operation in {"acquire", "refresh"} or operation in _PRICING_REPAIRS))
        or (
            command == "lineage"
            and operation
            in {
                "update",
                "refresh",
                "rebuild",
                "recover",
                "migrate-index",
                "migrate-policy",
                "migrate-assignments",
                "repair-overlap",
                "repair-occupation",
            }
            and not getattr(args, "plan", False)
        )
        or (command == "universe" and operation in {"reconcile", "rebuild"})
        or (command == "summary" and operation == "rebuild")
        or (
            command == "catalogue"
            and operation in {"bootstrap", "rebuild", "update", "prepare-metadata"}
            and not args.plan
        )
    )
    if not writes:
        return None
    return "exclusive"


def _store_operation(args):
    """Take the one outer store gate for commands that export or write."""
    mode = _store_operation_mode(args)
    if mode is None:
        return nullcontext()

    def on_wait():
        message = "Waiting for the store lock; press Ctrl-C to cancel."
        reporter = getattr(args, "_lifecycle", None)
        if reporter is not None:
            reporter.update("WAIT", message=message, context={"estimated_remaining_seconds": "TBD"})
            reporter.diagnostic(message)
        event("store_lock_waiting")

    return operation_lock(
        args.store,
        exclusive=mode == "exclusive",
        wait=mode == "exclusive",
        on_wait=on_wait if mode == "exclusive" else None,
    )


@traced("dispatch")
def dispatch(args):
    # CLI dispatch delegates to domain owners. DO NOT add receipt/payload audits
    # or independent work selection here; accepted handoffs belong to those owners.
    if getattr(args, "event_supplements", None):
        raise ValueError("CLI event supplements are not supported; research fact injection is inadmissible")
    from .command_progress import count_callback, progress_callback
    from .update_eta import UpdateEstimate, measured_request

    reporter = getattr(args, "_lifecycle", None)
    command, operation = args.command, getattr(args, "operation", None)
    estimate = UpdateEstimate() if reporter is not None and command == "update" and not args.plan else None
    reported_progress = progress_callback(reporter, estimate=estimate)
    progress = debug_progress(reported_progress)
    if command in {"read", "resolve"}:
        from alpaca_end_of_day.standalone_cli import run_arguments

        return run_arguments(args)
    if command == "audit":
        try:
            from libs.alpaca_bloodhound_export.audit import audit
        except ImportError as error:
            raise ValueError(f"install requirements-bloodhound-audit.txt with Python 3.11: {error}") from error
        return audit(
            args.parquet,
            args.output or args.parquet.with_name(args.parquet.name + ".audit"),
            threads=args.threads,
            series_id=args.series_id,
            progress=lambda message: diagnostic(reporter, message),
        )
    if command == "export":
        if operation == "metadata":
            from alpaca_end_of_day import DataLibrary

            options = {
                "public_ids": args.public_id,
                "symbols": args.symbol,
                "csv_manifest": args.csv_manifest,
                "bloodhound_report": args.bloodhound_report,
                "catalogue_only": args.catalogue_only,
            }
            data = DataLibrary(store=args.store)
            if args.plan:
                return data.plan_metadata_export(**options)
            destination = args.output or REPOSITORY / "exports" / "metadata" / datetime.now(
                timezone.utc
            ).strftime("%Y%m%dT%H%M%S.%fZ")
            return data.write_metadata_export(destination, **options, progress=reported_progress)
        if operation == "csv":
            from alpaca_end_of_day import DataLibrary

            from .csv_progress import hold_plan, progress_callback

            reporter = getattr(args, "_lifecycle", None)
            if reporter is not None:
                reporter.update("CATALOGUE")
            data = DataLibrary(store=args.store)
            options = {
                "public_ids": args.public_id,
                "start": args.start,
                "end": args.end,
                "workers": args.workers,
                "memory_bytes": None if args.memory_mib is None else args.memory_mib * 1024**2,
            }
            if reporter is not None:
                reporter.update("PLAN")
            if args.plan:
                result = data.plan_csv_export(**options)
                hold_plan(reporter, result)
                return result
            return data.write_csv_export(args.output, **options, progress=progress_callback(reporter))
        if operation == "eod_stream":
            try:
                from bloodhound_app.eod_stream import export
            except ImportError as error:
                raise ValueError(f"install requirements-bloodhound.txt with Python 3.11: {error}") from error

            try:
                return export(
                    args.store,
                    args.output,
                    start=args.start,
                    end=args.end,
                    public_ids=args.public_id,
                    symbols=args.symbol,
                    cache_mib=args.cache_mib,
                    memory_mib=args.memory_mib,
                    replace=args.replace,
                    progress=lambda message: diagnostic(reporter, message),
                )
            except MemoryError as error:
                raise ValueError(str(error)) from error
        from libs.alpaca_bloodhound_export.command_line import run_arguments

        return run_arguments(args)
    if command == "status":
        from libs.alpaca_lineage_build.status import inspect_status

        return inspect_status(args.store)
    if command == "summary":
        from libs.alpaca_lineage_build.check_summary import rebuild

        return rebuild(
            args.store,
            progress=count_callback(reporter, "summary", "symbols"),
        )
    if command == "universe":
        from libs.alpaca_lineage_build.universe_update import rebuild_universe, reconcile_universe

        if operation == "rebuild":
            return rebuild_universe(args.store)
        end = _pricing_end(args)
        _, identity = clients()
        return reconcile_universe(args.store, end, identity_client=identity)
    if command == "lineage":
        if operation == "backfill-listings":
            from libs.alpaca_lineage_build.listing_backfill import run

            return run(
                args.store,
                symbols=args.symbol,
                public_ids=args.public_id,
                all_published=args.all_published,
                plan=args.plan,
                apply=args.apply,
                stage_auctions=args.stage_auctions,
                publish_staged=args.publish_staged,
                workers=args.workers,
                limit=args.limit,
                client_factory=lambda: clients()[1],
                progress=(
                    lambda unit, done, total, pages: reported_progress(
                        "lineage_backfill", {"unit": unit, "done": done, "total": total, "page_requests": pages}
                    )
                )
                if reported_progress
                else None,
            )
        if operation == "prepare-recovery":
            from libs.alpaca_lineage_build.candidate_preparation import prepare

            return prepare(
                args.store,
                args.symbol,
                args.output,
                market_clients=clients if args.observe_market_evidence else None,
            )
        if operation == "repair-occupation":
            from libs.alpaca_lineage_build.occupation_repair import reconcile

            return reconcile(args.store, args.public_id, clients)
        if operation == "repair-overlap":
            from libs.alpaca_lineage_build.duplicate_repair import reconcile

            return reconcile(args.store, args.group_key)
        if operation == "recover":
            from libs.alpaca_lineage_build.retained_recovery import recover

            return recover(args.store, args.selection, plan=args.plan, progress=progress)
        if operation == "rebuild":
            from libs.alpaca_lineage_build.rebuild import rebuild

            return rebuild(args.store, all_published=args.all_published, plan=args.plan, progress=progress)
        if operation == "migrate-assignments":
            from libs.alpaca_lineage_build.assignment_migration import migrate

            return migrate(
                args.store,
                symbols(args),
                all_published=args.all_published,
                limit=args.limit,
                progress=count_callback(reporter, "assignment_migration", "groups"),
            )
        if operation == "migrate-policy":
            from libs.alpaca_lineage_build.migration import migrate_correlation_policy

            return migrate_correlation_policy(
                args.store,
                progress=count_callback(reporter, "policy_migration", "groups"),
            )
        if operation == "migrate-index":
            from libs.alpaca_lineage_build.projection import migrate_index

            return migrate_index(
                args.store,
                batch_size=args.batch_size,
                progress=count_callback(reporter, "index_migration", "receipts"),
            )
        if operation == "inspect":
            from libs.alpaca_lineage_build.evidence import output_evidence

            return output_evidence(args.store, args.symbol, offline=True)
        end = _pricing_end(args)
        selected_symbols = symbols(args)
        if args.retry_blocked and not selected_symbols:
            raise ValueError("lineage --retry-blocked requires an explicit symbol selection")
        pricing, identity = clients()
        from libs.alpaca_lineage_build.pipeline import run_lineage
        from libs.alpaca_lineage_build.registration import standalone_registration

        with standalone_registration(
            args.store,
            end,
            registry=DEFAULT_REGISTRY,
            **({"retry_blocked": True} if args.retry_blocked else {}),
        ) as (register, policy):
            result = run_lineage(
                args.store,
                selected_symbols,
                identity_client=identity,
                pricing_client=None if args.no_pricing_acquisition else pricing,
                refresh=operation == "refresh",
                acknowledge_published_dependencies=operation == "update",
                end_date=end,
                register_discoveries=register,
                work_policy=policy,
                progress=progress,
                on_pricing=progress,
            )
        selected = {
            symbol
            for item in result["results"]
            for symbol in [item["symbol"], *item.get("processed", []), *item.get("affected", [])]
        }
        pending = sorted(s for s in policy.pending_work if policy.graph.closure({s}) & selected)
        complete = not result["failed"] and not pending
        from libs.alpaca_serving_catalogue.producer import maintain
        from libs.alpaca_serving_catalogue.storage import path as catalogue_path

        if catalogue_path(Path(args.store)).exists():
            serving = maintain(args.store, symbols=selected, progress=progress, context=policy.context)
            return {
                **result,
                "serving_catalogue": serving,
                "pending_work": pending,
                "failed": result["failed"] + serving["failed"],
                "complete": complete and serving["complete"],
            }
        return {**result, "pending_work": pending, "complete": complete}
    if command == "update":
        end = _pricing_end(args)
        pricing, identity = clients()
        if estimate is not None and callable(getattr(pricing, "_get", None)):
            pricing._get = measured_request(pricing._get, reported_progress)
        from libs.alpaca_lineage_build.universe_update import plan_update, run_update

        if args.plan:
            return plan_update(
                args.store,
                end,
                identity_client=identity,
                retry_blocked=args.retry_blocked,
                coalesce_late_bars=args.coalesce_late_bars,
            )
        return run_update(
            args.store,
            end,
            pricing_client=pricing,
            identity_client=identity,
            workers=args.workers,
            retry_blocked=args.retry_blocked,
            coalesce_late_bars=args.coalesce_late_bars,
            progress=progress,
            debug={"enabled": True, "directory": str(Path(str(args.debug) + ".handoffs").resolve())}
            if getattr(args, "debug", None) is not None
            else {"enabled": False},
        )
    if command == "pricing":
        if operation in ("review-product-quote", "review-untraded-split"):
            from libs.alpaca_lineage_build.price_coverage_review import review

            if not args.public_id or len(args.public_id) != len(args.session):
                raise ValueError("each selected public ID requires one review session")
            pricing = clients()[0]
            bounds = (
                list(zip(args.carry_first, args.carry_last, strict=True))
                if operation == "review-untraded-split"
                else [None] * len(args.session)
            )
            selected = dict.fromkeys(zip(args.public_id, args.session, bounds, strict=True))
            results = [review(args.store, pid, day, pricing, bounds=bounds_) for pid, day, bounds_ in selected]
            return {"complete": True, "outcomes": results, "http_requests": pricing.request_count}
        if operation == "project-displaced-label":
            from libs.alpaca_lineage_build.displaced_labels import review_many

            return review_many(args.store, args.public_id, args.session, clients()[0])
        if operation == "project-historical-label":
            from libs.alpaca_lineage_build.historical_labels import review_many

            return review_many(args.store, args.public_id, args.session, clients()[0])
        if operation in ("review-split-basis", "review-historical-split-basis"):
            from libs.alpaca_lineage_build.price_basis_review import review_many

            pricing, identity = clients()
            if operation == "review-historical-split-basis":
                return review_many(
                    args.store, args.public_id, args.session, pricing, historical_identity=identity
                )
            return review_many(args.store, args.public_id, args.session, pricing)
        if operation in _PRICING_REPAIRS:
            from libs.alpaca_lineage_build.dated_price_repair import repair_many

            kind = _PRICING_REPAIRS[operation][0]
            pricing = (
                None
                if kind
                in (
                    "split_timing",
                    "split_carry",
                    "duplicate_split",
                    "conversion_timing",
                    "retired_unit",
                    "split_continuity",
                )
                else clients()[0]
            )
            kwargs = {"repair_kind": kind} if kind else {}
            if kind == "split_carry":
                kwargs["carry_windows"] = list(zip(args.carry_first, args.carry_last, strict=True))
            return repair_many(args.store, args.public_id, args.session, pricing, **kwargs)
        if operation == "acquire":
            from libs.alpaca_lineage_build.registration import standalone_registration
            from libs.alpaca_pricing_download.command_line import run_arguments

            args.request_end = _pricing_end(args)
            args.from_date, args.refresh_all = args.start, False
            args.all_symbols, args.file = args.recovery_universe, args.symbols_file
            return run_arguments(
                args,
                progress=progress,
                registration_context=lambda: standalone_registration(
                    args.store, args.request_end, registry=DEFAULT_REGISTRY
                ),
            )
        pricing, identity = clients()
        selected = symbols(args)
        if operation == "check":
            from libs.alpaca_lineage_build.comparison_routes import (
                dated_routes,
                missing_summary_route,
                selected_route_source,
            )
            from libs.alpaca_pricing_download.check_summary import assert_current, read_snapshot
            from libs.alpaca_pricing_download.live_check import verify

            snapshot = read_snapshot(args.store)
            if selected is not None:
                entries = {e["symbol"]: e for e in snapshot["entries"]}
                if set(selected) - entries.keys():
                    raise ValueError("selected symbols are absent from the eligible summary")
                snapshot = {**snapshot, "entries": [entries[s] for s in selected]}
            from libs.alpaca_lineage_build.registration import command_policy

            policy = command_policy(args.store, end_exclusive(None))
            policy.check(e["symbol"] for e in snapshot["entries"])
            result = verify(
                snapshot,
                pricing._get,
                batch_size=args.batch_size,
                progress=count_callback(reporter, "pricing_check", "symbols"),
                missing_route=missing_summary_route(Path(args.store) / "end_of_day/lineage", policy.index),
                dated_routes=dated_routes(
                    policy.index,
                    snapshot["entries"],
                    select_source=selected_route_source(args.store, work=policy.work),
                ),
            )
            assert_current(args.store, snapshot["token"])
            return result
        from libs.alpaca_lineage_build.registration import standalone_registration

        with standalone_registration(args.store, end_exclusive(None), registry=DEFAULT_REGISTRY) as (
            register,
            policy,
        ):
            if selected is None:
                from libs.alpaca_lineage_build.refresh import refresh_existing

                result = refresh_existing(
                    args.store,
                    pricing_client=pricing,
                    identity_client=identity,
                    progress=progress,
                    register_discoveries=register,
                    work_policy=policy,
                )
                if result["deferred_symbols"]:
                    result["complete"] = False
                return result
            from libs.alpaca_pricing_download.refresh import prepare_refresh, replace_prepared

            policy.check(selected)
            prepared = prepare_refresh(
                args.store,
                selected,
                correction_ids={s: policy.work.get(s, {}).get("correction_id") for s in selected},
            )
            policy.require_correction(prepared, require_check=False)
            register(selected)
            result = replace_prepared(args.store, prepared, client=pricing, progress=progress)
            policy.accept_correction_completions(result["results"])
            policy.record_results(result, stage="history_correction")
            return result
    if command == "catalogue":
        return catalogue_command(args)
    raise AssertionError("unhandled command")


def catalogue_command(args):
    from .command_progress import progress_callback

    if args.operation == "prepare-metadata":
        from libs.alpaca_serving_catalogue.metadata_projection import prepare

        return prepare(
            args.store,
            public_ids=args.public_id,
            symbols=args.symbol,
            plan=args.plan,
            progress=progress_callback(getattr(args, "_lifecycle", None)),
        )
    if args.operation in {"read", "export"}:
        from alpaca_end_of_day.catalogue_cli import run_end_of_day_reader_command

        run_end_of_day_reader_command(args, store=args.store)
        return 0
    if args.operation in {"bootstrap", "rebuild", "update", "status"}:
        from libs.alpaca_serving_catalogue.producer import maintain, preview, status

        if args.operation == "status":
            result = status(args.store)
            return {**result, "complete": result["coverage_complete"] and not result["pending_symbols"]}
        options = {"bootstrap": args.operation == "bootstrap", "rebuild": args.operation == "rebuild"}
        if args.plan:
            return preview(args.store, **options)
        return maintain(args.store, **options, progress=progress_callback(getattr(args, "_lifecycle", None)))
    from alpaca_end_of_day import DataLibrary

    data = DataLibrary(store=args.store)
    if args.operation == "search":
        values = data.search_securities(args.query, limit=args.limit)
    elif args.operation == "resolve":
        values = data.resolve_ticker(args.symbol, on=args.on)
    else:
        values = data.list_securities()
    return {"generation": data.catalog_generation(), "matches": [value.to_dict() for value in values]}


def main(argv=None):
    args = build_parser().parse_args(argv)
    from .command_progress import PHASES, hold_operation
    from .csv_progress import INITIAL_MESSAGE
    from .csv_progress import PHASES as CSV_PHASES

    csv_export = args.command == "export" and args.operation == "csv"
    command_name = " ".join(filter(None, (args.command, getattr(args, "operation", None))))
    reporter = LifecycleReporter(
        CSV_PHASES if csv_export else PHASES,
        initial_message=INITIAL_MESSAGE if csv_export else f"Starting {command_name}.",
        first_heartbeat_context={"estimated_remaining_seconds": "TBD"},
    )
    args._lifecycle = reporter
    tracing = ExitStack()
    trace = None
    command_span = {}
    trace_status, trace_code = "error", 1
    trace_closed = False

    def close_trace():
        nonlocal trace_closed
        if trace_closed:
            return
        trace_closed = True
        command_span.update(status=trace_status, exit_code=trace_code)
        event("command_outcome", status=trace_status, exit_code=trace_code)
        tracing.close()
        if trace is not None:
            trace.close(trace_status, trace_code)

    def finish(status, code, **kwargs):
        nonlocal trace_status, trace_code
        trace_status, trace_code = status, code
        # Report trace delivery failures while the stderr lifecycle is active.
        close_trace()
        reporter.finish(status, code, **kwargs)

    try:
        reporter.start()
        if getattr(args, "debug", None) is not None:
            trace = DebugTrace(args.debug, warning=lambda message: reporter.diagnostic(message, level="warning"))
            tracing.enter_context(trace.activate())
            command_span = tracing.enter_context(
                span("command", command=command_name, plan=getattr(args, "plan", False))
            )
        if not csv_export:
            hold_operation(reporter, args)
        changelog = json.loads((REPOSITORY / "resources/alpaca_cli_change_log.json").read_bytes())
        if len(changelog) != VERSION or any(
            "version" in item or not item.get("modifications") for item in changelog
        ):
            raise ValueError("CLI changelog/version mismatch")
        with span("store_operation"):
            with _store_operation(args):
                event("store_lock_acquired")
                if not csv_export:
                    hold_operation(reporter, args)
                result = dispatch(args)
        if isinstance(result, int):
            code = result
        else:
            if hasattr(args, "pricing_cutoff"):
                result = {**result, "pricing_cutoff": args.pricing_cutoff}
            with span("result_output"):
                print(json.dumps(result, separators=(",", ":"), allow_nan=False))
            completed_update = (
                args.command == "update" and not args.plan and result.get("execution_complete") is True
            )
            if completed_update and result.get("complete") is False:
                reporter.diagnostic(
                    "Update finished with warnings; required work remains outstanding. "
                    "See warnings, failures and pending_work in the result JSON.",
                    level="warning",
                )
            code = (
                0
                if completed_update
                else (
                    int(not result["processing_complete"])
                    if args.command == "status"
                    else int(
                        bool(result.get("failed") or result.get("blockers") or result.get("complete") is False)
                    )
                )
            )
        if (
            args.command == "update"
            and not args.plan
            and code == 0
            and isinstance(result, dict)
            and result.get("complete") is True
        ):
            commit_registry(REPOSITORY, DEFAULT_REGISTRY, reporter)
        finish(
            "success" if code == 0 else "error",
            code,
            error=RuntimeError(
                "CSV export did not complete" if csv_export else f"{command_name} did not complete"
            )
            if code
            else None,
        )
        trace_status, trace_code = ("success" if code == 0 else "error"), code
        return code
    except (ReaderBusyError, StoreBusyError) as error:
        trace_code = 3
        event("command_error", error_type=type(error).__name__)
        finish("error", 3, error=error)
        return 3
    except (UnexpectedStoreWork, RuntimeError, OSError, ValueError, csv.Error) as error:
        event("command_error", error_type=type(error).__name__)
        finish("error", 1, error=error)
        return 1
    except KeyboardInterrupt:
        trace_status, trace_code = "aborted", 130
        finish("aborted", 130)
        if not csv_export:
            raise
        return 130
    except SystemExit as error:
        code = error.code if type(error.code) is int else 0 if error.code is None else 1
        trace_status, trace_code = ("success" if code == 0 else "aborted"), code
        if error.code is not None and type(error.code) is not int:
            reporter.diagnostic(str(error.code), level="error")
        finish("success" if code == 0 else "aborted", code)
        raise
    except Exception as error:
        event("command_error", error_type=type(error).__name__)
        finish("error", 1, error=error)
        if not csv_export:
            raise
        return 1
    finally:
        close_trace()
