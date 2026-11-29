"""Cached page interpretation and transactionally resumable CIK observations."""

import json
import re
import sqlite3
from collections import Counter, defaultdict
from pathlib import Path
from urllib.parse import parse_qsl, urlencode, urlsplit

from historical_plan import range_key
from lookup import ORIGIN, ROOT, Client, atomic_json, cache_name, completed, fetch, utc_now
from meta_plan import canonical, digest


def emit(message):
    print(message, flush=True)


def next_request(value):
    if value is None:
        return None
    if not isinstance(value, str) or not value:
        raise ValueError("malformed pagination URL")
    parts = urlsplit(value)
    if (
        parts.scheme != "https"
        or parts.netloc != "api.massive.com"
        or parts.path != "/v3/reference/tickers"
        or parts.fragment
    ):
        raise ValueError("unexpected pagination destination")
    parameters = sorted(
        (key, val) for key, val in parse_qsl(parts.query, keep_blank_values=True) if key.lower() != "apikey"
    )
    if not parameters or not all(val for _, val in parameters):
        raise ValueError("empty pagination parameters")
    return "GET " + parts.path + "?" + urlencode(parameters)


def interpret_page(record):
    page = {
        "schema": "cik.interpreted_page",
        "version": 2,
        "origin": ORIGIN,
        "request": record["request"],
        "http_status": record["http_status"],
        "retrieved_at": record.get("retrieved_at"),
        "cache_file": cache_name(record["request"]),
        "observations": [],
        "next_request": None,
        "error": None,
    }
    if record["http_status"] != 200:
        page["error"] = "HTTP request did not return 200"
        return page
    try:
        body = json.loads(record["body"])
        rows = body.get("results") if isinstance(body, dict) else None
        if not isinstance(rows, list) or not all(
            isinstance(row, dict) and isinstance(row.get("ticker"), str) and row["ticker"] for row in rows
        ):
            raise ValueError("invalid ticker-list response")
        page["ordered_tickers"] = all(left["ticker"] <= right["ticker"] for left, right in zip(rows, rows[1:]))
        page["first_ticker"] = rows[0]["ticker"] if rows else None
        page["last_ticker"] = rows[-1]["ticker"] if rows else None
        page["next_request"] = next_request(body.get("next_url"))
        if page["next_request"] == page["request"]:
            raise ValueError("pagination points to the same request")
        grouped = defaultdict(list)
        for row in rows:
            grouped[row["ticker"]].append(row)
        for ticker, matches in sorted(grouped.items()):
            ciks = sorted(
                {
                    row["cik"].zfill(10)
                    for row in matches
                    if row.get("active") is True
                    and isinstance(row.get("cik"), str)
                    and re.fullmatch(r"[0-9]{1,10}", row["cik"])
                }
            )
            page["observations"].append(
                {
                    "ticker": ticker,
                    "cik": ciks[0] if len(ciks) == 1 else None,
                    "cik_candidates": ciks,
                    "provider_matches": matches,
                    "disposition": "cik_found"
                    if len(ciks) == 1
                    else "ambiguous_cik"
                    if ciks
                    else "matched_without_cik",
                }
            )
        page["returned_records"] = len(rows)
    except (ValueError, TypeError, KeyError) as error:
        page["error"] = str(error)
    return page


class Pages:
    def __init__(self, client, root=ROOT):
        self.client, self.root = client, Path(root)
        self.accepted = {}
        self.receipt_hits = 0

    def get(self, request):
        if request in self.accepted:
            self.receipt_hits += 1
            return self.accepted[request]
        path = self.root / "result_cache" / cache_name(request)
        try:
            page = json.loads(path.read_text())
        except FileNotFoundError:
            page = None
        if page is not None:
            if (
                page.get("schema") != "cik.interpreted_page"
                or page.get("version") not in {1, 2}
                or page.get("origin") != ORIGIN
                or page.get("request") != request
            ):
                raise ValueError("incompatible interpreted-page cache: " + path.name)
            self.receipt_hits += 1
        else:
            record, _ = self.client.get(request)
            page = interpret_page(record)
            if record["http_status"] is not None and completed(record["http_status"]):
                atomic_json(path, page)
            else:
                return page
        self.accepted[request] = page
        return page


class State:
    def __init__(self, output, plan_id):
        self.output = Path(output)
        self.output.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(self.output / "state.sqlite3")
        # NORMAL is weaker than SQLite's default FULL. Process interruption is
        # covered by transactions; no explicit fsync or power-loss guarantee.
        self.db.execute("PRAGMA synchronous=NORMAL")
        version = self.db.execute("PRAGMA user_version").fetchone()[0]
        if version == 0:
            with self.db:
                self.db.execute("BEGIN")
                for statement in (
                    "CREATE TABLE metadata(key TEXT PRIMARY KEY, value TEXT NOT NULL)",
                    "CREATE TABLE observations(range_id TEXT PRIMARY KEY, result TEXT NOT NULL)",
                    "CREATE TABLE batches(batch_id TEXT PRIMARY KEY, next_request TEXT, complete INTEGER NOT NULL)",
                    "CREATE TABLE pages(batch_id TEXT NOT NULL, request TEXT NOT NULL, PRIMARY KEY(batch_id,request))",
                    "CREATE TABLE imports(path TEXT PRIMARY KEY)",
                    "CREATE TABLE attempts(id INTEGER PRIMARY KEY, request TEXT NOT NULL, started TEXT NOT NULL, status INTEGER, error TEXT)",
                    "PRAGMA user_version=1",
                ):
                    self.db.execute(statement)
                self.db.execute("INSERT INTO metadata VALUES('plan_id',?)", (plan_id,))
        elif version != 1:
            self.db.close()
            raise ValueError("incompatible run database")
        metadata = dict(self.db.execute("SELECT key,value FROM metadata"))
        if metadata.get("plan_id") != plan_id:
            self.db.close()
            raise ValueError("run database belongs to a different plan")
        self.saved_summary = json.loads(metadata["summary"]) if "summary" in metadata else None
        if self.saved_summary and self.saved_summary["complete"]:
            return
        self.restore_progress(metadata)

    def restore_progress(self, metadata=None):
        """Owning recovery after an interrupted commit/memory handoff only."""
        if metadata is None:
            metadata = dict(self.db.execute("SELECT key,value FROM metadata"))
        self.done = {row[0] for row in self.db.execute("SELECT range_id FROM observations")}
        self.progress = {
            row[0]: {"next_request": row[1], "complete": bool(row[2])}
            for row in self.db.execute("SELECT batch_id,next_request,complete FROM batches")
        }
        self.seen = set(self.db.execute("SELECT batch_id,request FROM pages"))
        self.imported = {row[0] for row in self.db.execute("SELECT path FROM imports")}
        self.counts = Counter(json.loads(metadata.get("counts", "{}")))
        self.continuations = {
            key.removeprefix("continuation:"): json.loads(value)
            for key, value in metadata.items()
            if key.startswith("continuation:")
        }

    def close(self):
        self.db.close()

    def tracked_transport(self, request, key):
        with self.db:
            attempt = self.db.execute(
                "INSERT INTO attempts(request,started) VALUES(?,?)", (request, utc_now())
            ).lastrowid
        try:
            record = fetch(request, key)
        except BaseException as error:
            with self.db:
                self.db.execute("UPDATE attempts SET error=? WHERE id=?", (type(error).__name__, attempt))
            raise
        with self.db:
            self.db.execute("UPDATE attempts SET status=? WHERE id=?", (record["http_status"], attempt))
        return record

    def commit(self, additions=(), **kwargs):
        try:
            self._commit(additions, **kwargs)
        except BaseException:
            # A signal can arrive after COMMIT but before the held view refreshes.
            # Restore this run's completed transaction, never upstream inputs.
            self.restore_progress()
            raise

    def _commit(
        self,
        additions=(),
        *,
        batch_id=None,
        request=None,
        following=None,
        complete=False,
        imported=None,
        continuation=None,
    ):
        fresh = [(identifier, result) for identifier, result in additions if identifier not in self.done]
        counts = self.counts.copy()
        counts.update(result["disposition"] for _, result in fresh)
        with self.db:
            self.db.executemany(
                "INSERT INTO observations VALUES(?,?)",
                [(identifier, canonical(result)) for identifier, result in fresh],
            )
            self.db.execute("INSERT OR REPLACE INTO metadata VALUES('counts',?)", (canonical(dict(counts)),))
            if batch_id is not None:
                self.db.execute(
                    "INSERT OR REPLACE INTO batches VALUES(?,?,?)", (batch_id, following, int(complete))
                )
                key = "continuation:" + batch_id
                if continuation is None:
                    self.db.execute("DELETE FROM metadata WHERE key=?", (key,))
                else:
                    self.db.execute(
                        "INSERT OR REPLACE INTO metadata VALUES(?,?)", (key, canonical(continuation))
                    )
            if request is not None:
                self.db.execute("INSERT INTO pages VALUES(?,?)", (batch_id, request))
            if imported is not None:
                self.db.execute("INSERT INTO imports VALUES(?)", (imported,))
        self.done.update(identifier for identifier, _ in fresh)
        self.counts = counts
        if batch_id is not None:
            self.progress[batch_id] = {"next_request": following, "complete": complete}
            if continuation is None:
                self.continuations.pop(batch_id, None)
            else:
                self.continuations[batch_id] = continuation
        if request is not None:
            self.seen.add((batch_id, request))
        if imported is not None:
            self.imported.add(imported)


def import_report(path, plan, state):
    path = str(Path(path).resolve())
    if path in state.imported:
        return 0
    report = json.loads(Path(path).read_text())
    if (
        report.get("schema_version") != 1
        or report.get("kind") != "historical_batch_trial"
        or report.get("catalogue_generation") != plan["catalogue_generation"]
        or report.get("http_status") != 200
        or not report.get("valid_results")
        or not report.get("query_date")
    ):
        raise ValueError("inapplicable historical observation report")
    scope = {digest(range_key(row)) for row in report["securities"]}
    results = {row["ticker"]: row for row in report["results"]}
    additions = []
    for row in plan["ranges"]:
        if row["range_id"] in state.done or row["range_id"] not in scope:
            continue
        result = results.get(row["ticker"])
        if (
            result is None
            or not row["eligible_first_session"] <= report["query_date"] <= row["eligible_last_session"]
            or (not result["provider_matches"] and report["next_page_available"])
        ):
            continue
        disposition = (
            "cik_found"
            if result["cik"] is not None
            else "ticker_not_returned"
            if not result["provider_matches"]
            else "ambiguous_cik"
            if len(result["cik_candidates"]) > 1
            else "matched_without_cik"
        )
        additions.append(
            (
                row["range_id"],
                {
                    **result,
                    "disposition": disposition,
                    "query_date": report["query_date"],
                    "request": report["request"],
                    "cache_file": report["cache_file"],
                    "source_report": path,
                    "retrieved_at": report["retrieved_at"],
                },
            )
        )
    state.commit(additions, imported=path)
    return len(additions)


def execute(
    handoff, *, root=ROOT, imported_reports=(), client_factory=None, on_progress=emit, after_commit=None
):
    root = Path(root)
    plan, plan_id = handoff["plan"], handoff["plan_id"]
    output = root / "runs" / ("meta_" + plan_id)
    state = State(output, plan_id)
    if state.saved_summary and state.saved_summary["complete"]:
        summary = {
            **state.saved_summary,
            "network_requests_this_run": 0,
            "http_cache_hits_this_run": 0,
            "interpreted_cache_hits_this_run": 0,
            "imported_ranges_this_run": 0,
            "rate_limits_this_run": 0,
            "completed_run_reused": True,
            "interrupted": False,
            "failure": None,
        }
        state.close()
        return summary, output
    client = pages = None
    by_ticker = defaultdict(list)
    for row in plan["ranges"]:
        by_ticker[row["ticker"]].append(row)
    failure = None
    interrupted = False
    imported = 0
    try:
        for path in imported_reports:
            imported += import_report(path, plan, state)
        for batch in plan["batches"]:
            identifiers = set(batch["range_ids"])
            if identifiers <= state.done:
                continue
            progress = state.progress.get(batch["batch_id"])
            request = progress["next_request"] if progress else batch["request"]
            while request:
                if (batch["batch_id"], request) in state.seen:
                    raise ValueError("repeated pagination cursor")
                if pages is None:
                    client = (
                        client_factory(state)
                        if client_factory
                        else Client(root, rpm=5, transport=state.tracked_transport)
                    )
                    pages = Pages(client, root)
                page = pages.get(request)
                if page["error"]:
                    failure = {
                        "batch": batch["number"],
                        "request": request,
                        "http_status": page["http_status"],
                        "message": page["error"],
                    }
                    break
                additions = {}
                for observation in page["observations"]:
                    for row in by_ticker.get(observation["ticker"], ()):
                        identifier = row["range_id"]
                        if identifier in state.done:
                            continue
                        if row["eligible_first_session"] <= batch["query_date"] <= row["eligible_last_session"]:
                            additions[identifier] = {
                                **observation,
                                "query_date": batch["query_date"],
                                "request": request,
                                "cache_file": page["cache_file"],
                                "retrieved_at": page["retrieved_at"],
                            }
                pending = identifiers - state.done - additions.keys()
                following = page["next_request"]
                if following is None:
                    targets = {row["range_id"]: row for ticker in batch["tickers"] for row in by_ticker[ticker]}
                    for identifier in pending:
                        additions[identifier] = {
                            "ticker": targets[identifier]["ticker"],
                            "cik": None,
                            "cik_candidates": [],
                            "provider_matches": [],
                            "disposition": "ticker_not_returned",
                            "query_date": batch["query_date"],
                            "request": batch["request"],
                            "cache_file": page["cache_file"],
                            "retrieved_at": page["retrieved_at"],
                        }
                    pending = set()
                complete = not pending
                state.commit(
                    additions.items(),
                    batch_id=batch["batch_id"],
                    request=request,
                    following=None if complete else following,
                    complete=complete,
                )
                if after_commit:
                    after_commit(state, batch, page)
                on_progress(
                    json.dumps(
                        {
                            "event": "progress",
                            "batch": batch["number"],
                            "batches": len(plan["batches"]),
                            "completed_ranges": len(state.done),
                            "total_ranges": len(plan["ranges"]),
                            "counts": dict(state.counts),
                            "network_requests_this_run": client.network_requests,
                            "http_cache_hits": client.cache_hits,
                            "interpreted_cache_hits": pages.receipt_hits,
                            "pagination_required": not complete and following is not None,
                        }
                    )
                )
                request = None if complete else following
            if failure:
                break
    except KeyboardInterrupt:
        interrupted = True
    except (OSError, ValueError, KeyError, TypeError, sqlite3.Error) as error:
        failure = {"message": str(error)}
    finally:
        attempts = state.db.execute("SELECT count(*) FROM attempts").fetchone()[0]
        summary = {
            "schema": "cik.batch_execution",
            "version": 1,
            "plan_id": plan_id,
            "total_ranges": len(plan["ranges"]),
            "completed_ranges": len(state.done),
            "pending_ranges": len(plan["ranges"]) - len(state.done),
            "counts": dict(state.counts),
            "network_attempts_total": attempts,
            "network_requests_this_run": client.network_requests if client else 0,
            "http_cache_hits_this_run": client.cache_hits if client else 0,
            "interpreted_cache_hits_this_run": pages.receipt_hits if pages else 0,
            "imported_ranges_this_run": imported,
            "rate_limits_this_run": client.rate_limits if client else 0,
            "interrupted": interrupted,
            "failure": failure,
            "complete": len(state.done) == len(plan["ranges"]),
            "files": {"results": "results.json", "state": "state.sqlite3"},
        }
        observed = {
            row[0]: json.loads(row[1]) for row in state.db.execute("SELECT range_id,result FROM observations")
        }
        try:
            atomic_json(
                output / "results.json",
                {
                    "schema": "cik.range_observations",
                    "version": 1,
                    "plan_id": plan_id,
                    "results": [
                        {"range": row, "observation": observed[row["range_id"]]}
                        for row in plan["ranges"]
                        if row["range_id"] in observed
                    ],
                },
            )
            atomic_json(output / "summary.json", summary)
            with state.db:
                state.db.execute("INSERT OR REPLACE INTO metadata VALUES('summary',?)", (canonical(summary),))
        finally:
            state.close()
    return summary, output
