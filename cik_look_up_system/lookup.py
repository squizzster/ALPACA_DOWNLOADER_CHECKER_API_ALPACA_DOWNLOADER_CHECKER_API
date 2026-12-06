"""Independent Massive HTTP cache and dated CIK lookup trial."""

import argparse
import fcntl
import gzip
import hashlib
import json
import os
import re
import tempfile
import time
from datetime import date, datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import quote, urlencode
from urllib.request import HTTPRedirectHandler, Request, build_opener

VERSION = 13
SCHEMA_VERSION = 1
ROOT = Path(__file__).resolve().parent
ORIGIN = "https://api.massive.com"
KNOWN_TICKERS = (
    "AAPL GOOG DELL MSFT AMZN META NVDA TSLA JPM V WMT XOM DIS NFLX ORCL IBM INTC AMD CSCO KO"
).split()


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def request_for(ticker, session):
    if not re.fullmatch(r"[A-Z0-9][A-Z0-9.\-]*", ticker):
        raise ValueError("invalid ticker")
    if date.fromisoformat(session).isoformat() != session:
        raise ValueError("date must use YYYY-MM-DD")
    return f"GET /v3/reference/tickers/{quote(ticker, safe='')}?date={session}"


def cache_name(request):
    return hashlib.md5(request.encode("utf-8"), usedforsecurity=False).hexdigest() + ".json"


def sorted_tickers(tickers):
    selected = sorted(set(tickers))
    if not selected or any(not re.fullmatch(r"[A-Z0-9][A-Z0-9.\-]*", ticker) for ticker in selected):
        raise ValueError("requires nonempty, uppercase ticker symbols")
    return selected


def batch_request_for(tickers, *, session=None, active=True):
    """One documented range query; membership is matched locally."""
    selected = sorted_tickers(tickers)
    if not isinstance(active, bool):
        raise ValueError("active must be a boolean")
    parameters = {
        "active": str(active).lower(),
        "limit": "1000",
        "market": "stocks",
        "order": "asc",
        "sort": "ticker",
        "ticker.gte": selected[0],
        "ticker.lte": selected[-1],
    }
    if session is not None:
        if date.fromisoformat(session).isoformat() != session:
            raise ValueError("date must use YYYY-MM-DD")
        parameters["date"] = session
    return "GET /v3/reference/tickers?" + urlencode(sorted(parameters.items()))


def completed(status):
    # Authentication, plan access, throttling and transient server failures can
    # change independently of this request's identity. Never freeze them.
    return 200 <= status < 300 or (400 <= status < 500 and status not in {401, 403, 408, 425, 429})


def atomic_json(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(prefix=".pending-", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            json.dump(value, stream, indent=2, ensure_ascii=False, allow_nan=False)
            stream.write("\n")
        os.replace(temporary, path)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)


def local_path(value):
    path = Path(value).resolve()
    if not path.is_relative_to(ROOT):
        raise ValueError(f"trial files must remain within {ROOT}")
    return path


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def fetch(request, key):
    if not request.startswith(("GET /v2/", "GET /v3/")) or any(c.isspace() for c in request[4:]):
        raise ValueError("only relative Massive v2/v3 GET requests are supported")
    req = Request(ORIGIN + request[4:], headers={"Authorization": "Bearer " + key})
    try:
        response = build_opener(NoRedirect).open(req, timeout=30)
    except HTTPError as error:
        response = error
    with response:
        # Credentials never enter the URL, persisted headers or output.
        body = response.read().decode("utf-8", errors="replace").replace(key, "[REDACTED]")
        headers = {
            k.lower(): v.replace(key, "[REDACTED]")
            for k, v in response.headers.items()
            if k.lower() in {"date", "content-type", "retry-after", "x-request-id"}
        }
        return {
            "schema_version": SCHEMA_VERSION,
            "origin": ORIGIN,
            "request": request,
            "http_status": response.code,
            "retrieved_at": utc_now(),
            "headers": headers,
            "body": body,
        }


class Client:
    def __init__(self, root=ROOT, rpm=10, *, transport=fetch, clock=time.time, sleep=time.sleep):
        if not 0 < rpm <= 10:
            raise ValueError("requests per minute must be in (0, 10]")
        self.root, self.rpm = Path(root), rpm
        self.transport, self.clock, self.sleep = transport, clock, sleep
        self.accepted = {}
        self.state_path = self.root / "state" / "rate.json"
        try:
            self.state = json.loads(self.state_path.read_text())
        except FileNotFoundError:
            self.state = {"next_request_at": 0, "limited": False}
        self.network_requests = 0
        self.cache_hits = 0
        self.rate_limits = 0

    def wait(self, until):
        while (remaining := until - self.clock()) > 0:
            self.sleep(min(remaining, 10))

    def get(self, request, *, key=None, attempts=3):
        if request in self.accepted:
            self.cache_hits += 1
            return self.accepted[request], True
        path = self.root / "http_cache" / cache_name(request)
        try:
            record = json.loads(path.read_text())
        except FileNotFoundError:
            record = None
        if record is not None:
            if (
                record.get("schema_version") != SCHEMA_VERSION
                or record.get("origin") != ORIGIN
                or record.get("request") != request
                or not completed(record["http_status"])
            ):
                raise ValueError(f"incompatible cache entry: {path.name}")
            self.accepted[request] = record
            self.cache_hits += 1
            return record, True
        key = key or os.environ.get("MASSIVE_API_KEY")
        if not key:
            raise ValueError("MASSIVE_API_KEY is required for an uncached request")
        for attempt in range(attempts):
            self.wait(self.state["next_request_at"])
            rpm = min(self.rpm, 5) if self.state["limited"] else self.rpm
            # Persist reservation before HTTP; interruption cannot cause a burst.
            self.state["next_request_at"] = self.clock() + 60 / rpm + 0.1
            atomic_json(self.state_path, self.state)
            self.network_requests += 1
            try:
                record = self.transport(request, key)
            except (OSError, TimeoutError) as error:
                record = {"request": request, "http_status": None, "error": type(error).__name__}
            status = record["http_status"]
            print(json.dumps({"event": "http", "request": request, "status": status, "rpm": rpm}), flush=True)
            if status is not None and completed(status):
                atomic_json(path, record)
                self.accepted[request] = record
                return record, False
            retryable = status is None or status in {408, 425, 429} or status >= 500
            if not retryable:
                return record, False
            cooldown = 2 ** (attempt + 1)
            if status == 429:
                self.state["limited"] = True
                self.rate_limits += 1
                cooldown = 65
            retry_after = record.get("headers", {}).get("retry-after")
            if retry_after:
                try:
                    seconds = float(retry_after)
                except ValueError:
                    try:
                        seconds = parsedate_to_datetime(retry_after).timestamp() - self.clock()
                    except (TypeError, ValueError, OverflowError):
                        seconds = 0
                cooldown = max(cooldown, seconds)
            self.state["next_request_at"] = max(self.state["next_request_at"], self.clock() + cooldown)
            atomic_json(self.state_path, self.state)
            if attempt + 1 < attempts:
                print(json.dumps({"event": "retry_wait", "seconds": cooldown, "request": request}), flush=True)
        return record, False


def result_for(item, record, cached):
    status = record["http_status"]
    try:
        body = json.loads(record.get("body", ""))
    except (ValueError, TypeError):
        body = {}
    if not isinstance(body, dict):
        body = {}
    result = body.get("results")
    result = result if isinstance(result, dict) else {}
    cik = result.get("cik")
    matches = result.get("ticker") == item.get("ticker")
    valid_cik = isinstance(cik, str) and re.fullmatch(r"[0-9]{1,10}", cik)
    return {
        **item,
        "http_status": status,
        "completed": status is not None and completed(status),
        "cache_hit": cached,
        "cache_file": cache_name(item["request"]) if status is not None and completed(status) else None,
        "cik": cik.zfill(10) if status == 200 and matches and valid_cik else None,
        "received_at_utc": record.get("retrieved_at"),
        "provider_matches": [result] if status == 200 and matches else [],
        "provider_request_id": body.get("request_id"),
        "provider_name": result.get("name"),
        "provider_ticker": result.get("ticker"),
        "provider_status": body.get("status"),
        "message": body.get("message") or body.get("error") or record.get("error"),
    }


def run_feed(feed, root=ROOT, rpm=10):
    root = Path(root)
    with (root / ".run.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        client = Client(root, rpm)
        report = {"schema_version": SCHEMA_VERSION, "started_at": utc_now(), "results": []}
        output = root / "runs" / (datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S.%fZ") + ".json")
        try:
            for item in feed["requests"]:
                record, cached = client.get(item["request"])
                result = result_for(item, record, cached)
                report["results"].append(result)
                atomic_json(output, report)
                print(json.dumps({"event": "result", "number": len(report["results"]), **result}), flush=True)
                if record["http_status"] in {401, 403, 429}:
                    break
        finally:
            report.update(
                finished_at=utc_now(),
                requested=len(feed["requests"]),
                completed=sum(r["completed"] for r in report["results"]),
                cik_found=sum(r["cik"] is not None for r in report["results"]),
                network_requests=client.network_requests,
                cache_hits=client.cache_hits,
                rate_limits=client.rate_limits,
                rate_limited=client.state["limited"],
            )
            atomic_json(output, report)
        print(json.dumps({"report": str(output), **{k: v for k, v in report.items() if k != "results"}}))
        return 0 if report["completed"] == report["requested"] else 1


def export_feed(manifest_path, count, *, accepted_manifest=None, active_through=None):
    """Consume the completed export once, without opening its upstream store."""
    manifest = accepted_manifest
    if manifest is None:
        manifest = json.loads(manifest_path.read_text())
    if manifest.get("schema") != "alpaca.security_metadata" or manifest.get("version") not in {1, 2, 3}:
        raise ValueError("requires a completed CLI metadata export")
    if manifest["records_file"] != "securities.jsonl.gz":
        raise ValueError("unsupported exported records file")
    if count < 1:
        raise ValueError("count must be positive")
    if active_through is not None:
        if date.fromisoformat(active_through).isoformat() != active_through:
            raise ValueError("through date must use YYYY-MM-DD")
        if "asset_snapshots" not in manifest.get("extensions", []):
            raise ValueError("active selection requires exported asset_snapshots")
    # One representative dated request per public identity, preserving every
    # same-ticker identity separately. Request equality only shares HTTP work.
    candidates = []
    with gzip.open(manifest_path.parent / manifest["records_file"], "rt", encoding="utf-8") as stream:
        for line in stream:
            security = json.loads(line)
            if active_through is not None:
                candidates.extend(active_candidates(security, active_through))
                continue
            ranges = security["ticker_ranges"]
            if not ranges:
                continue
            selected = max(ranges, key=lambda r: (r["last_session"], r["first_session"], r["ticker"]))
            ticker, session = selected["ticker"], selected["last_session"]
            candidates.append(
                {
                    "public_id": security["public_id"],
                    "ticker": ticker,
                    "date": session,
                    "ticker_ranges": ranges,
                    "request": request_for(ticker, session),
                }
            )
    source = {
        "schema_version": SCHEMA_VERSION,
        "source_manifest": str(manifest_path),
        "catalogue_generation": manifest["catalogue_generation"],
        "source_selection": manifest["selection"],
        "exported_identity_count": manifest["identity_count"],
    }
    if active_through is not None:
        tickers = sorted_tickers(row["ticker"] for row in candidates)
        if len(tickers) < count:
            raise ValueError(f"export contains only {len(tickers)} qualifying active tickers")
        selected = tickers[:count]
        membership = set(selected)
        return {
            **source,
            "kind": "active_batch",
            "selection": "first distinct tickers sorted alphabetically; latest matching asset snapshots active and tradable",
            "last_session": active_through,
            "eligible_ticker_count": len(tickers),
            "tickers": selected,
            "securities": sorted(
                (row for row in candidates if row["ticker"] in membership),
                key=lambda row: (row["ticker"], row["public_id"]),
            ),
            "request": batch_request_for(selected),
        }
    candidates.sort(key=lambda r: (r["ticker"], r["date"], r["public_id"]))
    if len(candidates) < count:
        raise ValueError(f"export contains only {len(candidates)} dated identities")
    return {
        **source,
        "selection": "first identities sorted by latest ticker, date, public ID",
        "requests": candidates[:count],
    }


def active_candidates(security, through, *, accepted_candidates=()):
    """Select new labels, carrying applicable completed candidates unchanged.

    The caller owns applicability of accepted_candidates to this export/date.
    """
    candidates = list(accepted_candidates)
    if not candidates and security.get("coverage", {}).get("last_session") != through:
        return []
    accepted_tickers = {row["ticker"] for row in candidates}
    ranges = {
        r["ticker"]: r
        for r in security["ticker_ranges"]
        if r["ticker"] not in accepted_tickers and r["last_session"] == through
    }
    for ticker, ticker_range in sorted(ranges.items()):
        snapshots = [s for s in security.get("asset_snapshots", []) if s.get("symbol") == ticker]
        if not snapshots:
            continue
        # Observation time dates the status, independently of the stored session.
        dated = [(datetime.fromisoformat(s["observed_at"]), s) for s in snapshots]
        if any(instant.tzinfo is None for instant, _ in dated):
            raise ValueError("asset observation time must include a timezone")
        latest = max(instant for instant, _ in dated)
        selected = [s for instant, s in dated if instant == latest]
        if not all(s.get("status") == "active" and s.get("tradable") is True for s in selected):
            continue
        candidates.append(
            {
                "ticker": ticker,
                "public_id": security["public_id"],
                "status": "active",
                "tradable": True,
                "first_session": ticker_range["first_session"],
                "last_session": through,
                "asset_snapshots": selected,
            }
        )
    return candidates


def batch_report(feed, record, cached):
    tickers = feed["tickers"]
    try:
        body = json.loads(record.get("body", ""))
    except (ValueError, TypeError):
        body = {}
    if not isinstance(body, dict):
        body = {}
    rows = body.get("results")
    valid = isinstance(rows, list) and all(
        isinstance(row, dict) and isinstance(row.get("ticker"), str) for row in rows
    )
    if not valid:
        rows = []
    by_ticker = {}
    for row in rows:
        by_ticker.setdefault(row["ticker"], []).append(row)
    results = []
    for ticker in tickers:
        matches = by_ticker.get(ticker, [])
        ciks = sorted(
            {
                row["cik"].zfill(10)
                for row in matches
                if row.get("active") is True
                and isinstance(row.get("cik"), str)
                and re.fullmatch(r"[0-9]{1,10}", row["cik"])
            }
        )
        # Conflicting provider records stay explicit; do not choose an owner.
        cik = ciks[0] if record["http_status"] == 200 and len(ciks) == 1 else None
        results.append({"ticker": ticker, "cik": cik, "cik_candidates": ciks, "provider_matches": matches})
    wanted = set(tickers)
    status = record["http_status"]
    return {
        "schema_version": SCHEMA_VERSION,
        "kind": "active_batch",
        "request": feed["request"],
        "source_manifest": feed["source_manifest"],
        "catalogue_generation": feed["catalogue_generation"],
        "selection_last_session": feed["last_session"],
        "securities": feed["securities"],
        "http_status": status,
        "completed": status is not None and completed(status),
        "cache_hit": cached,
        "cache_file": cache_name(feed["request"]) if status is not None and completed(status) else None,
        "retrieved_at": record.get("retrieved_at"),
        "requested_tickers": len(tickers),
        "returned_records": len(rows),
        "matched_tickers": sum(bool(row["provider_matches"]) for row in results),
        "cik_found": sum(row["cik"] is not None for row in results),
        "missing_tickers": [row["ticker"] for row in results if not row["provider_matches"]],
        "extra_tickers": sorted(set(by_ticker) - wanted),
        "next_page_available": bool(body.get("next_url")),
        "valid_results": valid,
        "provider_status": body.get("status"),
        "message": body.get("message") or body.get("error") or record.get("error"),
        "results": results,
    }


def run_batch(feed, root=ROOT, *, client=None):
    root = Path(root)
    if feed.get("schema_version") != SCHEMA_VERSION or feed.get("kind") != "active_batch":
        raise ValueError("requires an active batch feed")
    tickers = sorted_tickers(feed["tickers"])
    request = batch_request_for(tickers)
    if request != feed["request"]:
        raise ValueError("feed request does not match its tickers")
    with (root / ".run.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        client = client or Client(root, rpm=5)
        # This experiment is exactly one attempt; never follow next_url or fan out.
        record, hit = client.get(request, attempts=1)
        report = batch_report({**feed, "tickers": tickers}, record, hit)
        report.update(network_requests=client.network_requests, cache_hits=client.cache_hits)
        output = root / "runs" / ("batch_" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S.%fZ") + ".json")
        atomic_json(output, report)
        print(
            json.dumps(
                {
                    "report": str(output),
                    **{k: v for k, v in report.items() if k not in {"results", "securities"}},
                }
            )
        )
        return 0 if report["http_status"] == 200 and report["valid_results"] else 1


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--version", action="version", version=str(VERSION))
    sub = parser.add_subparsers(dest="command", required=True)
    known = sub.add_parser("known", help="write a 20-ticker test feed")
    known.add_argument("--date", required=True)
    known.add_argument("--output", default=ROOT / "feed_known_20.json")
    feed = sub.add_parser("feed", help="select dated requests from a completed CLI metadata export")
    feed.add_argument("--manifest", default=ROOT / "lineage_export" / "manifest.json")
    feed.add_argument("--count", type=int, default=100)
    feed.add_argument("--output", default=ROOT / "feed_100.json")
    active = sub.add_parser("active-feed", help="select active, tradable tickers ending on a stored session")
    active.add_argument("--manifest", default=ROOT / "lineage_export" / "manifest.json")
    active.add_argument("--through", required=True)
    active.add_argument("--count", type=int, default=100)
    active.add_argument("--output", default=ROOT / "feed_active_100.json")
    batch = sub.add_parser("batch", help="one undated ticker-range request; no pagination or retries")
    batch.add_argument("--feed", default=ROOT / "feed_active_100.json")
    run = sub.add_parser("run", help="consume cached responses or request missing ones")
    run.add_argument("--feed", default=ROOT / "feed_100.json")
    run.add_argument("--rpm", type=float, default=10)
    probe = sub.add_parser("probe", help="test paid quote access with one AAPL quote")
    probe.add_argument("--date", required=True)
    args = parser.parse_args(argv)
    try:
        if args.command == "batch":
            return run_batch(json.loads(local_path(args.feed).read_text()))
        if args.command == "probe":
            session = date.fromisoformat(args.date).isoformat()
            request = f"GET /v3/quotes/AAPL?timestamp={session}&limit=1"
            with (ROOT / ".run.lock").open("a") as lock:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                record, hit = Client().get(request)
                output = ROOT / "runs" / ("paid_probe_" + session + ".json")
                atomic_json(output, {"cache_hit": hit, "response": record})
                print(json.dumps({"report": str(output), "cache_hit": hit, "response": record}))
            return 0 if record["http_status"] == 200 else 1
        if args.command == "run":
            document = json.loads(local_path(args.feed).read_text())
            if document.get("schema_version") != SCHEMA_VERSION or not document.get("requests"):
                raise ValueError("empty or incompatible feed")
            document["requests"].sort(key=lambda item: (item["ticker"], item["date"], item.get("public_id", "")))
            for item in document["requests"]:
                if item["request"] != request_for(item["ticker"], item["date"]):
                    raise ValueError("feed request does not match ticker/date")
            return run_feed(document, rpm=args.rpm)
        output = local_path(args.output)
        if output.exists():
            raise FileExistsError(f"feed already exists: {output}")
        if args.command == "known":
            document = {
                "schema_version": SCHEMA_VERSION,
                "selection": "20 familiar tickers for access and rate testing; not an identity assignment",
                "requests": [
                    {"ticker": ticker, "date": args.date, "request": request_for(ticker, args.date)}
                    for ticker in sorted_tickers(KNOWN_TICKERS)
                ],
            }
        else:
            document = export_feed(
                local_path(args.manifest), args.count, active_through=getattr(args, "through", None)
            )
        atomic_json(output, document)
        if document.get("kind") == "active_batch":
            print(
                json.dumps(
                    {
                        "feed": str(output),
                        "tickers": document["tickers"],
                        "request": document["request"],
                        "cache_file": cache_name(document["request"]),
                    }
                )
            )
        else:
            print(json.dumps({"feed": str(output), "requests": len(document["requests"])}))
        return 0
    except KeyboardInterrupt:
        print("Interrupted; completed HTTP cache entries are retained.")
        return 130
    except (OSError, ValueError, KeyError, TypeError) as error:
        print(f"Lookup failed: {error}")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
