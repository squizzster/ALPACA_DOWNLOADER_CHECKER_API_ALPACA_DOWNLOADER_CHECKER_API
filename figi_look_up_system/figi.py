"""Independent OpenFIGI mapping experiment over completed Massive observations."""

import argparse
import fcntl
import hashlib
import json
import os
import re
import sqlite3
import sys
import tempfile
import time
from datetime import datetime, timezone
from http.client import HTTPException
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import quote
from urllib.request import HTTPRedirectHandler, Request, build_opener

VERSION = 4
SCHEMA_VERSION = 3
SOURCE_BINDING_VERSION = 1
HTTP_CACHE_VERSION = 1
ROOT = Path(__file__).resolve().parent
WORKSPACE = ROOT.parent
ORIGIN = "https://api.openfigi.com"
MAPPING_URL = ORIGIN + "/v3/mapping"
ID_TYPE = "ID_BB_GLOBAL_SHARE_CLASS_LEVEL"
MAX_JOBS_PER_REQUEST = 100
MAX_SELECTION = 25_000
MAX_RESPONSE_BYTES = 64 * 1024 * 1024
RATE_LIMITS = {
    "mapping": {
        "requests": 250,
        "seconds": 60,
        "endpoints": ("POST /v3/mapping", "GET /v3/mapping/values/:key"),
    },
    "search_filter": {"requests": 20, "seconds": 60, "endpoints": ("POST /v3/search", "POST /v3/filter")},
}
DEFAULT_SOURCE_DATABASE = WORKSPACE / "cik_look_up_system" / "state" / "cik_observations.sqlite3"
DEFAULT_DATABASE = ROOT / "state" / "figi_observations.sqlite3"
FIGI = re.compile(r"BBG[A-Z0-9]{9}")
CACHE_FILE = re.compile(r"[0-9a-f]{32}\.json")
RESULT_FIELDS = (
    "figi",
    "compositeFIGI",
    "shareClassFIGI",
    "ticker",
    "name",
    "exchCode",
    "securityType",
    "securityType2",
    "marketSector",
    "securityDescription",
)
VISIBILITY_VIEW_SQL = (
    "CREATE VIEW openfigi_visibility AS "
    "WITH scoped AS ("
    "SELECT o.id,o.share_class_figi,o.include_unlisted_equities,o.last_checked_at,o.warning,o.error,"
    "(SELECT count(*) FROM records r WHERE r.observation_id=o.id) AS record_count,"
    "row_number() OVER (PARTITION BY o.share_class_figi,o.include_unlisted_equities "
    "ORDER BY o.last_checked_at DESC,o.id DESC) AS scope_rank "
    "FROM observations o WHERE o.is_current_version=1 "
    "AND o.exchange_code IS NULL AND o.mic_code IS NULL),"
    "default_scope AS (SELECT * FROM scoped WHERE include_unlisted_equities=0 AND scope_rank=1),"
    "expanded_scope AS (SELECT * FROM scoped WHERE include_unlisted_equities=1 AND scope_rank=1),"
    "figis AS (SELECT share_class_figi FROM default_scope UNION SELECT share_class_figi FROM expanded_scope) "
    "SELECT f.share_class_figi,d.id AS default_observation_id,d.record_count AS default_record_count,"
    "d.last_checked_at AS default_retrieved_at,d.warning AS default_warning,"
    "e.id AS expanded_observation_id,e.record_count AS expanded_record_count,"
    "e.last_checked_at AS expanded_retrieved_at,e.warning AS expanded_warning,CASE "
    "WHEN d.id IS NULL THEN 'default_not_observed' "
    "WHEN d.error IS NOT NULL THEN 'indeterminate_error' "
    "WHEN d.record_count>0 THEN 'default_visible' "
    "WHEN e.id IS NULL THEN 'expanded_not_observed' "
    "WHEN e.error IS NOT NULL THEN 'indeterminate_error' "
    "WHEN e.record_count>0 THEN 'expanded_only' "
    "ELSE 'not_found' END AS openfigi_visibility "
    "FROM figis f LEFT JOIN default_scope d USING(share_class_figi) "
    "LEFT JOIN expanded_scope e USING(share_class_figi)"
)


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)


def digest(value):
    return hashlib.sha256(canonical(value).encode()).hexdigest()


def atomic_json(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary = tempfile.mkstemp(prefix=".pending-", dir=path.parent)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as stream:
            json.dump(value, stream, indent=2, ensure_ascii=False, allow_nan=False)
            stream.write("\n")
        os.replace(temporary, path)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)


def chunks(values, size):
    return [values[offset : offset + size] for offset in range(0, len(values), size)]


class RequestWindow:
    """Bound requests to the provider's documented first-request 60-second window."""

    def __init__(self, policy, *, state_path=None, clock=time.time, sleep=time.sleep):
        self.limit = policy["requests"]
        self.seconds = policy["seconds"]
        self.state_path = Path(state_path) if state_path is not None else None
        self.clock = clock
        self.sleep = sleep
        try:
            self.state = (
                json.loads(self.state_path.read_text())
                if self.state_path is not None
                else {"window_started_at": None, "used": 0, "blocked_until": 0}
            )
        except FileNotFoundError:
            self.state = {"window_started_at": None, "used": 0, "blocked_until": 0}
        if (
            not isinstance(self.state, dict)
            or self.state.get("window_started_at") is not None
            and not isinstance(self.state["window_started_at"], (int, float))
            or not isinstance(self.state.get("used"), int)
            or not 0 <= self.state["used"] <= self.limit
            or not isinstance(self.state.get("blocked_until"), (int, float))
        ):
            raise ValueError("incompatible OpenFIGI rate state")

    def publish(self):
        if self.state_path is not None:
            atomic_json(self.state_path, self.state)

    def wait(self, until):
        while (remaining := until - self.clock()) > 0:
            self.sleep(min(remaining, 10))

    def acquire(self):
        now = self.clock()
        self.wait(self.state["blocked_until"])
        now = self.clock()
        started = self.state["window_started_at"]
        if started is None or now - started >= self.seconds:
            self.state.update(window_started_at=now, used=0)
        elif self.state["used"] >= self.limit:
            self.wait(started + self.seconds)
            now = self.clock()
            self.state.update(window_started_at=now, used=0)
        self.state["used"] += 1
        self.publish()

    def observe(self, headers):
        try:
            remaining = int(headers["ratelimit-remaining"])
            reset = float(headers["ratelimit-reset"])
        except (KeyError, TypeError, ValueError):
            return
        if not 0 <= remaining <= self.limit or reset < 0:
            return
        now = self.clock()
        self.state["window_started_at"] = now - (self.seconds - min(reset, self.seconds))
        self.state["used"] = max(self.state["used"], self.limit - remaining)
        self.publish()

    def defer(self, seconds):
        self.state["blocked_until"] = max(self.state["blocked_until"], self.clock() + seconds)
        self.publish()


def strict_json(text):
    def object_pairs(pairs):
        value = {}
        for key, item in pairs:
            if key in value:
                raise ValueError(f"duplicate JSON key: {key}")
            value[key] = item
        return value

    def reject_constant(value):
        raise ValueError(f"nonfinite JSON number: {value}")

    return json.loads(text, object_pairs_hook=object_pairs, parse_constant=reject_constant)


def workspace_path(value):
    path = Path(value).resolve()
    if not path.is_relative_to(WORKSPACE):
        raise ValueError(f"source database must remain within {WORKSPACE}")
    return path


def experiment_path(value):
    path = Path(value).resolve()
    if not path.is_relative_to(ROOT):
        raise ValueError(f"experiment files must remain within {ROOT}")
    return path


def readonly_connection(path):
    uri = "file:" + quote(str(workspace_path(path)), safe="/") + "?mode=ro"
    database = sqlite3.connect(uri, uri=True)
    database.row_factory = sqlite3.Row
    database.execute("PRAGMA query_only=ON")
    return database


def validate_figi(value):
    if not isinstance(value, str) or FIGI.fullmatch(value) is None:
        raise ValueError(f"invalid share-class FIGI: {value!r}")
    return value


def select_source(path, *, source_import=None, figis=(), limit=None, all_figis=False):
    """Read one completed CIK-import boundary without opening retained provider JSON."""
    requested = sorted({validate_figi(value) for value in figis})
    if sum((bool(requested), limit is not None, all_figis is True)) != 1:
        raise ValueError("choose exactly one of explicit --figi values, --limit or --all")
    if type(all_figis) is not bool:
        raise ValueError("all_figis must be boolean")
    if len(requested) > MAX_SELECTION:
        raise ValueError(f"one experiment may select at most {MAX_SELECTION} FIGIs")
    if limit is not None and not 1 <= limit <= MAX_SELECTION:
        raise ValueError(f"limit must be between 1 and {MAX_SELECTION}")
    source_path = workspace_path(path)
    with readonly_connection(source_path) as database:
        database.execute("BEGIN")
        source_schema_version = database.execute("PRAGMA user_version").fetchone()[0]
        if source_schema_version != 3:
            raise ValueError("requires CIK observation database schema 3")
        parameters = ()
        condition = ""
        if source_import is not None:
            condition = "WHERE i.source=?"
            parameters = (source_import,)
        selected = database.execute(
            "SELECT i.source,i.plan_id,i.imported_at,i.summary_json,i.export_id,i.meta_export_path,"
            "m.catalogue_generation,m.source_selection_json,m.identity_count "
            "FROM imports i JOIN metadata_exports m ON m.export_id=i.export_id "
            f"{condition} ORDER BY i.imported_at DESC,i.source DESC LIMIT 1",
            parameters,
        ).fetchone()
        if selected is None:
            raise ValueError("completed CIK import not found")
        summary = strict_json(selected["summary_json"])
        if summary.get("schema") != "cik.observation_import":
            raise ValueError("selected CIK import is incomplete")
        if requested:
            chosen = requested
        elif all_figis:
            chosen = [
                row[0]
                for row in database.execute(
                    "SELECT DISTINCT o.share_class_figi FROM lineage_links l "
                    "JOIN observations o ON o.id=l.observation_id "
                    "WHERE l.source=? AND o.share_class_figi IS NOT NULL "
                    "ORDER BY o.share_class_figi",
                    (selected["source"],),
                )
            ]
        else:
            chosen = [
                row[0]
                for row in database.execute(
                    "SELECT DISTINCT o.share_class_figi FROM lineage_links l "
                    "JOIN observations o ON o.id=l.observation_id "
                    "WHERE l.source=? AND o.share_class_figi IS NOT NULL "
                    "ORDER BY o.share_class_figi LIMIT ?",
                    (selected["source"], limit),
                )
            ]
        if not chosen:
            raise ValueError("selected CIK import contains no share-class FIGIs in scope")
        if len(chosen) > MAX_SELECTION:
            raise ValueError(f"selected CIK import exceeds the {MAX_SELECTION}-FIGI experiment cap")
        rows = []
        for chosen_batch in chunks(chosen, 500):
            placeholders = ",".join("?" for _ in chosen_batch)
            rows.extend(
                database.execute(
                    "SELECT l.range_id,l.public_id,o.id AS observation_id,o.ticker,o.query_date,o.cik,"
                    "o.composite_figi,o.share_class_figi,o.security_type,o.primary_exchange,o.active,o.name,"
                    "o.result_digest FROM lineage_links l JOIN observations o ON o.id=l.observation_id "
                    f"WHERE l.source=? AND o.share_class_figi IN ({placeholders}) "
                    "ORDER BY o.share_class_figi,o.id,l.public_id,l.range_id",
                    (selected["source"], *chosen_batch),
                ).fetchall()
            )
    found = {row["share_class_figi"] for row in rows}
    missing = sorted(set(chosen) - found)
    if missing:
        raise ValueError("selected FIGIs are absent from the completed CIK import: " + ", ".join(missing))
    chosen_set = set(chosen)
    grouped = {value: {} for value in chosen}
    for row in rows:
        value = row["share_class_figi"]
        if value not in chosen_set:
            continue
        observations = grouped[value]
        observation = observations.setdefault(
            row["observation_id"],
            {
                "observation_id": row["observation_id"],
                "ticker": row["ticker"],
                "query_date": row["query_date"],
                "cik": row["cik"],
                "composite_figi": row["composite_figi"],
                "share_class_figi": value,
                "security_type": row["security_type"],
                "primary_exchange": row["primary_exchange"],
                "active": None if row["active"] is None else bool(row["active"]),
                "name": row["name"],
                "result_digest": row["result_digest"],
                "links": [],
            },
        )
        observation["links"].append({"public_id": row["public_id"], "range_id": row["range_id"]})
    inputs = {value: [grouped[value][identifier] for identifier in sorted(grouped[value])] for value in chosen}
    source_selection = strict_json(selected["source_selection_json"])
    binding = {
        "schema": "figi.massive_source_binding",
        "version": SOURCE_BINDING_VERSION,
        "source_database": str(source_path),
        "source_schema_version": source_schema_version,
        "source_import": selected["source"],
        "source_plan_id": selected["plan_id"],
        "source_imported_at": selected["imported_at"],
        "source_export_id": selected["export_id"],
        "source_meta_export_path": selected["meta_export_path"],
        "catalogue_generation": selected["catalogue_generation"],
        "source_selection": source_selection,
        "source_identity_count": selected["identity_count"],
        "figis": chosen,
        "inputs": inputs,
    }
    return {**binding, "selection_id": digest(binding)}


def select_provider_universe(path, *, source_import=None):
    """Select current share-class FIGIs without retaining upstream rows or links."""
    source_path = workspace_path(path)
    with readonly_connection(source_path) as database:
        database.execute("BEGIN")
        source_schema_version = database.execute("PRAGMA user_version").fetchone()[0]
        if source_schema_version != 3:
            raise ValueError("requires CIK observation database schema 3")
        parameters = ()
        condition = ""
        if source_import is not None:
            condition = "WHERE i.source=?"
            parameters = (source_import,)
        selected = database.execute(
            "SELECT i.source,i.plan_id,i.imported_at,i.summary_json,i.export_id,"
            "m.catalogue_generation FROM imports i JOIN metadata_exports m ON m.export_id=i.export_id "
            f"{condition} ORDER BY i.imported_at DESC,i.source DESC LIMIT 1",
            parameters,
        ).fetchone()
        if selected is None:
            raise ValueError("completed CIK import not found")
        summary = strict_json(selected["summary_json"])
        if summary.get("schema") != "cik.observation_import":
            raise ValueError("selected CIK import is incomplete")
        figis = [
            validate_figi(row[0])
            for row in database.execute(
                "SELECT DISTINCT o.share_class_figi FROM lineage_links l "
                "JOIN observations o ON o.id=l.observation_id "
                "WHERE l.source=? AND o.share_class_figi IS NOT NULL "
                "ORDER BY o.share_class_figi",
                (selected["source"],),
            )
        ]
    if not figis:
        raise ValueError("selected CIK import contains no share-class FIGIs in scope")
    if len(figis) > MAX_SELECTION:
        raise ValueError(f"selected CIK import exceeds the {MAX_SELECTION}-FIGI experiment cap")
    binding = {
        "schema": "figi.provider_universe",
        "version": 1,
        "source_database": str(source_path),
        "source_schema_version": source_schema_version,
        "source_import": selected["source"],
        "source_plan_id": selected["plan_id"],
        "source_imported_at": selected["imported_at"],
        "source_export_id": selected["export_id"],
        "catalogue_generation": selected["catalogue_generation"],
        "figis": figis,
    }
    return {**binding, "selection_id": digest(binding)}


def request_options(*, include_unlisted_equities=False):
    if type(include_unlisted_equities) is not bool:
        raise ValueError("include_unlisted_equities must be boolean")
    options = {"id_type": ID_TYPE}
    if include_unlisted_equities:
        options["include_unlisted_equities"] = True
    return options


def validate_request_options(options):
    if not isinstance(options, dict) or options.get("id_type") != ID_TYPE:
        raise ValueError("invalid OpenFIGI request options")
    unknown = set(options) - {
        "id_type",
        "include_unlisted_equities",
        "exchange_code",
        "mic_code",
    }
    if unknown:
        raise ValueError("unsupported OpenFIGI request options: " + ", ".join(sorted(unknown)))
    include_unlisted = options.get("include_unlisted_equities", False)
    if type(include_unlisted) is not bool:
        raise ValueError("include_unlisted_equities must be boolean")
    for field in ("exchange_code", "mic_code"):
        value = options.get(field)
        if value is not None and (not isinstance(value, str) or not value):
            raise ValueError(f"{field} must be nonempty text")
    if options.get("exchange_code") is not None and options.get("mic_code") is not None:
        raise ValueError("exchange_code and mic_code are mutually exclusive")
    return options


def request_options_from_job(job):
    if not isinstance(job, dict) or job.get("idType") != ID_TYPE:
        raise ValueError("cache contains an unsupported OpenFIGI mapping job")
    validate_figi(job.get("idValue"))
    unknown = set(job) - {"idType", "idValue", "includeUnlistedEquities", "exchCode", "micCode"}
    if unknown:
        raise ValueError("cache contains unsupported OpenFIGI mapping fields: " + ", ".join(sorted(unknown)))
    options = {"id_type": ID_TYPE}
    if "includeUnlistedEquities" in job:
        options["include_unlisted_equities"] = job["includeUnlistedEquities"]
    if "exchCode" in job:
        options["exchange_code"] = job["exchCode"]
    if "micCode" in job:
        options["mic_code"] = job["micCode"]
    return validate_request_options(options)


def mapping_jobs(figis, options):
    options = validate_request_options(options)
    jobs = []
    for value in figis:
        job = {"idType": ID_TYPE, "idValue": validate_figi(value)}
        if "include_unlisted_equities" in options:
            job["includeUnlistedEquities"] = options["include_unlisted_equities"]
        if "exchange_code" in options:
            job["exchCode"] = options["exchange_code"]
        if "mic_code" in options:
            job["micCode"] = options["mic_code"]
        jobs.append(job)
    if not 1 <= len(jobs) <= MAX_JOBS_PER_REQUEST:
        raise ValueError(f"one mapping request must contain between 1 and {MAX_JOBS_PER_REQUEST} FIGIs")
    return jobs


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def mapping_request(jobs):
    return "POST /v3/mapping\n" + canonical(jobs)


def cache_name(request):
    return hashlib.md5(request.encode("utf-8"), usedforsecurity=False).hexdigest() + ".json"


def completed_http(status):
    return 200 <= status < 300 or (400 <= status < 500 and status not in {401, 403, 408, 425, 429})


def fetch_mapping(jobs, key):
    if not key:
        raise ValueError("OPEN_FIGI_API_KEY is required for uncached FIGIs")
    request_text = mapping_request(jobs)
    request = Request(
        MAPPING_URL,
        data=canonical(jobs).encode(),
        method="POST",
        headers={
            "Content-Type": "application/json",
            "X-OPENFIGI-APIKEY": key,
            "User-Agent": "alpaca-figi-experiment/1",
        },
    )
    try:
        response = build_opener(NoRedirect).open(request, timeout=30)
    except HTTPError as error:
        response = error
    with response:
        body = response.read(MAX_RESPONSE_BYTES + 1)
        if len(body) > MAX_RESPONSE_BYTES:
            raise ValueError("OpenFIGI response exceeds 64 MiB")
        text = body.decode("utf-8", errors="strict").replace(key, "[REDACTED]")
        headers = {
            name.lower(): value.replace(key, "[REDACTED]")
            for name, value in response.headers.items()
            if name.lower()
            in {
                "content-type",
                "date",
                "ratelimit-limit",
                "ratelimit-policy",
                "ratelimit-remaining",
                "ratelimit-reset",
                "retry-after",
                "x-request-id",
            }
        }
        return {
            "schema_version": HTTP_CACHE_VERSION,
            "origin": ORIGIN,
            "request": request_text,
            "http_status": response.code,
            "retrieved_at": utc_now(),
            "headers": headers,
            "body": text,
        }


def decode_mapping(record):
    if record["http_status"] != 200:
        raise RuntimeError(f"OpenFIGI HTTP {record['http_status']}: {record['body'][:500]}")
    return {"retrieved_at": record["retrieved_at"], "response": strict_json(record["body"])}


def validate_mapping(record, jobs, *, cache_file=None):
    retrieved_at = record.get("retrieved_at")
    response = record.get("response")
    if not isinstance(retrieved_at, str) or not isinstance(response, list) or len(response) != len(jobs):
        raise ValueError("OpenFIGI response does not match the requested jobs")
    results = []
    for job, item in zip(jobs, response, strict=True):
        if not isinstance(item, dict):
            raise ValueError("OpenFIGI job response must be an object")
        warning, error = item.get("warning"), item.get("error")
        if warning is not None and not isinstance(warning, str):
            raise ValueError("OpenFIGI warning must be text")
        if error is not None and not isinstance(error, str):
            raise ValueError("OpenFIGI error must be text")
        data = item.get("data", [])
        if not isinstance(data, list) or not all(isinstance(row, dict) for row in data):
            raise ValueError("OpenFIGI data must be a list of objects")
        for row in data:
            for field in RESULT_FIELDS:
                if field in row and row[field] is not None and not isinstance(row[field], str):
                    raise ValueError(f"OpenFIGI {field} must be text")
            if row.get("shareClassFIGI") != job["idValue"]:
                raise ValueError("OpenFIGI returned a different share-class FIGI")
        response_json = canonical(item)
        results.append(
            {
                "share_class_figi": job["idValue"],
                "retrieved_at": retrieved_at,
                "warning": warning,
                "error": error,
                "data": data,
                "cache_file": cache_file,
                "response_digest": hashlib.sha256(response_json.encode()).hexdigest(),
                "response_json": response_json,
            }
        )
    return results


def validate_cache_record(record, request, *, require_completed):
    if (
        not isinstance(record, dict)
        or record.get("schema_version") != HTTP_CACHE_VERSION
        or record.get("origin") != ORIGIN
        or record.get("request") != request
        or not isinstance(record.get("http_status"), int)
        or not isinstance(record.get("retrieved_at"), str)
        or not isinstance(record.get("headers"), dict)
        or not all(isinstance(key, str) and isinstance(value, str) for key, value in record["headers"].items())
        or not isinstance(record.get("body"), str)
        or require_completed
        and not completed_http(record["http_status"])
    ):
        raise ValueError("incompatible OpenFIGI HTTP cache entry")
    return record


class MappingClient:
    def __init__(self, root=ROOT, *, transport=fetch_mapping, limiter=None):
        self.root = experiment_path(root)
        self.transport = transport
        self.limiter = limiter or RequestWindow(
            RATE_LIMITS["mapping"], state_path=self.root / "state" / "rate.json"
        )
        self.accepted = {}
        self.network_requests = 0
        self.cache_hits = 0
        self.rate_limits = 0

    def get(self, jobs, *, key=None, attempts=3, fresh=False):
        request = mapping_request(jobs)
        filename = cache_name(request)
        if request in self.accepted and not fresh:
            self.cache_hits += 1
            record, results = self.accepted[request]
            return record, True, filename, results
        path = self.root / "http_cache" / filename
        if fresh:
            record = None
        else:
            try:
                record = strict_json(path.read_text())
            except FileNotFoundError:
                record = None
        if record is not None:
            validate_cache_record(record, request, require_completed=True)
            response = decode_mapping(record)
            results = validate_mapping(response, jobs, cache_file=filename)
            self.accepted.clear()
            self.accepted[request] = (record, results)
            self.cache_hits += 1
            return record, True, filename, results
        key = key or os.environ.get("OPEN_FIGI_API_KEY")
        if not key:
            raise ValueError("OPEN_FIGI_API_KEY is required for an uncached request")
        last_error = None
        for attempt in range(attempts):
            self.limiter.acquire()
            self.network_requests += 1
            try:
                record = self.transport(jobs, key)
                validate_cache_record(record, request, require_completed=False)
            except (OSError, TimeoutError, HTTPException) as error:
                last_error = error
                record = None
            if record is not None:
                status = record["http_status"]
                self.limiter.observe(record["headers"])
                print(
                    json.dumps(
                        {
                            "event": "openfigi_http",
                            "cache_file": filename,
                            "jobs": len(jobs),
                            "status": status,
                        }
                    ),
                    file=sys.stderr,
                    flush=True,
                )
                if completed_http(status):
                    results = None
                    if status == 200:
                        try:
                            response = decode_mapping(record)
                            results = validate_mapping(response, jobs, cache_file=filename)
                        except ValueError as error:
                            if str(error) == "OpenFIGI returned a different share-class FIGI":
                                raise
                            last_error = error
                            record = None
                            cooldown = 2 ** (attempt + 1)
                            self.limiter.defer(cooldown)
                            if attempt + 1 < attempts:
                                print(
                                    json.dumps(
                                        {
                                            "event": "openfigi_retry",
                                            "cache_file": filename,
                                            "seconds": cooldown,
                                            "reason": "invalid_mapping_response",
                                        }
                                    ),
                                    file=sys.stderr,
                                    flush=True,
                                )
                            continue
                    atomic_json(path, record)
                    if status != 200:
                        decode_mapping(record)
                    self.accepted.clear()
                    self.accepted[request] = (record, results)
                    return record, False, filename, results
                retryable = status in {408, 425, 429} or status >= 500
                if not retryable:
                    decode_mapping(record)
                cooldown = 2 ** (attempt + 1)
                if status == 429:
                    self.rate_limits += 1
                    try:
                        retry_after = float(record["headers"].get("retry-after", 0))
                    except ValueError:
                        retry_after = 0
                    cooldown = max(cooldown, retry_after)
            else:
                cooldown = 2 ** (attempt + 1)
            self.limiter.defer(cooldown)
            if attempt + 1 < attempts:
                print(
                    json.dumps(
                        {
                            "event": "openfigi_retry",
                            "cache_file": filename,
                            "seconds": cooldown,
                        }
                    ),
                    file=sys.stderr,
                    flush=True,
                )
        if last_error is not None:
            raise RuntimeError(f"OpenFIGI transport failed: {type(last_error).__name__}") from last_error
        decode_mapping(record)
        raise AssertionError("unreachable OpenFIGI response state")


class ExperimentStore:
    def __init__(self, path=DEFAULT_DATABASE, *, readonly=False):
        self.path = experiment_path(path)
        if readonly:
            uri = "file:" + quote(str(self.path), safe="/") + "?mode=ro"
            self.db = sqlite3.connect(uri, uri=True)
        else:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            self.db = sqlite3.connect(self.path)
        self.db.row_factory = sqlite3.Row
        try:
            if readonly:
                self.db.execute("PRAGMA query_only=ON")
            else:
                self.db.execute("PRAGMA synchronous=NORMAL")
                self.db.execute("PRAGMA foreign_keys=ON")
            version = self.db.execute("PRAGMA user_version").fetchone()[0]
            if version == 0 and not readonly:
                self._create_schema()
                version = SCHEMA_VERSION
            if version == 1 and not readonly:
                self._migrate_v1()
                version = 2
            if version == 2 and not readonly:
                self._migrate_v2()
                version = SCHEMA_VERSION
            if version not in ({1, 2, SCHEMA_VERSION} if readonly else {SCHEMA_VERSION}):
                raise ValueError("incompatible FIGI experiment database")
            self.schema_version = version
        except BaseException:
            self.db.close()
            raise

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.db.close()

    def _create_schema(self):
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            for statement in (
                "CREATE TABLE source_selections(selection_id TEXT PRIMARY KEY,selection_json TEXT NOT NULL)",
                "CREATE TABLE source_observations(selection_id TEXT NOT NULL "
                "REFERENCES source_selections(selection_id),source_observation_id INTEGER NOT NULL,"
                "ticker TEXT NOT NULL,query_date TEXT NOT NULL,cik TEXT,composite_figi TEXT,"
                "share_class_figi TEXT NOT NULL,security_type TEXT,primary_exchange TEXT,active INTEGER,"
                "name TEXT,result_digest TEXT NOT NULL,PRIMARY KEY(selection_id,source_observation_id))",
                "CREATE INDEX source_observation_cik ON source_observations(cik) WHERE cik IS NOT NULL",
                "CREATE INDEX source_observation_ticker ON source_observations(ticker)",
                "CREATE INDEX source_observation_composite ON source_observations(composite_figi) "
                "WHERE composite_figi IS NOT NULL",
                "CREATE INDEX source_observation_share_class ON source_observations(share_class_figi)",
                "CREATE TABLE source_links(selection_id TEXT NOT NULL,source_observation_id INTEGER NOT NULL,"
                "public_id TEXT NOT NULL,range_id TEXT NOT NULL,"
                "PRIMARY KEY(selection_id,source_observation_id,public_id,range_id),"
                "FOREIGN KEY(selection_id,source_observation_id) REFERENCES "
                "source_observations(selection_id,source_observation_id))",
                "CREATE INDEX source_link_public_id ON source_links(public_id)",
                "CREATE TABLE runs(run_id TEXT PRIMARY KEY,selection_id TEXT NOT NULL "
                "REFERENCES source_selections(selection_id),request_options_json TEXT NOT NULL,"
                "requested_at TEXT NOT NULL,completed_at TEXT NOT NULL,summary_json TEXT NOT NULL)",
                "CREATE TABLE observations(id INTEGER PRIMARY KEY AUTOINCREMENT,share_class_figi TEXT NOT NULL,"
                "options_digest TEXT NOT NULL,request_options_json TEXT NOT NULL,"
                "include_unlisted_equities INTEGER NOT NULL CHECK(include_unlisted_equities IN (0,1)),"
                "exchange_code TEXT,mic_code TEXT,"
                "version_int INTEGER NOT NULL,is_current_version INTEGER NOT NULL "
                "CHECK(is_current_version IN (0,1)),first_received_at TEXT NOT NULL,last_checked_at TEXT NOT NULL,"
                "response_digest TEXT NOT NULL,cache_file TEXT,warning TEXT,error TEXT,response_json TEXT NOT NULL,"
                "CHECK(exchange_code IS NULL OR mic_code IS NULL),"
                "UNIQUE(share_class_figi,options_digest,version_int),"
                "UNIQUE(share_class_figi,options_digest,response_digest))",
                "CREATE UNIQUE INDEX current_figi_options ON observations(share_class_figi,options_digest) "
                "WHERE is_current_version=1",
                "CREATE TABLE records(observation_id INTEGER NOT NULL REFERENCES observations(id),"
                "ordinal INTEGER NOT NULL,figi TEXT,composite_figi TEXT,share_class_figi TEXT,ticker TEXT,name TEXT,"
                "exchange_code TEXT,security_type TEXT,security_type2 TEXT,market_sector TEXT,"
                "security_description TEXT,record_json TEXT NOT NULL,PRIMARY KEY(observation_id,ordinal))",
                "CREATE INDEX record_figi ON records(figi) WHERE figi IS NOT NULL",
                "CREATE INDEX record_composite ON records(composite_figi) WHERE composite_figi IS NOT NULL",
                "CREATE TABLE run_results(run_id TEXT NOT NULL REFERENCES runs(run_id),ordinal INTEGER NOT NULL,"
                "share_class_figi TEXT NOT NULL,observation_id INTEGER NOT NULL REFERENCES observations(id),"
                "carried INTEGER NOT NULL CHECK(carried IN (0,1)),source_inputs_json TEXT NOT NULL,"
                "PRIMARY KEY(run_id,ordinal))",
                "CREATE TABLE provider_cache_imports(cache_file TEXT PRIMARY KEY,request_digest TEXT NOT NULL,"
                "imported_at TEXT NOT NULL,job_count INTEGER NOT NULL,summary_json TEXT NOT NULL)",
                VISIBILITY_VIEW_SQL,
                f"PRAGMA user_version={SCHEMA_VERSION}",
            ):
                self.db.execute(statement)

    def _migrate_v1(self):
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            self.db.execute("ALTER TABLE observations ADD COLUMN cache_file TEXT")
            self.db.execute("PRAGMA user_version=2")

    def _migrate_v2(self):
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            self.db.execute(
                "ALTER TABLE observations ADD COLUMN request_options_json TEXT NOT NULL DEFAULT '{}'"
            )
            self.db.execute(
                "ALTER TABLE observations ADD COLUMN include_unlisted_equities INTEGER NOT NULL DEFAULT 0 "
                "CHECK(include_unlisted_equities IN (0,1))"
            )
            self.db.execute("ALTER TABLE observations ADD COLUMN exchange_code TEXT")
            self.db.execute("ALTER TABLE observations ADD COLUMN mic_code TEXT")
            scopes = {}
            for row in self.db.execute(
                "SELECT o.id,o.options_digest,r.request_options_json FROM observations o "
                "LEFT JOIN run_results rr ON rr.observation_id=o.id "
                "LEFT JOIN runs r ON r.run_id=rr.run_id ORDER BY o.id,r.request_options_json"
            ):
                scope = scopes.setdefault(
                    row["id"], {"options_digest": row["options_digest"], "options_json": set()}
                )
                if row["request_options_json"] is not None:
                    scope["options_json"].add(row["request_options_json"])
            for identifier, scope in scopes.items():
                if len(scope["options_json"]) != 1:
                    raise ValueError("schema-2 observation lacks one exact request scope")
                options_json = next(iter(scope["options_json"]))
                options = validate_request_options(strict_json(options_json))
                if digest(options) != scope["options_digest"] or canonical(options) != options_json:
                    raise ValueError("schema-2 observation request scope does not match its digest")
                self.db.execute(
                    "UPDATE observations SET request_options_json=?,include_unlisted_equities=?,"
                    "exchange_code=?,mic_code=? WHERE id=?",
                    (
                        options_json,
                        int(options.get("include_unlisted_equities", False)),
                        options.get("exchange_code"),
                        options.get("mic_code"),
                        identifier,
                    ),
                )
            self.db.execute(
                "CREATE TABLE provider_cache_imports(cache_file TEXT PRIMARY KEY,request_digest TEXT NOT NULL,"
                "imported_at TEXT NOT NULL,job_count INTEGER NOT NULL,summary_json TEXT NOT NULL)"
            )
            self.db.execute(VISIBILITY_VIEW_SQL)
            self.db.execute(f"PRAGMA user_version={SCHEMA_VERSION}")

    def completed_run(self, run_id):
        row = self.db.execute("SELECT summary_json FROM runs WHERE run_id=?", (run_id,)).fetchone()
        return None if row is None else strict_json(row[0])

    def completed_cache_import(self, cache_file):
        if self.schema_version < 3:
            return None
        row = self.db.execute(
            "SELECT summary_json FROM provider_cache_imports WHERE cache_file=?", (cache_file,)
        ).fetchone()
        return None if row is None else strict_json(row[0])

    def publish_cache_import(self, cache_file, record, jobs, results):
        existing = self.completed_cache_import(cache_file)
        if existing is not None:
            return {**existing, "import_reused": True}
        if len(jobs) != len(results):
            raise ValueError("cache jobs and results differ in length")
        scoped = []
        seen = set()
        for job, result in zip(jobs, results, strict=True):
            options = request_options_from_job(job)
            identity = (result["share_class_figi"], digest(options))
            if identity in seen:
                raise ValueError("cache repeats a share-class FIGI request scope")
            seen.add(identity)
            scoped.append((options, result))
        imported_at = utc_now()
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            if self.completed_cache_import(cache_file) is not None:
                return {**self.completed_cache_import(cache_file), "import_reused": True}
            accepted = [self._accept_observation(result, options) for options, result in scoped]
            selected_figis = sorted({result["share_class_figi"] for _, result in scoped})
            placeholders = ",".join("?" for _ in selected_figis)
            visibility = {
                row[0]: row[1]
                for row in self.db.execute(
                    "SELECT openfigi_visibility,count(*) FROM openfigi_visibility "
                    f"WHERE share_class_figi IN ({placeholders}) GROUP BY openfigi_visibility",
                    selected_figis,
                )
            }
            option_scopes = {}
            for options, _ in scoped:
                key = canonical(options)
                option_scopes[key] = option_scopes.get(key, 0) + 1
            summary = {
                "schema": "figi.provider_cache_import",
                "version": SCHEMA_VERSION,
                "cache_file": cache_file,
                "request_digest": hashlib.sha256(record["request"].encode()).hexdigest(),
                "retrieved_at": record["retrieved_at"],
                "imported_at": imported_at,
                "jobs": len(jobs),
                "share_class_figis": len(selected_figis),
                "mapped_jobs": sum(bool(result["data"]) for _, result in scoped),
                "record_count": sum(len(result["data"]) for _, result in scoped),
                "warnings": sum(result["warning"] is not None for _, result in scoped),
                "errors": sum(result["error"] is not None for _, result in scoped),
                "request_scopes": option_scopes,
                "openfigi_visibility": visibility,
                "observation_ids": accepted,
                "provider_only": True,
                "import_reused": False,
            }
            self.db.execute(
                "INSERT INTO provider_cache_imports VALUES(?,?,?,?,?)",
                (
                    cache_file,
                    summary["request_digest"],
                    imported_at,
                    len(jobs),
                    canonical(summary),
                ),
            )
        return summary

    def visibility(self, value=None):
        if self.schema_version < 3:
            return []
        parameters = ()
        condition = ""
        if value is not None:
            condition = "WHERE share_class_figi=?"
            parameters = (validate_figi(value),)
        return [
            dict(row)
            for row in self.db.execute(
                "SELECT share_class_figi,default_observation_id,default_record_count,default_warning,"
                "default_retrieved_at,expanded_observation_id,expanded_record_count,expanded_warning,"
                "expanded_retrieved_at,openfigi_visibility "
                f"FROM openfigi_visibility {condition} ORDER BY share_class_figi",
                parameters,
            )
        ]

    def current(self, figis, options_digest):
        if not figis:
            return {}
        rows = []
        cache_column = "cache_file" if self.schema_version >= 2 else "NULL AS cache_file"
        for batch in chunks(figis, 500):
            placeholders = ",".join("?" for _ in batch)
            rows.extend(
                self.db.execute(
                    "SELECT id,share_class_figi,response_json,response_digest,"
                    f"{cache_column},warning,error,first_received_at,last_checked_at "
                    "FROM observations WHERE is_current_version=1 AND options_digest=? "
                    f"AND share_class_figi IN ({placeholders})",
                    (options_digest, *batch),
                ).fetchall()
            )
        return {
            row["share_class_figi"]: {
                "observation_id": row["id"],
                "share_class_figi": row["share_class_figi"],
                "response_json": row["response_json"],
                "response_digest": row["response_digest"],
                "cache_file": row["cache_file"],
                "warning": row["warning"],
                "error": row["error"],
                "retrieved_at": row["last_checked_at"],
                "data": strict_json(row["response_json"]).get("data", []),
            }
            for row in rows
        }

    def current_scope(self, figis, options_digest):
        """Read the accepted per-FIGI scope boundary without decoding retained responses."""
        rows = []
        for batch in chunks(figis, 500):
            placeholders = ",".join("?" for _ in batch)
            rows.extend(
                self.db.execute(
                    "SELECT o.id,o.share_class_figi,o.last_checked_at,o.cache_file,o.warning,o.error,"
                    "count(r.ordinal) AS record_count FROM observations o "
                    "LEFT JOIN records r ON r.observation_id=o.id "
                    "WHERE o.is_current_version=1 AND o.options_digest=? "
                    f"AND o.share_class_figi IN ({placeholders}) "
                    "GROUP BY o.id,o.share_class_figi,o.last_checked_at,o.cache_file,o.warning,o.error",
                    (options_digest, *batch),
                ).fetchall()
            )
        return {row["share_class_figi"]: dict(row) for row in rows}

    def _accept_observation(self, result, options):
        options = validate_request_options(options)
        options_json = canonical(options)
        options_digest = hashlib.sha256(options_json.encode()).hexdigest()
        include_unlisted = int(options.get("include_unlisted_equities", False))
        exchange_code = options.get("exchange_code")
        mic_code = options.get("mic_code")
        current = self.db.execute(
            "SELECT id,response_digest,cache_file FROM observations WHERE share_class_figi=? AND options_digest=? "
            "AND is_current_version=1",
            (result["share_class_figi"], options_digest),
        ).fetchone()
        if current is not None and current["response_digest"] == result["response_digest"]:
            self.db.execute(
                "UPDATE observations SET last_checked_at=?,cache_file=coalesce(cache_file,?) WHERE id=?",
                (result["retrieved_at"], result["cache_file"], current["id"]),
            )
            return current["id"]
        existing = self.db.execute(
            "SELECT id FROM observations WHERE share_class_figi=? AND options_digest=? AND response_digest=?",
            (result["share_class_figi"], options_digest, result["response_digest"]),
        ).fetchone()
        if current is not None:
            self.db.execute("UPDATE observations SET is_current_version=0 WHERE id=?", (current["id"],))
        if existing is not None:
            self.db.execute(
                "UPDATE observations SET is_current_version=1,last_checked_at=?,"
                "cache_file=coalesce(cache_file,?) WHERE id=?",
                (result["retrieved_at"], result["cache_file"], existing["id"]),
            )
            return existing["id"]
        version = self.db.execute(
            "SELECT coalesce(max(version_int),0)+1 FROM observations "
            "WHERE share_class_figi=? AND options_digest=?",
            (result["share_class_figi"], options_digest),
        ).fetchone()[0]
        cursor = self.db.execute(
            "INSERT INTO observations(share_class_figi,options_digest,request_options_json,"
            "include_unlisted_equities,exchange_code,mic_code,version_int,is_current_version,"
            "first_received_at,last_checked_at,response_digest,cache_file,warning,error,response_json) "
            "VALUES(?,?,?,?,?,?,?,1,?,?,?,?,?,?,?)",
            (
                result["share_class_figi"],
                options_digest,
                options_json,
                include_unlisted,
                exchange_code,
                mic_code,
                version,
                result["retrieved_at"],
                result["retrieved_at"],
                result["response_digest"],
                result["cache_file"],
                result["warning"],
                result["error"],
                result["response_json"],
            ),
        )
        identifier = cursor.lastrowid
        for ordinal, row in enumerate(result["data"]):
            self.db.execute(
                "INSERT INTO records VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    identifier,
                    ordinal,
                    row.get("figi"),
                    row.get("compositeFIGI"),
                    row.get("shareClassFIGI"),
                    row.get("ticker"),
                    row.get("name"),
                    row.get("exchCode"),
                    row.get("securityType"),
                    row.get("securityType2"),
                    row.get("marketSector"),
                    row.get("securityDescription"),
                    canonical(row),
                ),
            )
        return identifier

    def publish_run(self, run_id, selection, options, resolved, queried, requested_at):
        existing = self.completed_run(run_id)
        if existing is not None:
            return {**existing, "run_reused": True}
        options_json = canonical(options)
        completed_at = utc_now()
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            selection_json = canonical({key: value for key, value in selection.items() if key != "selection_id"})
            selected = self.db.execute(
                "SELECT selection_json FROM source_selections WHERE selection_id=?",
                (selection["selection_id"],),
            ).fetchone()
            if selected is not None and selected[0] != selection_json:
                raise ValueError("source selection identity has conflicting content")
            self.db.execute(
                "INSERT OR IGNORE INTO source_selections VALUES(?,?)",
                (selection["selection_id"], selection_json),
            )
            for value in selection["figis"]:
                for source in selection["inputs"][value]:
                    self.db.execute(
                        "INSERT OR IGNORE INTO source_observations VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
                        (
                            selection["selection_id"],
                            source["observation_id"],
                            source["ticker"],
                            source["query_date"],
                            source["cik"],
                            source["composite_figi"],
                            source["share_class_figi"],
                            source["security_type"],
                            source["primary_exchange"],
                            None if source["active"] is None else int(source["active"]),
                            source["name"],
                            source["result_digest"],
                        ),
                    )
                    for link in source["links"]:
                        self.db.execute(
                            "INSERT OR IGNORE INTO source_links VALUES(?,?,?,?)",
                            (
                                selection["selection_id"],
                                source["observation_id"],
                                link["public_id"],
                                link["range_id"],
                            ),
                        )
            accepted = []
            for value in selection["figis"]:
                result = resolved[value]
                carried = value not in queried
                identifier = result.get("observation_id")
                if identifier is None:
                    identifier = self._accept_observation(result, options)
                accepted.append((value, identifier, carried, result))
            summary = {
                "schema": "figi.experiment_run",
                "version": SCHEMA_VERSION,
                "run_id": run_id,
                "source_selection_id": selection["selection_id"],
                "source_import": selection["source_import"],
                "source_export_id": selection["source_export_id"],
                "catalogue_generation": selection["catalogue_generation"],
                "request_options": options,
                "requested_figis": len(accepted),
                "queried_figis": len(queried),
                "carried_figis": len(accepted) - len(queried),
                "mapped_figis": sum(bool(result["data"]) for *_, result in accepted),
                "record_count": sum(len(result["data"]) for *_, result in accepted),
                "warnings": sum(result["warning"] is not None for *_, result in accepted),
                "errors": sum(result["error"] is not None for *_, result in accepted),
                "requested_at": requested_at,
                "completed_at": completed_at,
                "complete": True,
                "run_reused": False,
            }
            self.db.execute(
                "INSERT INTO runs VALUES(?,?,?,?,?,?)",
                (
                    run_id,
                    selection["selection_id"],
                    options_json,
                    requested_at,
                    completed_at,
                    canonical(summary),
                ),
            )
            for ordinal, (value, identifier, carried, _) in enumerate(accepted):
                self.db.execute(
                    "INSERT INTO run_results VALUES(?,?,?,?,?,?)",
                    (
                        run_id,
                        ordinal,
                        value,
                        identifier,
                        int(carried),
                        canonical(selection["inputs"][value]),
                    ),
                )
        return summary

    def lookup(self, value):
        value = validate_figi(value)
        cache_column = "cache_file" if self.schema_version >= 2 else "NULL AS cache_file"
        scope_columns = (
            "request_options_json,include_unlisted_equities,exchange_code,mic_code"
            if self.schema_version >= 3
            else "NULL AS request_options_json,0 AS include_unlisted_equities,"
            "NULL AS exchange_code,NULL AS mic_code"
        )
        rows = self.db.execute(
            "SELECT id,options_digest,version_int,is_current_version,first_received_at,last_checked_at,"
            f"{cache_column},{scope_columns},warning,error,response_json "
            "FROM observations WHERE share_class_figi=? "
            "ORDER BY options_digest,version_int",
            (value,),
        ).fetchall()
        visibility = self.visibility(value)
        output = []
        for row in rows:
            runs = self.db.execute(
                "SELECT rr.run_id,rr.carried,rr.source_inputs_json,r.selection_id,r.request_options_json "
                "FROM run_results rr JOIN runs r ON r.run_id=rr.run_id WHERE rr.observation_id=? "
                "ORDER BY rr.run_id",
                (row["id"],),
            ).fetchall()
            output.append(
                {
                    "observation_id": row["id"],
                    "version": row["version_int"],
                    "current": bool(row["is_current_version"]),
                    "first_received_at": row["first_received_at"],
                    "last_checked_at": row["last_checked_at"],
                    "cache_file": row["cache_file"],
                    "request_options": (
                        strict_json(row["request_options_json"])
                        if row["request_options_json"] is not None
                        else None
                    ),
                    "include_unlisted_equities": bool(row["include_unlisted_equities"]),
                    "exchange_code_filter": row["exchange_code"],
                    "mic_code_filter": row["mic_code"],
                    "warning": row["warning"],
                    "error": row["error"],
                    "response": strict_json(row["response_json"]),
                    "openfigi_visibility": visibility[0] if visibility else None,
                    "runs": [
                        {
                            "run_id": item["run_id"],
                            "carried": bool(item["carried"]),
                            "source_selection_id": item["selection_id"],
                            "request_options": strict_json(item["request_options_json"]),
                            "source_inputs": strict_json(item["source_inputs_json"]),
                        }
                        for item in runs
                    ],
                }
            )
        return output

    @staticmethod
    def _distinct(rows, key):
        return sorted({row[key] for row in rows if row[key] is not None})

    def compare(self, value):
        """Compare retained provider observations without declaring either one authoritative."""
        value = validate_figi(value)
        cache_column = "cache_file" if self.schema_version >= 2 else "NULL AS cache_file"
        scope_columns = (
            "request_options_json,include_unlisted_equities,exchange_code,mic_code"
            if self.schema_version >= 3
            else "NULL AS request_options_json,0 AS include_unlisted_equities,"
            "NULL AS exchange_code,NULL AS mic_code"
        )
        observations = self.db.execute(
            "SELECT id,options_digest,version_int,first_received_at,last_checked_at,"
            f"{cache_column},{scope_columns},warning,error "
            "FROM observations WHERE share_class_figi=? AND is_current_version=1 "
            "ORDER BY options_digest",
            (value,),
        ).fetchall()
        comparisons = []
        for observation in observations:
            provider = self.db.execute(
                "SELECT figi,composite_figi,share_class_figi,ticker,name,exchange_code,security_type,"
                "security_type2,market_sector,security_description FROM records "
                "WHERE observation_id=? ORDER BY ordinal",
                (observation["id"],),
            ).fetchall()
            source = self.db.execute(
                "SELECT DISTINCT so.selection_id,so.source_observation_id,so.ticker,so.query_date,so.cik,"
                "so.composite_figi,so.share_class_figi,so.security_type,so.primary_exchange,so.active,so.name,"
                "so.result_digest FROM run_results rr JOIN runs r ON r.run_id=rr.run_id "
                "JOIN source_observations so ON so.selection_id=r.selection_id "
                "AND so.share_class_figi=rr.share_class_figi "
                "WHERE rr.observation_id=? ORDER BY so.selection_id,so.source_observation_id",
                (observation["id"],),
            ).fetchall()
            links = self.db.execute(
                "SELECT DISTINCT sl.public_id,sl.range_id FROM run_results rr "
                "JOIN runs r ON r.run_id=rr.run_id JOIN source_observations so "
                "ON so.selection_id=r.selection_id AND so.share_class_figi=rr.share_class_figi "
                "JOIN source_links sl ON sl.selection_id=so.selection_id "
                "AND sl.source_observation_id=so.source_observation_id "
                "WHERE rr.observation_id=? ORDER BY sl.public_id,sl.range_id",
                (observation["id"],),
            ).fetchall()
            options = (
                [strict_json(observation["request_options_json"])]
                if observation["request_options_json"] is not None
                else [
                    strict_json(row[0])
                    for row in self.db.execute(
                        "SELECT DISTINCT r.request_options_json FROM run_results rr "
                        "JOIN runs r ON r.run_id=rr.run_id WHERE rr.observation_id=? "
                        "ORDER BY r.request_options_json",
                        (observation["id"],),
                    )
                ]
            )
            source_composites = self._distinct(source, "composite_figi")
            source_tickers = self._distinct(source, "ticker")
            openfigi_composites = self._distinct(provider, "composite_figi")
            openfigi_tickers = self._distinct(provider, "ticker")
            comparisons.append(
                {
                    "observation_id": observation["id"],
                    "version": observation["version_int"],
                    "first_received_at": observation["first_received_at"],
                    "last_checked_at": observation["last_checked_at"],
                    "request_options": options,
                    "massive": {
                        "observation_ids": self._distinct(source, "source_observation_id"),
                        "ciks": self._distinct(source, "cik"),
                        "tickers": source_tickers,
                        "query_dates": self._distinct(source, "query_date"),
                        "composite_figis": source_composites,
                        "share_class_figis": self._distinct(source, "share_class_figi"),
                        "security_types": self._distinct(source, "security_type"),
                        "primary_exchanges": self._distinct(source, "primary_exchange"),
                        "names": self._distinct(source, "name"),
                    },
                    "alpaca": {
                        "public_ids": sorted({row["public_id"] for row in links}),
                        "range_ids": sorted({row["range_id"] for row in links}),
                    },
                    "openfigi": {
                        "cache_file": observation["cache_file"],
                        "include_unlisted_equities": bool(observation["include_unlisted_equities"]),
                        "exchange_code_filter": observation["exchange_code"],
                        "mic_code_filter": observation["mic_code"],
                        "warning": observation["warning"],
                        "error": observation["error"],
                        "records": len(provider),
                        "figis": self._distinct(provider, "figi"),
                        "composite_figis": openfigi_composites,
                        "share_class_figis": self._distinct(provider, "share_class_figi"),
                        "tickers": openfigi_tickers,
                        "names": self._distinct(provider, "name"),
                        "exchange_codes": self._distinct(provider, "exchange_code"),
                        "security_types": self._distinct(provider, "security_type"),
                        "security_types2": self._distinct(provider, "security_type2"),
                        "market_sectors": self._distinct(provider, "market_sector"),
                        "security_descriptions": self._distinct(provider, "security_description"),
                    },
                    "exact_comparison": {
                        "share_class_figi_consistent": self._distinct(provider, "share_class_figi")
                        in ([], [value]),
                        "massive_composites_present_in_openfigi": {
                            item: item in openfigi_composites for item in source_composites
                        },
                        "massive_tickers_present_in_openfigi": {
                            item: item in openfigi_tickers for item in source_tickers
                        },
                        "note": "Exact strings only; no ticker, exchange, name or type crosswalk is inferred.",
                    },
                }
            )
        return {"share_class_figi": value, "comparisons": comparisons}

    def search(self, *, cik=None, ticker=None, public_id=None, composite_figi=None, figi=None, limit=100):
        if not any((cik, ticker, public_id, composite_figi, figi)):
            raise ValueError("search requires at least one identifier")
        if not 1 <= limit <= 100:
            raise ValueError("search limit must be between 1 and 100")
        candidates = None

        def intersect(values):
            nonlocal candidates
            values = set(values)
            candidates = values if candidates is None else candidates & values

        for column, value in (("cik", cik), ("ticker", ticker), ("composite_figi", composite_figi)):
            if value is None:
                continue
            rows = self.db.execute(
                f"SELECT DISTINCT share_class_figi FROM source_observations WHERE {column}=?", (value,)
            )
            source_values = {row[0] for row in rows}
            if column in {"composite_figi", "ticker"}:
                source_values.update(
                    row[0]
                    for row in self.db.execute(
                        f"SELECT DISTINCT share_class_figi FROM records WHERE {column}=?", (value,)
                    )
                )
            intersect(source_values)
        if public_id is not None:
            intersect(
                row[0]
                for row in self.db.execute(
                    "SELECT DISTINCT so.share_class_figi FROM source_links sl JOIN source_observations so "
                    "ON so.selection_id=sl.selection_id AND so.source_observation_id=sl.source_observation_id "
                    "WHERE sl.public_id=?",
                    (public_id,),
                )
            )
        if figi is not None:
            intersect(
                row[0]
                for row in self.db.execute("SELECT DISTINCT share_class_figi FROM records WHERE figi=?", (figi,))
            )
        selected = sorted(candidates or ())[:limit]
        return {
            "query": {
                "cik": cik,
                "ticker": ticker,
                "public_id": public_id,
                "composite_figi": composite_figi,
                "figi": figi,
            },
            "matches": [self.compare(value) for value in selected],
            "match_count": len(candidates or ()),
            "returned_matches": len(selected),
            "truncated": len(candidates or ()) > limit,
        }

    def stats(self):
        visibility = (
            {
                row[0]: row[1]
                for row in self.db.execute(
                    "SELECT openfigi_visibility,count(*) FROM openfigi_visibility "
                    "GROUP BY openfigi_visibility ORDER BY openfigi_visibility"
                )
            }
            if self.schema_version >= 3
            else {}
        )
        return {
            "database": str(self.path),
            "source_selections": self.db.execute("SELECT count(*) FROM source_selections").fetchone()[0],
            "source_observations": self.db.execute("SELECT count(*) FROM source_observations").fetchone()[0],
            "source_links": self.db.execute("SELECT count(*) FROM source_links").fetchone()[0],
            "runs": self.db.execute("SELECT count(*) FROM runs").fetchone()[0],
            "observations": self.db.execute("SELECT count(*) FROM observations").fetchone()[0],
            "cache_bound_observations": (
                self.db.execute("SELECT count(*) FROM observations WHERE cache_file IS NOT NULL").fetchone()[0]
                if self.schema_version >= 2
                else 0
            ),
            "current_figis": self.db.execute(
                "SELECT count(DISTINCT share_class_figi) FROM observations WHERE is_current_version=1"
            ).fetchone()[0],
            "records": self.db.execute("SELECT count(*) FROM records").fetchone()[0],
            "current_errors": self.db.execute(
                "SELECT count(*) FROM observations WHERE is_current_version=1 AND error IS NOT NULL"
            ).fetchone()[0],
            "current_warnings": self.db.execute(
                "SELECT count(*) FROM observations WHERE is_current_version=1 AND warning IS NOT NULL"
            ).fetchone()[0],
            "provider_cache_imports": (
                self.db.execute("SELECT count(*) FROM provider_cache_imports").fetchone()[0]
                if self.schema_version >= 3
                else 0
            ),
            "include_unlisted_observations": (
                self.db.execute(
                    "SELECT count(*) FROM observations WHERE include_unlisted_equities=1"
                ).fetchone()[0]
                if self.schema_version >= 3
                else 0
            ),
            "openfigi_visibility": visibility,
        }


def ingest_mapping_cache(cache_file, database=DEFAULT_DATABASE, *, cache_root=ROOT):
    if not isinstance(cache_file, str) or CACHE_FILE.fullmatch(cache_file) is None:
        raise ValueError("cache file must be a lowercase MD5 JSON filename")
    with ExperimentStore(database) as store:
        completed = store.completed_cache_import(cache_file)
        if completed is not None:
            return {**completed, "import_reused": True}
        path = experiment_path(cache_root) / "http_cache" / cache_file
        record = strict_json(path.read_text())
        request = record.get("request") if isinstance(record, dict) else None
        if not isinstance(request, str) or cache_name(request) != cache_file:
            raise ValueError("cache filename does not match its canonical request")
        validate_cache_record(record, request, require_completed=True)
        prefix = "POST /v3/mapping\n"
        if not request.startswith(prefix):
            raise ValueError("cache does not contain an OpenFIGI mapping request")
        jobs = strict_json(request[len(prefix) :])
        if not isinstance(jobs, list) or not 1 <= len(jobs) <= MAX_JOBS_PER_REQUEST:
            raise ValueError("cache mapping request has an invalid job count")
        for job in jobs:
            request_options_from_job(job)
        if mapping_request(jobs) != request:
            raise ValueError("cache request is not canonical")
        response = decode_mapping(record)
        results = validate_mapping(response, jobs, cache_file=cache_file)
        return store.publish_cache_import(cache_file, record, jobs, results)


def summarize_provider_scope(rows):
    values = list(rows.values())
    warnings = {}
    errors = {}
    for row in values:
        if row["warning"] is not None:
            warnings[row["warning"]] = warnings.get(row["warning"], 0) + 1
        if row["error"] is not None:
            errors[row["error"]] = errors.get(row["error"], 0) + 1
    retrieved = [row["last_checked_at"] for row in values]
    mapped = sum(row["record_count"] > 0 for row in values)
    return {
        "observed_figis": len(values),
        "mapped_figis": mapped,
        "unmapped_figis": len(values) - mapped,
        "record_count": sum(row["record_count"] for row in values),
        "warnings": sum(warnings.values()),
        "warning_messages": dict(sorted(warnings.items())),
        "errors": sum(errors.values()),
        "error_messages": dict(sorted(errors.items())),
        "cache_files": len({row["cache_file"] for row in values}),
        "first_retrieved_at": min(retrieved) if retrieved else None,
        "last_retrieved_at": max(retrieved) if retrieved else None,
    }


def update_expanded_universe(
    source_database,
    database,
    *,
    source_import=None,
    key=None,
    transport=fetch_mapping,
    limiter=None,
    cache_root=ROOT,
):
    """Acquire the current FIGI universe with only the provider's expanded mapping scope."""
    universe = select_provider_universe(source_database, source_import=source_import)
    options = request_options(include_unlisted_equities=True)
    options_digest = digest(options)
    api_key = key or os.environ.get("OPEN_FIGI_API_KEY")
    client = MappingClient(cache_root, transport=transport, limiter=limiter)
    batch_summaries = []
    with ExperimentStore(database) as store:
        accepted = store.current_scope(universe["figis"], options_digest)
        carried = len(accepted)
        pending = [value for value in universe["figis"] if value not in accepted]
        pending_batches = chunks(pending, MAX_JOBS_PER_REQUEST)
        for number, batch in enumerate(pending_batches, start=1):
            jobs = mapping_jobs(batch, options)
            cache_record, cache_hit, filename, results = client.get(jobs, key=api_key)
            published = store.publish_cache_import(filename, cache_record, jobs, results)
            if published["import_reused"]:
                raise RuntimeError("provider cache import exists without its accepted observation scope")
            for observation_id, result in zip(published["observation_ids"], results, strict=True):
                accepted[result["share_class_figi"]] = {
                    "id": observation_id,
                    "share_class_figi": result["share_class_figi"],
                    "last_checked_at": result["retrieved_at"],
                    "cache_file": filename,
                    "warning": result["warning"],
                    "error": result["error"],
                    "record_count": len(result["data"]),
                }
            batch_summaries.append(published)
            print(
                json.dumps(
                    {
                        "event": "openfigi_expanded_batch",
                        "batch": number,
                        "batches": len(pending_batches),
                        "figis": len(batch),
                        "mapped_figis": published["mapped_jobs"],
                        "records": published["record_count"],
                        "warnings": published["warnings"],
                        "errors": published["errors"],
                        "cache_hit": cache_hit,
                    }
                ),
                file=sys.stderr,
                flush=True,
            )
    scope = summarize_provider_scope(accepted)
    return {
        "schema": "figi.expanded_universe_update",
        "version": SCHEMA_VERSION,
        "selection_id": universe["selection_id"],
        "source_import": universe["source_import"],
        "source_export_id": universe["source_export_id"],
        "catalogue_generation": universe["catalogue_generation"],
        "request_options": options,
        "selected_figis": len(universe["figis"]),
        "carried_figis": carried,
        "processed_figis": len(pending),
        "batch_count": len(batch_summaries),
        "provider_only": True,
        "upstream_rows_or_links_retained": False,
        "complete": scope["observed_figis"] == len(universe["figis"]),
        "scope": scope,
        "http_cache_hits": client.cache_hits,
        "network_requests": client.network_requests,
        "rate_limits": client.rate_limits,
        "rate_limit": RATE_LIMITS["mapping"],
    }


def selection_batch(selection, figis):
    if figis == selection["figis"]:
        return selection
    binding = {key: value for key, value in selection.items() if key != "selection_id"}
    binding["figis"] = figis
    binding["inputs"] = {value: selection["inputs"][value] for value in figis}
    return {**binding, "selection_id": digest(binding)}


def run_selection(
    store,
    selection,
    options,
    *,
    refresh,
    refresh_token,
    requested_at,
    key,
    client,
):
    options_digest = digest(options)
    identity = {
        "schema": "figi.experiment_operation",
        "version": SCHEMA_VERSION,
        "selection_id": selection["selection_id"],
        "request_options": options,
        "figis": selection["figis"],
    }
    run_id = digest({**identity, **({"refresh_requested_at": refresh_token} if refresh else {})})
    completed = store.completed_run(run_id)
    if completed is not None:
        return {**completed, "run_reused": True}
    carried = {} if refresh else store.current(selection["figis"], options_digest)
    pending = [value for value in selection["figis"] if value not in carried]
    fresh = {}
    if pending:
        jobs = mapping_jobs(pending, options)
        _, _, _, results = client.get(jobs, key=key, fresh=refresh)
        fresh = {row["share_class_figi"]: row for row in results}
    return store.publish_run(
        run_id,
        selection,
        options,
        {**carried, **fresh},
        set(pending),
        requested_at,
    )


def summarize_batches(selection, options, summaries, refresh_token):
    identity = {
        "schema": "figi.experiment_batch_operation",
        "version": SCHEMA_VERSION,
        "source_selection_id": selection["selection_id"],
        "request_options": options,
        "figis": selection["figis"],
    }
    if refresh_token is not None:
        identity["refresh_requested_at"] = refresh_token
    return {
        "schema": "figi.experiment_batch_operation",
        "version": SCHEMA_VERSION,
        "operation_id": digest(identity),
        "source_selection_id": selection["selection_id"],
        "source_import": selection["source_import"],
        "source_export_id": selection["source_export_id"],
        "catalogue_generation": selection["catalogue_generation"],
        "request_options": options,
        "batch_count": len(summaries),
        "run_ids": [summary["run_id"] for summary in summaries],
        "requested_figis": sum(summary["requested_figis"] for summary in summaries),
        "queried_figis": sum(summary["queried_figis"] for summary in summaries),
        "carried_figis": sum(summary["carried_figis"] for summary in summaries),
        "mapped_figis": sum(summary["mapped_figis"] for summary in summaries),
        "record_count": sum(summary["record_count"] for summary in summaries),
        "warnings": sum(summary["warnings"] for summary in summaries),
        "errors": sum(summary["errors"] for summary in summaries),
        "complete": all(summary["complete"] for summary in summaries),
        "all_runs_reused": all(summary["run_reused"] for summary in summaries),
        "rate_limit": RATE_LIMITS["mapping"],
    }


def run_experiment(
    source_database,
    database,
    *,
    source_import=None,
    figis=(),
    limit=None,
    all_figis=False,
    include_unlisted_equities=False,
    refresh=False,
    key=None,
    transport=fetch_mapping,
    limiter=None,
    cache_root=ROOT,
):
    selection = select_source(
        source_database,
        source_import=source_import,
        figis=figis,
        limit=limit,
        all_figis=all_figis,
    )
    options = request_options(include_unlisted_equities=include_unlisted_equities)
    requested_at = utc_now()
    refresh_token = requested_at if refresh else None
    api_key = key or os.environ.get("OPEN_FIGI_API_KEY")
    client = MappingClient(cache_root, transport=transport, limiter=limiter)
    selections = [
        selection_batch(selection, batch) for batch in chunks(selection["figis"], MAX_JOBS_PER_REQUEST)
    ]
    with ExperimentStore(database) as store:
        summaries = [
            run_selection(
                store,
                item,
                options,
                refresh=refresh,
                refresh_token=refresh_token,
                requested_at=requested_at,
                key=api_key,
                client=client,
            )
            for item in selections
        ]
    result = (
        summaries[0] if len(summaries) == 1 else summarize_batches(selection, options, summaries, refresh_token)
    )
    return {
        **result,
        "http_cache_hits": client.cache_hits,
        "network_requests": client.network_requests,
        "rate_limits": client.rate_limits,
    }


def add_source_arguments(parser):
    parser.add_argument("--source-database", default=str(DEFAULT_SOURCE_DATABASE))
    parser.add_argument("--source-import", help="exact completed CIK import source; defaults to latest")
    selected = parser.add_mutually_exclusive_group(required=True)
    selected.add_argument("--figi", action="append", dest="figis", help="share-class FIGI; repeat as needed")
    selected.add_argument("--limit", type=int, help="first N distinct FIGIs from the selected import")
    selected.add_argument("--all", action="store_true", dest="all_figis", help="all distinct FIGIs")
    parser.add_argument(
        "--include-unlisted-equities",
        action="store_true",
        help="retain a distinct OpenFIGI scope that includes unlisted and delisted equities",
    )


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--version", action="version", version=str(VERSION))
    commands = parser.add_subparsers(dest="command", required=True)
    plan = commands.add_parser("plan", help="show the exact source-bound request without HTTP or writes")
    add_source_arguments(plan)
    plan.add_argument("--summary-only", action="store_true", help="omit full source rows and request bodies")
    update = commands.add_parser("update", help="query missing FIGIs and publish an experimental SQLite run")
    add_source_arguments(update)
    update.add_argument("--database", default=str(DEFAULT_DATABASE))
    update.add_argument("--refresh", action="store_true", help="query even when a current result exists")
    expanded = commands.add_parser(
        "update-expanded",
        help="acquire every current share-class FIGI as provider-only expanded mapping evidence",
    )
    expanded.add_argument("--source-database", default=str(DEFAULT_SOURCE_DATABASE))
    expanded.add_argument("--source-import", help="exact completed CIK import source; defaults to latest")
    expanded.add_argument("--database", default=str(DEFAULT_DATABASE))
    ingest = commands.add_parser(
        "ingest-cache", help="publish one accepted raw mapping cache as provider-only SQL evidence"
    )
    ingest.add_argument("cache_file")
    ingest.add_argument("--database", default=str(DEFAULT_DATABASE))
    lookup = commands.add_parser("lookup", help="read retained OpenFIGI observations without HTTP")
    lookup.add_argument("figi")
    lookup.add_argument("--database", default=str(DEFAULT_DATABASE))
    stats = commands.add_parser("stats", help="summarize the experimental SQLite boundary")
    stats.add_argument("--database", default=str(DEFAULT_DATABASE))
    visibility = commands.add_parser(
        "visibility", help="read OpenFIGI-only listed/unlisted request-scope evidence"
    )
    visibility.add_argument("figi", nargs="?")
    visibility.add_argument("--database", default=str(DEFAULT_DATABASE))
    compare = commands.add_parser("compare", help="compare retained Alpaca, Massive and OpenFIGI observations")
    compare.add_argument("figi")
    compare.add_argument("--database", default=str(DEFAULT_DATABASE))
    search = commands.add_parser("search", help="query across retained Alpaca, Massive and OpenFIGI identifiers")
    search.add_argument("--database", default=str(DEFAULT_DATABASE))
    search.add_argument("--cik")
    search.add_argument("--ticker")
    search.add_argument("--public-id")
    search.add_argument("--composite-figi")
    search.add_argument("--instrument-figi")
    search.add_argument("--limit", type=int, default=100)
    args = parser.parse_args(argv)
    try:
        if args.command == "plan":
            selection = select_source(
                args.source_database,
                source_import=args.source_import,
                figis=args.figis or (),
                limit=args.limit,
                all_figis=args.all_figis,
            )
            options = request_options(include_unlisted_equities=args.include_unlisted_equities)
            request_batches = []
            for number, batch in enumerate(chunks(selection["figis"], MAX_JOBS_PER_REQUEST), start=1):
                jobs = mapping_jobs(batch, options)
                request = mapping_request(jobs)
                request_batches.append(
                    {
                        "number": number,
                        "job_count": len(jobs),
                        "cache_file": cache_name(request),
                        **({} if args.summary_only else {"request": request, "jobs": jobs}),
                    }
                )
            source = (
                {key: value for key, value in selection.items() if key not in {"inputs", "figis"}}
                if args.summary_only
                else selection
            )
            result = {
                "schema": "figi.experiment_plan",
                "version": SCHEMA_VERSION,
                "source_selection": source,
                "selected_figis": len(selection["figis"]),
                "request_options": options,
                "request_batches": request_batches,
                "planned_provider_requests": len(request_batches),
                "rate_limit": RATE_LIMITS["mapping"],
                "effects": {"provider_requests": 0, "writes": False},
            }
        elif args.command == "update":
            with (ROOT / ".run.lock").open("a") as lock:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                result = run_experiment(
                    args.source_database,
                    args.database,
                    source_import=args.source_import,
                    figis=args.figis or (),
                    limit=args.limit,
                    all_figis=args.all_figis,
                    include_unlisted_equities=args.include_unlisted_equities,
                    refresh=args.refresh,
                )
        elif args.command == "update-expanded":
            with (ROOT / ".run.lock").open("a") as lock:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                result = update_expanded_universe(
                    args.source_database,
                    args.database,
                    source_import=args.source_import,
                )
        elif args.command == "ingest-cache":
            with (ROOT / ".run.lock").open("a") as lock:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                result = ingest_mapping_cache(args.cache_file, args.database)
        elif args.command in {"lookup", "stats", "visibility", "compare", "search"}:
            with ExperimentStore(args.database, readonly=True) as store:
                if args.command == "lookup":
                    result = store.lookup(args.figi)
                elif args.command == "compare":
                    result = store.compare(args.figi)
                elif args.command == "search":
                    result = store.search(
                        cik=args.cik,
                        ticker=args.ticker,
                        public_id=args.public_id,
                        composite_figi=args.composite_figi,
                        figi=args.instrument_figi,
                        limit=args.limit,
                    )
                elif args.command == "visibility":
                    result = store.visibility(args.figi)
                else:
                    result = store.stats()
        print(json.dumps(result, indent=2, ensure_ascii=False, allow_nan=False))
        return 0
    except (OSError, RuntimeError, ValueError, KeyError, TypeError, sqlite3.Error) as error:
        print(f"FIGI experiment failed: {error}")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
