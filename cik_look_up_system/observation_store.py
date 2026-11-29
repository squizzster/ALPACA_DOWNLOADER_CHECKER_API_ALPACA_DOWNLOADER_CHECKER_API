"""Import completed CIK decisions into an offline, ticker/date SQLite boundary."""

import argparse
import json
import sqlite3
from collections import Counter

from lookup import ORIGIN, ROOT, VERSION, local_path, utc_now
from meta_plan import canonical, digest

SCHEMA_VERSION = 2
DEFAULT_DATABASE = ROOT / "state" / "cik_observations.sqlite3"

PROMOTED_FIELDS = (
    "cik",
    "composite_figi",
    "share_class_figi",
    "security_type",
    "primary_exchange",
    "active",
    "name",
)


def provider_value(observation, key, expected):
    """Project one unambiguous provider value without choosing between conflicts."""
    matches = observation.get("provider_matches", [])
    if not isinstance(matches, list) or not all(isinstance(row, dict) for row in matches):
        raise ValueError("provider matches must be a list of objects")
    values = set()
    for match in matches:
        value = match.get(key)
        if value is None:
            continue
        if expected is bool:
            if type(value) is not bool:
                return None
        elif not isinstance(value, expected):
            return None
        values.add(value)
    if len(values) != 1:
        return None
    return next(iter(values))


def material_result(observation):
    """Exclude request/retrieval provenance from result-version equality."""
    matches = observation.get("provider_matches", [])
    if not isinstance(matches, list) or not all(isinstance(row, dict) for row in matches):
        raise ValueError("provider matches must be a list of objects")
    candidates = observation.get("cik_candidates", [])
    if not isinstance(candidates, list) or not all(isinstance(value, str) for value in candidates):
        raise ValueError("CIK candidates must be a list of strings")
    return {
        "disposition": observation["disposition"],
        "cik": observation.get("cik"),
        "cik_candidates": sorted(set(candidates)),
        "provider_matches": sorted(matches, key=canonical),
    }


def projected_observation(observation):
    ticker, query_date = observation.get("ticker"), observation.get("query_date")
    if not isinstance(ticker, str) or not ticker or not isinstance(query_date, str) or not query_date:
        raise ValueError("observation requires a ticker and explicit query date")
    result = material_result(observation)
    result_digest = digest((ORIGIN, ticker, query_date, result))
    active = provider_value(observation, "active", bool)
    return {
        "ticker": ticker,
        "query_date": query_date,
        "received_at_utc": observation.get("received_at_utc") or observation.get("retrieved_at"),
        "disposition": observation["disposition"],
        "cik": observation.get("cik"),
        "composite_figi": provider_value(observation, "composite_figi", str),
        "share_class_figi": provider_value(observation, "share_class_figi", str),
        "security_type": provider_value(observation, "type", str),
        "primary_exchange": provider_value(observation, "primary_exchange", str),
        "active": None if active is None else int(active),
        "name": provider_value(observation, "name", str),
        "result_digest": result_digest,
        "result_json": canonical(observation),
    }


def normalized_disposition(row):
    disposition = row.get("disposition")
    if disposition in {"cik_found", "matched_without_cik", "ticker_not_returned", "ambiguous_cik"}:
        return disposition
    candidates = row.get("cik_candidates", [])
    if row.get("cik") is not None:
        return "cik_found"
    if isinstance(candidates, list) and len(set(candidates)) > 1:
        return "ambiguous_cik"
    return "matched_without_cik" if row.get("provider_matches") else "ticker_not_returned"


def normalize_batch_result(row, query_date, report):
    observed = {
        **row,
        "ticker": row["ticker"],
        "query_date": query_date,
        "disposition": normalized_disposition(row),
        "received_at_utc": row.get("received_at_utc") or row.get("retrieved_at") or report.get("retrieved_at"),
    }
    if "request" not in observed and report.get("request"):
        observed["request"] = report["request"]
    if "requests" not in observed and observed.get("request"):
        observed["requests"] = [observed["request"]]
    if "cache_file" not in observed and report.get("cache_file"):
        observed["cache_file"] = report["cache_file"]
    if "cache_files" not in observed and observed.get("cache_file"):
        observed["cache_files"] = [observed["cache_file"]]
    return observed


def normalize_direct_result(row):
    if row.get("completed") is not True:
        return None
    ticker, query_date = row.get("ticker"), row.get("date")
    matches = row.get("provider_matches")
    if matches is None:
        matches = []
        if row.get("provider_ticker") == ticker:
            match = {"ticker": ticker}
            if row.get("provider_name") is not None:
                match["name"] = row["provider_name"]
            if row.get("cik") is not None:
                match["cik"] = row["cik"]
            matches.append(match)
    observed = {
        "ticker": ticker,
        "query_date": query_date,
        "cik": row.get("cik"),
        "cik_candidates": [row["cik"]] if row.get("cik") is not None else [],
        "provider_matches": matches,
        "disposition": "cik_found"
        if row.get("cik") is not None
        else "matched_without_cik"
        if matches
        else "ticker_not_returned",
        "received_at_utc": row.get("received_at_utc") or row.get("retrieved_at"),
        "request": row.get("request"),
        "requests": [row["request"]] if row.get("request") else [],
        "cache_file": row.get("cache_file"),
        "cache_files": [row["cache_file"]] if row.get("cache_file") else [],
    }
    return observed


class ObservationStore:
    """Keep provider observations independent of the lineage that selected them."""

    def __init__(self, path=DEFAULT_DATABASE):
        self.path = local_path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(self.path)
        try:
            self.db.execute("PRAGMA synchronous=NORMAL")
            self.db.execute("PRAGMA foreign_keys=ON")
            version = self.db.execute("PRAGMA user_version").fetchone()[0]
            if version == 0:
                self._create_schema()
            elif version == 1:
                self._migrate_v1()
            elif version != SCHEMA_VERSION:
                raise ValueError("incompatible CIK observation database")
        except BaseException:
            self.db.close()
            raise

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.db.close()

    @staticmethod
    def _observation_table(name="observations"):
        return (
            f"CREATE TABLE {name}("
            "id INTEGER PRIMARY KEY AUTOINCREMENT, provider TEXT NOT NULL, "
            "ticker TEXT NOT NULL, query_date TEXT NOT NULL, "
            "version_int INTEGER NOT NULL CHECK(version_int > 0), "
            "is_current_version INTEGER NOT NULL CHECK(is_current_version IN (0,1)), "
            "received_at_utc TEXT, last_checked_at_utc TEXT, "
            "disposition TEXT NOT NULL, cik TEXT, "
            "composite_figi TEXT, share_class_figi TEXT, security_type TEXT, "
            "primary_exchange TEXT, active INTEGER CHECK(active IN (0,1) OR active IS NULL), "
            "name TEXT, result_digest TEXT NOT NULL, result_json TEXT NOT NULL, "
            "UNIQUE(ticker,query_date,version_int), "
            "UNIQUE(ticker,query_date,result_digest))"
        )

    def _create_schema(self):
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            for statement in (
                "CREATE TABLE imports(source TEXT PRIMARY KEY, plan_id TEXT NOT NULL, "
                "imported_at TEXT NOT NULL, summary_json TEXT NOT NULL)",
                self._observation_table(),
                "CREATE INDEX ticker_date ON observations(ticker,query_date)",
                "CREATE UNIQUE INDEX current_ticker_date ON observations(ticker,query_date) "
                "WHERE is_current_version=1",
                "CREATE INDEX cik_index ON observations(cik) WHERE cik IS NOT NULL",
                "CREATE INDEX composite_figi_index ON observations(composite_figi) "
                "WHERE composite_figi IS NOT NULL",
                "CREATE INDEX share_class_figi_index ON observations(share_class_figi) "
                "WHERE share_class_figi IS NOT NULL",
                "CREATE TABLE lineage_links(source TEXT NOT NULL REFERENCES imports(source), "
                "range_id TEXT NOT NULL, public_id TEXT NOT NULL, "
                "observation_id INTEGER NOT NULL REFERENCES observations(id), "
                "range_json TEXT NOT NULL, PRIMARY KEY(source,range_id))",
                "CREATE INDEX identity_links ON lineage_links(public_id)",
                f"PRAGMA user_version={SCHEMA_VERSION}",
            ):
                self.db.execute(statement)

    def _migrate_v1(self):
        """Project accepted v1 rows once; never reopen their source reports or caches."""
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            old_rows = list(
                self.db.execute(
                    "SELECT observation_id,provider,ticker,query_date,retrieved_at,disposition,cik,result_json "
                    "FROM observations ORDER BY ticker,query_date,retrieved_at,observation_id"
                )
            )
            old_links = list(
                self.db.execute("SELECT source,range_id,public_id,observation_id,range_json FROM lineage_links")
            )
            self.db.execute(self._observation_table("observations_v2"))
            replacements = {}
            groups = {}
            for old_identifier, provider, ticker, query_date, received, disposition, cik, body in old_rows:
                observed = json.loads(body)
                projected = projected_observation(observed)
                key = ticker, query_date
                state = groups.setdefault(key, {"version": 0, "current": None, "digests": {}})
                retained = state["digests"].get(projected["result_digest"])
                checked = projected["received_at_utc"] or received
                if retained is not None:
                    if state["current"] != retained:
                        self.db.execute(
                            "UPDATE observations_v2 SET is_current_version=0 WHERE id=?",
                            (state["current"],),
                        )
                    previous_check = self.db.execute(
                        "SELECT last_checked_at_utc FROM observations_v2 WHERE id=?", (retained,)
                    ).fetchone()[0]
                    latest_check = (
                        checked
                        if checked is not None and (previous_check is None or checked > previous_check)
                        else previous_check
                    )
                    self.db.execute(
                        "UPDATE observations_v2 SET is_current_version=1,last_checked_at_utc=? WHERE id=?",
                        (latest_check, retained),
                    )
                    state["current"] = retained
                    replacements[old_identifier] = retained
                    continue
                if state["current"] is not None:
                    self.db.execute(
                        "UPDATE observations_v2 SET is_current_version=0 WHERE id=?",
                        (state["current"],),
                    )
                version = state["version"] + 1
                self.db.execute(
                    "INSERT INTO observations_v2 VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        None,
                        provider,
                        ticker,
                        query_date,
                        version,
                        1,
                        checked,
                        checked,
                        disposition,
                        cik,
                        projected["composite_figi"],
                        projected["share_class_figi"],
                        projected["security_type"],
                        projected["primary_exchange"],
                        projected["active"],
                        projected["name"],
                        projected["result_digest"],
                        projected["result_json"],
                    ),
                )
                identifier = self.db.execute("SELECT last_insert_rowid()").fetchone()[0]
                state["version"] = version
                state["current"] = identifier
                state["digests"][projected["result_digest"]] = identifier
                replacements[old_identifier] = identifier
            self.db.execute(
                "CREATE TABLE lineage_links_v2(source TEXT NOT NULL REFERENCES imports(source), "
                "range_id TEXT NOT NULL, public_id TEXT NOT NULL, "
                "observation_id INTEGER NOT NULL REFERENCES observations_v2(id), "
                "range_json TEXT NOT NULL, PRIMARY KEY(source,range_id))"
            )
            for source, range_id, public_id, identifier, range_json in old_links:
                retained = replacements[identifier]
                self.db.execute(
                    "INSERT INTO lineage_links_v2 VALUES(?,?,?,?,?)",
                    (source, range_id, public_id, retained, range_json),
                )
            self.db.execute("DROP TABLE lineage_links")
            self.db.execute("DROP TABLE observations")
            self.db.execute("ALTER TABLE observations_v2 RENAME TO observations")
            self.db.execute("ALTER TABLE lineage_links_v2 RENAME TO lineage_links")
            for statement in (
                "CREATE INDEX ticker_date ON observations(ticker,query_date)",
                "CREATE UNIQUE INDEX current_ticker_date ON observations(ticker,query_date) "
                "WHERE is_current_version=1",
                "CREATE INDEX cik_index ON observations(cik) WHERE cik IS NOT NULL",
                "CREATE INDEX composite_figi_index ON observations(composite_figi) "
                "WHERE composite_figi IS NOT NULL",
                "CREATE INDEX share_class_figi_index ON observations(share_class_figi) "
                "WHERE share_class_figi IS NOT NULL",
                "CREATE INDEX identity_links ON lineage_links(public_id)",
                f"PRAGMA user_version={SCHEMA_VERSION}",
            ):
                self.db.execute(statement)

    def import_run(self, directory, *, before_commit=None):
        """Consume accepted dated results; never reopen either HTTP cache."""
        source_path = local_path(directory)
        source = str(source_path)
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            accepted = self.db.execute("SELECT summary_json FROM imports WHERE source=?", (source,)).fetchone()
            if accepted is not None:
                return {**json.loads(accepted[0]), "import_reused": True}
            plan_id, source_summary, items = self._load_source(source_path)
            counts = Counter(item["observation"]["disposition"] for item in items)
            imported = {
                "schema": "cik.observation_import",
                "version": SCHEMA_VERSION,
                "source": source,
                "plan_id": plan_id,
                "source_items": len(items),
                "range_links": sum(item["range"] is not None for item in items),
                "counts": dict(counts),
                "imported_at": utc_now(),
            }
            self.db.execute(
                "INSERT INTO imports VALUES(?,?,?,?)",
                (source, plan_id, imported["imported_at"], canonical({"pending": True})),
            )
            identifiers = set()
            outcomes = Counter()
            ordered = sorted(
                enumerate(items),
                key=lambda pair: (
                    pair[1]["observation"].get("received_at_utc")
                    or pair[1]["observation"].get("retrieved_at")
                    or "",
                    pair[0],
                ),
            )
            for _, item in ordered:
                identifier, outcome = self._store_observation(item["observation"])
                identifiers.add(identifier)
                outcomes[outcome] += 1
                selected = item["range"]
                if selected is not None:
                    self.db.execute(
                        "INSERT INTO lineage_links VALUES(?,?,?,?,?)",
                        (
                            source,
                            selected["range_id"],
                            selected["public_id"],
                            identifier,
                            canonical(selected),
                        ),
                    )
            imported.update(
                distinct_observations=len(identifiers),
                new_versions=outcomes["new"],
                reactivated_versions=outcomes["reactivated"],
                unchanged_checks=outcomes["unchanged"],
                source_summary=source_summary,
            )
            self.db.execute("UPDATE imports SET summary_json=? WHERE source=?", (canonical(imported), source))
            if before_commit is not None:
                before_commit()
        return {**imported, "import_reused": False}

    def _load_source(self, path):
        if path.is_dir():
            summary = json.loads((path / "summary.json").read_text())
            if (
                summary.get("schema") not in {"cik.seek_execution", "cik.batch_execution"}
                or summary.get("version") != 1
                or not (summary.get("complete") is True or summary.get("interrupted") is True)
                or summary.get("failure") is not None
                or summary.get("files", {}).get("results") != "results.json"
            ):
                raise ValueError("directory does not contain accepted dated range results")
            result = json.loads((path / "results.json").read_text())
            if (
                result.get("schema") != "cik.range_observations"
                or result.get("version") != 1
                or result.get("plan_id") != summary["plan_id"]
            ):
                raise ValueError("incompatible dated range-result handoff")
            items = []
            counts = Counter()
            for row in result["results"]:
                selected, observed = row["range"], row["observation"]
                counts[observed["disposition"]] += 1
                items.append(
                    {
                        "range": selected,
                        "observation": observed,
                    }
                )
            if len(items) != summary["completed_ranges"] or dict(counts) != summary["counts"]:
                raise ValueError("range-result projection does not cover its accepted summary")
            return summary["plan_id"], summary, items

        report = json.loads(path.read_text())
        if report.get("schema_version") != 1 or not isinstance(report.get("results"), list):
            raise ValueError("file is not a supported dated lookup report")
        items = []
        if report.get("kind") == "historical_batch_trial":
            if (
                report.get("completed") is not True
                or report.get("http_status") != 200
                or report.get("valid_results") is not True
                or not isinstance(report.get("query_date"), str)
            ):
                raise ValueError("historical report is not a completed dated result")
            for row in report["results"]:
                observed = normalize_batch_result(row, report["query_date"], report)
                items.append(
                    {
                        "range": None,
                        "observation": observed,
                    }
                )
            return "historical-report:" + path.name, {k: v for k, v in report.items() if k != "results"}, items
        if report.get("kind") == "active_batch":
            raise ValueError("undated active-batch reports cannot enter the dated observation store")
        if not all(key in report for key in ("started_at", "finished_at", "requested", "completed")):
            raise ValueError("file is not a supported individual lookup report")
        for row in report["results"]:
            observed = normalize_direct_result(row)
            if observed is None:
                continue
            items.append(
                {
                    "range": None,
                    "observation": observed,
                }
            )
        if len(items) != report["completed"]:
            raise ValueError("individual report completion count does not match its retained results")
        return "individual-report:" + path.name, {k: v for k, v in report.items() if k != "results"}, items

    def _store_observation(self, observed):
        projected = projected_observation(observed)
        versions = list(
            self.db.execute(
                "SELECT id,version_int,result_digest,last_checked_at_utc,is_current_version "
                "FROM observations WHERE ticker=? AND query_date=? ORDER BY version_int",
                (projected["ticker"], projected["query_date"]),
            )
        )
        current = next((row for row in versions if row[4]), None)
        if versions and current is None:
            raise ValueError("ticker/date versions have no current result")
        retained = next((row for row in versions if row[2] == projected["result_digest"]), None)
        checked = projected["received_at_utc"]
        if retained is not None:
            latest_check = (
                checked
                if checked is not None and (retained[3] is None or checked > retained[3])
                else retained[3]
            )
            if retained != current:
                self.db.execute("UPDATE observations SET is_current_version=0 WHERE id=?", (current[0],))
            if retained != current or latest_check != retained[3]:
                self.db.execute(
                    "UPDATE observations SET is_current_version=1,last_checked_at_utc=? WHERE id=?",
                    (latest_check, retained[0]),
                )
            return retained[0], "reactivated" if retained != current else "unchanged"
        version = max((row[1] for row in versions), default=0) + 1
        if current is not None:
            self.db.execute("UPDATE observations SET is_current_version=0 WHERE id=?", (current[0],))
        self.db.execute(
            "INSERT INTO observations VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                None,
                ORIGIN,
                projected["ticker"],
                projected["query_date"],
                version,
                1,
                projected["received_at_utc"],
                projected["received_at_utc"],
                projected["disposition"],
                projected["cik"],
                projected["composite_figi"],
                projected["share_class_figi"],
                projected["security_type"],
                projected["primary_exchange"],
                projected["active"],
                projected["name"],
                projected["result_digest"],
                projected["result_json"],
            ),
        )
        identifier = self.db.execute("SELECT last_insert_rowid()").fetchone()[0]
        return identifier, "new"

    def lookup(self, ticker, query_date=None):
        """Return every completed observation; never silently pick a CIK winner."""
        query = (
            "SELECT id,provider,ticker,query_date,version_int,is_current_version,received_at_utc,"
            "last_checked_at_utc,"
            "disposition,cik,composite_figi,share_class_figi,security_type,primary_exchange,active,name,"
            "result_json FROM observations WHERE ticker=?"
        )
        parameters = [ticker]
        if query_date is not None:
            query += " AND query_date=?"
            parameters.append(query_date)
        query += " ORDER BY query_date,version_int"
        rows = []
        for row in self.db.execute(query, parameters):
            (
                identifier,
                provider,
                observed_ticker,
                observed_date,
                version,
                is_current,
                received,
                last_checked,
                disposition,
                cik,
                composite_figi,
                share_class_figi,
                security_type,
                primary_exchange,
                active,
                name,
                body,
            ) = row
            rows.append(
                {
                    "observation_id": identifier,
                    "provider": provider,
                    **json.loads(body),
                    "ticker": observed_ticker,
                    "query_date": observed_date,
                    "version_int": version,
                    "is_current_version": bool(is_current),
                    "received_at_utc": received,
                    "last_checked_at_utc": last_checked,
                    "disposition": disposition,
                    "cik": cik,
                    "composite_figi": composite_figi,
                    "share_class_figi": share_class_figi,
                    "security_type": security_type,
                    "primary_exchange": primary_exchange,
                    "active": None if active is None else bool(active),
                    "name": name,
                }
            )
        return rows

    def stats(self):
        return {
            "database": str(self.path),
            "imports": self.db.execute("SELECT count(*) FROM imports").fetchone()[0],
            "observations": self.db.execute("SELECT count(*) FROM observations").fetchone()[0],
            "ticker_dates": self.db.execute(
                "SELECT count(*) FROM (SELECT ticker,query_date FROM observations GROUP BY ticker,query_date)"
            ).fetchone()[0],
            "lineage_links": self.db.execute("SELECT count(*) FROM lineage_links").fetchone()[0],
            "current_field_counts": {
                field: self.db.execute(
                    f"SELECT count({field}) FROM observations WHERE is_current_version=1"
                ).fetchone()[0]
                for field in PROMOTED_FIELDS
            },
            "counts": dict(
                self.db.execute(
                    "SELECT disposition,count(*) FROM observations "
                    "WHERE is_current_version=1 GROUP BY disposition"
                )
            ),
        }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", default=str(DEFAULT_DATABASE))
    parser.add_argument("--version", action="version", version=str(VERSION))
    commands = parser.add_subparsers(dest="command", required=True)
    importer = commands.add_parser("import-run", help="split one completed run into dated ticker observations")
    importer.add_argument("run")
    query = commands.add_parser("lookup", help="read retained observations without HTTP or source access")
    query.add_argument("ticker")
    query.add_argument("--date")
    commands.add_parser("stats")
    args = parser.parse_args(argv)
    try:
        with ObservationStore(args.database) as database:
            if args.command == "import-run":
                result = database.import_run(args.run)
            elif args.command == "lookup":
                result = database.lookup(args.ticker, args.date)
            else:
                result = database.stats()
        print(json.dumps(result, indent=2))
        return 0
    except (OSError, ValueError, KeyError, TypeError, sqlite3.Error) as error:
        print(f"CIK observation store failed: {error}")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
