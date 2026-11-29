"""Import completed CIK decisions into an offline, ticker/date SQLite boundary."""

import argparse
import json
import sqlite3
from collections import Counter
from pathlib import Path

from lookup import ORIGIN, ROOT, VERSION, local_path, utc_now
from meta_plan import canonical, digest

SCHEMA_VERSION = 1
DEFAULT_DATABASE = ROOT / "state" / "cik_observations.sqlite3"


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
                with self.db:
                    self.db.execute("BEGIN IMMEDIATE")
                    for statement in (
                        "CREATE TABLE imports(source TEXT PRIMARY KEY, plan_id TEXT NOT NULL, "
                        "imported_at TEXT NOT NULL, summary_json TEXT NOT NULL)",
                        "CREATE TABLE observations(observation_id TEXT PRIMARY KEY, provider TEXT NOT NULL, "
                        "ticker TEXT NOT NULL, query_date TEXT NOT NULL, retrieved_at TEXT, "
                        "disposition TEXT NOT NULL, cik TEXT, result_json TEXT NOT NULL)",
                        "CREATE INDEX ticker_date ON observations(ticker,query_date)",
                        "CREATE TABLE lineage_links(source TEXT NOT NULL REFERENCES imports(source), "
                        "range_id TEXT NOT NULL, public_id TEXT NOT NULL, "
                        "observation_id TEXT NOT NULL REFERENCES observations(observation_id), "
                        "range_json TEXT NOT NULL, PRIMARY KEY(source,range_id))",
                        "CREATE INDEX identity_links ON lineage_links(public_id)",
                        "PRAGMA user_version=1",
                    ):
                        self.db.execute(statement)
            elif version != SCHEMA_VERSION:
                raise ValueError("incompatible CIK observation database")
        except BaseException:
            self.db.close()
            raise

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.db.close()

    def import_run(self, directory, *, before_commit=None):
        """Consume the completed result handoff; never reopen either HTTP cache.

        Imported directories are immutable. The acknowledgement and rows commit
        together. A retry checks that acknowledgement before opening any input.
        """
        source = str(local_path(directory))
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            accepted = self.db.execute("SELECT summary_json FROM imports WHERE source=?", (source,)).fetchone()
            if accepted is not None:
                return {**json.loads(accepted[0]), "import_reused": True}
            directory = Path(source)
            summary = json.loads((directory / "summary.json").read_text())
            if (
                summary.get("schema") != "cik.seek_execution"
                or summary.get("version") != 1
                or summary.get("complete") is not True
                or summary.get("failure") is not None
                or summary.get("files", {}).get("results") != "results.json"
            ):
                raise ValueError("import requires a completed maximum-coverage run")
            result = json.loads((directory / "results.json").read_text())
            if (
                result.get("schema") != "cik.range_observations"
                or result.get("version") != 1
                or result.get("plan_id") != summary["plan_id"]
            ):
                raise ValueError("incompatible completed observation handoff")
            observations = {}
            links = []
            counts = Counter()
            for row in result["results"]:
                selected, observed = row["range"], row["observation"]
                # These are accepted decisions, including absence and ambiguity.
                # Serialize them intact, without interpreting provider rows again.
                identifier = digest((ORIGIN, observed))
                observations[identifier] = (
                    identifier,
                    ORIGIN,
                    observed["ticker"],
                    observed["query_date"],
                    observed.get("retrieved_at"),
                    observed["disposition"],
                    observed["cik"],
                    canonical(observed),
                )
                links.append(
                    (source, selected["range_id"], selected["public_id"], identifier, canonical(selected))
                )
                counts[observed["disposition"]] += 1
            # Validate the newly constructed relational projection, not the
            # upstream provider decisions or the original request population.
            if len(links) != summary["completed_ranges"] or dict(counts) != summary["counts"]:
                raise ValueError("relational projection does not cover the completed handoff")
            imported = {
                "schema": "cik.observation_import",
                "version": SCHEMA_VERSION,
                "source": source,
                "plan_id": summary["plan_id"],
                "range_links": len(links),
                "distinct_observations": len(observations),
                "counts": dict(counts),
                "imported_at": utc_now(),
            }
            self.db.execute(
                "INSERT INTO imports VALUES(?,?,?,?)",
                (source, summary["plan_id"], imported["imported_at"], canonical(imported)),
            )
            self.db.executemany(
                "INSERT OR IGNORE INTO observations VALUES(?,?,?,?,?,?,?,?)", observations.values()
            )
            self.db.executemany("INSERT INTO lineage_links VALUES(?,?,?,?,?)", links)
            if before_commit is not None:
                before_commit()
        return {**imported, "import_reused": False}

    def lookup(self, ticker, query_date=None):
        """Return every completed observation; never silently pick a CIK winner."""
        query = "SELECT observation_id,provider,result_json FROM observations WHERE ticker=?"
        parameters = [ticker]
        if query_date is not None:
            query += " AND query_date=?"
            parameters.append(query_date)
        query += " ORDER BY query_date,observation_id"
        return [
            {"observation_id": identifier, "provider": provider, **json.loads(body)}
            for identifier, provider, body in self.db.execute(query, parameters)
        ]

    def stats(self):
        return {
            "database": str(self.path),
            "imports": self.db.execute("SELECT count(*) FROM imports").fetchone()[0],
            "observations": self.db.execute("SELECT count(*) FROM observations").fetchone()[0],
            "ticker_dates": self.db.execute(
                "SELECT count(*) FROM (SELECT ticker,query_date FROM observations GROUP BY ticker,query_date)"
            ).fetchone()[0],
            "lineage_links": self.db.execute("SELECT count(*) FROM lineage_links").fetchone()[0],
            "counts": dict(
                self.db.execute("SELECT disposition,count(*) FROM observations GROUP BY disposition")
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
