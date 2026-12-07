#!/usr/bin/env python3
"""Populate Bloodhound identity columns from an export-bound CIK observation store."""

from __future__ import annotations

import argparse
import copy
import gzip
import hashlib
import json
import os
import sqlite3
import sys
import tempfile
from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from listing_spans import NAME_MICS, listing_spans
from meta_plan import export_binding
from observation_store import SCHEMA_VERSION as DATABASE_SCHEMA_VERSION

REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
if str(REPOSITORY_ROOT) not in sys.path:
    sys.path.insert(0, str(REPOSITORY_ROOT))

from bloodhound_app.alpaca_to_bloodhound import BLOODHOUND_SCHEMA, publish_pair  # noqa: E402

ENRICHMENT_VERSION = 4
NULLABLE_FIELDS = ("cik", "composite_figi", "share_class_figi", "company_name")
REQUIRED_FIELDS = ("security_type", "exchange")
FIELDS = NULLABLE_FIELDS + REQUIRED_FIELDS
VENUE_INDEPENDENT_FIELDS = {"cik", "security_type"}
MARKET_TIMEZONE = ZoneInfo("America/New_York")
SQL_FIELDS = {
    "cik": "cik",
    "composite_figi": "composite_figi",
    "share_class_figi": "share_class_figi",
    "company_name": "name",
    "security_type": "security_type",
    "exchange": "primary_exchange",
}


class EnrichmentError(ValueError):
    """An input or output violates the CIK-to-Parquet handoff."""


@dataclass(frozen=True)
class Section:
    public_id: str
    ticker: str
    first_session: str
    last_session: str
    series_id: int
    value_index: int
    parent: tuple[str, str, str, str]

    @property
    def key(self):
        return self.public_id, self.ticker, self.first_session, self.last_session


def _workspace_path(value, workspace_root, *, exists=True):
    root = Path(workspace_root).resolve(strict=True)
    path = Path(value).resolve(strict=exists)
    if not path.is_relative_to(root):
        raise EnrichmentError(f"path must remain within {root}")
    return path


def _strict_session(value):
    if not isinstance(value, str):
        raise EnrichmentError("ticker-range sessions must be strings")
    try:
        if date.fromisoformat(value).isoformat() != value:
            raise ValueError
    except ValueError as error:
        raise EnrichmentError(f"invalid ticker-range session {value!r}") from error
    return value


def _string(value):
    if value is None:
        return None
    if not isinstance(value, str):
        raise EnrichmentError("promoted observation fields must be strings or null")
    value = value.strip()
    return value or None


def _load_json(path, description):
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        raise EnrichmentError(f"cannot read {description}: {error}") from error
    if not isinstance(value, dict):
        raise EnrichmentError(f"{description} must be a JSON object")
    return value


def _load_report(path):
    report = _load_json(path, "Bloodhound report")
    if (
        report.get("input_format") != "alpaca_online_catalogue"
        or report.get("status") != "complete"
        or report.get("output_written") is not True
        or report.get("histories_rejected") not in {None, 0}
        or report.get("omitted_histories") not in (None, [])
    ):
        raise EnrichmentError("requires a complete, unabridged online-catalogue Bloodhound report")
    catalogue = report.get("catalogue")
    if not isinstance(catalogue, dict) or not isinstance(catalogue.get("generation"), str):
        raise EnrichmentError("Bloodhound report lacks its catalogue generation")
    digest = report.get("output_sha256")
    if not isinstance(digest, str) or len(digest) != 64:
        raise EnrichmentError("Bloodhound report lacks its completed output digest")
    if not isinstance(report.get("output_file"), str) or not isinstance(report.get("output_rows"), int):
        raise EnrichmentError("Bloodhound report lacks its completed output path or row count")
    histories = report.get("histories")
    if not isinstance(histories, list) or not histories:
        raise EnrichmentError("Bloodhound report contains no histories")
    return report


def _load_manifest(path):
    manifest = _load_json(path, "metadata manifest")
    if (
        manifest.get("schema") != "alpaca.security_metadata"
        or manifest.get("version") not in {1, 2, 3, 4}
        or manifest.get("records_file") != "securities.jsonl.gz"
        or "asset_snapshots" not in manifest.get("extensions", [])
        or not isinstance(manifest.get("catalogue_generation"), str)
        or not isinstance(manifest.get("identity_count"), int)
        or not isinstance(manifest.get("selection"), dict)
    ):
        raise EnrichmentError("requires a completed enriched security-metadata manifest")
    return manifest


def _report_identities(report):
    identities = {}
    exported = {}
    series_ids = set()
    for history in report["histories"]:
        if not isinstance(history, dict):
            raise EnrichmentError("Bloodhound history entries must be objects")
        public_id = history.get("public_id")
        if not isinstance(public_id, str) or not public_id:
            raise EnrichmentError("Bloodhound history lacks a public ID")
        if public_id in identities:
            raise EnrichmentError(f"duplicate Bloodhound public ID {public_id}")
        identities[public_id] = history
        if history.get("status") != "exported":
            if history.get("status") != "outside_date_filter":
                raise EnrichmentError(f"Bloodhound history {public_id} is not completed")
            continue
        series_id = history.get("ohlcv_series_id")
        if type(series_id) is not int or series_id <= 0 or series_id in series_ids:
            raise EnrichmentError("Bloodhound report contains an invalid or duplicate series ID")
        series_ids.add(series_id)
        exported[public_id] = series_id
    if report.get("histories_exported") != len(exported):
        raise EnrichmentError("Bloodhound exported-history count is inconsistent")
    return identities, exported


def _export_listing_spans(security, section):
    spans = listing_spans(security, section)
    last = section["last_session"]
    if not spans or last != security.get("coverage", {}).get("last_session"):
        return spans
    ticker = section["ticker"]
    assessment_stop = max(
        row["last_session"]
        for row in security["historical_listings"]
        if row["symbol"] == ticker and row["first_session"] <= last
    )
    _, observed_through, mic = spans[-1]
    if observed_through != assessment_stop or observed_through >= last:
        return spans

    # A positively observed current venue can bound newly appended sessions
    # outside the completed historical assessment.
    current = set()
    for snapshot in security.get("asset_snapshots", ()):
        if snapshot.get("symbol") != ticker or not snapshot.get("observed_at"):
            continue
        stamp = datetime.fromisoformat(snapshot["observed_at"])
        if stamp.tzinfo and stamp.astimezone(MARKET_TIMEZONE).date().isoformat() >= last:
            exchange = NAME_MICS.get(snapshot.get("exchange")) if snapshot.get("status") == "active" else None
            current.add(exchange)
    if current != {mic}:
        return spans
    next_day = date.fromisoformat(observed_through) + timedelta(days=1)
    return (*spans, (next_day.isoformat(), last, mic))


def _metadata_sections(manifest_path, manifest, expected_public_ids, workspace_root):
    records = _workspace_path(manifest_path.parent / manifest["records_file"], workspace_root)
    sections = {}
    public_ids = set()
    try:
        with gzip.open(records, "rt", encoding="utf-8") as stream:
            for line in stream:
                security = json.loads(line)
                if not isinstance(security, dict):
                    raise EnrichmentError("metadata records must be JSON objects")
                public_id = security.get("public_id")
                if not isinstance(public_id, str) or not public_id or public_id in public_ids:
                    raise EnrichmentError("metadata export contains an invalid or duplicate public ID")
                public_ids.add(public_id)
                ranges = security.get("ticker_ranges")
                if not isinstance(ranges, list) or not ranges:
                    raise EnrichmentError(f"metadata identity {public_id} contains no ticker ranges")
                for row in ranges:
                    ticker = row.get("ticker")
                    first = _strict_session(row.get("first_session"))
                    last = _strict_session(row.get("last_session"))
                    if not isinstance(ticker, str) or not ticker or first > last:
                        raise EnrichmentError(f"metadata identity {public_id} has an invalid ticker range")
                    key = public_id, ticker, first, last
                    if key in sections:
                        raise EnrichmentError(f"metadata export repeats ticker section {key}")
                    sections[key] = _export_listing_spans(security, row)
    except (OSError, EOFError, gzip.BadGzipFile, ValueError) as error:
        raise EnrichmentError(f"cannot read metadata records: {error}") from error
    if len(public_ids) != manifest["identity_count"]:
        raise EnrichmentError("metadata record count differs from its manifest")
    if public_ids != expected_public_ids:
        raise EnrichmentError("Bloodhound and metadata exports contain different public-ID membership")
    return sections


def _database_links(database, binding, metadata_sections):
    connection = sqlite3.connect(f"file:{database}?mode=ro", uri=True)
    connection.row_factory = sqlite3.Row
    try:
        connection.execute("PRAGMA query_only=ON")
        version = connection.execute("PRAGMA user_version").fetchone()[0]
        if version != DATABASE_SCHEMA_VERSION:
            raise EnrichmentError("incompatible CIK observation database")
        stored = connection.execute(
            "SELECT catalogue_generation,source_selection_json,identity_count,manifest_json "
            "FROM metadata_exports WHERE export_id=?",
            (binding["export_id"],),
        ).fetchone()
        if stored is None:
            raise EnrichmentError("SQLite has no import for this metadata export")
        if (
            stored["catalogue_generation"] != binding["catalogue_generation"]
            or json.loads(stored["source_selection_json"]) != binding["source_selection"]
            or stored["identity_count"] != binding["exported_identity_count"]
        ):
            raise EnrichmentError("SQLite metadata-export binding is inconsistent")
        rows = list(
            connection.execute(
                "SELECT l.public_id,l.range_json,linked.ticker,linked.query_date,current.id,"
                "current.cik,current.composite_figi,current.share_class_figi,current.name,"
                "current.security_type,current.primary_exchange "
                "FROM lineage_links l JOIN imports i ON i.source=l.source "
                "JOIN observations linked ON linked.id=l.observation_id "
                "JOIN observations current ON current.ticker=linked.ticker "
                "AND current.query_date=linked.query_date AND current.is_current_version=1 "
                "WHERE i.export_id=? ORDER BY l.public_id,l.range_id,current.id",
                (binding["export_id"],),
            )
        )
    except (sqlite3.Error, json.JSONDecodeError) as error:
        raise EnrichmentError(f"cannot consume CIK observation database: {error}") from error
    finally:
        connection.close()
    if not rows:
        raise EnrichmentError("SQLite metadata export has no lineage links")

    by_terminal = defaultdict(list)
    for key in metadata_sections:
        public_id, ticker, first, last = key
        by_terminal[public_id, ticker, last].append(key)
    values = defaultdict(lambda: defaultdict(lambda: {field: set() for field in FIELDS}))
    observation_ids = defaultdict(set)
    for row in rows:
        try:
            linked = json.loads(row["range_json"])
        except json.JSONDecodeError as error:
            raise EnrichmentError("SQLite contains invalid ticker-range JSON") from error
        public_id = row["public_id"]
        ticker = linked.get("ticker")
        last = linked.get("last_session")
        first = linked.get("first_session")
        if linked.get("public_id") not in {None, public_id} or ticker != row["ticker"]:
            raise EnrichmentError("SQLite lineage link conflicts with its observation")
        candidates = by_terminal.get((public_id, ticker, last), [])
        if first is not None:
            candidates = [key for key in candidates if key[2] == first]
        if len(candidates) != 1:
            raise EnrichmentError("SQLite lineage link does not identify exactly one metadata ticker section")
        key = candidates[0]
        observation_ids[key].add(row["id"])
        for target, source in SQL_FIELDS.items():
            value = _string(row[source])
            if value is not None:
                values[key][row["query_date"]][target].add(value)
    missing = set(metadata_sections) - set(observation_ids)
    if missing:
        sample = sorted(missing)[0]
        raise EnrichmentError(f"SQLite lacks a completed observation link for ticker section {sample}")
    return values, observation_ids, len(rows)


def _unassessed_slices(first, last, observations):
    """Keep an independent point observation local to its own session."""
    for day, values in observations:
        point = date.fromisoformat(day)
        if first <= point <= last and len(values["exchange"]) == 1:
            if first < point:
                yield first.isoformat(), (point - timedelta(days=1)).isoformat(), (), None
            yield day, day, (values,), None
            first = point + timedelta(days=1)
    if first <= last:
        yield first.isoformat(), last.isoformat(), (), None


def _date_slices(first, last, spans, dated_values):
    """Keep the containing ticker section covered exactly once across all rows."""
    if spans is None:
        yield first, last, dated_values.values(), None
        return
    cursor = date.fromisoformat(first)
    observations = sorted(dated_values.items())
    for start, stop, exchange in spans:
        boundary = date.fromisoformat(start)
        if cursor < boundary:
            yield from _unassessed_slices(cursor, boundary - timedelta(days=1), observations)
        candidates = [values for day, values in dated_values.items() if start <= day <= stop]
        # A contrary provider MIC calls the inferred bracket into question.
        known = set().union(*(values["exchange"] for values in candidates))
        if known - {exchange}:
            yield start, stop, (), None
        else:
            agreeing = [fields for fields in candidates if fields["exchange"] == {exchange}]
            yield start, stop, agreeing, exchange
        cursor = date.fromisoformat(stop) + timedelta(days=1)
    yield from _unassessed_slices(cursor, date.fromisoformat(last), observations)


def _resolved_sections(metadata_sections, values, exported):
    ordered = []
    resolved = {field: [] for field in FIELDS}
    ambiguity_sections = {field: set() for field in FIELDS}
    for key, spans in sorted(metadata_sections.items()):
        public_id, ticker, first, last = key
        if public_id not in exported:
            continue
        dated_values = values[key]
        linked_by_exchange = defaultdict(list)
        for fields in dated_values.values():
            if len(fields["exchange"]) == 1:
                linked_by_exchange[next(iter(fields["exchange"]))].append(fields)
        supported_exchanges = {mic for _, _, mic in spans or ()}
        section_listed_refs = [fields for mic in supported_exchanges for fields in linked_by_exchange[mic]]
        for start, stop, candidates, exchange in _date_slices(first, last, spans, dated_values):
            ordered.append(Section(public_id, ticker, start, stop, exported[public_id], len(ordered), key))
            for field in FIELDS:
                choices = (
                    {exchange}
                    if field == "exchange" and exchange
                    else set().union(*(values[field] for values in candidates))
                )
                if not choices and exchange:
                    # Listing evidence owns the dates. A linked reference can fill
                    # missing identity fields for the same section and venue.
                    choices = set().union(*(fields[field] for fields in linked_by_exchange[exchange]))
                    if not choices and field in VENUE_INDEPENDENT_FIELDS:
                        choices = set().union(*(fields[field] for fields in section_listed_refs))
                if len(choices) > 1:
                    ambiguity_sections[field].add(key)
                resolved[field].append(next(iter(choices)) if len(choices) == 1 else None)
    if not ordered:
        raise EnrichmentError("no exported Bloodhound identities have CIK ticker sections")
    return ordered, resolved, {field: len(keys) for field, keys in ambiguity_sections.items()}


def _missing_mask(field, column):
    text = pc.utf8_trim_whitespace(pc.fill_null(column, ""))
    empty = pc.equal(text, "")
    if field in NULLABLE_FIELDS:
        return pc.or_(pc.is_null(column), empty)
    return pc.or_(empty, pc.equal(pc.utf8_lower(text), "unknown"))


def _count_true(mask):
    return int(pc.sum(pc.cast(mask, pa.int64())).as_py() or 0)


def _transform(source, temporary, target_schema, sections, resolved):
    by_series = defaultdict(list)
    for section in sections:
        by_series[section.series_id].append(section)
    for series in by_series.values():
        series.sort(key=lambda item: (item.first_session, item.last_session, item.ticker))
    dictionaries = {field: pa.array(resolved[field], type=pa.string()) for field in FIELDS}
    stats = {field: {"rows_filled": 0, "rows_retained": 0, "rows_unresolved": 0} for field in FIELDS}
    section_rows = np.zeros(len(sections), dtype=np.int64)
    total_rows = 0
    source_file = pq.ParquetFile(source)
    if not source_file.schema_arrow.equals(BLOODHOUND_SCHEMA, check_metadata=False):
        raise EnrichmentError("source Parquet does not use the Bloodhound 18-column schema")
    with pq.ParquetWriter(
        temporary, target_schema, compression="zstd", version="2.6", use_dictionary=True
    ) as writer:
        for group_number in range(source_file.num_row_groups):
            table = source_file.read_row_group(group_number)
            row_count = len(table)
            ids = table["ohlcv_series_id"].combine_chunks().to_numpy(zero_copy_only=False)
            dates = (
                table["date"]
                .combine_chunks()
                .to_numpy(zero_copy_only=False)
                .astype("datetime64[ns]")
                .astype(np.int64)
            )
            indices = np.full(row_count, -1, dtype=np.int32)
            coverage = np.zeros(row_count, dtype=np.uint8)
            boundaries = np.flatnonzero(ids[1:] != ids[:-1]) + 1
            starts = np.concatenate(([0], boundaries))
            ends = np.concatenate((boundaries, [row_count]))
            symbols = table["symbol"].combine_chunks()
            for start, end in zip(starts, ends):
                series_id = int(ids[start])
                candidates = by_series.get(series_id)
                if not candidates:
                    raise EnrichmentError(f"series {series_id} has no generation-matched metadata identity")
                block = dates[start:end]
                for section in candidates:
                    first = np.datetime64(section.first_session, "ns").astype(np.int64)
                    last = np.datetime64(section.last_session, "ns").astype(np.int64)
                    lower = start + int(np.searchsorted(block, first, side="left"))
                    upper = start + int(np.searchsorted(block, last, side="right"))
                    if lower == upper:
                        continue
                    matches = pc.equal(symbols.slice(lower, upper - lower), section.ticker)
                    if pc.any(pc.invert(matches)).as_py():
                        raise EnrichmentError(
                            f"series {series_id} ticker labels disagree with metadata section {section.key}"
                        )
                    coverage[lower:upper] += 1
                    indices[lower:upper] = section.value_index
                    section_rows[section.value_index] += upper - lower
            if np.any(coverage != 1):
                position = int(np.flatnonzero(coverage != 1)[0])
                raise EnrichmentError(
                    f"source row group {group_number} row {position} maps to {coverage[position]} ticker sections"
                )
            take = pa.array(indices, type=pa.int32())
            for field in FIELDS:
                source_column = table[field]
                candidate = pc.take(dictionaries[field], take)
                missing = _missing_mask(field, source_column)
                differs = pc.fill_null(pc.not_equal(source_column, candidate), False)
                conflict = pc.and_(pc.and_(pc.invert(missing), pc.is_valid(candidate)), differs)
                if pc.any(conflict).as_py():
                    position = int(np.flatnonzero(conflict.to_numpy(zero_copy_only=False))[0])
                    raise EnrichmentError(
                        f"existing {field} conflicts with CIK observation at row group {group_number} row {position}"
                    )
                filled = pc.and_(missing, pc.is_valid(candidate))
                replacement = candidate if field in NULLABLE_FIELDS else pc.coalesce(candidate, source_column)
                result = pc.if_else(missing, replacement, source_column)
                if field in REQUIRED_FIELDS:
                    invalid = pc.or_(
                        pc.is_null(result),
                        pc.equal(pc.utf8_trim_whitespace(pc.fill_null(result, "")), ""),
                    )
                    if pc.any(invalid).as_py():
                        raise EnrichmentError(f"new Parquet contains an invalid required {field}")
                stats[field]["rows_filled"] += _count_true(filled)
                stats[field]["rows_retained"] += _count_true(pc.invert(missing))
                stats[field]["rows_unresolved"] += _count_true(_missing_mask(field, result))
                table = table.set_column(table.schema.get_field_index(field), target_schema.field(field), result)
            table = table.replace_schema_metadata(target_schema.metadata)
            writer.write_table(table, row_group_size=row_count)
            total_rows += row_count
    return total_rows, stats, section_rows


def _sha256(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def enrich(*, bloodhound_report, meta_export, database, output, workspace_root=REPOSITORY_ROOT):
    """Build and atomically publish one generation-matched enriched Parquet/report pair."""
    workspace_root = Path(workspace_root).resolve(strict=True)
    report_path = _workspace_path(bloodhound_report, workspace_root)
    manifest_path = _workspace_path(meta_export, workspace_root)
    database_path = _workspace_path(database, workspace_root)
    output = _workspace_path(output, workspace_root, exists=False)
    if output.suffix.lower() != ".parquet" or not output.parent.is_dir() or output.is_symlink():
        raise EnrichmentError("--output must be a new .parquet file in an existing workspace directory")
    output_report = Path(str(output) + ".report.json")
    if output.exists() or output_report.exists():
        raise EnrichmentError("output Parquet or adjacent report already exists")

    source_report = _load_report(report_path)
    manifest = _load_manifest(manifest_path)
    binding = export_binding(manifest)
    generation = source_report["catalogue"]["generation"]
    if generation != binding["catalogue_generation"]:
        raise EnrichmentError("Bloodhound, metadata and SQLite catalogue generations must match")
    identities, exported = _report_identities(source_report)
    if len(identities) != manifest["identity_count"]:
        raise EnrichmentError("Bloodhound history count differs from metadata identity count")
    metadata_sections = _metadata_sections(manifest_path, manifest, set(identities), workspace_root)
    values, observation_ids, link_rows = _database_links(database_path, binding, metadata_sections)
    sections, resolved, ambiguities = _resolved_sections(metadata_sections, values, exported)

    source = _workspace_path(source_report["output_file"], workspace_root)
    if source == output:
        raise EnrichmentError("source and output Parquet must differ")
    source_file = pq.ParquetFile(source)
    if source_file.metadata.num_rows != source_report.get("output_rows"):
        raise EnrichmentError("source Parquet row count differs from its completed report")
    source_schema = source_file.schema_arrow
    if not source_schema.equals(BLOODHOUND_SCHEMA, check_metadata=False):
        raise EnrichmentError("source Parquet does not use the Bloodhound 18-column schema")
    metadata = dict(source_schema.metadata or {})
    metadata.update(
        {
            b"cik_enrichment_version": str(ENRICHMENT_VERSION).encode(),
            b"cik_metadata_export_id": binding["export_id"].encode(),
            b"cik_catalogue_generation": generation.encode(),
        }
    )
    target_schema = source_schema.with_metadata(metadata)
    descriptor, temporary_name = tempfile.mkstemp(
        prefix=f".{output.name}.", suffix=".partial", dir=output.parent
    )
    os.close(descriptor)
    temporary = Path(temporary_name)
    try:
        rows, field_stats, section_rows = _transform(source, temporary, target_schema, sections, resolved)
        with pq.ParquetFile(temporary) as written:
            if written.metadata.num_rows != rows or not written.schema_arrow.equals(target_schema):
                raise EnrichmentError("new Parquet schema or row count differs from staged output")
        output_digest = _sha256(temporary)
        result = copy.deepcopy(source_report)
        original_created = source_report.get("created_utc")
        enrichment = {
            "schema": "cik.bloodhound_enrichment",
            "version": ENRICHMENT_VERSION,
            "created_utc": datetime.now(timezone.utc).isoformat(),
            "source_report": str(report_path),
            "source_output_file": str(source),
            "source_output_sha256": source_report["output_sha256"],
            "source_created_utc": original_created,
            "database": str(database_path),
            "database_schema_version": DATABASE_SCHEMA_VERSION,
            "metadata_manifest": str(manifest_path),
            "metadata_export_id": binding["export_id"],
            "catalogue_generation": generation,
            "identity_count": len(identities),
            "exported_identity_count": len(exported),
            "ticker_section_count": len(metadata_sections),
            "exported_ticker_section_count": len({section.parent for section in sections}),
            "sections_with_rows": len(
                {section.parent for section, count in zip(sections, section_rows) if count}
            ),
            "metadata_slice_count": len(sections),
            "current_observation_count": len(
                {identifier for ids in observation_ids.values() for identifier in ids}
            ),
            "lineage_link_rows_consumed": link_rows,
            "ambiguous_sections_by_field": ambiguities,
            "fields": field_stats,
            "active_status": "retained in SQLite; the Bloodhound 18-column schema has no active-status column",
        }
        result["created_utc"] = enrichment["created_utc"]
        result["output_file"] = str(output)
        result["output_rows"] = rows
        result["output_bytes"] = temporary.stat().st_size
        result["output_sha256"] = output_digest
        result["output_written"] = True
        result["status"] = "complete"
        result["cik_enrichment"] = enrichment
        policy = result.setdefault("metadata_policy", {})
        policy["dated_provider_identity"] = (
            "Published listing observations and corroborating current asset snapshots bound exchange values. "
            "Matching reference observations inside a slice take precedence. Missing identity fields can use "
            "a unique same-section, same-exchange value. CIK and security type can carry between supported "
            "venues within the same section. Unassessed sections retain legacy ticker-section selection. "
            "Distinct non-null values in the selected scope remain unresolved."
        )
        serialized = result.setdefault("serialized_validation", {})
        if isinstance(serialized, dict):
            serialized["cik_enrichment"] = {
                "rows": rows,
                "schema_preserved": True,
                "ticker_sections_exactly_one_per_row": True,
                "preexisting_value_conflicts": 0,
            }
        publish_pair(temporary, output, output_report, result)
        return result
    finally:
        temporary.unlink(missing_ok=True)


def parser():
    result = argparse.ArgumentParser(description=__doc__)
    result.add_argument("--bloodhound-report", required=True, type=Path)
    result.add_argument("--meta-export", required=True, type=Path)
    result.add_argument("--database", required=True, type=Path)
    result.add_argument("--output", required=True, type=Path)
    return result


def main(argv=None):
    args = parser().parse_args(argv)
    try:
        report = enrich(
            bloodhound_report=args.bloodhound_report,
            meta_export=args.meta_export,
            database=args.database,
            output=args.output,
        )
    except (EnrichmentError, OSError, sqlite3.Error, pa.ArrowException) as error:
        print(f"error: {error}", file=sys.stderr)
        return 1
    summary = {
        "output": report["output_file"],
        "report": report["output_file"] + ".report.json",
        "rows": report["output_rows"],
        "identities": report["cik_enrichment"]["exported_identity_count"],
        "ticker_sections": report["cik_enrichment"]["exported_ticker_section_count"],
        "fields": report["cik_enrichment"]["fields"],
    }
    print(json.dumps(summary, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
