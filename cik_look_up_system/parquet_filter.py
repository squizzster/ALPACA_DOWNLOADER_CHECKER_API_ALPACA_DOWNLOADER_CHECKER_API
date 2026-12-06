#!/usr/bin/env python3
"""Export historical NYSE/Nasdaq common-stock rows with a CIK, regardless of current status."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
import tempfile
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from lookup import VERSION

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from bloodhound_app.alpaca_to_bloodhound import BLOODHOUND_SCHEMA  # noqa: E402

SCHEMA = "cik.filtered_bloodhound"
SCHEMA_VERSION = 1
CRITERIA = {
    "exchanges": ["XNAS", "XNYS"],
    "security_type": "CS",
    "require_nonblank_cik": True,
    "current_active_status_filter": None,
    "dates": "all qualifying historical rows",
    "identity_key": "ohlcv_series_id",
}


def load_selection(path, *, counted=False):
    """Accept one completed selector; never authenticate its upstream publications."""
    path = Path(path).resolve()
    with path.open(encoding="utf-8") as stream:
        value = json.load(stream)
    if counted:
        if value.get("schema") != "alpaca.filtered_parquet_count" or value.get("criteria") != CRITERIA:
            raise ValueError("count selection has an unsupported schema or different criteria")
        expected = value["counts"]["common_stock_with_cik"]
        selected = value["selected_series_ids"]
        if not isinstance(selected, list) or len(selected) != expected["securities"]:
            raise ValueError("count selection lacks its completed identity membership")
        return (
            {
                "parquet": value["source_parquet"],
                "report": value["source_report"],
                "catalogue_generation": value["catalogue_generation"],
                "count_selection": str(path),
            },
            expected,
            selected,
        )
    if (
        value.get("status") != "complete"
        or value.get("output_written") is not True
        or value.get("input_format") != "alpaca_online_catalogue"
        or not isinstance(value.get("cik_enrichment"), dict)
        or not isinstance(value.get("output_sha256"), str)
    ):
        raise ValueError("requires a completed CIK-enriched online-catalogue report")
    generation = value["catalogue"]["generation"]
    if value["cik_enrichment"].get("catalogue_generation") != generation:
        raise ValueError("source report has inconsistent catalogue generations")
    return (
        {
            "parquet": value["output_file"],
            "report": str(path),
            "catalogue_generation": generation,
            "output_sha256": value["output_sha256"],
        },
        None,
        None,
    )


@contextmanager
def staged_file(directory):
    descriptor, name = tempfile.mkstemp(prefix=".parquet-filter-", dir=directory)
    os.close(descriptor)
    path = Path(name)
    try:
        yield path
    finally:
        path.unlink(missing_ok=True)


def refuse_existing(*paths):
    for path in paths:
        if os.path.lexists(path):
            raise FileExistsError(f"refusing to overwrite {path}")


def publish_pair(staged, output, report, *, mode=None):
    """No-clobber installation; report is the completion marker and publishes last."""
    report_path = Path(str(output) + ".report.json")
    installed = []
    with staged_file(output.parent) as staged_report:
        staged_report.write_text(json.dumps(report, indent=2, allow_nan=False) + "\n", encoding="utf-8")
        if mode is not None:
            staged_report.chmod(mode)
        try:
            for source, target in ((staged, output), (staged_report, report_path)):
                os.link(source, target)
                installed.append(target)
        except BaseException:
            for target in reversed(installed):
                target.unlink()
            raise


def digest_new_output(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def qualifying_rows(batch, selected_ids=None):
    """Assemble requested rows without changing their values or order."""
    if selected_ids is not None:
        batch = batch.filter(pc.is_in(batch.column("ohlcv_series_id"), value_set=selected_ids))
    batch = batch.filter(pc.is_in(batch.column("exchange"), value_set=pa.array(CRITERIA["exchanges"])))
    batch = batch.filter(pc.equal(batch.column("security_type"), CRITERIA["security_type"]))
    return batch.filter(pc.greater(pc.utf8_length(pc.utf8_trim_whitespace(batch.column("cik"))), 0))


def export(*, selector, output, counted=False):
    output = Path(output).absolute()
    output.parent.mkdir(parents=True, exist_ok=True)
    refuse_existing(output, Path(str(output) + ".report.json"))
    source, expected, selected = load_selection(selector, counted=counted)
    selected_ids = (
        pa.array([int(value) for value in selected], type=pa.int64()) if selected is not None else None
    )
    rows = 0
    # A count handoff already owns the membership decision. Fresh exports discover it once.
    identities = set() if selected is None else None
    with pq.ParquetFile(source["parquet"]) as reader, staged_file(output.parent) as temporary:
        schema = reader.schema_arrow
        if not schema.equals(BLOODHOUND_SCHEMA, check_metadata=False):
            raise ValueError("source must use the Bloodhound 18-column schema")
        metadata = schema.metadata or {}
        if metadata.get(b"cik_catalogue_generation") != source["catalogue_generation"].encode():
            raise ValueError("Parquet metadata does not match the selected catalogue generation")
        with pq.ParquetWriter(temporary, schema, compression="zstd", version="2.6") as writer:
            for batch in reader.iter_batches(batch_size=262144):
                chosen = qualifying_rows(batch, selected_ids)
                if chosen.num_rows:
                    writer.write_batch(chosen)
                    rows += chosen.num_rows
                    if identities is not None:
                        identities.update(pc.unique(chosen.column("ohlcv_series_id")).to_pylist())
        if expected is not None and rows != expected["price_rows"]:
            raise ValueError("new output row count differs from the accepted count selection")
        with pq.ParquetFile(temporary) as written:
            if written.metadata.num_rows != rows or not written.schema_arrow.equals(schema, check_metadata=True):
                raise ValueError("new output schema or serialized row count differs from staged output")
        report = {
            "schema": SCHEMA,
            "version": SCHEMA_VERSION,
            "runtime_version": VERSION,
            "status": "complete",
            "created_utc": datetime.now(timezone.utc).isoformat(),
            "source": source,
            "criteria": CRITERIA,
            "securities": expected["securities"] if expected is not None else len(identities),
            "output_file": str(output),
            "output_rows": rows,
            "output_bytes": temporary.stat().st_size,
            "output_sha256": digest_new_output(temporary),
            "schema_and_metadata_preserved": True,
            "selection_scope": "published online histories, including active and inactive securities",
            "validation_scope": "new filtered output only; upstream pricing and lineage decisions reused",
        }
        publish_pair(temporary, output, report)
    return report


def deliver(report, directory):
    """Copy a completed pair once, hash the new copy while writing, and publish it read-only."""
    directory = Path(directory).absolute()
    directory.mkdir(parents=True, exist_ok=True)
    source = Path(report["output_file"])
    output = directory / source.name
    report_path = Path(str(output) + ".report.json")
    refuse_existing(output, report_path)
    with staged_file(directory) as temporary:
        digest = hashlib.sha256()
        with source.open("rb") as reader, temporary.open("wb") as writer:
            for chunk in iter(lambda: reader.read(1024 * 1024), b""):
                writer.write(chunk)
                digest.update(chunk)
        if digest.hexdigest() != report["output_sha256"]:
            raise ValueError("new delivery copy differs from the completed export")
        temporary.chmod(0o444)
        publish_pair(temporary, output, report, mode=0o444)
    return str(output)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    inputs = parser.add_mutually_exclusive_group(required=True)
    inputs.add_argument("--bloodhound-report", type=Path, help="completed enriched source report")
    inputs.add_argument("--count-selection", type=Path, help="completed count/membership handoff")
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--copy-to", type=Path, help="copy completed pair here with mode 0444")
    args = parser.parse_args(argv)
    try:
        if args.copy_to:
            target = args.copy_to.absolute() / args.output.name
            refuse_existing(target, Path(str(target) + ".report.json"))
        report = export(
            selector=args.count_selection or args.bloodhound_report,
            output=args.output,
            counted=args.count_selection is not None,
        )
        delivery = deliver(report, args.copy_to) if args.copy_to else None
    except (OSError, ValueError, KeyError, pa.ArrowException) as error:
        print(f"error: {error}", file=sys.stderr)
        return 1
    print(
        json.dumps(
            {
                "output": report["output_file"],
                "securities": report["securities"],
                "rows": report["output_rows"],
                "delivery": delivery,
            }
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
