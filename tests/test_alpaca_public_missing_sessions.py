"""Public consumers trust completed missing-session metadata without price reads."""

import json
import unittest
from contextlib import nullcontext
from datetime import date
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

from alpaca_end_of_day import DataLibrary, _security
from alpaca_end_of_day import _catalogue_export as catalogue_export
from alpaca_end_of_day import _metadata_export as metadata_export
from alpaca_end_of_day._online_price_spans import entirely_missing


def record(missing=None):
    public = {
        "public_id": "1" * 64,
        "tickers": ["FUTURE"],
        "names": [],
        "cusips": [],
        "external_identifiers": [],
        "exchanges": [],
        "asset_classes": [],
        "first_session": "2026-10-01",
        "last_session": "2026-10-09",
        "adjustments": ["raw", "all"],
        "observations": [],
        "ticker_ranges": [],
        "ticker_ownership_intervals": [],
        "coverage": {"session_count": 5, "explained_missing_sessions": ["2026-10-05"]},
    }
    if missing is not None:
        public["coverage"]["unresolved_missing_sessions"] = missing
    return public


class PublicMissingSessionTests(unittest.TestCase):
    def library(self, missing):
        public = record(missing)
        security = _security(public)
        group = Mock()
        group.get_histories.return_value = {"views": {"all": {"bars": []}}}
        reader = Mock()
        reader._open_group.return_value = nullcontext(group)
        data = SimpleNamespace(
            get_security=lambda _: security,
            _securities={security.public_id: security},
            _records={security.public_id: {"group_key": "held", "public": public}},
            _groups={"held": {"locator": "FUTURE", "references": {}, "decision_generation": "held"}},
            _reader=reader,
            store=Path("unused"),
        )
        return data, security, group

    def test_legacy_default_and_public_round_trip_keep_gap_types_separate(self):
        self.assertEqual(_security(record()).unresolved_missing_sessions, ())
        security = _security(record(["2026-10-02"]))
        self.assertEqual(security.unresolved_missing_sessions, (date(2026, 10, 2),))
        self.assertEqual(_security(security.to_dict()), security)
        self.assertEqual(security.to_dict()["coverage"]["explained_missing_sessions"], ["2026-10-05"])

    def test_missing_only_request_skips_group_and_export_selection(self):
        data, security, _ = self.library(["2026-10-02", "2026-10-05", "2026-10-06"])
        for first, last in (("2026-10-02", "2026-10-02"), ("2026-10-05", "2026-10-06")):
            with self.subTest(first=first, last=last):
                result = DataLibrary._read_views(
                    data, security.public_id, ["all"], date.fromisoformat(first), date.fromisoformat(last)
                )
                self.assertEqual(result, {"all": {"bars": [], "bar_count": 0}})
                selected, groups, _, _ = catalogue_export.selection(data, None, first, last)
                self.assertEqual((selected, groups), ({}, {}))
        data._reader._open_group.assert_not_called()

    def test_mixed_request_assembles_once_without_splitting_missing_dates(self):
        data, security, group = self.library(["2026-10-02", "2026-10-06"])
        first, last = date(2026, 10, 1), date(2026, 10, 9)
        DataLibrary._read_views(data, security.public_id, ["all"], first, last)
        data._reader._open_group.assert_called_once()
        group.get_histories.assert_called_once_with(
            public_id=security.public_id, adjustments=["all"], start=first, end=last
        )
        selected, groups, _, _ = catalogue_export.selection(data, None, first, last)
        self.assertEqual(list(selected), [security.public_id])
        self.assertEqual(groups, {"held": [security.public_id]})

    def test_unlisted_calendar_day_cannot_be_assumed_missing(self):
        self.assertFalse(
            entirely_missing(date(2026, 10, 2), date(2026, 10, 5), (date(2026, 10, 2), date(2026, 10, 5)))
        )

    def test_metadata_omits_empty_absence_and_preserves_nonempty_completed_dates(self):
        for missing in (None, [], ["2026-10-02"]):
            with self.subTest(missing=missing):
                data, security, _ = self.library(missing)
                selected = SimpleNamespace(series_ids={})
                output = metadata_export._record(data, security.public_id, selected, {}, ())
                self.assertEqual(output["coverage"].get("unresolved_missing_sessions"), missing or None)
                self.assertEqual(output["coverage"]["explained_missing_sessions"], ["2026-10-05"])
        schema = json.loads((Path(__file__).parents[1] / "resources/security_metadata.schema.json").read_text())
        coverage = schema["$defs"]["coverage"]
        self.assertIn("unresolved_missing_sessions", coverage["properties"])
        self.assertNotIn("unresolved_missing_sessions", coverage["required"])
