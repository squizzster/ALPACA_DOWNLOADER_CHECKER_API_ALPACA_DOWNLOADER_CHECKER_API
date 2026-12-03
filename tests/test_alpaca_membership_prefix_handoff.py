"""Completed membership donors survive assignment subdivision within their scope."""

from collections import UserDict
from copy import deepcopy
from unittest import TestCase

from libs.alpaca_lineage_build.contract import LineageError
from libs.alpaca_lineage_build.membership_transfer import carry_prefix


class ForbidFieldRead(UserDict):
    def __init__(self, mapping, field):
        super().__init__(mapping)
        self.field = field

    def __getitem__(self, key):
        if key == self.field:
            raise AssertionError(f"reopened accepted {key}")
        return super().__getitem__(key)


class MembershipPrefixHandoffTests(TestCase):
    def fixture(self, *, rollover=False):
        original = {
            "source": "AAA",
            "adjustment": "raw",
            "boundary": "current_month",
            "row_start": 1,
            "row_end": 2,
            "from": "2024-01-30",
            "to": "2024-01-31",
            "old_public_id": "original",
            "new_public_id": "accepted",
            "labels": ["AAA"],
        }
        donor = {
            "version": 1,
            "source": "AAA",
            "previous_receipt_generation": "original-receipt",
            "previous_pricing_generation": "original-prices",
            "pricing_generation": "accepted-prices",
            "previous_boundaries": {"original": "completed"},
            "identities": {"original": {"accepted": True}},
            "runs": [original],
        }
        previous = {"anchor_month": "2024-01", "membership_only_rebind": donor}
        fragments = [
            {
                "row_start": position,
                "row_end": position,
                "from": day,
                "to": day,
                "owner": "accepted",
                "state": "selected",
                "tickers": ["AAA"],
            }
            for position, day in enumerate(("2024-01-30", "2024-01-31"), 1)
        ]
        current = {
            "anchor_month": "2024-02" if rollover else "2024-01",
            "source_sha256": "appended-prices",
            "assignment_handoffs": {},
        }
        for kind in ("completed_years", "current_year", "current_month"):
            runs = fragments if kind == ("current_year" if rollover else "current_month") else []
            current["assignment_handoffs"][kind] = {
                "ownership": {"raw": {"rows": len(runs)}},
                "observation_choices": {"partitions": {"raw": {"runs": runs}}, "views": {"raw": "raw"}},
            }
        return previous, current, {"raw": {"rows": 2}}

    def test_same_boundary_keeps_the_original_complete_donor_run(self):
        previous, current, prefix = self.fixture()
        result = carry_prefix(previous, current, prefix)
        self.assertEqual({**previous["membership_only_rebind"], "pricing_generation": "appended-prices"}, result)
        self.assertIs(previous["membership_only_rebind"]["runs"][0], result["runs"][0])

    def test_changed_owner_label_or_selection_requires_owning_recovery(self):
        for change in (
            {"owner": "different"},
            {"tickers": ["OTHER"]},
            {"state": "superseded"},
            {"owner": None, "state": "unassigned", "tickers": []},
        ):
            previous, current, prefix = self.fixture()
            choices = current["assignment_handoffs"]["current_month"]["observation_choices"]
            choices["partitions"]["raw"]["runs"][0].update(change)
            with (
                self.subTest(change=change),
                self.assertRaisesRegex(LineageError, "changed membership-transfer selection"),
            ):
                carry_prefix(previous, current, prefix)

    def test_rollover_relocates_positions_without_rebinding_the_donor(self):
        previous, current, prefix = self.fixture(rollover=True)
        result = carry_prefix(previous, current, prefix)
        self.assertEqual(2, len(result["runs"]))
        self.assertEqual({"current_year"}, {run["boundary"] for run in result["runs"]})
        self.assertEqual("original-receipt", result["previous_receipt_generation"])
        self.assertEqual("original-prices", result["previous_pricing_generation"])
        changed = deepcopy(current)
        changed["assignment_handoffs"]["current_year"]["observation_choices"]["partitions"]["raw"]["runs"][1][
            "owner"
        ] = "other"
        with self.assertRaisesRegex(LineageError, "changed membership-transfer selection"):
            carry_prefix(previous, changed, prefix)

    def test_closed_prefix_relocates_across_month_and_year_without_any_choice_or_assignment_read(self):
        for anchor, target in (("2024-02", "current_year"), ("2025-01", "completed_years")):
            with self.subTest(anchor=anchor):
                previous, current, prefix = self.fixture(rollover=True)
                donor = previous["membership_only_rebind"]
                current["anchor_month"] = anchor
                result = carry_prefix(
                    previous, ForbidFieldRead(current, "assignment_handoffs"), prefix, unchanged_selection=True
                )
                self.assertEqual(
                    {
                        **donor,
                        "pricing_generation": "appended-prices",
                        "runs": [{**donor["runs"][0], "boundary": target}],
                    },
                    result,
                )

    def test_changed_selection_reads_only_intersecting_choice_metadata(self):
        previous, current, prefix = self.fixture(rollover=True)
        # A nonempty older branch precedes the donor. Its row count supplies
        # the logical offset. A zero-row current month is outside its scope too.
        handoffs = current["assignment_handoffs"]
        handoffs["completed_years"] = ForbidFieldRead({"ownership": {"raw": {"rows": 3}}}, "observation_choices")
        handoffs["current_month"] = ForbidFieldRead({"ownership": {"raw": {"rows": 0}}}, "observation_choices")
        donor = previous["membership_only_rebind"]["runs"][0]
        donor.update(row_start=4, row_end=5)
        prefix["raw"]["rows"] = 5
        result = carry_prefix(previous, current, prefix)
        self.assertEqual([(4, 4), (5, 5)], [(item["row_start"], item["row_end"]) for item in result["runs"]])
        self.assertEqual({"current_year"}, {item["boundary"] for item in result["runs"]})

    def test_changed_selection_without_intersecting_choice_enters_owning_recovery(self):
        previous, current, prefix = self.fixture(rollover=True)
        handoff = current["assignment_handoffs"]["current_year"]
        del handoff["observation_choices"]
        # Ownership alone does not establish a numerical choice on a newly changed branch.
        handoff["ownership"]["raw"]["ownership"] = [{"owner": ["accepted", ["AAA"]], "rows": 2}]
        with self.assertRaisesRegex(LineageError, "recovery"):
            carry_prefix(previous, current, prefix)

    def test_legacy_donor_requires_the_same_assignment_generation_and_global_offset(self):
        for change in (None, "generation", "offset"):
            with self.subTest(change=change):
                previous, current, prefix = self.fixture()
                original = previous["membership_only_rebind"]["runs"][0]
                original.update(row_start=5, row_end=6)
                previous["boundaries"] = {
                    kind: {"sha256": f"{kind}-before"} for kind in current["assignment_handoffs"]
                }
                prior_offsets = {"completed_years": 0, "current_year": 3, "current_month": 3}
                previous["serving_ownership"] = {"offsets": {"raw": prior_offsets}}
                current["boundaries"] = {
                    **previous["boundaries"],
                    "completed_years": {"sha256": "other-closed-assignment"},
                }
                if change == "generation":
                    current["boundaries"]["current_month"] = {"sha256": "other-month-assignment"}
                for kind, rows in (
                    ("completed_years", 4 if change == "offset" else 3),
                    ("current_year", 0),
                    ("current_month", 3),
                ):
                    current["assignment_handoffs"][kind] = {"ownership": {"raw": {"rows": rows}}}
                prefix["raw"]["rows"] = 6
                if change is None:
                    handoffs = current["assignment_handoffs"]
                    handoffs["current_month"] = ForbidFieldRead(handoffs["current_month"], "observation_choices")
                    result = carry_prefix(ForbidFieldRead(previous, "assignment_handoffs"), current, prefix)
                    self.assertEqual([original], result["runs"])
                    self.assertEqual("original-receipt", result["previous_receipt_generation"])
                else:
                    with self.assertRaisesRegex(LineageError, "recovery"):
                        carry_prefix(previous, current, prefix)

    def test_changed_prefix_extent_rejects_before_opening_current_assignments(self):
        previous, _, _ = self.fixture()
        with self.assertRaisesRegex(LineageError, "changed membership-transfer donor positions"):
            carry_prefix(previous, {}, {"raw": {"rows": 1}})
