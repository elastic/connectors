#!/usr/bin/env python3

import json
import re
import unittest
from pathlib import Path

from maintained_branches import PIPELINE, parse_maintained_branches

REPO_ROOT = Path(__file__).resolve().parents[3]
MAIN_KEY_RE = re.compile(r"^\^v(\d+)\\\.(\d+)")


def load(name):
    return json.loads((REPO_ROOT / name).read_text())


def maintained():
    return parse_maintained_branches(PIPELINE.read_text())


def label_for(pattern_value_main_key):
    major, minor = MAIN_KEY_RE.match(pattern_value_main_key).groups()
    return f"v{major}.{minor}"


def mapping_rules():
    """branchLabelMapping as compiled (regex, replacement) pairs; JS `$1` becomes `\\1`."""
    return [
        (re.compile(pattern), re.sub(r"\$(\d)", r"\\\1", target))
        for pattern, target in load(".backportrc.json")["branchLabelMapping"].items()
    ]


def route(label):
    for regex, target in mapping_rules():
        if regex.search(label):
            return regex.sub(target, label) if "\\" in target else target
    return None


class TestBackportConfig(unittest.TestCase):
    def main_label(self):
        keys = [k for k, v in load(".backportrc.json")["branchLabelMapping"].items() if v == "main"]
        self.assertEqual(len(keys), 1)
        return label_for(keys[0])

    def test_renovate_labels_are_minor_labels_of_maintained_branches_and_main(self):
        expected = {f"v{b}" for b in maintained()} | {self.main_label()}
        actual = {x for x in load("renovate.json")["labels"] if x.startswith("v")}
        self.assertEqual(expected, actual)

    def test_main_label_is_not_a_maintained_branch(self):
        self.assertNotIn(self.main_label(), {f"v{b}" for b in maintained()})

    def test_every_maintained_branch_label_routes_to_its_branch(self):
        for branch in maintained():
            self.assertEqual(route(f"v{branch}"), branch)

    def test_legacy_patch_labels_route_to_same_branch(self):
        for branch in maintained():
            self.assertEqual(route(f"v{branch}.3"), branch)
        self.assertEqual(route(self.main_label()), "main")
        self.assertEqual(route(self.main_label() + ".0"), "main")

    def test_maintenance_branches_in_target_branch_choices(self):
        choices = {
            entry["name"] if isinstance(entry, dict) else entry
            for entry in load(".backportrc.json")["targetBranchChoices"]
        }
        for branch in maintained():
            self.assertIn(branch, choices, f"DRA branch {branch} missing from targetBranchChoices")


if __name__ == "__main__":
    unittest.main()
