#!/usr/bin/env python3

import json
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[3]


class TestBackportConfig(unittest.TestCase):
    def test_maintenance_branches_in_target_branch_choices(self):
        backportrc = json.loads((REPO_ROOT / ".backportrc.json").read_text())
        choices = {
            entry["name"] if isinstance(entry, dict) else entry
            for entry in backportrc["targetBranchChoices"]
        }
        for branch in backportrc["maintenanceBranches"]:
            self.assertIn(
                branch,
                choices,
                f"maintenanceBranches contains {branch} missing from targetBranchChoices",
            )


if __name__ == "__main__":
    unittest.main()
