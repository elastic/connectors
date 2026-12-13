#!/usr/bin/env python3

import unittest

from maintained_branches import PIPELINE, minor_label, parse_maintained_branches

LINE = (
    '    if: "(build.branch == \\"main\\" || build.branch == \\"9.5\\" || build.branch == \\"8.19\\" '
    '|| build.branch == \\"9.6\\" || build.pull_request.labels includes \\"ci:packaging\\")" '
    "# Add new maintenance branches here\n"
)


class TestMaintainedBranches(unittest.TestCase):
    def test_parses_sorted_newest_first_without_main(self):
        self.assertEqual(parse_maintained_branches(LINE), ["9.6", "9.5", "8.19"])

    def test_ignores_other_lines(self):
        other = '    if: "build.branch == \\"9.1\\""\n'
        self.assertEqual(parse_maintained_branches(other + LINE), ["9.6", "9.5", "8.19"])

    def test_missing_line_raises(self):
        with self.assertRaises(ValueError):
            parse_maintained_branches("steps: []\n")

    def test_no_branches_raises(self):
        with self.assertRaises(ValueError):
            parse_maintained_branches('    if: "true" # Add new maintenance branches here\n')

    def test_real_pipeline_parses(self):
        self.assertTrue(parse_maintained_branches(PIPELINE.read_text()))

    def test_minor_label(self):
        self.assertEqual(minor_label("9.6"), "v9.6")
        self.assertEqual(minor_label("9.6.1\n"), "v9.6")


if __name__ == "__main__":
    unittest.main()
