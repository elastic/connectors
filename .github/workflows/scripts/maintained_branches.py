#!/usr/bin/env python3
"""Print the maintained release branches, read from the DRA condition in pipeline.yml.

The DRA publishing `if:` (the line marked `# Add new maintenance branches here`)
is the single list of branches that still ship builds. The version-bump
automation adds new minors to it; end of life is a manual removal there.
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

ANCHOR_COMMENT = "# Add new maintenance branches here"
BRANCH_RE = re.compile(r'build\.branch == \\"(\d+\.\d+)\\"')
PIPELINE = Path(__file__).resolve().parents[3] / ".buildkite" / "pipeline.yml"


def parse_maintained_branches(content: str) -> list[str]:
    """X.Y branches from the DRA condition, newest first. Raises if the line is missing or empty."""
    lines = [x for x in content.splitlines() if ANCHOR_COMMENT in x and x.strip().startswith("if:")]
    if len(lines) != 1:
        raise ValueError(f"expected exactly one DRA condition line marked {ANCHOR_COMMENT!r}, found {len(lines)}")
    branches = sorted(
        set(BRANCH_RE.findall(lines[0])),
        key=lambda b: tuple(int(p) for p in b.split(".")),
        reverse=True,
    )
    if not branches:
        raise ValueError("no X.Y branches found in the DRA condition")
    return branches


def minor_label(branch_or_version: str) -> str:
    """`9.6` or `9.6.1` -> `v9.6`."""
    major, minor = branch_or_version.strip().split(".")[:2]
    return f"v{major}.{minor}"


def main() -> int:
    path = Path(sys.argv[1]) if len(sys.argv) > 1 else PIPELINE
    try:
        branches = parse_maintained_branches(path.read_text())
    except ValueError as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1
    print("\n".join(branches))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
