#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#

# pip-licenses includes only the first license file of a distribution.
# Append MPL license texts for distributions whose license expression combines MPL with another license.

import importlib.metadata
import re
import sys
from pathlib import Path

MPL_FILE_RE = re.compile(r"^(?:licen[cs]e|copying).*mpl", re.IGNORECASE)


def _source_url(dist: importlib.metadata.Distribution) -> str | None:
    for entry in dist.metadata.get_all("Project-URL") or ():
        label, _, url = entry.partition(",")
        if label.strip().lower() == "source" and url.strip():
            return url.strip()
    return None


def _mpl_license_texts(dist: importlib.metadata.Distribution) -> list[str]:
    texts: list[str] = []
    for rel_path in sorted(dist.files or (), key=str):
        if not MPL_FILE_RE.match(rel_path.name):
            continue
        abs_path = Path(str(dist.locate_file(rel_path)))
        if abs_path.is_file():
            text = abs_path.read_text(
                encoding="utf-8", errors="backslashreplace"
            ).strip()
            if text:
                texts.append(text)
    return texts


def append_mpl_licenses(notice_text: str) -> str:
    for dist in sorted(
        importlib.metadata.distributions(),
        key=lambda d: (d.metadata["Name"] or "").lower(),
    ):
        expr = dist.metadata.get("License-Expression") or ""
        if "AND" not in expr.upper() or "MPL" not in expr.upper():
            continue
        name = dist.metadata["Name"]
        if not name:
            continue
        mpl_texts = _mpl_license_texts(dist)
        if not mpl_texts:
            continue

        pattern = re.compile(
            rf"(^|\n\n)({re.escape(name)}\n{re.escape(dist.version)}\n.*?)(?=\n\n\S+\n\d|\Z)",
            re.DOTALL,
        )
        match = pattern.search(notice_text)
        if not match:
            continue

        block = match.group(2)
        additions: list[str] = []
        source_url = _source_url(dist)
        for text in mpl_texts:
            first_line = next(
                (line.strip() for line in text.splitlines() if line.strip()), ""
            )
            if first_line and first_line in block:
                continue
            additions.append(text)

        if not additions:
            continue

        extra_parts: list[str] = []
        if source_url and source_url not in block:
            extra_parts.append(f"Source: {source_url}")
        extra_parts.extend(additions)

        updated_block = block.rstrip("\n") + "\n\n" + "\n\n".join(extra_parts)
        notice_text = (
            notice_text[: match.start(2)] + updated_block + notice_text[match.end(2) :]
        )
    return notice_text


def main(notice_path: Path) -> None:
    original = notice_path.read_text(encoding="utf-8")
    updated = append_mpl_licenses(original)
    if updated != original:
        notice_path.write_text(updated, encoding="utf-8")


if __name__ == "__main__":
    main(Path(sys.argv[1]))
