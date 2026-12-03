"""Remove data values from a Rabbit-in-a-Hat Markdown export before it is committed.

Usage (repository root):
    .\\.venv\\Scripts\\python.exe scripts\\sanitize_riah_markdown.py mappings\\rabbit_in_a_hat\\mimic_iv_demo_md

Rabbit-in-a-Hat's "Generate > ETL Document > Markdown Documents" writes the mapping design (tables, field
arrows, logic and comments, diagrams) plus an appendix with each source field's most frequent value. Those
values come from the scan report, i.e. from the data. This script drops every table column whose header is
'Most freq. value' from all .md files in the folder, in place, and reports what it changed.
"""

from __future__ import annotations

import sys
from pathlib import Path

DROP = {"most freq. value"}


def split_row(line: str) -> list[str]:
    return line.strip().strip("|").split("|")


def sanitize(text: str) -> tuple[str, int]:
    out, drop_idx, removed = [], None, 0
    for line in text.splitlines():
        stripped = line.strip()
        if stripped.startswith("|"):
            cells = split_row(stripped)
            if drop_idx is None and any(c.strip().lower() in DROP for c in cells):
                drop_idx = [i for i, c in enumerate(cells) if c.strip().lower() in DROP]
            if drop_idx is not None:
                kept = [c for i, c in enumerate(cells) if i not in drop_idx]
                removed += len(cells) - len(kept)
                line = "|" + "|".join(kept) + "|"
        else:
            drop_idx = None  # a table ends at the first non-table line
        out.append(line)
    return "\n".join(out) + "\n", removed


def main(argv: list[str]) -> int:
    if len(argv) != 1:
        print(__doc__)
        return 2
    folder = Path(argv[0])
    files = sorted(folder.rglob("*.md"))
    if not files:
        print(f"No .md files under {folder}", file=sys.stderr)
        return 2
    total = 0
    for path in files:
        text = path.read_text(encoding="utf-8")
        clean, removed = sanitize(text)
        if removed:
            path.write_text(clean, encoding="utf-8", newline="\n")
        total += removed
        print(f"{'sanitized' if removed else 'unchanged'}  {path}  ({removed} cells removed)")
    leftover = [p for p in files if "most freq. value" in p.read_text(encoding="utf-8").lower()]
    if leftover:
        print(f"FAIL: still mentions 'Most freq. value': {leftover}", file=sys.stderr)
        return 1
    print(f"PASS: {len(files)} files checked, {total} value cells removed")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
