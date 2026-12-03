"""Staged writes: a run writes new table folders under <layer>/<source>/_staging/<run id>/ and swaps them in only
after its checks pass, so a failed run leaves the previous version in place (Silver, OMOP)."""

from __future__ import annotations

import contextlib
import shutil
from pathlib import Path

from omop_lakehouse.common.paths import layer_path


def staging_dir(layer: str, source: str, run_id: str) -> Path:
    """Where a run writes new tables before the swap: <layer>/<source>/_staging/<run id>/<table>. The table folder
    keeps its plain name because Spark warns about (and may skip) paths whose name starts with '.' or '_'."""
    return layer_path(layer, source) / "_staging" / run_id


def drop_staging(layer: str, source: str, run_id: str) -> None:
    run_dir = staging_dir(layer, source, run_id)
    shutil.rmtree(run_dir, ignore_errors=True)
    with contextlib.suppress(OSError):          # removed only when no other run is staging
        run_dir.parent.rmdir()


def publish(tmp: Path, final: Path) -> None:
    """Swap the new folder in; the previous one is moved into the staging folder and removed with it."""
    if final.exists():
        final.rename(tmp.parent / f"previous-{final.name}")
    tmp.rename(final)
