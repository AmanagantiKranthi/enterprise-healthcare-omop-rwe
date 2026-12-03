"""Repository and lakehouse paths.

The repository root is `OMOP_REPO_ROOT` when set (the Spark container sets it to /workspace), otherwise the folder
that contains `pyproject.toml` above this file. Lakehouse layers live under `data/` (git-ignored):

    data/landing/<source>/      raw downloads, exactly as published (Week 1)
    data/bronze/<source>/<t>/   Parquet copy of landing files with ingestion columns
    data/silver/<source>/<t>/   typed, validated, de-duplicated rows
    data/quarantine/<source>/<t>/  rows rejected by a silver rule, with the reason
    data/omop/<cdm_schema>/<t>/ OMOP CDM tables as Parquet
    data/_runs/                 run manifests and logs
"""

from __future__ import annotations

import os
from pathlib import Path


def repo_root() -> Path:
    env = os.environ.get("OMOP_REPO_ROOT")
    if env:
        return Path(env).resolve()
    here = Path(__file__).resolve()
    for parent in here.parents:
        if (parent / "pyproject.toml").is_file():
            return parent
    raise RuntimeError("repository root not found: set OMOP_REPO_ROOT")


def data_dir() -> Path:
    return repo_root() / "data"


def layer_path(layer: str, source: str, table: str | None = None) -> Path:
    if layer not in {"landing", "bronze", "silver", "quarantine", "omop"}:
        raise ValueError(f"unknown lakehouse layer: {layer!r}")
    path = data_dir() / layer / source
    return path / table if table else path


def runs_dir() -> Path:
    return data_dir() / "_runs"
