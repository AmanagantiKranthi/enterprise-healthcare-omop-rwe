"""Run context: run id, JSON-lines logging and a run manifest (lineage of one pipeline run).

Every pipeline run gets a run id (`<UTC timestamp>-<8 hex>`). Log records are JSON lines carrying the run id, and
the manifest records, per step: start, end, status, inputs (path, SHA-256 or row count), outputs and metrics. When
the orchestrator starts the step (ADR-010), OMOP_PIPELINE_RUN_ID, the id shared by every step of one orchestrated
pipeline run, is recorded too (`pipeline_run_id` in the manifest and in every log record).
Manifests and logs go to data/_runs/ (git-ignored, they can hold file paths of local data); committed evidence is
written separately by each job and holds counts only.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import secrets
import sys
import time
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from omop_lakehouse.common.paths import repo_root, runs_dir


def utc_now() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds")


def new_run_id() -> str:
    return f"{datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}-{secrets.token_hex(4)}"


def git_commit(root: Path | None = None) -> str | None:
    """HEAD commit read from .git files (the container has no git binary); on AWS Glue, where the code arrives as
    a bundle without .git, from OMOP_GIT_COMMIT. None when unknown."""
    if os.environ.get("OMOP_GIT_COMMIT"):
        return os.environ["OMOP_GIT_COMMIT"]
    git = (root or repo_root()) / ".git"
    try:
        head = (git / "HEAD").read_text(encoding="utf-8").strip()
        if not head.startswith("ref: "):
            return head
        ref = head[5:]
        ref_file = git / ref
        if ref_file.is_file():
            return ref_file.read_text(encoding="utf-8").strip()
        packed = git / "packed-refs"
        if packed.is_file():
            for line in packed.read_text(encoding="utf-8").splitlines():
                if line.endswith(" " + ref):
                    return line.split(" ", 1)[0]
    except OSError:
        return None
    return None


def code_sha256(root: Path | None = None) -> str:
    """SHA-256 over the pipeline package (path + content of every .py file, line endings normalised): identifies
    the exact code of a run even when it is not committed yet."""
    package = (root or repo_root()) / "src" / "omop_lakehouse"
    digest = hashlib.sha256()
    for path in sorted(package.rglob("*.py")):
        digest.update(path.relative_to(package).as_posix().encode("utf-8") + b"\0")
        digest.update(path.read_bytes().replace(b"\r\n", b"\n") + b"\0")
    return digest.hexdigest()


def pipeline_run_id() -> str | None:
    """The orchestrated pipeline run this step belongs to (set by the orchestrator), or None."""
    return os.environ.get("OMOP_PIPELINE_RUN_ID") or None


class JsonFormatter(logging.Formatter):
    def __init__(self, run_id: str, pipeline_run: str | None = None):
        super().__init__()
        self.run_id = run_id
        self.pipeline_run = pipeline_run

    def format(self, record: logging.LogRecord) -> str:
        entry = {"ts": datetime.fromtimestamp(record.created, UTC).isoformat(timespec="milliseconds"),
                 "level": record.levelname, "logger": record.name, "run_id": self.run_id, "msg": record.getMessage()}
        if self.pipeline_run:
            entry["pipeline_run_id"] = self.pipeline_run
        entry.update(getattr(record, "fields", {}))
        if record.exc_info:
            entry["exception"] = self.formatException(record.exc_info)
        return json.dumps(entry, default=str)


@dataclass
class RunContext:
    pipeline: str
    run_id: str = field(default_factory=new_run_id)
    pipeline_run_id: str | None = field(default_factory=pipeline_run_id)
    started_at: str = field(default_factory=utc_now)
    git_commit: str | None = field(default_factory=git_commit)
    code_sha256: str = field(default_factory=code_sha256)
    steps: list[dict[str, Any]] = field(default_factory=list)
    status: str = "running"
    log_dir: Path | None = None

    def __post_init__(self) -> None:
        self.log_dir = self.log_dir or runs_dir()
        self.log_dir.mkdir(parents=True, exist_ok=True)
        self.logger = logging.getLogger(f"omop_lakehouse.{self.pipeline}.{self.run_id}")
        self.logger.setLevel(logging.INFO)
        self.logger.propagate = False
        formatter = JsonFormatter(self.run_id, self.pipeline_run_id)
        console = logging.StreamHandler(sys.stdout)
        console.setLevel(logging.WARNING)          # the console shows problems; the file keeps every record
        logfile = logging.FileHandler(self.log_dir / f"{self.run_id}.log", encoding="utf-8")
        for handler in (console, logfile):
            handler.setFormatter(formatter)
            self.logger.addHandler(handler)

    def log(self, msg: str, level: int = logging.INFO, **fields: Any) -> None:
        self.logger.log(level, msg, extra={"fields": fields})

    @contextmanager
    def step(self, name: str, **inputs: Any):
        """Record one step; the body fills `record['outputs']` and `record['metrics']`."""
        record: dict[str, Any] = {"step": name, "started_at": utc_now(), "inputs": inputs, "outputs": {},
                                  "metrics": {}, "status": "running"}
        self.steps.append(record)
        self.log("step started", step=name)
        t0 = time.perf_counter()
        try:
            yield record
            record["status"] = "succeeded"
        except Exception as exc:
            record["status"] = "failed"
            record["error"] = f"{type(exc).__name__}: {exc}"
            self.log("step failed", logging.ERROR, step=name, error=record["error"])
            raise
        finally:
            record["ended_at"] = utc_now()
            record["seconds"] = round(time.perf_counter() - t0, 3)
            if record["status"] == "succeeded":
                self.log("step succeeded", step=name, seconds=record["seconds"], metrics=record["metrics"])

    def manifest(self) -> dict[str, Any]:
        return {"pipeline": self.pipeline, "run_id": self.run_id, "pipeline_run_id": self.pipeline_run_id,
                "status": self.status,
                "started_at": self.started_at, "ended_at": utc_now(), "git_commit": self.git_commit,
                "code_sha256": self.code_sha256, "steps": self.steps}

    def finish(self, status: str = "succeeded") -> Path:
        self.status = status
        path = self.log_dir / f"{self.run_id}.manifest.json"
        path.write_text(json.dumps(self.manifest(), indent=2, default=str) + "\n", encoding="utf-8")
        self.log("run finished", status=status, manifest=str(path))
        for handler in list(self.logger.handlers):
            handler.close()
            self.logger.removeHandler(handler)
        return path
