"""Run one command of a pipeline step and decide whether its failure is worth a retry (ADR-010).

A command runs as a child process (no shell) from the repository root. Its standard output and error go to one log
file per step and attempt under data/_orchestration/<pipeline run id>/; every attempt is also appended to
steps.jsonl there. A failure is
- transient when the command timed out, its exit code is one of the catalog's transient codes (docker could not
  start the container, the container was killed) or its output contains a transient pattern (connection refused,
  the Docker engine not reachable): a retry may succeed;
- permanent otherwise, which covers a failed data-quality gate (the steps exit 1 after writing their evidence) and
  a programming error: a retry would fail the same way.
"""

from __future__ import annotations

import json
import os
import subprocess
import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

from omop_lakehouse.common.paths import repo_root
from omop_lakehouse.common.runlog import utc_now
from omop_lakehouse.orchestration.catalog import Catalog

TAIL_BYTES = 64 * 1024


@dataclass(frozen=True)
class Attempt:
    pipeline_run_id: str
    orchestrator_run_id: str
    source: str
    step: str
    attempt: int
    command: int
    exit_code: int
    timed_out: bool
    classification: str          # succeeded | transient | permanent
    seconds: float
    log: str
    message: str


def orchestration_dir(pipeline_run_id: str) -> Path:
    return repo_root() / "data" / "_orchestration" / pipeline_run_id


def tail(path: Path, start: int = 0, size: int = TAIL_BYTES) -> str:
    """The last `size` bytes of the log written after offset `start` (the command's own output)."""
    with path.open("rb") as handle:
        handle.seek(max(start, path.stat().st_size - size))
        return handle.read().decode("utf-8", errors="replace")


def classify(catalog: Catalog, exit_code: int, timed_out: bool, output: str) -> str:
    if exit_code == 0 and not timed_out:
        return "succeeded"
    if timed_out:
        return "transient" if catalog.timeout_is_transient else "permanent"
    if exit_code in catalog.transient_exit_codes or any(p in output for p in catalog.transient_patterns):
        return "transient"
    return "permanent"


def last_line(output: str) -> str:
    lines = [line.strip() for line in output.splitlines() if line.strip()]
    return lines[-1][:300] if lines else ""


def remove_container(name: str) -> None:
    """A timed-out `docker compose run` leaves its container running; remove it (errors ignored)."""
    subprocess.run(["docker", "rm", "-f", name], capture_output=True, check=False, timeout=60)  # noqa: S603, S607


def run_command(catalog: Catalog, argv: list[str], *, env: dict[str, str], log: Path, timeout_seconds: float,
                container: str | None = None) -> tuple[int, bool, str]:
    """Exit code, whether it timed out, and the end of its output."""
    log.parent.mkdir(parents=True, exist_ok=True)
    with log.open("ab") as out:
        out.write(f"$ {' '.join(argv)}\n".encode())
        out.flush()
        start = out.tell()                               # classify on the output only, not on the command line
        # stdin closed: an unattended step must never wait for keyboard input
        process = subprocess.Popen(argv, cwd=repo_root(), env={**os.environ, **env},  # noqa: S603
                                   stdin=subprocess.DEVNULL, stdout=out, stderr=subprocess.STDOUT)
        try:
            code, timed_out = process.wait(timeout=timeout_seconds), False
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()
            if container:
                remove_container(container)
            code, timed_out = -9, True
            out.write(f"\n[orchestrator] timed out after {timeout_seconds:.0f} s\n".encode())
    return code, timed_out, tail(log, start)


def record(attempt: Attempt) -> None:
    path = orchestration_dir(attempt.pipeline_run_id) / "steps.jsonl"
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps({"ts": utc_now(), **asdict(attempt)}) + "\n")


def run_step_commands(catalog: Catalog, commands: list[list[str]], *, pipeline_run_id: str,
                      orchestrator_run_id: str, source: str, step: str, attempt: int, env: dict[str, str],
                      timeout_seconds: float, container: str | None) -> Attempt:
    """Run a step's commands in order and stop at the first failure; the timeout applies to each command."""
    log = orchestration_dir(pipeline_run_id) / f"{source}.{step}.attempt{attempt}.log"
    result: Attempt | None = None
    for i, argv in enumerate(commands, start=1):
        t0 = time.perf_counter()
        code, timed_out, output = run_command(catalog, argv, env=env, log=log, timeout_seconds=timeout_seconds,
                                              container=container)
        classification = classify(catalog, code, timed_out, output)
        result = Attempt(pipeline_run_id, orchestrator_run_id, source, step, attempt, i, code, timed_out,
                         classification, round(time.perf_counter() - t0, 3),
                         log.relative_to(repo_root()).as_posix(),
                         "" if classification == "succeeded" else last_line(output))
        record(result)
        if classification != "succeeded":
            break
    if result is None:
        raise ValueError(f"step {step} of {source}: no command to run")
    return result


def read_attempts(pipeline_run_id: str) -> list[dict[str, Any]]:
    path = orchestration_dir(pipeline_run_id) / "steps.jsonl"
    if not path.is_file():
        return []
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
