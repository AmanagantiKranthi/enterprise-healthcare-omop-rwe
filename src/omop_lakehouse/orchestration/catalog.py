"""The orchestration catalog: the pipeline steps of docs/runbooks/pipeline_*.md as one DAG (ADR-010).

`config/orchestration/pipeline.yaml` declares
- `nodes`: every step of the DAG with the steps it waits for, its retry policy, timeout and restart safety;
- `sources`: per source, the commands of the steps that apply to it (a node a source does not list is not
  applicable and is passed over);
- `runtimes`: how a command is started (the host interpreter, the Spark or HADES container, docker itself);
- `transient`: which failures are worth retrying; `notifications`: where final failures are reported.

This module only reads and checks the catalog and turns a step into argument lists; it does not import Dagster,
so it is usable (and tested) without the orchestrator.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

from omop_lakehouse.common.paths import repo_root

PARAMETERS = ("download", "validate_specs", "force_bronze", "force_vocab")   # run parameters a step can use
RESTART = ("safe", "manual")
BACKOFF = ("exponential", "linear", "none")
JITTER = ("plus_minus", "full", "none")
STATUS = re.compile(r"Status\W+\*\*([A-Z]+)\*\*")


class CatalogError(ValueError):
    """The catalog is inconsistent; the message names the node, source or field."""


@dataclass(frozen=True)
class Retry:
    max_retries: int
    delay_seconds: float
    backoff: str
    jitter: str


@dataclass(frozen=True)
class Node:
    name: str
    after: tuple[str, ...]
    retry: Retry
    timeout_minutes: float
    restart: str
    reason: str


@dataclass(frozen=True)
class Command:
    args: tuple[str, ...]
    when: str | None = None


@dataclass(frozen=True)
class Step:
    """One node as it applies to one source."""
    node: str
    source: str
    runtime: str
    commands: tuple[Command, ...]
    when: str | None = None
    options: dict[str, tuple[str, ...]] = field(default_factory=dict)
    requires_evidence: tuple[str, ...] = ()
    timeout_minutes: float | None = None


@dataclass(frozen=True)
class Catalog:
    nodes: dict[str, Node]
    order: tuple[str, ...]
    runtimes: dict[str, tuple[str, ...]]
    sources: dict[str, dict[str, Step]]
    transient_exit_codes: frozenset[int]
    transient_patterns: tuple[str, ...]
    timeout_is_transient: bool
    notifications: tuple[dict[str, Any], ...]

    def step(self, source: str, node: str) -> Step | None:
        if source not in self.sources:
            raise CatalogError(f"unknown source {source!r} (catalog sources: {', '.join(sorted(self.sources))})")
        return self.sources[source].get(node)

    def timeout_seconds(self, step: Step) -> float:
        return 60 * (step.timeout_minutes or self.nodes[step.node].timeout_minutes)


def default_path() -> Path:
    return repo_root() / "config" / "orchestration" / "pipeline.yaml"


def topological_order(graph: dict[str, tuple[str, ...]]) -> tuple[str, ...]:
    """Kahn's algorithm, keeping the catalog's order among ready nodes; a cycle is an error."""
    remaining = {name: set(after) for name, after in graph.items()}
    order: list[str] = []
    while remaining:
        ready = [name for name in graph if name in remaining and not remaining[name]]
        if not ready:
            raise CatalogError(f"dependency cycle among: {', '.join(sorted(remaining))}")
        for name in ready:
            order.append(name)
            del remaining[name]
        for after in remaining.values():
            after.difference_update(ready)
    return tuple(order)


def _retry(raw: dict[str, Any], where: str) -> Retry:
    retry = Retry(int(raw.get("max_retries", 0)), float(raw.get("delay_seconds", 0)),
                  str(raw.get("backoff", "none")), str(raw.get("jitter", "none")))
    if retry.max_retries < 0 or retry.delay_seconds < 0:
        raise CatalogError(f"{where}: max_retries and delay_seconds must not be negative")
    if retry.backoff not in BACKOFF or retry.jitter not in JITTER:
        raise CatalogError(f"{where}: backoff must be one of {BACKOFF}, jitter one of {JITTER}")
    if retry.max_retries and (retry.backoff != "none" or retry.jitter != "none") and not retry.delay_seconds:
        raise CatalogError(f"{where}: backoff and jitter need delay_seconds")
    return retry


def _command(raw: Any, where: str) -> Command:
    if isinstance(raw, list):
        return Command(tuple(str(a) for a in raw))
    if isinstance(raw, dict) and isinstance(raw.get("args"), list):
        when = raw.get("when")
        if when is not None and when not in PARAMETERS:
            raise CatalogError(f"{where}: unknown parameter {when!r} in when (known: {', '.join(PARAMETERS)})")
        return Command(tuple(str(a) for a in raw["args"]), when)
    raise CatalogError(f"{where}: a command is a list of arguments or {{args: [...], when: parameter}}")


def parse(raw: dict[str, Any]) -> Catalog:
    defaults = raw.get("defaults") or {}
    runtimes = {name: tuple(str(a) for a in args) for name, args in (raw.get("runtimes") or {}).items()}
    nodes: dict[str, Node] = {}
    for name, spec in (raw.get("nodes") or {}).items():
        spec = spec or {}
        retry = _retry({**(defaults.get("retry") or {}), **(spec.get("retry") or {})}, f"node {name}")
        restart = spec.get("restart", defaults.get("restart", "safe"))
        reason = str(spec.get("reason") or "").strip()
        if restart not in RESTART:
            raise CatalogError(f"node {name}: restart must be one of {RESTART}")
        if not reason:
            raise CatalogError(f"node {name}: a reason is required (why a restart is {restart})")
        nodes[name] = Node(name, tuple(spec.get("after") or ()), retry,
                           float(spec.get("timeout_minutes", defaults.get("timeout_minutes", 60))), restart, reason)
    for node in nodes.values():
        unknown = [a for a in node.after if a not in nodes]
        if unknown:
            raise CatalogError(f"node {node.name}: waits for unknown node(s) {', '.join(unknown)}")
    order = topological_order({n.name: n.after for n in nodes.values()})

    sources: dict[str, dict[str, Step]] = {}
    for source, steps in (raw.get("sources") or {}).items():
        sources[source] = {}
        for node, spec in (steps or {}).items():
            where = f"source {source}, step {node}"
            if node not in nodes:
                raise CatalogError(f"{where}: not a node of the DAG")
            runtime = spec.get("runtime")
            if runtime not in runtimes:
                raise CatalogError(f"{where}: unknown runtime {runtime!r}")
            when = spec.get("when")
            if when is not None and when not in PARAMETERS:
                raise CatalogError(f"{where}: unknown parameter {when!r} in when")
            options = {k: tuple(str(a) for a in v) for k, v in (spec.get("options") or {}).items()}
            if any(k not in PARAMETERS for k in options):
                raise CatalogError(f"{where}: options must be run parameters ({', '.join(PARAMETERS)})")
            commands = tuple(_command(c, where) for c in spec.get("run") or ())
            if not commands:
                raise CatalogError(f"{where}: no command")
            sources[source][node] = Step(node, source, runtime, commands, when, options,
                                         tuple(spec.get("requires_evidence") or ()), spec.get("timeout_minutes"))

    transient = raw.get("transient") or {}
    return Catalog(nodes, order, runtimes, sources, frozenset(int(c) for c in transient.get("exit_codes") or ()),
                   tuple(str(p) for p in transient.get("patterns") or ()),
                   bool(transient.get("timeout_is_transient", True)), tuple(raw.get("notifications") or ()))


def load(path: Path | None = None) -> Catalog:
    path = path or default_path()
    return parse(yaml.safe_load(path.read_text(encoding="utf-8")) or {})


def resolve(catalog: Catalog, step: Step, params: dict[str, bool], env: dict[str, str], python: str,
            container: str) -> list[list[str]]:
    """The argument lists of a step for these run parameters. In a runtime template `{python}` is the host
    interpreter, `{container}` the container name (so a timed-out container can be removed) and `{env}` expands to
    `-e NAME=value` pairs for the pipeline variables (containers do not inherit the orchestrator's environment)."""
    template = catalog.runtimes[step.runtime]
    commands = [c for c in step.commands if c.when is None or params.get(c.when)]
    resolved: list[list[str]] = []
    for i, command in enumerate(commands):
        args = list(command.args)
        if i == len(commands) - 1:                           # options extend the step's last command
            for name, extra in step.options.items():
                if params.get(name):
                    args.extend(extra)
        prefix: list[str] = []
        for part in template:
            if part == "{env}":
                for name, value in sorted(env.items()):
                    prefix.extend(["-e", f"{name}={value}"])
            else:
                prefix.append(part.replace("{python}", python).replace("{container}", container))
        resolved.append(prefix + args)
    return resolved


def evidence_status(path: Path) -> str | None:
    """PASS, FAIL or RAN from an evidence file's status line; None when the file or the line is missing."""
    if not path.is_file():
        return None
    match = STATUS.search(path.read_text(encoding="utf-8"))
    return match.group(1) if match else None
