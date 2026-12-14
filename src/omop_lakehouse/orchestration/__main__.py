"""Command line of the orchestrator (ADR-010; docs/runbooks/orchestration.md). From the repository root:

    python -m omop_lakehouse.orchestration list [--source SOURCE]
    python -m omop_lakehouse.orchestration run --source SOURCE [--download] [--validate-specs] [--force-bronze]
        [--force-vocab] [--dry-run] [--steps NODE ...]
    python -m omop_lakehouse.orchestration resume --run-id RUN_ID [--confirm-manual-restart]
    python -m omop_lakehouse.orchestration backfill --sources SOURCE ... [run options] [--continue-on-failure]
    python -m omop_lakehouse.orchestration report --run-id RUN_ID [--evidence docs/evidence/NAME.md]

Runs are kept in the Dagster instance in DAGSTER_HOME (default data/_dagster, created with
config/orchestration/dagster.yaml), so `dagster dev -m omop_lakehouse.orchestration.definitions` shows the same
runs. Exit code 0 when the run (every run of a backfill) succeeded, 1 otherwise.
"""

from __future__ import annotations

import argparse
import os
import shutil
import sys
from pathlib import Path
from typing import Any

import dagster as dg

from omop_lakehouse.common.paths import repo_root
from omop_lakehouse.common.runlog import new_run_id, utc_now
from omop_lakehouse.orchestration import catalog as cat
from omop_lakehouse.orchestration import definitions, runner

FLAGS = {"download": "--download", "validate_specs": "--validate-specs", "force_bronze": "--force-bronze",
         "force_vocab": "--force-vocab", "dry_run": "--dry-run"}


def instance() -> dg.DagsterInstance:
    """The persistent Dagster instance; DAGSTER_HOME defaults to data/_dagster (git-ignored)."""
    home = Path(os.environ.setdefault("DAGSTER_HOME", str(repo_root() / "data" / "_dagster")))
    home.mkdir(parents=True, exist_ok=True)
    if not (home / "dagster.yaml").is_file():
        shutil.copyfile(repo_root() / "config" / "orchestration" / "dagster.yaml", home / "dagster.yaml")
    return dg.DagsterInstance.get()


def run_config(args: argparse.Namespace) -> dict[str, Any]:
    config = {name: True for name in FLAGS if getattr(args, name, False)}
    return {"resources": {"settings": {"config": config}}}


def job() -> dg.ReconstructableJob:
    return dg.build_reconstructable_job("omop_lakehouse.orchestration.definitions", "job_for_catalog",
                                        reconstructable_kwargs={"path": str(definitions.catalog_path())})


def print_result(result: dg.JobExecutionResult, source: str) -> int:
    run = result.dagster_run
    print(f"{'SUCCESS' if result.success else 'FAILURE'}: {source}, run {run.run_id} "
          f"(pipeline run {definitions.pipeline_run_id(run)})")
    for event in result.all_events:
        if event.is_step_failure:
            print(f"  failed: {event.step_key}: {event.event_specific_data.error.message.strip()[:300]}")  # type: ignore[union-attr]
    if not result.success:
        print(f"  restart from the failed step: python -m omop_lakehouse.orchestration resume --run-id {run.run_id}")
    return 0 if result.success else 1


def run_source(inst: dg.DagsterInstance, source: str, args: argparse.Namespace, tags: dict[str, str]) -> int:
    catalog = cat.load(definitions.catalog_path())
    catalog.step(source, catalog.order[0])                      # unknown source: CatalogError with the names
    result = dg.execute_job(job(), instance=inst, run_config=run_config(args),
                            tags={"dagster/partition": source, **tags}, op_selection=args.steps or None)
    return print_result(result, source)


def resume(inst: dg.DagsterInstance, run_id: str, confirm: bool) -> int:
    parent = inst.get_run_by_id(run_id)
    if parent is None:
        print(f"no run {run_id} in {os.environ['DAGSTER_HOME']}")
        return 1
    if parent.status != dg.DagsterRunStatus.FAILURE:
        print(f"run {run_id} is {parent.status.value}; only a failed run is re-executed from failure")
        return 1
    config: dict[str, Any] = dict(parent.run_config)
    if confirm:
        settings = dict(config.get("resources", {}).get("settings", {}).get("config", {}))
        config = {**config, "resources": {"settings": {"config": {**settings, "confirm_manual_restart": True}}}}
    tags = {k: v for k, v in parent.tags.items() if k == "dagster/partition" or k.startswith("omop/")}
    result = dg.execute_job(job(), instance=inst, run_config=config, tags=tags,
                            reexecution_options=dg.ReexecutionOptions.from_failure(run_id, inst))
    return print_result(result, tags.get("dagster/partition", "?"))


def run_chain(inst: dg.DagsterInstance, run_id: str) -> list[dg.DagsterRun]:
    """The root run of run_id and every re-execution of it, oldest first."""
    run = inst.get_run_by_id(run_id)
    if run is None:
        raise SystemExit(f"no run {run_id}")
    root = definitions.pipeline_run_id(run)
    records = inst.get_run_records(filters=dg.RunsFilter(job_name=definitions.JOB))
    chain = [r for r in records if r.dagster_run.run_id == root or r.dagster_run.root_run_id == root]
    return [r.dagster_run for r in sorted(chain, key=lambda r: r.create_timestamp)]


def report(inst: dg.DagsterInstance, run_id: str) -> str:
    """Markdown: the runs of one pipeline run (root and re-executions) and every step attempt. Run ids, step names,
    exit codes, classifications and durations only."""
    runs = run_chain(inst, run_id)
    root = definitions.pipeline_run_id(runs[0])
    source = runs[0].tags.get("dagster/partition", "?")
    lines = [f"# Orchestration run {root}", "", f"Generated {utc_now()} by `python -m omop_lakehouse.orchestration "
             f"report`. Source (partition): `{source}`. Job `{definitions.JOB}` (ADR-010).", "",
             "## Dagster runs", "", "| Run | Role | Status | Steps selected |", "| --- | --- | --- | --- |"]
    for r in runs:
        role = "first run" if r.run_id == root else f"re-execution of {r.parent_run_id}"
        selection = ", ".join(r.step_keys_to_execute) if r.step_keys_to_execute else "all"
        lines.append(f"| `{r.run_id}` | {role} | {r.status.value} | {selection} |")
    lines += ["", "## Step attempts", "",
              "| Dagster run | Step | Attempt | Command | Exit code | Classification | Seconds |",
              "| --- | --- | ---: | ---: | ---: | --- | ---: |"]
    for a in runner.read_attempts(root):
        lines.append(f"| `{a['orchestrator_run_id'][:8]}` | {a['step']} | {a['attempt']} | {a['command']} | "
                     f"{a['exit_code']} | {a['classification']} | {a['seconds']} |")
    return "\n".join(lines) + "\n"


def list_dag(source: str | None) -> str:
    catalog = cat.load(definitions.catalog_path())
    sources = [source] if source else sorted(catalog.sources)
    rows = [f"{'node':<15} {'after':<35} " + " ".join(f"{s:<22}" for s in sources)]
    for name in catalog.order:
        node = catalog.nodes[name]
        cells = []
        for s in sources:
            step = catalog.step(s, name)
            cells.append(f"{'-' if step is None else step.runtime + (' if ' + step.when if step.when else ''):<22}")
        rows.append(f"{name:<15} {','.join(node.after) or '-':<35} " + " ".join(cells))
    return "\n".join(rows)


def add_run_options(parser: argparse.ArgumentParser) -> None:
    for name, flag in FLAGS.items():
        parser.add_argument(flag, dest=name, action="store_true")
    parser.add_argument("--steps", nargs="+", help="only these nodes (Dagster op selection)")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m omop_lakehouse.orchestration",
                                     description="Run the pipeline DAG (Dagster, ADR-010).")
    sub = parser.add_subparsers(dest="command", required=True)
    p = sub.add_parser("list", help="the DAG and which nodes apply to each source")
    p.add_argument("--source")
    p = sub.add_parser("run", help="run the pipeline for one source")
    p.add_argument("--source", required=True)
    add_run_options(p)
    p = sub.add_parser("resume", help="re-execute a failed run from its failed step")
    p.add_argument("--run-id", required=True)
    p.add_argument("--confirm-manual-restart", action="store_true")
    p = sub.add_parser("backfill", help="run the pipeline for several sources, one after the other")
    p.add_argument("--sources", nargs="+", required=True)
    p.add_argument("--continue-on-failure", action="store_true")
    add_run_options(p)
    p = sub.add_parser("report", help="the runs and step attempts of one pipeline run")
    p.add_argument("--run-id", required=True)
    p.add_argument("--evidence", help="also write the report to this file (repository-relative)")
    args = parser.parse_args(argv)

    try:
        return dispatch(args)
    except cat.CatalogError as exc:
        print(f"catalog: {exc}")
        return 2


def dispatch(args: argparse.Namespace) -> int:
    if args.command == "list":
        print(list_dag(args.source))
        return 0
    inst = instance()
    if args.command == "run":
        return run_source(inst, args.source, args, {})
    if args.command == "resume":
        return resume(inst, args.run_id, args.confirm_manual_restart)
    if args.command == "backfill":
        backfill = {"omop/backfill": new_run_id()}
        codes = []
        for source in args.sources:
            codes.append(run_source(inst, source, args, backfill))
            if codes[-1] and not args.continue_on_failure:
                print(f"backfill {backfill['omop/backfill']}: stopped at {source}")
                break
        print(f"backfill {backfill['omop/backfill']}: {codes.count(0)}/{len(args.sources)} sources succeeded")
        return 0 if len(codes) == len(args.sources) and not any(codes) else 1
    text = report(inst, args.run_id)
    print(text)
    if args.evidence:
        path = repo_root() / args.evidence
        path.write_text(text, encoding="utf-8")
        print(f"evidence -> {args.evidence}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
