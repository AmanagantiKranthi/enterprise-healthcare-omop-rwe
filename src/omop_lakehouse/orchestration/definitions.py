"""Dagster definitions of the pipeline (ADR-010): one job, `omop_pipeline`, partitioned by source.

The DAG is the catalog's `nodes` (config/orchestration/pipeline.yaml); each node is one op that runs the existing
entry point of that step for the run's partition (source) through the catalog's runtime (host interpreter, Spark
container, HADES container, docker). A node the source does not list is passed over.

- Run id: every command gets OMOP_PIPELINE_RUN_ID = the Dagster root run id (unchanged when a failed run is
  re-executed), OMOP_ORCHESTRATOR_RUN_ID = this run's id, OMOP_PIPELINE_STEP and OMOP_SOURCE. common/runlog.py
  records the pipeline run id in every run manifest and log line.
- Retries: each node's RetryPolicy (catalog `retry`: delay, exponential backoff, jitter) applies only to transient
  failures (runner.classify); a failed gate, a programming error or a missing precondition fails at once.
- Failure handling: a step that fails stops the run (downstream nodes do not start); its last failure is sent to
  the catalog's notifiers by a failure hook (retries do not notify).
- Restart: a failed run is re-executed from failure (`python -m omop_lakehouse.orchestration resume`, or the UI):
  steps that succeeded are not run again. A node marked `restart: manual` refuses to run in a re-execution unless
  the run parameter confirm_manual_restart is set.
- Parameters: run config `resources.settings.config` (PipelineSettings); partition = source; backfills run the job
  over several sources (the CLI's `backfill`, or a Dagster backfill from the UI).

`dagster dev -m omop_lakehouse.orchestration.definitions` serves these definitions in the Dagster UI.
"""

# No `from __future__ import annotations` here: Dagster reads the op functions' annotations at definition time.
import os
import sys
from pathlib import Path
from typing import Any

import dagster as dg
from dagster import HookContext, OpExecutionContext

from omop_lakehouse.common.paths import repo_root
from omop_lakehouse.orchestration import catalog as cat
from omop_lakehouse.orchestration import notify, runner

JOB = "omop_pipeline"
BACKOFF = {"exponential": dg.Backoff.EXPONENTIAL, "linear": dg.Backoff.LINEAR}
JITTER = {"plus_minus": dg.Jitter.PLUS_MINUS, "full": dg.Jitter.FULL}


class PipelineSettings(dg.ConfigurableResource):
    """Run parameters, in the run config under resources.settings.config."""

    download: bool = False                 # landing: download the source again (scripts/fetch_sources.py)
    validate_specs: bool = False           # run the mapping-spec gates (scripts/validate_mapping_specs.py)
    force_bronze: bool = False             # Bronze: ingest files already in the ledger again (a new batch)
    force_vocab: bool = False              # vocabulary snapshot: write again although unchanged
    dry_run: bool = False                  # log the commands, run nothing
    confirm_manual_restart: bool = False   # allow `restart: manual` nodes in a re-execution

    def parameters(self) -> dict[str, bool]:
        return {name: bool(getattr(self, name)) for name in cat.PARAMETERS}


def catalog_path() -> Path:
    return Path(os.environ["OMOP_ORCH_CATALOG"]) if os.environ.get("OMOP_ORCH_CATALOG") else cat.default_path()


def retry_policy(retry: cat.Retry) -> dg.RetryPolicy | None:
    if not retry.max_retries:
        return None
    return dg.RetryPolicy(max_retries=retry.max_retries, delay=retry.delay_seconds or None,
                          backoff=BACKOFF.get(retry.backoff), jitter=JITTER.get(retry.jitter))


def pipeline_run_id(run: dg.DagsterRun) -> str:
    return run.root_run_id or run.run_id


def execute_node(context: OpExecutionContext, catalog: cat.Catalog, node: cat.Node) -> None:
    settings: PipelineSettings = context.resources.settings
    source = context.partition_key
    step = catalog.step(source, node.name)
    if step is None:
        context.log.info(f"{node.name}: not applicable to {source}")
        return
    if step.when and not settings.parameters().get(step.when):
        context.log.info(f"{node.name}: skipped, run parameter {step.when} is off")
        return
    if node.restart == "manual" and context.run.parent_run_id and not settings.confirm_manual_restart:
        raise dg.Failure(f"{node.name}: no automatic restart ({node.reason}); check the state, then re-execute "
                         "with confirm_manual_restart", metadata={"classification": "restart_refused"},
                         allow_retries=False)
    for evidence in step.requires_evidence:
        status = cat.evidence_status(repo_root() / evidence)
        if status != "PASS":
            raise dg.Failure(f"{node.name}: needs {evidence} with status PASS (found {status or 'nothing'})",
                             metadata={"classification": "precondition"}, allow_retries=False)

    run_id = pipeline_run_id(context.run)
    attempt = context.retry_number + 1
    env = {"OMOP_PIPELINE_RUN_ID": run_id, "OMOP_ORCHESTRATOR_RUN_ID": context.run_id,
           "OMOP_PIPELINE_STEP": node.name, "OMOP_SOURCE": source}
    container = f"omop-{node.name.replace('_', '-')}-{context.run_id[:8]}-a{attempt}"
    commands = cat.resolve(catalog, step, settings.parameters(), env, sys.executable, container)
    if settings.dry_run:
        for argv in commands:
            context.log.info("dry run: " + " ".join(argv))
        return
    uses_container = "{container}" in catalog.runtimes[step.runtime]
    result = runner.run_step_commands(catalog, commands, pipeline_run_id=run_id, orchestrator_run_id=context.run_id,
                                      source=source, step=node.name, attempt=attempt,
                                      env={**env, "PYTHONUTF8": "1"}, timeout_seconds=catalog.timeout_seconds(step),
                                      container=container if uses_container else None)
    metadata: dict[str, str | int | float] = {"classification": result.classification, "exit_code": result.exit_code,
                                              "attempt": attempt, "seconds": result.seconds, "log": result.log}
    if result.classification != "succeeded":
        raise dg.Failure(f"{node.name} of {source}: exit {result.exit_code} ({result.classification}): "
                         f"{result.message}", metadata=metadata, allow_retries=result.classification == "transient")
    context.log.info(f"{node.name}: succeeded in {result.seconds} s (attempt {attempt}, {len(commands)} command(s))")


def make_op(catalog: cat.Catalog, node: cat.Node) -> dg.OpDefinition:
    @dg.op(name=node.name, ins={"after": dg.In(dg.Nothing)} if node.after else {},
           required_resource_keys={"settings"}, retry_policy=retry_policy(node.retry),
           tags={"omop/restart": node.restart}, description=f"restart {node.restart}: {node.reason}")
    def step_op(context: OpExecutionContext) -> None:
        execute_node(context, catalog, node)

    return step_op


def metadata_value(exc: BaseException | None, key: str) -> Any:
    entry = (getattr(exc, "metadata", None) or {}).get(key)
    return getattr(entry, "value", entry)


@dg.failure_hook
def notify_failure(context: HookContext) -> None:
    """The final failure of a step (after its retries) goes to every notifier of the catalog."""
    run = context.instance.get_run_by_id(context.run_id)
    exc = context.op_exception
    attempt = metadata_value(exc, "attempt")
    event = {"pipeline_run_id": pipeline_run_id(run) if run else context.run_id,
             "orchestrator_run_id": context.run_id, "job": context.job_name,
             "source": run.tags.get("dagster/partition") if run else None, "step": context.op.name,
             "attempts": attempt or 1, "classification": metadata_value(exc, "classification") or "error",
             "exit_code": metadata_value(exc, "exit_code"),
             "message": (getattr(exc, "description", None) or str(exc))[:300]}
    failed = notify.send_all(notify.build(cat.load(catalog_path()).notifications), event)
    if failed:
        context.log.warning(f"notifiers failed: {', '.join(failed)}")


def build_job(catalog: cat.Catalog) -> dg.JobDefinition:
    ops = [make_op(catalog, catalog.nodes[name]) for name in catalog.order]
    dependencies: dict[str, dict[str, dg.MultiDependencyDefinition]] = {
        name: {"after": dg.MultiDependencyDefinition([dg.DependencyDefinition(a) for a in catalog.nodes[name].after])}
        for name in catalog.order if catalog.nodes[name].after}
    graph = dg.GraphDefinition(name=JOB, node_defs=ops, dependencies=dependencies,
                               description="docs/runbooks/pipeline_*.md as one DAG; partition = source")
    return graph.to_job(partitions_def=dg.StaticPartitionsDefinition(sorted(catalog.sources)),
                        executor_def=dg.in_process_executor, resource_defs={"settings": PipelineSettings()},
                        hooks={notify_failure})


def job_for_catalog(path: str) -> dg.JobDefinition:
    """The job of one catalog file. Module-level, so that Dagster can rebuild it for a run or a re-execution
    (build_reconstructable_job keys its cache on the path)."""
    return build_job(cat.load(Path(path)))


def omop_pipeline() -> dg.JobDefinition:
    """The job from OMOP_ORCH_CATALOG or config/orchestration/pipeline.yaml."""
    return job_for_catalog(str(catalog_path()))


defs = dg.Definitions(jobs=[omop_pipeline()])
