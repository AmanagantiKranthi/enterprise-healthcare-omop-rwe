"""Orchestration (ADR-010): the catalog, the command runner, notifiers, and the Dagster job run in-process.

The Dagster tests use a small catalog whose commands are Python one-liners (no Docker): they write marker files in a
temporary repository root, fail on purpose and count their attempts, so retries, failure handling, notifications,
restart from failure and the shared pipeline run id are checked end to end through the real job and CLI.
"""

from __future__ import annotations

import json
import shutil
import sys
from pathlib import Path

import pytest
import yaml

from omop_lakehouse.common.paths import repo_root
from omop_lakehouse.common.runlog import RunContext
from omop_lakehouse.orchestration import __main__ as cli
from omop_lakehouse.orchestration import catalog as cat
from omop_lakehouse.orchestration import notify, runner

REAL = repo_root() / "config" / "orchestration"


# ----------------------------------------------------------------------------------------------------------------
# catalog


def test_real_catalog_is_consistent():
    catalog = cat.load(REAL / "pipeline.yaml")
    assert set(catalog.sources) == {"mimic_iv_demo", "mimic_iv_fhir_demo", "etl_cms_de0", "cms_desynpuf_sample1"}
    position = {name: i for i, name in enumerate(catalog.order)}
    for node in catalog.nodes.values():
        assert all(position[a] < position[node.name] for a in node.after)
        assert node.restart == "safe" and node.reason
    # the claims ETL needs its golden test, the cross-format reconciliation needs cdm_mimic
    golden = ("docs/evidence/golden_etl_cms_de0.md",)
    assert catalog.step("cms_desynpuf_sample1", "cdm_build").requires_evidence == golden
    assert catalog.step("mimic_iv_fhir_demo", "reconcile").requires_evidence == ("docs/evidence/omop_cdm_mimic.md",)
    assert catalog.step("etl_cms_de0", "achilles") is None


def test_real_catalog_commands_are_existing_entry_points():
    catalog = cat.load(REAL / "pipeline.yaml")
    root = repo_root()
    for steps in catalog.sources.values():
        for step in steps.values():
            for command in step.commands:
                args = command.args
                if step.runtime == "host":
                    assert (root / args[0]).is_file(), args
                elif args[:2] == ("python3.11", "-m"):
                    assert (root / "src" / Path(*args[2].split("."))).with_suffix(".py").is_file(), args
                elif args[0] == "Rscript":
                    assert (root / args[1]).is_file(), args


def test_resolve_expands_runtime_parameters_and_options():
    catalog = cat.load(REAL / "pipeline.yaml")
    env = {"OMOP_PIPELINE_RUN_ID": "r1", "OMOP_SOURCE": "mimic_iv_demo"}
    bronze = catalog.step("mimic_iv_demo", "bronze")
    [argv] = cat.resolve(catalog, bronze, {"force_bronze": True}, env, "py", "c1")
    assert argv[:9] == ["docker", "compose", "-f", "docker/compose.yaml", "--profile", "spark", "run", "--rm", "--name"]
    assert argv[9] == "c1" and argv[-2:] == ["mimic_iv_demo", "--force"]
    assert "OMOP_PIPELINE_RUN_ID=r1" in argv and argv[argv.index("OMOP_PIPELINE_RUN_ID=r1") - 1] == "-e"
    landing = catalog.step("mimic_iv_demo", "landing")
    assert [a[1] for a in cat.resolve(catalog, landing, {}, env, "py", "c")] == ["scripts/validate_sources.py"]
    assert len(cat.resolve(catalog, landing, {"download": True}, env, "py", "c")) == 2
    sample1 = cat.resolve(catalog, catalog.step("cms_desynpuf_sample1", "silver"), {}, env, "py", "c")[0]
    assert "SPARK_DRIVER_MEMORY=4g" in sample1
    assert catalog.timeout_seconds(catalog.step("cms_desynpuf_sample1", "cdm_build")) == 180 * 60


def raw_catalog(**nodes):
    return {"runtimes": {"py": ["{python}", "-c"]},
            "nodes": {name: {"reason": "test", **spec} for name, spec in nodes.items()},
            "sources": {"s": {name: {"runtime": "py", "run": [["pass"]]} for name in nodes}}}


@pytest.mark.parametrize(("raw", "message"), [
    (raw_catalog(a={"after": ["b"]}, b={"after": ["a"]}), "dependency cycle"),
    (raw_catalog(a={"after": ["x"]}), "unknown node"),
    (raw_catalog(a={"restart": "never"}), "restart must be"),
    (raw_catalog(a={"reason": ""}), "a reason is required"),
    (raw_catalog(a={"retry": {"max_retries": 2, "backoff": "exponential"}}), "need delay_seconds"),
    (raw_catalog(a={"retry": {"max_retries": -1}}), "must not be negative"),
    (raw_catalog(a={"retry": {"backoff": "random"}}), "backoff must be"),
])
def test_catalog_errors(raw, message):
    with pytest.raises(cat.CatalogError, match=message):
        cat.parse(raw)


def test_catalog_step_errors():
    raw = raw_catalog(a={})
    raw["sources"]["s"]["zz"] = {"runtime": "py", "run": [["pass"]]}
    with pytest.raises(cat.CatalogError, match="not a node"):
        cat.parse(raw)
    for spec, message in [({"runtime": "java", "run": [["x"]]}, "unknown runtime"),
                          ({"runtime": "py", "when": "sometimes", "run": [["x"]]}, "unknown parameter"),
                          ({"runtime": "py", "options": {"verbose": ["-v"]}, "run": [["x"]]}, "options must be"),
                          ({"runtime": "py", "run": []}, "no command"),
                          ({"runtime": "py", "run": ["x"]}, "a command is"),
                          ({"runtime": "py", "run": [{"args": ["x"], "when": "often"}]}, "unknown parameter")]:
        raw = raw_catalog(a={})
        raw["sources"]["s"]["a"] = spec
        with pytest.raises(cat.CatalogError, match=message):
            cat.parse(raw)
    with pytest.raises(cat.CatalogError, match="unknown source"):
        cat.parse(raw_catalog(a={})).step("t", "a")


def test_evidence_status(tmp_path):
    assert cat.evidence_status(tmp_path / "missing.md") is None
    (tmp_path / "a.md").write_text("# x\n\n| Status | **PASS**  |\n")
    (tmp_path / "b.md").write_text("Status: **FAIL** (2 gates)\n")
    (tmp_path / "c.md").write_text("no status line\n")
    assert [cat.evidence_status(tmp_path / f) for f in ("a.md", "b.md", "c.md")] == ["PASS", "FAIL", None]


# ----------------------------------------------------------------------------------------------------------------
# runner and notifiers


@pytest.fixture
def root(tmp_path, monkeypatch):
    """A temporary repository root: the runner's working directory and output folder."""
    (tmp_path / "config" / "orchestration").mkdir(parents=True)
    shutil.copyfile(REAL / "dagster.yaml", tmp_path / "config" / "orchestration" / "dagster.yaml")
    (tmp_path / "pyproject.toml").write_text("")
    monkeypatch.setenv("OMOP_REPO_ROOT", str(tmp_path))
    monkeypatch.setenv("DAGSTER_HOME", str(tmp_path / "dagster_home"))
    return tmp_path


def py(code: str) -> list[str]:
    return [sys.executable, "-c", code]


def test_classify():
    catalog = cat.parse({"transient": {"exit_codes": [137], "patterns": ["Connection refused"],
                                       "timeout_is_transient": False}})
    assert runner.classify(catalog, 0, False, "") == "succeeded"
    assert runner.classify(catalog, 137, False, "") == "transient"
    assert runner.classify(catalog, 1, False, "x\nConnection refused\n") == "transient"
    assert runner.classify(catalog, 1, False, "FAIL: 2 gates") == "permanent"
    assert runner.classify(catalog, -9, True, "") == "permanent"
    assert runner.classify(cat.parse({}), -9, True, "") == "transient"


def test_real_catalog_does_not_register_webapi_sources_again():
    """`setup_webapi.py source` fails once a cohort was generated on the source: one-time setup, not a node."""
    catalog = cat.load(REAL / "pipeline.yaml")
    for source in ("mimic_iv_demo", "cms_desynpuf_sample1"):
        args = catalog.step(source, "webapi_source").commands[0].args
        assert "scripts/setup_webapi.py" in args and "counts" in args and "verify" in args
        assert not {"roles", "results", "source"} & set(args)


def test_real_catalog_classifies_observed_outages_as_transient():
    """Messages seen on the project machine (Windows, Docker Desktop stopped) and in the runbooks."""
    catalog = cat.load(REAL / "pipeline.yaml")
    docker_desktop_stopped = ("failed to connect to the docker API at npipe:////./pipe/dockerDesktopLinuxEngine; "
                              "check if the path is correct and if the daemon is running: open "
                              "//./pipe/dockerDesktopLinuxEngine: The system cannot find the file specified.")
    assert runner.classify(catalog, 1, False, docker_desktop_stopped) == "transient"
    assert runner.classify(catalog, 1, False, "psycopg2.OperationalError: ... Connection refused") == "transient"
    assert runner.classify(catalog, 1, False, "gate FAIL: 3 rows with concept_id 0 above the limit") == "permanent"


def test_run_step_commands_records_every_attempt(root):
    catalog = cat.parse({"transient": {"patterns": ["Connection refused"]}})
    common = {"pipeline_run_id": "p1", "orchestrator_run_id": "o1", "source": "s", "attempt": 1, "env": {},
              "timeout_seconds": 30, "container": None}
    ok = runner.run_step_commands(catalog, [py("print('a')"), py("print('b')")], step="two", **common)
    assert ok.classification == "succeeded" and ok.command == 2 and ok.message == ""
    bad = runner.run_step_commands(catalog, [py("import sys; print('FAIL: gate'); sys.exit(1)"), py("print('never')")],
                                   step="gate", **common)
    assert (bad.classification, bad.exit_code, bad.command, bad.message) == ("permanent", 1, 1, "FAIL: gate")
    flaky = runner.run_step_commands(catalog, [py("import sys; print('psql: Connection refused'); sys.exit(2)")],
                                     step="db", **common)
    assert flaky.classification == "transient"
    slow = runner.run_step_commands(catalog, [py("import time; time.sleep(30)")], step="slow",
                                    **{**common, "timeout_seconds": 1})
    assert slow.timed_out and slow.classification == "transient"
    attempts = runner.read_attempts("p1")
    assert [a["step"] for a in attempts] == ["two", "two", "gate", "db", "slow"]
    log = root / attempts[2]["log"]
    assert "FAIL: gate" in log.read_text() and "never" not in log.read_text()
    assert runner.read_attempts("nothing") == []


def test_remove_container_is_called_on_timeout(root, monkeypatch):
    removed = []
    monkeypatch.setattr(runner, "remove_container", removed.append)
    catalog = cat.parse({})
    code, timed_out, _ = runner.run_command(catalog, py("import time; time.sleep(30)"), env={},
                                            log=root / "x.log", timeout_seconds=1, container="omop-x-1")
    assert timed_out and code == -9 and removed == ["omop-x-1"]


class FakeResponse:
    def __init__(self, status):
        self.status = status

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


def test_notifiers(root, caplog):
    sent = []

    def opener(request, timeout):
        sent.append((request.full_url, json.loads(request.data), timeout))
        return FakeResponse(200 if len(sent) == 1 else 500)

    with pytest.raises(ValueError, match="https"):
        notify.WebhookNotifier("http://example.org/hook")
    with pytest.raises(ValueError, match="unknown notifier"):
        notify.build([{"type": "pager"}])
    configs = [{"type": "log"}, {"type": "file", "path": "out/alerts.jsonl"}, {"type": "webhook", "url_env": "HOOK"}]
    assert [n.name for n in notify.build(configs, environ={})] == ["log", "file"]
    notifiers = notify.build(configs, environ={"HOOK": "https://hooks.example.org/x"})
    webhook = notifiers[2]
    assert isinstance(webhook, notify.WebhookNotifier)
    webhook.opener = opener
    event = {"pipeline_run_id": "p1", "source": "s", "step": "silver", "attempts": 3, "classification": "transient",
             "exit_code": 1, "message": "Connection refused"}
    assert notify.send_all(notifiers, event) == []
    assert notify.send_all(notifiers, event) == ["webhook"]           # HTTP 500: logged, not raised
    url, body, timeout = sent[0]
    assert url == "https://hooks.example.org/x" and timeout == 10 and body["event"] == event
    assert "step silver of s failed after 3 attempt(s)" in body["text"]
    lines = (root / "out" / "alerts.jsonl").read_text().splitlines()
    assert len(lines) == 2 and json.loads(lines[0])["step"] == "silver"
    assert "pipeline run p1" in caplog.text


def test_run_manifest_and_log_carry_the_pipeline_run_id(tmp_path, monkeypatch):
    monkeypatch.setenv("OMOP_PIPELINE_RUN_ID", "pipe-1")
    run = RunContext("unit", log_dir=tmp_path)
    run.log("hello")
    manifest = json.loads(run.finish().read_text())
    assert manifest["pipeline_run_id"] == "pipe-1"
    lines = [json.loads(line) for line in (tmp_path / f"{run.run_id}.log").read_text().splitlines()]
    assert {line["pipeline_run_id"] for line in lines} == {"pipe-1"}
    monkeypatch.delenv("OMOP_PIPELINE_RUN_ID")
    other = RunContext("unit", log_dir=tmp_path)
    assert json.loads(other.finish().read_text())["pipeline_run_id"] is None


# ----------------------------------------------------------------------------------------------------------------
# the Dagster job, run in-process through the command line


COUNT_AND_FAIL = """
import os, pathlib, sys
name = sys.argv[1]
pathlib.Path(f"ran_{name}_{os.environ['OMOP_ORCHESTRATOR_RUN_ID'][:8]}").write_text(os.environ['OMOP_PIPELINE_RUN_ID'])
counter = pathlib.Path(f"count_{name}")
n = int(counter.read_text()) if counter.exists() else 0
counter.write_text(str(n + 1))
mode = pathlib.Path(f"mode_{name}").read_text() if pathlib.Path(f"mode_{name}").exists() else "ok"
if mode == "transient" or (mode.startswith("flaky") and n < int(mode[5:])):
    print("psycopg: Connection refused"); sys.exit(1)
if mode == "permanent":
    print("FAIL: 1 gate"); sys.exit(1)
"""


def write_catalog(root: Path, restart_b: str = "safe", evidence: list[str] | None = None) -> Path:
    def step(name, **extra):
        return {"runtime": "py", "run": [[COUNT_AND_FAIL, name]], **extra}
    raw = {
        "defaults": {"retry": {"max_retries": 2, "delay_seconds": 0.01, "backoff": "exponential"}},
        "transient": {"patterns": ["Connection refused"]},
        "notifications": [{"type": "file", "path": "data/_orchestration/alerts.jsonl"}],
        "runtimes": {"py": ["{python}", "-c"]},
        "nodes": {"a": {"reason": "test"}, "b": {"after": ["a"], "restart": restart_b, "reason": "test"},
                  "c": {"after": ["b"], "reason": "test"}, "d": {"after": ["b", "c"], "reason": "test"}},
        "sources": {"s1": {"a": step("a"), "b": step("b", requires_evidence=evidence or []), "c": step("c"),
                           "d": step("d", when="download")},
                    "s2": {"a": step("a"), "c": step("c")}},
    }
    path = root / "catalog.yaml"
    path.write_text(yaml.safe_dump(raw))
    return path


@pytest.fixture
def orch(root, monkeypatch):
    monkeypatch.setenv("OMOP_ORCH_CATALOG", str(write_catalog(root)))
    return root


def counts(root: Path) -> dict[str, int]:
    return {p.name[6:]: int(p.read_text()) for p in sorted(root.glob("count_*"))}


def alerts(root: Path) -> list[dict]:
    path = root / "data" / "_orchestration" / "alerts.jsonl"
    return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []


def last_run(root: Path):
    instance = cli.instance()
    return instance, instance.get_runs(limit=1)[0]


def test_job_runs_in_dependency_order_with_one_pipeline_run_id(orch, capsys):
    assert cli.main(["run", "--source", "s1", "--download"]) == 0
    assert counts(orch) == {"a": 1, "b": 1, "c": 1, "d": 1}
    run_ids = {p.read_text() for p in orch.glob("ran_*")}
    _, run = last_run(orch)
    assert run_ids == {run.run_id} and run.tags["dagster/partition"] == "s1"
    assert "SUCCESS: s1" in capsys.readouterr().out


def test_parameter_off_and_not_applicable_steps_are_passed_over(orch):
    assert cli.main(["run", "--source", "s1"]) == 0                 # d needs --download
    assert cli.main(["run", "--source", "s2"]) == 0                 # s2 has no b and no d
    assert counts(orch) == {"a": 2, "b": 1, "c": 2}


def test_transient_failure_is_retried_with_backoff(orch):
    (orch / "mode_b").write_text("flaky2")                            # fails twice, then succeeds
    assert cli.main(["run", "--source", "s1"]) == 0
    assert counts(orch)["b"] == 3 and alerts(orch) == []
    _, run = last_run(orch)
    attempts = [a for a in runner.read_attempts(run.run_id) if a["step"] == "b"]
    assert [(a["attempt"], a["classification"]) for a in attempts] == [(1, "transient"), (2, "transient"),
                                                                        (3, "succeeded")]


def test_permanent_failure_stops_notifies_and_resume_runs_only_the_rest(orch, capsys):
    (orch / "mode_b").write_text("permanent")
    assert cli.main(["run", "--source", "s1", "--download"]) == 1
    assert counts(orch) == {"a": 1, "b": 1}                          # no retry, c and d never started
    [alert] = alerts(orch)
    _, failed = last_run(orch)
    assert (alert["step"], alert["classification"], alert["attempts"], alert["exit_code"]) == ("b", "permanent", 1, 1)
    assert alert["pipeline_run_id"] == failed.run_id and alert["source"] == "s1"
    assert f"resume --run-id {failed.run_id}" in capsys.readouterr().out

    (orch / "mode_b").write_text("ok")
    assert cli.main(["resume", "--run-id", failed.run_id]) == 0
    assert counts(orch) == {"a": 1, "b": 2, "c": 1, "d": 1}          # a not run again; d kept --download
    _, resumed = last_run(orch)
    assert resumed.parent_run_id == failed.run_id and resumed.root_run_id == failed.run_id
    assert {p.read_text() for p in orch.glob("ran_*")} == {failed.run_id}   # one pipeline run id throughout
    assert cli.main(["resume", "--run-id", resumed.run_id]) == 1     # a successful run is not re-executed
    assert cli.main(["resume", "--run-id", "no-such-run"]) == 1

    text = cli.report(cli.instance(), resumed.run_id)
    assert f"`{failed.run_id}` | first run | FAILURE" in text and "re-execution of" in text
    assert "| b | 1 | 1 | 1 | permanent |" in text and "| b | 1 | 1 | 0 | succeeded |" in text
    assert cli.main(["report", "--run-id", resumed.run_id, "--evidence", "report.md"]) == 0
    assert (orch / "report.md").read_text().startswith(f"# Orchestration run {failed.run_id}")


def test_retries_exhausted_notify_once(orch):
    (orch / "mode_c").write_text("transient")
    assert cli.main(["run", "--source", "s2"]) == 1
    assert counts(orch)["c"] == 3                                    # 1 + max_retries 2
    [alert] = alerts(orch)
    assert (alert["step"], alert["classification"], alert["attempts"]) == ("c", "transient", 3)


def test_manual_restart_needs_confirmation(root, monkeypatch):
    monkeypatch.setenv("OMOP_ORCH_CATALOG", str(write_catalog(root, restart_b="manual")))
    (root / "mode_b").write_text("permanent")
    assert cli.main(["run", "--source", "s1"]) == 1
    _, failed = last_run(root)
    (root / "mode_b").write_text("ok")
    assert cli.main(["resume", "--run-id", failed.run_id]) == 1      # refused: b is restart manual
    assert counts(root)["b"] == 1
    assert alerts(root)[-1]["classification"] == "restart_refused"
    assert cli.main(["resume", "--run-id", failed.run_id, "--confirm-manual-restart"]) == 0
    assert counts(root) == {"a": 1, "b": 2, "c": 1}


def test_missing_precondition_fails_without_retry(root, monkeypatch):
    monkeypatch.setenv("OMOP_ORCH_CATALOG", str(write_catalog(root, evidence=["docs/evidence/gate.md"])))
    assert cli.main(["run", "--source", "s1"]) == 1
    assert counts(root) == {"a": 1}
    assert alerts(root)[-1]["classification"] == "precondition"
    (root / "docs" / "evidence").mkdir(parents=True)
    (root / "docs" / "evidence" / "gate.md").write_text("| Status | **PASS** |\n")
    assert cli.main(["run", "--source", "s1"]) == 0


def test_backfill_dry_run_list_and_unknown_source(orch, capsys):
    assert cli.main(["backfill", "--sources", "s1", "s2", "--dry-run"]) == 0
    out = capsys.readouterr().out
    assert "2/2 sources succeeded" in out and counts(orch) == {}       # dry run: nothing executed
    (orch / "mode_a").write_text("permanent")
    assert cli.main(["backfill", "--sources", "s1", "s2"]) == 1
    assert "stopped at s1" in capsys.readouterr().out and counts(orch) == {"a": 1}
    assert cli.main(["backfill", "--sources", "s1", "s2", "--continue-on-failure"]) == 1
    assert "0/2 sources succeeded" in capsys.readouterr().out
    assert cli.main(["list"]) == 0 and "b               a" in capsys.readouterr().out
    assert cli.main(["run", "--source", "nope"]) == 2
    assert "unknown source 'nope'" in capsys.readouterr().out


def test_step_selection(orch):
    assert cli.main(["run", "--source", "s1", "--steps", "c"]) == 0
    assert counts(orch) == {"c": 1}


def test_real_job_definition_builds():
    from omop_lakehouse.orchestration import definitions
    job = definitions.omop_pipeline()
    assert job.name == "omop_pipeline" and len(job.graph.node_defs) == 17
    assert sorted(job.partitions_def.get_partition_keys()) == ["cms_desynpuf_sample1", "etl_cms_de0",
                                                                "mimic_iv_demo", "mimic_iv_fhir_demo"]
    assert job.graph.node_named("achilles").definition.retry_policy.max_retries == 1
