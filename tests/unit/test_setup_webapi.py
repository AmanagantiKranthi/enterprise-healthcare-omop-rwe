"""scripts/setup_webapi.py and init_webapi_env.py: SQL for the role and the source, password and identifier checks."""

from __future__ import annotations

import importlib.util

import pytest

from omop_lakehouse.common.paths import repo_root

GOOD = "Abc_def-123456789XYZ"


def load(name: str):
    spec = importlib.util.spec_from_file_location(name, repo_root() / "scripts" / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def setup():
    return load("setup_webapi")


def test_role_sql_is_least_privilege(setup):
    sql = setup.roles_sql(GOOD, "omop", "omop_admin")
    assert "NOSUPERUSER NOCREATEDB NOCREATEROLE" in sql
    assert "GRANT SELECT ON ALL TABLES IN SCHEMA cdm_mimic, vocab TO ohdsi_webapi" in sql
    assert "CREATE SCHEMA IF NOT EXISTS webapi AUTHORIZATION ohdsi_webapi" in sql
    assert "ALTER DEFAULT PRIVILEGES FOR ROLE omop_admin" in sql
    for verb in ("INSERT", "UPDATE", "DELETE", "TRUNCATE", "ALL PRIVILEGES"):
        assert f"GRANT {verb}" not in sql
    assert "ON SCHEMA cdm_mimic" not in sql.split("GRANT USAGE, CREATE")[1].split(";")[0]


@pytest.mark.parametrize("password", ["short", "has'quote-0123456789", "spaces in it 0123456", "semi;colon0123456789"])
def test_unsafe_password_is_refused(setup, password):
    with pytest.raises(ValueError):
        setup.roles_sql(password, "omop", "omop_admin")
    with pytest.raises(ValueError):
        setup.source_sql("omop", password)


def test_unsafe_identifiers_are_refused(setup):
    with pytest.raises(ValueError):
        setup.roles_sql(GOOD, "omop; drop", "omop_admin")
    with pytest.raises(ValueError):
        setup.source_sql("Omop-DB", GOOD)


def test_source_sql_registers_four_daimons(setup):
    sql = setup.source_sql("omop", GOOD)
    assert "'jdbc:postgresql://omop-postgres:5432/omop'" in sql
    assert sql.count("INSERT INTO webapi.source_daimon") == 4
    for daimon_type, schema in [(0, "cdm_mimic"), (1, "vocab"), (2, "results"), (5, "webapi_temp")]:
        assert f"source_id, {daimon_type}, '{schema}'" in sql
    # re-runnable: the old registration is removed first
    assert sql.index("DELETE FROM webapi.source WHERE") < sql.index("INSERT INTO webapi.source ")


def test_init_env_renders_login_without_superuser(tmp_path, monkeypatch):
    init = load("init_webapi_env")
    text = init.render(GOOD, "omop")
    assert "DATASOURCE_USERNAME=ohdsi_webapi" in text and f"DATASOURCE_PASSWORD={GOOD}" in text
    assert "jdbc:postgresql://omop-postgres:5432/omop" in text
    assert "POSTGRES_PASSWORD" not in text and "POSTGRES_USER" not in text
    monkeypatch.setattr(init, "REPO_ROOT", tmp_path)
    monkeypatch.setattr(init, "TARGET", tmp_path / ".env.webapi")
    (tmp_path / ".env").write_text("POSTGRES_DB=lake\n", encoding="utf-8")
    assert init.main() == 0
    created = (tmp_path / ".env.webapi").read_text(encoding="utf-8")
    assert "jdbc:postgresql://omop-postgres:5432/lake" in created
    assert init.main() == 0 and (tmp_path / ".env.webapi").read_text(encoding="utf-8") == created  # never overwritten


def test_synpuf_source_has_its_own_cdm_and_results(setup):
    roles = setup.roles_sql(GOOD, "omop", "omop_admin", "SYNPUF")
    assert "GRANT SELECT ON ALL TABLES IN SCHEMA cdm_synpuf, vocab TO ohdsi_webapi" in roles
    assert "GRANT USAGE, CREATE ON SCHEMA results_synpuf TO ohdsi_webapi" in roles
    assert "cdm_mimic" not in roles and "SCHEMA results TO" not in roles
    sql = setup.source_sql("omop", GOOD, "SYNPUF")
    for daimon_type, schema in [(0, "cdm_synpuf"), (1, "vocab"), (2, "results_synpuf"), (5, "webapi_temp")]:
        assert f"source_id, {daimon_type}, '{schema}'" in sql
    assert "source_key = 'SYNPUF'" in sql and "source_key = 'MIMIC'" not in sql   # leaves MIMIC alone


def test_source_argument(setup):
    assert setup.source_arg(["verify"]) == ("MIMIC", ["verify"])
    assert setup.source_arg(["--source", "SYNPUF", "source", "verify"]) == ("SYNPUF", ["source", "verify"])
    with pytest.raises(SystemExit):
        setup.source_arg(["--source", "NOPE", "verify"])
    with pytest.raises(SystemExit):
        setup.schemas("NOPE")


def test_results_ddl_indexes_become_idempotent(setup):
    """WebAPI 2.15 creates its indexes without IF NOT EXISTS (lines as served on the project machine)."""
    ddl = ("CREATE TABLE IF NOT EXISTS results.heracles_results_dist (cohort_definition_id int);\n"
           "CREATE INDEX HRD_IDX_COHORT_DEF_ID ON results.HERACLES_RESULTS_DIST (cohort_definition_id);\n"
           "CREATE INDEX HR_IDX_COHORT_ANALYSIS_CONCEPT ON results.HERACLES_RESULTS (cohort_definition_id, analysis_id)"
           " WHERE stratum_2 <> '';\n"
           "create unique index ux_a ON results.a (x);\n"
           "CREATE INDEX IF NOT EXISTS done ON results.b (y);\n")
    out = setup.idempotent_ddl(ddl)
    assert "CREATE INDEX IF NOT EXISTS HRD_IDX_COHORT_DEF_ID ON results.HERACLES_RESULTS_DIST" in out
    assert "CREATE INDEX IF NOT EXISTS HR_IDX_COHORT_ANALYSIS_CONCEPT ON" in out
    assert "CREATE UNIQUE INDEX IF NOT EXISTS ux_a ON results.a (x)" in out
    assert out.count("IF NOT EXISTS done") == 1 and "IF NOT EXISTS IF NOT EXISTS" not in out
    assert out.count("CREATE TABLE IF NOT EXISTS") == 1
    assert setup.idempotent_ddl(out) == out
