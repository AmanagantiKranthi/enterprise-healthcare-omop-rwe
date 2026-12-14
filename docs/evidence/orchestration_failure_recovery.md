# Orchestration run d84d6b84-5a0e-4d58-941e-87c531d38dd8

Generated 2026-12-14T08:38:57+00:00 by `python -m omop_lakehouse.orchestration report`. Source (partition): `mimic_iv_demo`. Job `omop_pipeline` (ADR-010).

## Dagster runs

| Run | Role | Status | Steps selected |
| --- | --- | --- | --- |
| `d84d6b84-5a0e-4d58-941e-87c531d38dd8` | first run | FAILURE | services_down, landing, bronze, silver, vocab_snapshot, mapping_specs, cdm_tables, cdm_build, constraints, achilles, dqd, reconcile, dqd_report, services_up, webapi_source, cohort, rwe |
| `f702647a-291e-4ac5-a6ac-d240d6b6146a` | re-execution of d84d6b84-5a0e-4d58-941e-87c531d38dd8 | FAILURE | bronze, silver, vocab_snapshot, mapping_specs, cdm_tables, cdm_build, constraints, achilles, dqd, reconcile, dqd_report, services_up, webapi_source, cohort, rwe |
| `93ea2a36-039f-4a50-bc89-31e78cd7b8b7` | re-execution of f702647a-291e-4ac5-a6ac-d240d6b6146a | FAILURE | bronze, silver, vocab_snapshot, mapping_specs, cdm_tables, cdm_build, constraints, achilles, dqd, reconcile, dqd_report, services_up, webapi_source, cohort, rwe |
| `5eb4a2aa-c4bc-4999-9850-8aa971fd091d` | re-execution of 93ea2a36-039f-4a50-bc89-31e78cd7b8b7 | FAILURE | webapi_source, cohort, rwe |
| `39f1235b-9c98-41c0-86f9-46ee72a84319` | re-execution of 5eb4a2aa-c4bc-4999-9850-8aa971fd091d | SUCCESS | webapi_source, cohort, rwe |

## Step attempts

| Dagster run | Step | Attempt | Command | Exit code | Classification | Seconds |
| --- | --- | ---: | ---: | ---: | --- | ---: |
| `d84d6b84` | landing | 1 | 1 | 0 | succeeded | 1.662 |
| `d84d6b84` | bronze | 1 | 1 | 1 | transient | 0.304 |
| `d84d6b84` | bronze | 2 | 1 | 1 | transient | 0.31 |
| `f702647a` | bronze | 1 | 1 | 1 | transient | 0.308 |
| `f702647a` | bronze | 2 | 1 | 1 | transient | 0.306 |
| `f702647a` | bronze | 3 | 1 | 1 | transient | 0.304 |
| `93ea2a36` | bronze | 1 | 1 | 0 | succeeded | 17.933 |
| `93ea2a36` | silver | 1 | 1 | 0 | succeeded | 47.731 |
| `93ea2a36` | vocab_snapshot | 1 | 1 | 0 | succeeded | 14.559 |
| `93ea2a36` | cdm_tables | 1 | 1 | 0 | succeeded | 0.368 |
| `93ea2a36` | cdm_tables | 1 | 2 | 0 | succeeded | 0.213 |
| `93ea2a36` | cdm_build | 1 | 1 | 0 | succeeded | 103.424 |
| `93ea2a36` | constraints | 1 | 1 | 0 | succeeded | 0.233 |
| `93ea2a36` | constraints | 1 | 2 | 0 | succeeded | 0.202 |
| `93ea2a36` | constraints | 1 | 3 | 0 | succeeded | 0.229 |
| `93ea2a36` | achilles | 1 | 1 | 0 | succeeded | 25.773 |
| `93ea2a36` | dqd | 1 | 1 | 0 | succeeded | 119.142 |
| `93ea2a36` | reconcile | 1 | 1 | 0 | succeeded | 250.361 |
| `93ea2a36` | dqd_report | 1 | 1 | 0 | succeeded | 1.805 |
| `93ea2a36` | services_up | 1 | 1 | 0 | succeeded | 1.209 |
| `93ea2a36` | webapi_source | 1 | 1 | 1 | permanent | 180.863 |
| `5eb4a2aa` | webapi_source | 1 | 1 | 1 | permanent | 315.127 |
| `39f1235b` | webapi_source | 1 | 1 | 0 | succeeded | 55.601 |
| `39f1235b` | cohort | 1 | 1 | 0 | succeeded | 6.38 |
| `39f1235b` | rwe | 1 | 1 | 0 | succeeded | 5.552 |
