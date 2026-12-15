# Project roles, AI assistance and milestones

Who decided, wrote and reviewed what in this repository, taken from the records that exist: the Git history (commit
dates and `Co-Authored-By` trailers), the plan approvals and decisions recorded in the milestone reports, ADRs and
mapping specs, and the project's working notes. Where there is no record, this file says so instead of assuming.

## Summary

- **Up to commit `4e66766`** (2026-12-02 to 2026-12-13 16:43 IST, the last commit before this file was written),
  **all 64 commits** are recorded under the project owner's Git identity (`AmanagantiKranthi`) and **61 carry the
  trailer** `Co-Authored-By: Claude`, which marks commits whose content Claude wrote in whole or in part. The other 3
  (`8ebd778`, `2ed5c19`, `cb1b601`, all 2026-12-02) carry no trailer; the record does not say who wrote them, and the
  project used Claude from the start, so no independent authorship is claimed for them either. Later commits from
  the project machine follow the same convention, except `7a5ee8a` (2026-12-14), which carries no trailer: its
  message records runs in the same sandbox as `e8f3463`, which does, and the record does not say who wrote it. The
  commits of 2026-12-15 authored as `Kranthi Kumar Amanaganti` (the role-note commits `5b77c36` to `27896b3` and the
  commits of pull requests #2 to #7 made on GitHub) were written by Claude from a cloud session and carry no
  trailer; the evidence commits `cd96e77` and `639f096` and the merge commit `15691f2` (conflicts resolved by
  Claude) were made by the owner on the project machine. To check (leave out `4e66766` to include the later commits; in PowerShell, write
  `(git log ...).Count` instead of `| wc -l`):
  - `git log 4e66766 --oneline | wc -l` gives 64;
  - `git log 4e66766 --oneline --grep='Co-Authored-By: Claude' | wc -l` gives 61. Search the message with
    `--grep` rather than `%(trailers)`: in 9 commits a `Claude-Session` line follows the `Co-Authored-By` line in
    a separate paragraph, so Git's trailer parser does not report it.
- **Claude (AI assistant)** wrote most of the code, configuration, mapping specs and documentation, proposed the
  design decisions and recorded them in the ADRs.
- **The project owner** set the scope, approved the plans of Milestones 3 and 4 and of the review follow-up in
  Milestone 8, reviewed the first mapping specs, chose between options where recorded below, holds the machine, GitHub
  and AWS accounts and handled every sign-in and credential, and ran commands on his machine where recorded below.
- From Milestone 4 on, the owner gave **blanket approvals**: permission for the milestone's work to go ahead without
  approving each decision. Decisions made under a blanket approval are labelled that way, and no item-by-item owner
  review of them is recorded.
- **Human review**: apart from the spec reviews of Milestones 2–3, no human review of the code or documents is
  recorded. The automated evidence (unit tests, reconciliations, golden tests, Achilles, DQD) under `docs/evidence/`
  and `docs/quality/` shows what the code does; it does not show who checked it.

## Roles per milestone

"Week N" in older documents, code comments and test names is the planned block of work now called Milestone N. A
week was not a calendar week: the whole project ran from 2026-12-02 to 2026-12-15. Dates and times are IST, from the
commits and the reports.

| Milestone (older name) | Dates | Scope | Decided by | Written by | Human review recorded | Report |
| --- | --- | --- | --- | --- | --- | --- |
| M1 (Week 1) | 2026-12-02, 18:20–18:57 | Scaffold, source registry, verified open-data downloads, Spark runtime | Project owner (ADR-001 to ADR-003) | Not recorded (commits without trailer) | None | — |
| M2 (Week 2) | 2026-12-02 19:25 to 2026-12-03 09:33 | CDM 5.4 DDL, Athena vocabulary, staging, WhiteRabbit, first mapping specs | Project owner (ADR-004; 8 spec decisions) | Claude (co-authored commits from `63a086e`) | Project owner: PERSON, VISIT_OCCURRENCE, CONDITION_OCCURRENCE specs, 8 decisions (`de30144`) | `docs/reports/2026-12-02_m2_cdm_foundation.md` |
| M3 (Week 3) | 2026-12-03, plan approved 09:51, last commit 16:17 | MIMIC-IV Demo → `cdm_mimic` with PySpark, reconciliation, Achilles, DQD | Project owner (plan; O-1 to O-3, CS-1 to CS-3) | Claude | Project owner: OBSERVATION_PERIOD 1.0.0 and CDM_SOURCE specs (`5df1f78`) | `docs/reports/2026-12-03_m3_mimic_cdm_pyspark.md` |
| M4 (Week 4) | 2026-12-03 16:47 to 2026-12-04 19:56 | MIMIC clinical depth (12 tables), custom mappings, vocabulary refresh | Project owner approved the plan (~16:30); the rest by Claude under the owner's blanket approval of 2026-12-03 | Claude | None (the 8 Milestone 4 specs: reviewed by Claude) | `docs/reports/2026-12-03_m4_mimic_clinical_depth.md` |
| M5 (Week 5, Phase B) | 2026-12-04, 20:26–23:24 | WebAPI and ATLAS, T2DM cohort as code, Gold mart, descriptive RWE | Claude under the owner's blanket approval of 2026-12-04 (ADR-005, ADR-006); the owner accepted the ATLAS licence dialog himself | Claude, on the owner's machine through remote access he granted | None | `docs/reports/2026-12-04_m5_atlas_cohort_rwe.md` |
| M6 (Week 6, Phase C) | 2026-12-04 to 2026-12-05 14:50 | CMS DE-SynPUF claims → `cdm_synpuf`, SQL reconciliation, OHDSI tools on claims | Claude under the owner's blanket approval of 2026-12-04 (ADR-007); CPT-4 licence left to the owner | Claude | None (the 16 claims specs: reviewed by Claude) | `docs/reports/2026-12-04_m6_claims_cms_synpuf.md` |
| M7 (Week 7, Phase D) | 2026-12-05 15:41 to 2026-12-13 08:05 | AWS: Terraform foundation, Glue, Redshift Serverless, alerts, policy and cost review | Claude under the owner's blanket approval of 2026-12-05 (ADR-008) | Claude; the owner ran the PowerShell batches and did every sign-in, MFA and credential step | None (Terraform plans and cost estimates checked by Claude before each apply) | `docs/reports/2026-12-05_m7_aws_deployment.md` |
| M8 (Week 8, Phase E) | 2026-12-13 08:05 to 2026-12-15 | Security and privacy documentation, CI and licence, FHIR R4 track (`cdm_mimic_fhir`), cross-format reconciliation; review follow-up: this roles documentation (`682a0ea`); CI hardening; Dagster orchestration (ADR-010); Silver snapshots and incremental Delta Lake Silver (ADR-011); PySpark 3.5.8 and more tests; AWS teardown | Claude under the owner's blanket approval of 2026-12-13 (ADR-009); the owner chose option 1 of FH-D1. Review follow-up: the owner approved the plan, chose the rename scope and the file names, and confirmed that no item-by-item owner review took place in Milestones 4–8. ADR-010: the owner approved the plan (2026-12-14). ADR-011: the owner (confirmed 2026-12-15). The changes of 2026-12-15 (PySpark 3.5.8, tests, CI, documentation): Claude under the owner's approvals in the chat. Teardown: the owner's decision of 2026-12-13 | Claude; the owner first chose to write the FHIR code himself, then at 09:12 asked Claude for the complete code, and ran the commands, tests, commits and pushes. 2026-12-15: Claude from a cloud session, through GitHub pull requests; the owner ran the local evidence, the merge commit of his two unpushed commits and the AWS teardown | None for the FHIR track (the 12 FHIR specs: reviewed by Claude). The owner approved the `682a0ea` diff before applying it; no line-by-line review recorded. ADR-011: the owner answered four questions on the draft (who decided, alternatives, IS-10, decision ids); no line-by-line review recorded | `docs/reports/2026-12-13_m8_fhir_hardening_teardown.md` |

## Where the roles appear in other files

- **ADRs**: ADR-001 to ADR-004 name the project owner as decider. ADR-005 to ADR-011 have a `Roles` line that
  points to this file; ADR-009 (FH-D1), ADR-010 and ADR-011 also say who decided.
- **Mapping specs** (`config/mappings/<source>/<table>.yaml`): `review.reviewed_by` is `project owner` or
  `Claude (AI assistant)`; a spec reviewed by Claude also has `review.approved_by`, which names the owner's blanket
  approval. `tests/unit/test_specs.py` checks that every spec carries these fields.
- **Milestone reports** (`docs/reports/`): a `Roles` row under the period.
- **Custom mappings** (`config/mappings/custom_mappings.yaml`) and the evidence written from them still say
  "delegated Week 4 decision D6": the Milestone 4 decision made by Claude under the owner's blanket approval.
