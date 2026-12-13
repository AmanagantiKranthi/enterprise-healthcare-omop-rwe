# ADR-007: Claims ETL — CMS DE-SynPUF Sample 1 to OMOP CDM 5.4 `cdm_synpuf`

- Status: Accepted (2026-12-04); CV-3 revised 2026-12-05 (found while writing the SQL reconciliation, see
  Consequences); CO-1 revised 2026-12-05 (found by the DataQualityDashboard run, see Consequences)
- Decided by: Claude (AI assistant), under the project owner's blanket approval for Milestone 6; no item-by-item
  owner review recorded. CPT-4 (C-4) is left to the owner
- Author and implementer: Claude (AI assistant); roles per milestone in `docs/project_roles.md`
- References (pinned): OHDSI ETL-CMS @ `30dc50907993d65e376609ceb692a3e12921d88a` — design document
  `RabbitInAHat/CDMv5_CMS_MDCR_ETL.docx` (the "ETL document" below) and the Python ETL
  `python_etl/CMS_SynPuf_ETL_CDM_v5.py`; OMOP CDM 5.4 DDL (ADR-001); vocabulary bundle `athena_v20260829_onc`.

## Context

- Phase C adds a claims source next to the EHR source (ADR-002, track B). DE-SynPUF is synthetic Medicare data
  (CMS public use file): beneficiary summary files per year (2008–2010), inpatient, outpatient and carrier
  (professional) claims, and Part D prescription drug events. Sample 1: 116,352 persons, 11,494,963 rows.
- ETL-CMS targets CDM 5.0–5.2 and dates from 2015–2016. Its type concepts (e.g. 45756835 "Carrier claim header –
  1st position") were replaced in 2020 by the Type Concept and Condition Status vocabularies used by CDM 5.4.
- Profiling of Sample 1 before the specs (2026-12-04, DuckDB, local only; numbers are occurrences of codes):

| Code group | Occurrences | Distinct | Source concept found | 'Maps to' target | Target domains |
| --- | ---: | ---: | ---: | ---: | --- |
| ICD-9-CM diagnoses (claim and line positions) | 22,111,034 | 13,517 | 99.95% | 99.95% | Condition, Observation, Procedure, Measurement, Episode |
| ICD-9 procedure fields (inpatient, outpatient) | 96,379 | 4,017 | 52.0% as ICD9Proc; +46,009 rows are ICD-9-CM diagnosis codes | — | Procedure, Drug, Observation, Measurement |
| HCPCS fields (outpatient, carrier) | 12,620,265 | 8,991 | 13.1% (HCPCS Level II); 86.9% have the CPT-4 pattern | — | Drug, Observation, Device, Procedure, Measurement |
| NDC (Part D) | 5,552,421 | 268,563 | 99.9996% | 99.56% | Drug |

- CPT-4 is licensed (AMA, through UMLS) and is not in the vocabulary bundle (ADR-002 pending input). Without it,
  most professional and outpatient procedure codes keep `procedure_concept_id = 0` with their source value.

## Decisions

| Id | Topic | Decision | Why |
| --- | --- | --- | --- |
| CK-1 | Keys | Persistent key maps (local Parquet next to the CDM): person ← `desynpuf_id`, visit ← visit key, care site ← `prvdr_num`, provider ← NPI, location ← state + county. New keys get the next numbers in sorted order; existing keys never change. Event IDs: 1..n over a total sort order (as MIMIC decision C-1) | DE-SynPUF IDs are text (16 hex characters) and OMOP keys are integers; a key map keeps IDs stable across rebuilds and new deliveries, so downstream references (cohorts, notes) do not break |
| CP-1 | Person attributes | From the latest beneficiary year the person appears in (ETL-CMS `LatestYearData`) | In Sample 1 birth date, sex, race, state and county never change between years; only the death date appears in the year of death (3,647 persons: 1,784 in 2009, 1,863 in 2010). One rule for a future delivery that does change, counted in the evidence |
| CP-2 | Race and ethnicity | ETL document: race 1 → 8527 White, 2 → 8516 Black, 3 and 5 → 0; ethnicity 5 → 38003563 Hispanic, 1 and 2 → 38003564 Not Hispanic, 3 → 0 | The CMS race code is one category per person (Hispanic is a category of it); follows the reference |
| CO-1 | Observation periods | Enrollment years (any coverage month count > 0 → 1 Jan–31 Dec of that year, ending at the death date) united with the dates of every visit and the dispensing date of every drug exposure, merged when they overlap or touch. Revised 2026-12-05 (spec 1.1.0): 1.0.0 used the drug exposure's inferred end date (start + days supply − 1), which extended 624 periods more than 60 days past death and 21,910 periods past 2010-12-31, the end of the data | Claims data is observable while enrolled (ETL document); events outside enrollment (claims starting in late 2007) still need a period. Every event then lies in a period (build gate; a drug exposure by its dispensing date, as in the ETL-CMS Python ETL); a drug end date may run past the period end |
| CV-1 | Visits | One visit per distinct (person, claim type, from date, thru date, institution): `prvdr_num` for inpatient and outpatient, `tax_num_1` for carrier (ETL-CMS key). Outpatient and carrier visits lying within an inpatient visit's dates join that inpatient visit (ETL document rules 1A, 1B2) | One stay = one visit; the professional and facility claims during a stay are parts of it. The NPI-based linking rules (2A–2F) are not implemented: DE-SynPUF NPIs and tax numbers are synthetic |
| CV-2 | Visit concept and type | Inpatient 9201, outpatient 9202, carrier outside a stay 9202. Type: inpatient 32853, outpatient 32859, carrier 32871 | CDM 5.4 needs a standard Visit concept (the ETL document's 0 predates it; DataQualityDashboard checks it); DE-SynPUF has no place of service |
| CV-3 | Claim segments and dates | A claim is one visit: every segment carries the claim's dates, `prvdr_num` and attending NPI (the first non-empty value in segment order); claims still without a from date are skipped (ETL-CMS); dates = `clm_from_dt` / `clm_thru_dt`. Revised 2026-12-05 (specs 1.1.0): 1.0.0 filled only empty segment-2 fields, so a segment 2 naming another provider number became a second visit of the same claim (Sample 1: 48 inpatient and 7,655 outpatient claims), and the claim's events took either visit | Keeps the diagnoses of continuation rows (ETL-CMS loses them); one claim, one encounter; counted |
| CE-1 | Events | Every code of every code field of an included claim, and every Part D event: source concept by field (diagnosis fields → ICD9CM, dots ignored; procedure fields → ICD9Proc, else ICD9CM; HCPCS fields → HCPCS; NDC → NDC), one row per valid 'Maps to' target, table by the target's domain; a code without a target stays in its field's home domain with concept 0; domains without a table here (Episode, Provider, …) are counted, not written | The pattern of the MIMIC events (Week 4 D6, D7) and of ETL-CMS (`domain_destination_file_list`) |
| CE-2 | Duplicates within a claim | The same code in several positions of one claim gives one event; condition status from the best position: principal (`icd9_dgns_cd_1`) 32902 > admitting 32901 > other 32908 | ETL-CMS writes a header code and the same line code twice; one claim states a diagnosis once |
| CE-3 | Event type concepts | By claim type and level: inpatient header 32855, inpatient detail 32854, outpatient header 32861, outpatient detail 32860, carrier header 32873, carrier line 32872, Part D 32869 | CDM 5.4 Type Concept vocabulary (verified standard in the bundle) |
| CD-1 | Part D drugs | Start = `srvc_dt`; `days_supply` = `days_suply_num` when > 0; end = start + days supply − 1 (start when unknown); quantity = `qty_dspnsd_num` when > 0; no visit | ETL-CMS; days supply ≤ 0 or missing on 117,726 events and quantity ≤ 0 on 233,238 (warnings in Silver) are not invented |
| CDE-1 | Death | Death date of the latest beneficiary year that has one; type 32813 (claim enrolment record) | One death per person |
| CS-1 | Care sites, providers, locations | Care site per `prvdr_num` (inpatient or outpatient facility; place of service 8717 if the number is on any inpatient claim, else 8756); provider per NPI; location per state + county (SSA codes kept as text); payer_plan_period later (v1.1) | Covers the provider and organization entities of the claims data with what the source holds |
| CT-1 | Golden test | The DE_0 fixture runs through the same code into a separate Parquet output and is compared with ETL-CMS's hand-coded output on source-level facts (persons, periods, visits, source codes, dates); target concept differences from the newer vocabulary are reported, not failed | The expected output was made with a 2015 vocabulary and CDM 5.0 |

## Consequences

- 2026-12-05: restating the specs as an independent SQL implementation (`omop_lakehouse.quality.reconcile_cms`)
  found two spec problems: CV-3 left a claim with two visits when its segments named different provider numbers
  (fixed in the code and specs 1.1.0), and the event specs' ID rule text named a non-unique order that the code did
  not use (text corrected; IDs were already unique).
- 2026-12-05: the first DataQualityDashboard run on `cdm_synpuf` failed `plausibleBeforeDeath` on the observation
  period end date (624 of 5,637 periods of persons who died end more than 60 days after death). Every one was
  extended by a drug exposure's inferred end date; no visit or dispensing date lies more than 60 days after death.
  CO-1 now uses the dispensing date (spec 1.1.0); review in `docs/quality/dqd_cdm_synpuf_review.md`.

- 2026-12-08 (AWS Glue, ADR-008 AW-12): the key maps are part of the CDM's state. A build that starts without them
  numbers care sites and visits afresh (same rows, other IDs); moving the CDM to a new platform moves the maps too.

- The specs `config/mappings/cms_desynpuf_sample1/*.yaml` carry these decisions per field; the build module is
  separate from the MIMIC build but reuses its tested parts (DDL conformance, eras, publishing, atomic load).
- Without CPT-4, procedure concept completeness will fail the DataQualityDashboard thresholds for professional
  and outpatient procedures. Adding CPT-4 needs the user's UMLS licence (Athena's CPT-4 step); it is a user decision.
- HbA1c tests are billed with CPT-4 codes; until CPT-4 is loaded, HbA1c testing on claims is not measured through
  standard concepts.
