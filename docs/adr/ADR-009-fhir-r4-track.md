# ADR-009: FHIR R4 track — MIMIC-IV Demo on FHIR to OMOP CDM 5.4 `cdm_mimic_fhir`

- Status: Accepted (2026-12-13)
- Decided by: Claude (AI assistant), under the project owner's blanket approval for Milestone 8, except FH-D1,
  where the owner chose option 1; no item-by-item owner review recorded
- Author and implementer: Claude (AI assistant); the owner ran the commands, tests and commits on his machine.
  Roles per milestone in `docs/project_roles.md`
- References: PhysioNet *MIMIC-IV Clinical Database Demo on FHIR* 2.1.0 (published Aug. 27, 2025),
  DOI 10.13026/vphg-y548, ODbL 1.0, open access; the base specs `config/mappings/mimic_iv_demo/` (ADR-001 CDM 5.4,
  ADR-002 dataset tracks); vocabulary release `v5.0 29-AUG-26`.

## Context

- The FHIR release states the same 100 demo patients as the CSV release used for `cdm_mimic` (MIMIC-IV Demo 2.2),
  as FHIR R4 resources: 30 NDJSON gzip data files, 928,935 resources (`docs/evidence/source_row_counts.md`).
- FHIR R4 is a common exchange format for EHR data, so an OMOP ETL from FHIR is a common task. Here the same
  patients arrive in two formats, which allows a strong test: two ETL paths into one CDM model, compared row by row.
- The FHIR Silver tables lack inputs the CSV build uses: `seq_num`, `prod_strength`, `pharmacy.medication`, the
  admission insurance, language and marital status, DRG codes and HCPCS events. Some facts are stated differently:
  OMB race codes, ED stays as separate Encounters linked by `partOf`, a lab comment copied into `valueString`, times
  with UTC offsets.

## Decisions

| Id | Topic | Decision | Why |
| --- | --- | --- | --- |
| FA-1 | Bronze | `format: ndjson`: one row per resource with the raw JSON (`resource_json`), `resource_type`, `resource_id` and the line number; one resourceType per file and duplicate ids are checked; the SHA-256 ledger of the CSV track | Bronze keeps the data as received; nothing is parsed or dropped before Silver |
| FA-2 | Silver | A FHIR adapter (`src/omop_lakehouse/silver/fhir.py`) turns the resources into text columns shaped like six MIMIC tables (patients, admissions, diagnoses_icd, procedures_icd, labevents, prescriptions); then the same Silver checks, quarantine and gates as the CSV source run | One Silver contract per table for both formats; the OMOP engine stays the same. Columns FHIR does not carry are absent, never invented |
| FA-3 | References and times | References resolve to MIMIC ids (an unresolved one quarantines the row); the UTC offset of a FHIR dateTime is dropped, keeping the local wall time | The CSV files hold local wall times; the same rule gives comparable rows (side effect: see DST below) |
| FA-4 | Mapping specs | 12 delta specs in `config/mappings/mimic_iv_fhir_demo/`: each names its base spec (`based_on`) and lists only the changes (`fhir_changes`) and the decisions FH-P1, FH-P2, FH-V1, FH-C1, FH-C2, FH-EV1, FH-D1, FH-D2, FH-D3, FH-DT1, FH-O1, FH-M1 | A reviewer reads what is different, not two copies of almost the same spec. `scripts/validate_mapping_specs.py` does not read the delta format yet; the specs are `implemented`, not `tested` |
| FA-5 | Target | Separate schema `cdm_mimic_fhir` (+ `cdm_mimic_fhir_load`), the official DDL rendered like `cdm_mimic`, strict foreign keys | The two CDMs must exist side by side for the comparison; same constraints, same gates |
| FA-6 | Test | Cross-format reconciliation (`src/omop_lakehouse/quality/cross_format.py`, `config/quality/cross_format.yaml`): every row of 11 tables is identical, paired by causes, one-sided by category, or derived; every cause names its origin (an FH-* decision or `source`); one unexplained row fails the run | Equal row counts prove little; a cause for every differing field, checked on the data, shows that each difference comes from a known decision or a known difference between the releases |

The field-level decisions, in short (full text in the delta specs):

| Id | Decision |
| --- | --- |
| FH-P1 | `year_of_birth` = year of `Patient.birthDate` |
| FH-P2 | Race and ethnicity from the US Core OMB codes; UNK and ASKU → 0; 2186-5 → 38003564 |
| FH-V1 | `visit_source_value` = Encounter class code |
| FH-C1 | Condition status 0 (FHIR Condition has no diagnosis priority) |
| FH-C2, FH-EV1 | Event IDs without `seq_num` and `drug_type`: the FHIR resource id breaks ties; `ingredient_seq` numbers the drugs of a mixture |
| FH-D1 | Drug start = `validityPeriod.start`, else `authoredOn` (767 orders without a validityPeriod); owner's choice |
| FH-D2 | Label map on the drug name alone (no strength, no pharmacy medication) |
| FH-D3 | No quantity or dose unit |
| FH-DT1 | Death type EHR (32817), no death datetime |
| FH-O1 | No admission facts or DRG rows (not in FHIR Silver) |
| FH-M1 | A lab `valueString` equal to the lab's note text is a copy of the comment: value NULL, counted by Silver rule LAB-W4 |

## Consequences

Results on the project machine, 2026-12-13 (locally executed; not deployed to AWS):

| Step | Result | Evidence |
| --- | --- | --- |
| Download | 33 files: 32 verified against the published `SHA256SUMS.txt`, plus that file; 51,885,265 bytes compressed | `config/sources/source_registry.yaml` |
| Bronze | 30/30 files PASS, 928,935 resources | `docs/evidence/bronze_mimic_iv_fhir_demo.md` |
| Silver | 6/6 tables PASS, 0 quarantined; rows equal to the CSV Silver tables (100, 275, 4,506, 722, 107,727, 18,087) | `docs/evidence/silver_mimic_iv_fhir_demo.md` |
| OMOP build | 12 tables, every gate PASS; PK 23/23, indices 49/49, FK 156/156 strict; rebuild with constraints gives the same fingerprints | `docs/evidence/omop_cdm_mimic_fhir.md`, `docs/evidence/cdm_ddl_execution_log.md` |
| Cross-format reconciliation | PASS, 0 unexplained rows in 11 tables | `docs/evidence/reconcile_cdm_mimic_vs_cdm_mimic_fhir.md` |

What the reconciliation found (pairs of rows; one pair can carry several causes):

- Decisions working as designed: race (8 persons) and ethnicity (77) stated by FHIR (FH-P2); 2,418 drug rows with a
  concept in `cdm_mimic` get concept 0 because the label map needs the strength (FH-D2); 771 drug pairs differ in
  their dates because the FHIR order has no validityPeriod (FH-D1; counted on CDM row pairs, while Silver counts 767
  orders without one); the 32 HCPCS procedures, 813 admission facts, 454 DRG rows and 29 routed HCPCS observations
  exist only in `cdm_mimic` (FH-O1, no hcpcsevents in FHIR Silver).
- Differences between the releases, not caused by this ETL: 11 stays have no ED Encounter in FHIR (visit
  inpatient only, later start) and 1 ED Encounter starts 810 minutes before `admissions.edregtime`; their
  diagnoses, labs and observations dated at the visit start move with it (106 + 5 + 17 rows) and 399 labs fall in
  another visit's window; 6,680 lab values are the de-identification mask `___` in the CSV and a number in FHIR;
  4,395 labs have no unit in FHIR; 5,573 numbers lose trailing zeros; 48 lab times and 1 drug stop time in the hour
  US Eastern clocks skip in March are one hour later in FHIR.
- Derived tables follow: 7 observation periods, 22 condition eras and 778 / 637 drug eras differ only for persons
  with explained event differences.

Found on the way:

- The first OMOP run failed the measurement NOT NULL/varchar gate (853 rows, nothing published): the converter
  copies a lab comment into `valueString` when MIMIC has no value. Fixed in Silver with FHIR data only (FH-M1).
- A first prototype paired rows by sorting them on the differing fields; some drug rows then looked unexplained
  although they were only paired with the wrong partner. The module builds a maximum 1:1 matching over the pairs a
  cause allows instead.

Limits and follow-ups:

- Only six resource groups feed the CDM. Not used: ICU and ED resources, microbiology, medication administrations,
  dispenses and statements, and others in the release. Their landing counts against the CSV tables: MicroTest 1,893
  = distinct (specimen, test) in `microbiologyevents`, MicroOrg 338 = distinct (specimen, test, organism),
  MicroSusc 1,036 = rows with an antibiotic; MedicationDispense 14,293 = the `pharmacy` rows with a dispense (its
  identifier is `pharmacy_id`), the other 1,013 are IV Large Volume (903 of 918), TPN (81 of 81) and IV Piggyback
  (29 of 2,759) orders; MedicationAdministration 36,131 vs `emar` 35,835 is not reconciled (the resource has no
  identifier). Counts from Bronze, 2026-12-13.
- For drug analytics on this demo, `cdm_mimic` maps more drugs than `cdm_mimic_fhir` (FH-D2). Mapping the FHIR
  Medication codings directly instead of the label map would be the next step; not done.
- No FHIR validator was run; the adapter reads the fields it needs and counts what it leaves out.
- `cdm_mimic_fhir` has no SQL second implementation (as `reconcile.py` for `cdm_mimic`), no Achilles or DQD run and
  no AWS deployment. The delta specs are not covered by `validate_mapping_specs.py`.
