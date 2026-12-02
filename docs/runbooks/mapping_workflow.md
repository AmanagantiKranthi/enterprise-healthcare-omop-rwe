# Runbook: profiling and mapping workflow (MIMIC-IV Demo)

Order: staging load → WhiteRabbit scan → Rabbit-in-a-Hat design → YAML mapping specs → spec validation →
(Week 3) PySpark ETL that implements the specs.

## 1. Staging (done 2026-12-03)

```powershell
.\.venv\Scripts\python.exe scripts\load_staging.py --source mimic_iv_demo   # 31 tables, 1,398,500 rows
.\.venv\Scripts\python.exe scripts\load_staging.py --source etl_cms_de0     # 8 tables, 14 rows (structure only)
```

Evidence: `docs/evidence/staging_src_mimic.md`, `docs/evidence/staging_src_cms.md`.

## 2. WhiteRabbit scan (done 2026-12-03)

```powershell
.\.venv\Scripts\python.exe scripts\fetch_tools.py --tool whiterabbit
.\.venv\Scripts\python.exe scripts\run_whiterabbit.py --schema src_mimic
.\.venv\Scripts\python.exe scripts\run_whiterabbit.py --schema src_cms
```

- Settings: `MIN_CELL_COUNT 5` (values seen fewer than 5 times are not reported), `MAX_DISTINCT_VALUES 1000`,
  all rows, numeric statistics off.
- The `.ini` with the database password is created in a temporary folder outside the repository and deleted
  after the scan.
- `mappings/whiterabbit/<schema>/ScanReport.xlsx` holds data values: local only (git-ignored).
  `docs/evidence/whiterabbit_<schema>.md` holds structure and counts only.
- `--summary-only` rebuilds the evidence summary from an existing report without scanning again.

## 3. Rabbit-in-a-Hat (manual, GUI)

1. Start `tools\WhiteRabbit_v1.0.0\bin\rabbitInAHat.bat`.
2. **File → Open Scan Report** → `mappings\whiterabbit\src_mimic\ScanReport.xlsx`.
3. **Edit → Set Target Database → CDM v5.4**.
4. Table arrows (drag from source table to target table): `patients` → `person`, `admissions` → `person`
   (race), `admissions` → `visit_occurrence`, `diagnoses_icd` → `condition_occurrence`,
   `admissions` → `condition_occurrence` (dates).
5. Double-click each arrow and draw the field arrows listed in the YAML specs
   (`config/mappings/mimic_iv_demo/*.yaml`, key `fields`). Put the spec's `rule` text in the arrow's
   **Logic** box and the decision id (P-1, V-2, C-3, …) in **Comment**.
6. **File → Save As** → `mappings\rabbitinahat\mimic_iv_demo_etl.json.gz` (local only: it embeds the scan
   report).
7. **Generate → ETL Document → Markdown Documents** → folder `mappings\rabbitinahat\mimic_iv_demo_md`.
8. Remove data values from the export before it is committed:
   `.\.venv\Scripts\python.exe scripts\sanitize_riah_markdown.py mappings\rabbitinahat\mimic_iv_demo_md`

## 4. Mapping specs and validation

The YAML specs are the source of truth; the Rabbit-in-a-Hat document is the picture of them.

```powershell
.\.venv\Scripts\python.exe scripts\validate_mapping_specs.py --source mimic_iv_demo
```

Gate: structure, every target column has a rule (checked against the OMOP CDM 5.4 DDL), every source field
exists in `src_mimic`, every concept is a valid standard concept of the expected domain. Lookup coverage
on the real staging data is reported (WARN when a source value is not covered).
Evidence: `docs/evidence/mapping_specs_mimic_iv_demo.md`.

### Result on 2026-12-03 (specs version 0.1.0, status draft)

Gate PASS for all three specs: every target column has a rule, every source field exists, and all 26 distinct
concepts are valid standard concepts of the expected domain. Coverage on the demo data:

| Lookup | Rows | Mapped to a concept | 0 by decision | NULL in source | Not covered |
| --- | ---: | ---: | ---: | ---: | ---: |
| gender (`patients.gender`) | 100 | 100 | 0 | 0 | 0 |
| race (`admissions.race`) | 275 | 226 | 49 | 0 | 0 |
| ethnicity (`admissions.race`) | 275 | 15 | 260 | 0 | 0 |
| admitted_from (`admissions.admission_location`) | 275 | 256 | 19 | 0 | 0 |
| discharged_to (`admissions.discharge_location`) | 275 | 214 | 19 | 42 | 0 |
| condition_status (`diagnoses_icd.seq_num`) | 4,506 | 4,506 | 0 | 0 | 0 |

**Finding: the reference targets held back were right to be held back.** The five targets that the OHDSI
MIMIC ETL uses for `admitted_from` / `discharged_to` and that the specs did not adopt are not Visit-domain
concepts in vocabulary v5.0 29-AUG-26: PACU 4134563 (SNOMED, Observation, non-standard), INFORMATION NOT
AVAILABLE 21498751 (LOINC, Meas Value), AGAINST ADVICE 40482021 (SNOMED, Observation), DIED 4216643 (SNOMED,
Observation, invalid `U`), OTHER FACILITY 3040792 (LOINC, Observation). They stay 0 until Visit concepts are
chosen.

## Troubleshooting

| Symptom | Cause | Fix |
| --- | --- | --- |
| `FATAL: invalid value for parameter "TimeZone": "Asia/Calcutta"` from WhiteRabbit | pgJDBC sends the JVM time zone; Java on Windows reports a legacy zone name the server rejects | `run_whiterabbit.py` starts Java with `-Duser.timezone=UTC` |
| `ValueError: could not convert string to float: '<= 109334'` | A field has more distinct values than `MAX_DISTINCT_VALUES`; WhiteRabbit writes an upper bound | Fixed in the summary; rebuild with `--summary-only` |
