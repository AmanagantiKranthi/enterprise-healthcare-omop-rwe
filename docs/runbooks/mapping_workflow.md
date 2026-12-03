# Runbook: profiling and mapping workflow (MIMIC-IV Demo)

Order: staging load → WhiteRabbit scan → Rabbit-in-a-Hat design → YAML mapping specs → spec validation →
(Week 3) PySpark ETL that implements the specs.

## 1. Staging (done 2026-12-03)

```powershell
.\.venv\Scripts\python.exe scripts\load_staging.py --source mimic_iv_demo   # 31 tables, 1,398,500 rows
```

CMS DE-SynPUF Sample 1 → `src_cms` (replaced the 2-beneficiary ETL-CMS DE_0 fixture on 2026-12-03; the fixture stays
in `data/landing/etl_cms_de0` for the golden test):

```powershell
.\.venv\Scripts\python.exe scripts\fetch_sources.py --source cms_desynpuf_sample1      # 8 zips from cms.gov
.\.venv\Scripts\python.exe scripts\validate_sources.py --source cms_desynpuf_sample1   # unzip check + row counts
.\.venv\Scripts\python.exe scripts\load_staging.py --source cms_desynpuf_sample1       # CSV streamed from each zip
.\.venv\Scripts\python.exe scripts\check_cms_sample.py                                 # sample identity gate
```

- CMS publishes no checksums. The first download is recorded as `no_reference`; its SHA-256 is then pinned in
  `config/sources/source_registry.yaml`, and every later download must match it.
- The CMS page links the 2010 beneficiary file of Sample 1 to a URL ending in `sample_20.zip` (OHDSI ETL-CMS calls
  it a website typo). `check_cms_sample.py` proves the file belongs to the sample: most 2010 beneficiaries must
  also be in 2008/2009, and most beneficiaries with 2010 claims must be in the 2010 file.

Result on 2026-12-03: 8 zips, 379,065,352 bytes (SHA-256 pinned); 8/8 tables, 11,494,963 rows loaded in 133 s;
identity gate PASS (all 112,754 beneficiaries of the 2010 file are also in 2008 and 2009; all 100,138 beneficiaries
with 2010 claims are in the 2010 file); no claim without a beneficiary row. Findings for the CMS mapping specs:
inpatient 292 and outpatient 11,565 claims have a `clm_from_dt` outside 2008–2010 or empty, so the claim start
date needs a fallback rule; the 2010 file has no beneficiary who is not already in 2008 (attrition only).

Evidence: `docs/evidence/staging_src_mimic.md`, `docs/evidence/staging_src_cms.md`, `docs/evidence/cms_sample_checks.md`.

## 2. WhiteRabbit scan (done 2026-12-03)

```powershell
.\.venv\Scripts\python.exe scripts\fetch_tools.py --tool whiterabbit
.\.venv\Scripts\python.exe scripts\run_whiterabbit.py --schema src_mimic
.\.venv\Scripts\python.exe scripts\run_whiterabbit.py --schema src_cms --rows-per-table 100000
```

- Settings: `MIN_CELL_COUNT 5` (values seen fewer than 5 times are not reported), `MAX_DISTINCT_VALUES 1000`,
  numeric statistics off; all rows for `src_mimic`.
- `src_cms` value frequencies come from a random sample of 100,000 rows per table (the WhiteRabbit GUI default).
  In a full scan, WhiteRabbit trims a field's value counts only once, at 100,000 distinct values
  (`FieldInfo.java`); afterwards every new value is kept in memory, so high-cardinality claims fields (claim ids,
  NPIs) over millions of rows can exhaust the 2 GB heap. Table row counts stay exact (`SELECT COUNT(*)`).
  Full-volume mapping coverage is measured in SQL against staging instead.
- The `.ini` with the database password is created in a temporary folder outside the repository and deleted
  after the scan.
- `mappings/whiterabbit/<schema>/ScanReport.xlsx` holds data values: local only (git-ignored).
  `docs/evidence/whiterabbit_<schema>.md` holds structure and counts only.
- `--summary-only` rebuilds the evidence summary from an existing report without scanning again.

## 3. Rabbit-in-a-Hat (GUI for the model, script for the field arrows)

Steps 1–4 are manual, once per scan report. The field arrows are generated from the YAML specs (key
`fields.<column>.from`), so the diagram cannot drift from the specs and nobody redraws ~40 arrows by hand.

1. Start `tools\WhiteRabbit_v1.0.0\bin\rabbitInAHat.bat`.
2. **File → Open Scan Report** → `mappings\whiterabbit\src_mimic\ScanReport.xlsx`.
3. **Edit → Set Target Database → CDM v5.4**.
4. **File → Save As** → `mappings\rabbit_in_a_hat\mimic_iv_demo_etl.json.gz` (local only: it embeds the scan
   report). Table arrows drawn in the GUI are kept; missing ones are added by the next step.
5. Generate the arrows (the input file is not changed; the output replaces every field arrow with the specs'):
   ```powershell
   .\.venv\Scripts\python.exe scripts\build_riah_spec.py --source mimic_iv_demo `
       --input mappings\rabbit_in_a_hat\mimic_iv_demo_etl.json.gz `
       --output mappings\rabbit_in_a_hat\mimic_iv_demo_etl_from_specs.json.gz
   ```
   Table arrow **Logic** = spec file, version, status and grain. Field arrow **Logic** = the spec's `rule`,
   **Comment** = its `note`.
6. **File → Open ETL Specs** → the `_from_specs` file. Double-click a table arrow (the line, not the table
   box) to check the field arrows.
7. Export the Markdown document. Rabbit-in-a-Hat writes it to the folder *Look in* + *File name* of the save
   dialog, and the dialog keeps the opened spec's file name (`RabbitInAHatMain.choosePath`, WhiteRabbit v1.0.0), so
   type the folder name yourself:
   ```powershell
   Remove-Item -Recurse -Force mappings\rabbit_in_a_hat\mimic_iv_demo_md   # tracked in Git; the export rewrites it
   ```
   **Generate → ETL Document → Markdown Documents** → *Look in* `mappings\rabbit_in_a_hat` → clear **File name**,
   type `mimic_iv_demo_md` → **Save**. The files land directly in `mimic_iv_demo_md` (verified 2026-12-03).
   Two ways this goes wrong (both seen on 2026-12-03):
   - *File name* left as the spec name while *Look in* is a sub-folder: the export lands in
     `<sub-folder>\mimic_iv_demo_etl_from_specs.json.gz\`, which the `*.json.gz` ignore rule hides from Git.
   - *File name* left as the spec name while *Look in* is `mappings\rabbit_in_a_hat`, where that file exists:
     `FileNotFoundException …\md_files\image1.png` and nothing is written.

   If it happened anyway, move the files up:
   ```powershell
   $md = 'mappings\rabbit_in_a_hat\mimic_iv_demo_md'; $sub = "$md\mimic_iv_demo_etl_from_specs.json.gz"
   if (Test-Path -LiteralPath $sub) { Move-Item -Force -Path "$sub\*" -Destination $md; Remove-Item -LiteralPath $sub }
   ```
8. Remove data values from the export before it is committed:
   `.\.venv\Scripts\python.exe scripts\sanitize_riah_markdown.py mappings\rabbit_in_a_hat\mimic_iv_demo_md`

To change a mapping, edit the YAML spec, validate it (section 4) and repeat steps 5–8. Do not edit field
arrows in the GUI: the next generation replaces them.

## 4. Mapping specs and validation

The YAML specs are the source of truth; the Rabbit-in-a-Hat document is the picture of them.

```powershell
.\.venv\Scripts\python.exe scripts\validate_mapping_specs.py --source mimic_iv_demo
```

Gate: structure, every target column has a rule (checked against the OMOP CDM 5.4 DDL), every source field
exists in `src_mimic`, every lineage link (`from`) points at a declared source field, every concept is a valid
standard concept of the expected domain. Lookup coverage
on the real staging data is reported (WARN when a source value is not covered).
Evidence: `docs/evidence/mapping_specs_mimic_iv_demo.md`.

Data-level vocabulary mapping rate (pre-ETL projection of the condition mapping, rule restated in
`config/mappings/coverage.yaml`):

```powershell
.\.venv\Scripts\python.exe scripts\mapping_rate.py --source mimic_iv_demo
```

For every `diagnoses_icd` row: source concept (ICD9CM/ICD10CM, code matched without the dot), standard targets
('Maps to'), and where the row goes (Condition → `condition_occurrence`; other domains → their own tables; no
target → `condition_occurrence` with concept_id 0). Gate: OHDSI DataQualityDashboard v2.9.1 thresholds on the
projected `condition_occurrence` rows (`condition_concept_id` = 0 at most 5%, `condition_source_concept_id` = 0 at
most 10%). Evidence: `docs/evidence/mapping_rate_mimic_iv_demo.md` (counts only). Unmapped codes with frequency and
title go to `mappings/usagi/input/` (Usagi input, local only, git-ignored).

Result on 2026-12-03 (vocabulary `v5.0 29-AUG-26`), gate PASS:

| Measure | ICD9CM | ICD10CM | Total |
| --- | ---: | ---: | ---: |
| Source rows / codes | 2,193 / 740 | 2,313 / 734 | 4,506 / 1,474 |
| Rows with a source concept | 100.0% | 100.0% | 100.0% |
| Rows with a standard target | 99.5% | 98.1% | 98.8% |
| Rows with a target in Condition | 81.6% | 81.5% | 81.6% |
| Rows mapped only outside Condition (rows / codes) | 392 / 123 | 384 / 106 | 776 / 229 |
| Codes with more than one standard target | 39 | 62 | 101 |
| Projected `condition_occurrence` rows / concept_id 0 | 1,872 / 11 | 2,086 / 43 | 3,958 / 54 (1.36%) |

- The 54 rows with concept_id 0 come from 23 codes that have a source concept but no standard 'Maps to' (local
  Usagi input).
- Targets outside Condition (source rows × targets): Observation 744, Procedure 36, Measurement 32, Episode 4.
  These diagnoses are lost unless OBSERVATION (and PROCEDURE_OCCURRENCE, MEASUREMENT) specs route them.
- Reconciliation the Week 3 ETL must reproduce: 4,506 source rows = 3,958 condition rows + 816 rows in other
  domains − 268 extra rows from one-to-many 'Maps to'.
- 1,474 codes here vs 1,472 distinct `icd_code` in WhiteRabbit: two code strings exist in both ICD9 and ICD10,
  and the vocabulary is part of the key.

### Review (2026-12-03)

The three specs are `reviewed` at version 1.0.0: the project owner approved decisions P-1–P-3, V-1–V-2 and C-1–C-3
and the held-back reference targets (key `review` in each spec). Any rule change from here bumps the version, and the
Rabbit-in-a-Hat document is regenerated (section 3, steps 5–8).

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
| `FileNotFoundException ...\mimic_iv_demo_etl_from_specs.json.gz\md_files\image1.png` in the Rabbit-in-a-Hat console; export never finishes (busy cursor) | The Markdown dialog's **File name** box still held the opened `.json.gz`, so it was used as the output folder | Restart Rabbit-in-a-Hat, reopen the spec, paste the full folder path in **File name** (step 7) |
| Export files exist but `git status` does not list `mimic_iv_demo_md/` | They were written to a sub-folder named `*.json.gz`, which the `.gitignore` rule for scan-bearing specs ignores | Move the files up into `mimic_iv_demo_md` and delete the empty sub-folder |
