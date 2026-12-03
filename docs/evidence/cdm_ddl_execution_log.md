# OMOP CDM DDL execution log

Appended by `scripts/apply_cdm_ddl.py`. Times are UTC.

| Time (UTC) | Step | Schema | Action | Statements | Seconds | Detail |
| --- | --- | --- | --- | --- | --- | --- |
| 2026-12-02T13:44:17+00:00 | schemas | all | ran | 18 | 0.12 | 9 schemas present |
| 2026-12-02T13:45:44+00:00 | tables | vocab | ran | 10 | 0.14 | 10/10 objects present |
| 2026-12-02T13:45:45+00:00 | tables | cdm_mimic | ran | 29 | 0.21 | 29/29 objects present |
| 2026-12-02T13:45:45+00:00 | tables | cdm_synpuf | ran | 29 | 0.21 | 29/29 objects present |
| 2026-12-02T13:45:46+00:00 | tables | cdm_synthea | ran | 29 | 0.21 | 29/29 objects present |
| 2026-12-02T13:45:46+00:00 | tables | ref_synthea27nj | ran | 39 | 0.23 | 39/39 objects present |
| 2026-12-02T13:45:46+00:00 | tables | ref_mimic_omop | ran | 37 | 0.22 | 37/37 objects present |
| 2026-12-02T18:44:10+00:00 | primary_keys | ref_synthea27nj | ran | 28 | 0.31 | 28/28 objects present |
| 2026-12-02T18:48:25+00:00 | indices | ref_synthea27nj | ran | 102 | 1.86 | 70/70 objects present |
| 2026-12-02T18:48:30+00:00 | foreign_keys | ref_synthea27nj | ran | 178 | 0.16 | 178/178 objects present (created NOT VALID) |
| 2026-12-02T18:48:30+00:00 | validate_fks | ref_synthea27nj | ran | 178 | 0.28 | 136/178 validated; 42 left NOT VALID (orphans in source data) |
| 2026-12-02T19:45:07+00:00 | primary_keys | vocab | ran | 5 | 1.58 | 5/5 objects present |
| 2026-12-02T19:50:05+00:00 | indices | vocab | ran | 31 | 246.72 | 21/21 objects present |
| 2026-12-02T19:52:15+00:00 | foreign_keys | vocab | ran | 22 | 79.87 | 22/22 objects present |
| 2026-12-03T07:55:01+00:00 | primary_keys | cdm_mimic | ran | 23 | 0.29 | 23/23 objects present |
| 2026-12-03T07:55:09+00:00 | indices | cdm_mimic | ran | 71 | 0.81 | 49/49 objects present |
| 2026-12-03T07:55:15+00:00 | foreign_keys | cdm_mimic | ran | 156 | 0.25 | 156/156 objects present |
| 2026-12-03T11:16:59+00:00 | schemas | all | ran | 20 | 0.12 | 10 schemas present |
