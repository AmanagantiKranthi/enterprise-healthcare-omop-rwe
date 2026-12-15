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
| 2026-12-04T12:44:20+00:00 | drop_foreign_keys | cdm_mimic | ran | 156 | 0.17 | 156 dropped |
| 2026-12-04T12:44:21+00:00 | drop_foreign_keys | vocab | ran | 22 | 0.12 | 22 dropped |
| 2026-12-04T12:44:21+00:00 | drop_indices | vocab | ran | 21 | 0.13 | 21 dropped |
| 2026-12-04T12:44:22+00:00 | drop_primary_keys | vocab | ran | 5 | 0.12 | 5 dropped |
| 2026-12-04T12:46:47+00:00 | primary_keys | vocab | ran | 5 | 1.48 | 5/5 objects present |
| 2026-12-04T12:50:43+00:00 | indices | vocab | ran | 31 | 235.15 | 21/21 objects present |
| 2026-12-04T12:51:58+00:00 | foreign_keys | vocab | ran | 22 | 74.64 | 22/22 objects present |
| 2026-12-04T12:54:46+00:00 | foreign_keys | cdm_mimic | ran | 156 | 4.06 | 156/156 objects present |
| 2026-12-05T04:05:03+00:00 | schemas | all | ran | 26 | 0.13 | 13 schemas present |
| 2026-12-05T04:43:43+00:00 | primary_keys | cdm_synpuf | ran | 23 | 18.96 | 23/23 objects present |
| 2026-12-05T04:45:28+00:00 | indices | cdm_synpuf | ran | 71 | 104.96 | 49/49 objects present |
| 2026-12-05T04:47:03+00:00 | foreign_keys | cdm_synpuf | ran | 156 | 94.30 | 156/156 objects present |
| 2026-12-05T05:49:38+00:00 | drop_foreign_keys | cdm_synpuf | ran | 156 | 0.17 | 156 dropped |
| 2026-12-05T05:49:39+00:00 | drop_indices | cdm_synpuf | ran | 49 | 0.12 | 49 dropped |
| 2026-12-05T05:49:39+00:00 | drop_primary_keys | cdm_synpuf | ran | 23 | 0.12 | 23 dropped |
| 2026-12-05T06:07:44+00:00 | primary_keys | cdm_synpuf | ran | 23 | 15.70 | 23/23 objects present |
| 2026-12-05T06:09:37+00:00 | indices | cdm_synpuf | ran | 71 | 113.42 | 49/49 objects present |
| 2026-12-05T06:11:08+00:00 | foreign_keys | cdm_synpuf | ran | 156 | 90.35 | 156/156 objects present |
| 2026-12-13T09:49:08+00:00 | schemas | all | ran | 30 | 0.12 | 15 schemas present |
| 2026-12-13T09:49:09+00:00 | tables | cdm_mimic_fhir | ran | 29 | 0.23 | 29/29 objects present |
| 2026-12-13T10:10:14+00:00 | primary_keys | cdm_mimic_fhir | ran | 23 | 0.31 | 23/23 objects present |
| 2026-12-13T10:10:15+00:00 | indices | cdm_mimic_fhir | ran | 71 | 1.14 | 49/49 objects present |
| 2026-12-13T10:10:21+00:00 | foreign_keys | cdm_mimic_fhir | ran | 156 | 5.18 | 156/156 objects present |
| 2026-12-14T06:41:26+00:00 | schemas | all | ran | 30 | 0.14 | 15 schemas present |
| 2026-12-14T06:41:26+00:00 | tables | cdm_mimic | skipped | 29 | 0.00 | all 29 objects exist |
| 2026-12-14T06:43:10+00:00 | primary_keys | cdm_mimic | skipped | 23 | 0.00 | all 23 objects exist |
| 2026-12-14T06:43:10+00:00 | indices | cdm_mimic | skipped | 71 | 0.00 | all 49 objects exist |
| 2026-12-14T06:43:10+00:00 | foreign_keys | cdm_mimic | skipped | 156 | 0.00 | all 156 objects exist |
| 2026-12-14T11:32:08+00:00 | schemas | all | ran | 30 | 0.14 | 15 schemas present |
| 2026-12-14T11:32:08+00:00 | tables | cdm_mimic | skipped | 29 | 0.00 | all 29 objects exist |
