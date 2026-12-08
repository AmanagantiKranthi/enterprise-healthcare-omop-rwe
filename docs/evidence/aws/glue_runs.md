# Glue job runs

Appended by `scripts/aws_glue.py run`. Cost = DPU-seconds x USD 0.29 per DPU-hour (Glue 5.x Flex, `ap-south-1`).

| Started (UTC) | Step | Source | Workers | State | Seconds | DPU-seconds | USD | Fingerprints vs local | Commit |
| --- | --- | --- | ---: | --- | ---: | ---: | ---: | --- | --- |
| 2026-12-05 12:13 | silver | mimic_iv_demo | 2 | FAILED | 123 | 247.0 | 0.020 | - | `73709767d7c6` |
| 2026-12-05 12:18 | silver | mimic_iv_demo | 2 | SUCCEEDED | 207 | 414.0 | 0.033 | 10/10 equal | `86e3d759cf66` |
| 2026-12-05 12:24 | omop | mimic_iv_demo | 2 | SUCCEEDED | 455 | 910.0 | 0.073 | 11/12 equal (differ: cdm_source) | `86e3d759cf66` |
| 2026-12-08 08:06 | silver | cms_desynpuf_sample1 | 10 | SUCCEEDED | 818 | 8181.0 | 0.659 | 8/8 equal | `4090824368d5` |
| 2026-12-08 08:21 | omop_claims | cms_desynpuf_sample1 | 10 | SUCCEEDED | 645 | 6453.0 | 0.520 | 7/16 equal (differ: care_site, cdm_source, condition_occurrence, device_exposure, drug_exposure, measurement, observation, procedure_occurrence, visit_occurrence) | `4090824368d5` |
| 2026-12-08 08:36 | omop_claims | cms_desynpuf_sample1 | 10 | SUCCEEDED | 642 | 6423.0 | 0.517 | 15/16 equal (differ: cdm_source) | `4090824368d5` |
