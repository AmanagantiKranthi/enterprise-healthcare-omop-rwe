## Table name: condition_era

### Reading from diagnoses_icd

Spec config/mappings/mimic_iv_demo/condition_era.yaml v1.0.0 (tested). Grain: one row per person, condition concept and span of condition occurrences in which no gap between the end of one occurrence and the start of the next exceeds 30 days

![](md_files/image35.png)

| Destination Field | Source field | Logic | Comment field |
| --- | --- | --- | --- |
| condition_era_id |  |  |  |
| person_id | subject_id | condition_occurrence.person_id |  |
| condition_concept_id | icd_code<br>icd_version | condition_occurrence.condition_concept_id (rows with 0 are left out)<br>condition_occurrence.condition_concept_id (rows with 0 are left out) |  |
| condition_era_start_date |  |  |  |
| condition_era_end_date |  |  |  |
| condition_occurrence_count |  |  |  |

### Reading from admissions

Spec config/mappings/mimic_iv_demo/condition_era.yaml v1.0.0 (tested). Grain: one row per person, condition concept and span of condition occurrences in which no gap between the end of one occurrence and the start of the next exceeds 30 days

![](md_files/image36.png)

| Destination Field | Source field | Logic | Comment field |
| --- | --- | --- | --- |
| condition_era_id |  |  |  |
| person_id |  |  |  |
| condition_concept_id |  |  |  |
| condition_era_start_date | admittime<br>edregtime | MIN(condition_start_date) of the era<br>MIN(condition_start_date) of the era |  |
| condition_era_end_date | dischtime | MAX(COALESCE(condition_end_date, condition_start_date)) of the era |  |
| condition_occurrence_count |  |  |  |

