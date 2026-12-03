## Table name: condition_occurrence

### Reading from diagnoses_icd

Spec config/mappings/mimic_iv_demo/condition_occurrence.yaml v1.0.0 (reviewed). Grain: one row per diagnoses_icd row and standard target concept whose domain is Condition (an ICD code can map to more than one standard concept)

![](md_files/image4.png)

| Destination Field | Source field | Logic | Comment field |
| --- | --- | --- | --- |
| condition_occurrence_id | hadm_id<br>seq_num | ROW_NUMBER() OVER (ORDER BY hadm_id, seq_num, icd_version, icd_code, condition_concept_id)<br>ROW_NUMBER() OVER (ORDER BY hadm_id, seq_num, icd_version, icd_code, condition_concept_id) | Deterministic for unchanged source data (decision C-1).<br>Deterministic for unchanged source data (decision C-1).<br> |
| person_id | subject_id | CAST(diagnoses_icd.subject_id AS integer) |  |
| condition_concept_id | icd_code<br>icd_version | standard_target (see derived); no mapping -> 0<br>standard_target (see derived); no mapping -> 0 |  |
| condition_start_date |  |  |  |
| condition_start_datetime |  |  |  |
| condition_end_date |  |  |  |
| condition_end_datetime |  |  |  |
| condition_type_concept_id |  |  |  |
| condition_status_concept_id | seq_num | lookup condition_status on diagnoses_icd.seq_num (decision C-3) |  |
| stop_reason |  |  |  |
| provider_id |  |  |  |
| visit_occurrence_id | hadm_id | CAST(diagnoses_icd.hadm_id AS integer) (= visit_occurrence_id) |  |
| visit_detail_id |  |  |  |
| condition_source_value | icd_code | diagnoses_icd.icd_code |  |
| condition_source_concept_id | icd_code<br>icd_version | source_concept (see derived); not found -> 0<br>source_concept (see derived); not found -> 0 |  |
| condition_status_source_value | seq_num | diagnoses_icd.seq_num |  |

### Reading from admissions

Spec config/mappings/mimic_iv_demo/condition_occurrence.yaml v1.0.0 (reviewed). Grain: one row per diagnoses_icd row and standard target concept whose domain is Condition (an ICD code can map to more than one standard concept)

![](md_files/image5.png)

| Destination Field | Source field | Logic | Comment field |
| --- | --- | --- | --- |
| condition_occurrence_id |  |  |  |
| person_id |  |  |  |
| condition_concept_id |  |  |  |
| condition_start_date | admittime<br>edregtime | CAST(visit_start AS date)<br>CAST(visit_start AS date) |  |
| condition_start_datetime | admittime<br>edregtime | visit_start<br>visit_start |  |
| condition_end_date | dischtime | CAST(admissions.dischtime AS date) |  |
| condition_end_datetime | dischtime | CAST(admissions.dischtime AS timestamp) |  |
| condition_type_concept_id |  |  |  |
| condition_status_concept_id |  |  |  |
| stop_reason |  |  |  |
| provider_id |  |  |  |
| visit_occurrence_id |  |  |  |
| visit_detail_id |  |  |  |
| condition_source_value |  |  |  |
| condition_source_concept_id |  |  |  |
| condition_status_source_value |  |  |  |

