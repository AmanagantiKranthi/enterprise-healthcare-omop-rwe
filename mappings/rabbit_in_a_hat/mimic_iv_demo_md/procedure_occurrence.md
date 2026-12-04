## Table name: procedure_occurrence

### Reading from procedures_icd

Spec config/mappings/mimic_iv_demo/procedure_occurrence.yaml v1.0.0 (tested). Grain: one row per source row and standard target concept whose domain is Procedure, from procedures_icd, hcpcsevents and diagnoses_icd (routed, decision EV-2); rows of procedures_icd and hcpcsevents without a standard target stay here with procedure_concept_id = 0

![](md_files/image17.png)

| Destination Field | Source field | Logic | Comment field |
| --- | --- | --- | --- |
| procedure_occurrence_id | hadm_id<br>seq_num | ROW_NUMBER() OVER (ORDER BY source rank, key 1, key 2, key 3, procedure_concept_id) (decision EV-1)<br>ROW_NUMBER() OVER (ORDER BY source rank, key 1, key 2, key 3, procedure_concept_id) (decision EV-1) |  |
| person_id | subject_id | CAST(subject_id AS integer) of the source row |  |
| procedure_concept_id | icd_code<br>icd_version | standard_target (see derived); no target -> 0<br>standard_target (see derived); no target -> 0 |  |
| procedure_date | chartdate | CAST(event_start AS date) (see derived) |  |
| procedure_datetime | chartdate | event_start (see derived): chartdate at midnight, or the visit start for routed diagnoses |  |
| procedure_end_date |  |  |  |
| procedure_end_datetime |  |  |  |
| procedure_type_concept_id |  |  |  |
| modifier_concept_id |  |  |  |
| quantity |  |  |  |
| provider_id |  |  |  |
| visit_occurrence_id | hadm_id | CAST(hadm_id AS integer) of the source row (= visit_occurrence_id) |  |
| visit_detail_id |  |  |  |
| procedure_source_value | icd_code | procedures_icd.icd_code, hcpcsevents.hcpcs_cd or diagnoses_icd.icd_code (the code as recorded) |  |
| procedure_source_concept_id | icd_code<br>icd_version | source_concept (see derived); not found -> 0<br>source_concept (see derived); not found -> 0 |  |
| modifier_source_value |  |  |  |

### Reading from hcpcsevents

Spec config/mappings/mimic_iv_demo/procedure_occurrence.yaml v1.0.0 (tested). Grain: one row per source row and standard target concept whose domain is Procedure, from procedures_icd, hcpcsevents and diagnoses_icd (routed, decision EV-2); rows of procedures_icd and hcpcsevents without a standard target stay here with procedure_concept_id = 0

![](md_files/image18.png)

| Destination Field | Source field | Logic | Comment field |
| --- | --- | --- | --- |
| procedure_occurrence_id | hadm_id<br>seq_num | ROW_NUMBER() OVER (ORDER BY source rank, key 1, key 2, key 3, procedure_concept_id) (decision EV-1)<br>ROW_NUMBER() OVER (ORDER BY source rank, key 1, key 2, key 3, procedure_concept_id) (decision EV-1) |  |
| person_id | subject_id | CAST(subject_id AS integer) of the source row |  |
| procedure_concept_id | hcpcs_cd | standard_target (see derived); no target -> 0 |  |
| procedure_date | chartdate | CAST(event_start AS date) (see derived) |  |
| procedure_datetime | chartdate | event_start (see derived): chartdate at midnight, or the visit start for routed diagnoses |  |
| procedure_end_date |  |  |  |
| procedure_end_datetime |  |  |  |
| procedure_type_concept_id |  |  |  |
| modifier_concept_id |  |  |  |
| quantity |  |  |  |
| provider_id |  |  |  |
| visit_occurrence_id | hadm_id | CAST(hadm_id AS integer) of the source row (= visit_occurrence_id) |  |
| visit_detail_id |  |  |  |
| procedure_source_value | hcpcs_cd | procedures_icd.icd_code, hcpcsevents.hcpcs_cd or diagnoses_icd.icd_code (the code as recorded) |  |
| procedure_source_concept_id | hcpcs_cd | source_concept (see derived); not found -> 0 |  |
| modifier_source_value |  |  |  |

### Reading from diagnoses_icd

Spec config/mappings/mimic_iv_demo/procedure_occurrence.yaml v1.0.0 (tested). Grain: one row per source row and standard target concept whose domain is Procedure, from procedures_icd, hcpcsevents and diagnoses_icd (routed, decision EV-2); rows of procedures_icd and hcpcsevents without a standard target stay here with procedure_concept_id = 0

![](md_files/image19.png)

| Destination Field | Source field | Logic | Comment field |
| --- | --- | --- | --- |
| procedure_occurrence_id |  |  |  |
| person_id | subject_id | CAST(subject_id AS integer) of the source row |  |
| procedure_concept_id | icd_code | standard_target (see derived); no target -> 0 |  |
| procedure_date |  |  |  |
| procedure_datetime |  |  |  |
| procedure_end_date |  |  |  |
| procedure_end_datetime |  |  |  |
| procedure_type_concept_id |  |  |  |
| modifier_concept_id |  |  |  |
| quantity |  |  |  |
| provider_id |  |  |  |
| visit_occurrence_id | hadm_id | CAST(hadm_id AS integer) of the source row (= visit_occurrence_id) |  |
| visit_detail_id |  |  |  |
| procedure_source_value | icd_code | procedures_icd.icd_code, hcpcsevents.hcpcs_cd or diagnoses_icd.icd_code (the code as recorded) |  |
| procedure_source_concept_id | icd_code | source_concept (see derived); not found -> 0 |  |
| modifier_source_value |  |  |  |

### Reading from admissions

Spec config/mappings/mimic_iv_demo/procedure_occurrence.yaml v1.0.0 (tested). Grain: one row per source row and standard target concept whose domain is Procedure, from procedures_icd, hcpcsevents and diagnoses_icd (routed, decision EV-2); rows of procedures_icd and hcpcsevents without a standard target stay here with procedure_concept_id = 0

![](md_files/image20.png)

| Destination Field | Source field | Logic | Comment field |
| --- | --- | --- | --- |
| procedure_occurrence_id |  |  |  |
| person_id |  |  |  |
| procedure_concept_id |  |  |  |
| procedure_date | admittime<br>edregtime | CAST(event_start AS date) (see derived)<br>CAST(event_start AS date) (see derived) |  |
| procedure_datetime | admittime<br>edregtime | event_start (see derived): chartdate at midnight, or the visit start for routed diagnoses<br>event_start (see derived): chartdate at midnight, or the visit start for routed diagnoses |  |
| procedure_end_date | dischtime | NULL for procedures_icd and hcpcsevents (no end recorded); CAST(admissions.dischtime AS date) for routed diagnoses |  |
| procedure_end_datetime | dischtime | NULL for procedures_icd and hcpcsevents; admissions.dischtime for routed diagnoses |  |
| procedure_type_concept_id |  |  |  |
| modifier_concept_id |  |  |  |
| quantity |  |  |  |
| provider_id |  |  |  |
| visit_occurrence_id |  |  |  |
| visit_detail_id |  |  |  |
| procedure_source_value |  |  |  |
| procedure_source_concept_id |  |  |  |
| modifier_source_value |  |  |  |

