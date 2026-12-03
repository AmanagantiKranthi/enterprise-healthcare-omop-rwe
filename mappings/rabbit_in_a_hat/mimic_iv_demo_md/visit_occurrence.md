## Table name: visit_occurrence

### Reading from admissions

Spec config/mappings/mimic_iv_demo/visit_occurrence.yaml v1.0.0 (reviewed). Grain: one row per src_mimic.admissions.hadm_id (hospital admission)

![](md_files/image3.png)

| Destination Field | Source field | Logic | Comment field |
| --- | --- | --- | --- |
| visit_occurrence_id | hadm_id | CAST(admissions.hadm_id AS integer) | Deterministic (decision V-1). hadm_id is an 8-digit integer.<br> |
| person_id | subject_id | CAST(admissions.subject_id AS integer) (= person.person_id) |  |
| visit_concept_id | edregtime | visit_class (see derived); unmapped -> 0 |  |
| visit_start_date | admittime<br>edregtime | CAST(visit_start AS date)<br>CAST(visit_start AS date) |  |
| visit_start_datetime | admittime<br>edregtime | visit_start<br>visit_start |  |
| visit_end_date | dischtime | CAST(admissions.dischtime AS date) |  |
| visit_end_datetime | dischtime | CAST(admissions.dischtime AS timestamp) |  |
| visit_type_concept_id |  |  |  |
| provider_id |  |  |  |
| care_site_id |  |  |  |
| visit_source_value | admission_type | admissions.admission_type |  |
| visit_source_concept_id |  |  |  |
| admitted_from_concept_id | admission_location | lookup admitted_from on admissions.admission_location; NULL if source NULL; unmapped -> 0 |  |
| admitted_from_source_value | admission_location | admissions.admission_location |  |
| discharged_to_concept_id | discharge_location | lookup discharged_to on admissions.discharge_location; NULL if source NULL; unmapped -> 0 |  |
| discharged_to_source_value | discharge_location | admissions.discharge_location |  |
| preceding_visit_occurrence_id | hadm_id | LAG(visit_occurrence_id) OVER (PARTITION BY person_id ORDER BY visit_start_datetime, visit_occurrence_id) |  |

