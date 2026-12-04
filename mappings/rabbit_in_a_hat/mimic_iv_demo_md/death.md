## Table name: death

### Reading from patients

Spec config/mappings/mimic_iv_demo/death.yaml v1.0.0 (tested). Grain: one row per patient with a date of death (patients.dod)

![](md_files/image32.png)

| Destination Field | Source field | Logic | Comment field |
| --- | --- | --- | --- |
| person_id | subject_id | CAST(patients.subject_id AS integer) |  |
| death_date | dod | patients.dod |  |
| death_datetime |  |  |  |
| death_type_concept_id |  |  |  |
| cause_concept_id |  |  |  |
| cause_source_value |  |  |  |
| cause_source_concept_id |  |  |  |

### Reading from admissions

Spec config/mappings/mimic_iv_demo/death.yaml v1.0.0 (tested). Grain: one row per patient with a date of death (patients.dod)

![](md_files/image33.png)

| Destination Field | Source field | Logic | Comment field |
| --- | --- | --- | --- |
| person_id |  |  |  |
| death_date |  |  |  |
| death_datetime | deathtime<br>subject_id | admissions.deathtime of the person when its date = dod, else NULL (decision DT-2)<br>admissions.deathtime of the person when its date = dod, else NULL (decision DT-2) |  |
| death_type_concept_id | deathtime | concepts.in_hospital when the person has an admission with deathtime, else concepts.state_record (DT-3) |  |
| cause_concept_id |  |  |  |
| cause_source_value |  |  |  |
| cause_source_concept_id |  |  |  |

