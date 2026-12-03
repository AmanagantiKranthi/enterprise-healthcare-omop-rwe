## Table name: person

### Reading from admissions

Spec config/mappings/mimic_iv_demo/person.yaml v1.0.0 (reviewed). Grain: one row per src_mimic.patients.subject_id

![](md_files/image1.png)

| Destination Field | Source field | Logic | Comment field |
| --- | --- | --- | --- |
| person_id |  |  |  |
| gender_concept_id |  |  |  |
| year_of_birth |  |  |  |
| month_of_birth |  |  |  |
| day_of_birth |  |  |  |
| birth_datetime |  |  |  |
| race_concept_id | race | lookup race on first_admission_race; unmapped or Hispanic-only -> 0 |  |
| ethnicity_concept_id | race | lookup ethnicity on first_admission_race; unmapped -> 0 |  |
| location_id |  |  |  |
| provider_id |  |  |  |
| care_site_id |  |  |  |
| person_source_value |  |  |  |
| gender_source_value |  |  |  |
| gender_source_concept_id |  |  |  |
| race_source_value | race | first_admission_race |  |
| race_source_concept_id |  |  |  |
| ethnicity_source_value | race | first_admission_race |  |
| ethnicity_source_concept_id |  |  |  |

### Reading from patients

Spec config/mappings/mimic_iv_demo/person.yaml v1.0.0 (reviewed). Grain: one row per src_mimic.patients.subject_id

![](md_files/image2.png)

| Destination Field | Source field | Logic | Comment field |
| --- | --- | --- | --- |
| person_id | subject_id | CAST(patients.subject_id AS integer) | Deterministic (decision P-1). subject_id is an 8-digit integer and fits OMOP integer.<br> |
| gender_concept_id | gender | lookup gender on patients.gender; unmapped -> 0 |  |
| year_of_birth | anchor_year<br>anchor_age | CAST(patients.anchor_year AS integer) - CAST(patients.anchor_age AS integer)<br>CAST(patients.anchor_year AS integer) - CAST(patients.anchor_age AS integer) | MIMIC shifts dates into the future and caps anchor_age for patients over 89 (decision P-2).<br>MIMIC shifts dates into the future and caps anchor_age for patients over 89 (decision P-2).<br> |
| month_of_birth |  |  |  |
| day_of_birth |  |  |  |
| birth_datetime |  |  |  |
| race_concept_id |  |  |  |
| ethnicity_concept_id |  |  |  |
| location_id |  |  |  |
| provider_id |  |  |  |
| care_site_id |  |  |  |
| person_source_value | subject_id | patients.subject_id |  |
| gender_source_value | gender | patients.gender |  |
| gender_source_concept_id |  |  |  |
| race_source_value |  |  |  |
| race_source_concept_id |  |  |  |
| ethnicity_source_value |  |  |  |
| ethnicity_source_concept_id |  |  |  |

