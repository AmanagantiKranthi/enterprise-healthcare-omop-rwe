## Table name: observation

### Reading from admissions

Spec config/mappings/mimic_iv_demo/observation.yaml v1.0.0 (tested). Grain: one row per admission and recorded value of insurance, marital_status and language; one row per drgcodes row; plus one row per source row and standard target whose domain is Observation, routed from diagnoses_icd, procedures_icd, hcpcsevents and labevents (decision EV-2)

![](md_files/image26.png)

| Destination Field | Source field | Logic | Comment field |
| --- | --- | --- | --- |
| observation_id | hadm_id | ROW_NUMBER() OVER (ORDER BY source rank, key 1, key 2, key 3, observation_concept_id) (decision EV-1) |  |
| person_id | subject_id | CAST(subject_id AS integer) of the source row |  |
| observation_concept_id |  |  |  |
| observation_date | admittime<br>edregtime | CAST(event_start AS date) (see derived)<br>CAST(event_start AS date) (see derived) |  |
| observation_datetime | admittime<br>edregtime | event_start (see derived)<br>event_start (see derived) |  |
| observation_type_concept_id |  |  |  |
| value_as_number |  |  |  |
| value_as_string | insurance<br>marital_status<br>language | LEFT(recorded value, 60): insurance, marital_status, language or drgcodes.description (decision OB-3); NULL for routed rows<br>LEFT(recorded value, 60): insurance, marital_status, language or drgcodes.description (decision OB-3); NULL for routed rows<br>LEFT(recorded value, 60): insurance, marital_status, language or drgcodes.description (decision OB-3); NULL for routed rows |  |
| value_as_concept_id | insurance<br>marital_status<br>language | admissions fields and drgcodes: target of the field's custom map (custom_maps) for the recorded value; no target -> 0 (decision OB-2). Routed rows: NULL (decision OB-5)<br>admissions fields and drgcodes: target of the field's custom map (custom_maps) for the recorded value; no target -> 0 (decision OB-2). Routed rows: NULL (decision OB-5)<br>admissions fields and drgcodes: target of the field's custom map (custom_maps) for the recorded value; no target -> 0 (decision OB-2). Routed rows: NULL (decision OB-5) |  |
| qualifier_concept_id |  |  |  |
| unit_concept_id |  |  |  |
| provider_id |  |  |  |
| visit_occurrence_id | hadm_id | CAST(hadm_id AS integer) of the source row; a routed lab row as in measurement (decision M-2) |  |
| visit_detail_id |  |  |  |
| observation_source_value |  |  |  |
| observation_source_concept_id |  |  |  |
| unit_source_value |  |  |  |
| qualifier_source_value |  |  |  |
| value_source_value | insurance<br>marital_status<br>language | LEFT(recorded value, 50) for admissions and drgcodes; labevents.value for a routed lab row; NULL otherwise<br>LEFT(recorded value, 50) for admissions and drgcodes; labevents.value for a routed lab row; NULL otherwise<br>LEFT(recorded value, 50) for admissions and drgcodes; labevents.value for a routed lab row; NULL otherwise |  |
| observation_event_id |  |  |  |
| obs_event_field_concept_id |  |  |  |

### Reading from drgcodes

Spec config/mappings/mimic_iv_demo/observation.yaml v1.0.0 (tested). Grain: one row per admission and recorded value of insurance, marital_status and language; one row per drgcodes row; plus one row per source row and standard target whose domain is Observation, routed from diagnoses_icd, procedures_icd, hcpcsevents and labevents (decision EV-2)

![](md_files/image27.png)

| Destination Field | Source field | Logic | Comment field |
| --- | --- | --- | --- |
| observation_id | hadm_id | ROW_NUMBER() OVER (ORDER BY source rank, key 1, key 2, key 3, observation_concept_id) (decision EV-1) |  |
| person_id | subject_id | CAST(subject_id AS integer) of the source row |  |
| observation_concept_id |  |  |  |
| observation_date |  |  |  |
| observation_datetime |  |  |  |
| observation_type_concept_id |  |  |  |
| value_as_number |  |  |  |
| value_as_string | description | LEFT(recorded value, 60): insurance, marital_status, language or drgcodes.description (decision OB-3); NULL for routed rows |  |
| value_as_concept_id | description | admissions fields and drgcodes: target of the field's custom map (custom_maps) for the recorded value; no target -> 0 (decision OB-2). Routed rows: NULL (decision OB-5) |  |
| qualifier_concept_id |  |  |  |
| unit_concept_id |  |  |  |
| provider_id |  |  |  |
| visit_occurrence_id | hadm_id | CAST(hadm_id AS integer) of the source row; a routed lab row as in measurement (decision M-2) |  |
| visit_detail_id |  |  |  |
| observation_source_value | drg_type<br>drg_code | admissions: the field label 'Insurance', 'Marital status' or 'Language' (as the OHDSI reference); drgcodes: drg_type ':' drg_code (decision OB-4); routed rows: the code as recorded<br>admissions: the field label 'Insurance', 'Marital status' or 'Language' (as the OHDSI reference); drgcodes: drg_type ':' drg_code (decision OB-4); routed rows: the code as recorded |  |
| observation_source_concept_id |  |  |  |
| unit_source_value |  |  |  |
| qualifier_source_value |  |  |  |
| value_source_value | description | LEFT(recorded value, 50) for admissions and drgcodes; labevents.value for a routed lab row; NULL otherwise |  |
| observation_event_id |  |  |  |
| obs_event_field_concept_id |  |  |  |

### Reading from diagnoses_icd

Spec config/mappings/mimic_iv_demo/observation.yaml v1.0.0 (tested). Grain: one row per admission and recorded value of insurance, marital_status and language; one row per drgcodes row; plus one row per source row and standard target whose domain is Observation, routed from diagnoses_icd, procedures_icd, hcpcsevents and labevents (decision EV-2)

![](md_files/image28.png)

| Destination Field | Source field | Logic | Comment field |
| --- | --- | --- | --- |
| observation_id | hadm_id | ROW_NUMBER() OVER (ORDER BY source rank, key 1, key 2, key 3, observation_concept_id) (decision EV-1) |  |
| person_id | subject_id | CAST(subject_id AS integer) of the source row |  |
| observation_concept_id | icd_code | admissions fields and drgcodes: the fixed concept of concepts.observation_by_field (decision OB-1); routed rows: their standard target |  |
| observation_date |  |  |  |
| observation_datetime |  |  |  |
| observation_type_concept_id |  |  |  |
| value_as_number |  |  |  |
| value_as_string |  |  |  |
| value_as_concept_id |  |  |  |
| qualifier_concept_id |  |  |  |
| unit_concept_id |  |  |  |
| provider_id |  |  |  |
| visit_occurrence_id | hadm_id | CAST(hadm_id AS integer) of the source row; a routed lab row as in measurement (decision M-2) |  |
| visit_detail_id |  |  |  |
| observation_source_value | icd_code | admissions: the field label 'Insurance', 'Marital status' or 'Language' (as the OHDSI reference); drgcodes: drg_type ':' drg_code (decision OB-4); routed rows: the code as recorded |  |
| observation_source_concept_id | icd_code | admissions and drgcodes: 0 (local values, decision M-5 of measurement); routed rows: source_concept, not found -> 0 |  |
| unit_source_value |  |  |  |
| qualifier_source_value |  |  |  |
| value_source_value |  |  |  |
| observation_event_id |  |  |  |
| obs_event_field_concept_id |  |  |  |

### Reading from hcpcsevents

Spec config/mappings/mimic_iv_demo/observation.yaml v1.0.0 (tested). Grain: one row per admission and recorded value of insurance, marital_status and language; one row per drgcodes row; plus one row per source row and standard target whose domain is Observation, routed from diagnoses_icd, procedures_icd, hcpcsevents and labevents (decision EV-2)

![](md_files/image29.png)

| Destination Field | Source field | Logic | Comment field |
| --- | --- | --- | --- |
| observation_id | hadm_id | ROW_NUMBER() OVER (ORDER BY source rank, key 1, key 2, key 3, observation_concept_id) (decision EV-1) |  |
| person_id | subject_id | CAST(subject_id AS integer) of the source row |  |
| observation_concept_id | hcpcs_cd | admissions fields and drgcodes: the fixed concept of concepts.observation_by_field (decision OB-1); routed rows: their standard target |  |
| observation_date | chartdate | CAST(event_start AS date) (see derived) |  |
| observation_datetime | chartdate | event_start (see derived) |  |
| observation_type_concept_id |  |  |  |
| value_as_number |  |  |  |
| value_as_string |  |  |  |
| value_as_concept_id |  |  |  |
| qualifier_concept_id |  |  |  |
| unit_concept_id |  |  |  |
| provider_id |  |  |  |
| visit_occurrence_id | hadm_id | CAST(hadm_id AS integer) of the source row; a routed lab row as in measurement (decision M-2) |  |
| visit_detail_id |  |  |  |
| observation_source_value | hcpcs_cd | admissions: the field label 'Insurance', 'Marital status' or 'Language' (as the OHDSI reference); drgcodes: drg_type ':' drg_code (decision OB-4); routed rows: the code as recorded |  |
| observation_source_concept_id | hcpcs_cd | admissions and drgcodes: 0 (local values, decision M-5 of measurement); routed rows: source_concept, not found -> 0 |  |
| unit_source_value |  |  |  |
| qualifier_source_value |  |  |  |
| value_source_value |  |  |  |
| observation_event_id |  |  |  |
| obs_event_field_concept_id |  |  |  |

### Reading from procedures_icd

Spec config/mappings/mimic_iv_demo/observation.yaml v1.0.0 (tested). Grain: one row per admission and recorded value of insurance, marital_status and language; one row per drgcodes row; plus one row per source row and standard target whose domain is Observation, routed from diagnoses_icd, procedures_icd, hcpcsevents and labevents (decision EV-2)

![](md_files/image30.png)

| Destination Field | Source field | Logic | Comment field |
| --- | --- | --- | --- |
| observation_id |  |  |  |
| person_id | subject_id | CAST(subject_id AS integer) of the source row |  |
| observation_concept_id | icd_code | admissions fields and drgcodes: the fixed concept of concepts.observation_by_field (decision OB-1); routed rows: their standard target |  |
| observation_date | chartdate | CAST(event_start AS date) (see derived) |  |
| observation_datetime | chartdate | event_start (see derived) |  |
| observation_type_concept_id |  |  |  |
| value_as_number |  |  |  |
| value_as_string |  |  |  |
| value_as_concept_id |  |  |  |
| qualifier_concept_id |  |  |  |
| unit_concept_id |  |  |  |
| provider_id |  |  |  |
| visit_occurrence_id | hadm_id | CAST(hadm_id AS integer) of the source row; a routed lab row as in measurement (decision M-2) |  |
| visit_detail_id |  |  |  |
| observation_source_value | icd_code | admissions: the field label 'Insurance', 'Marital status' or 'Language' (as the OHDSI reference); drgcodes: drg_type ':' drg_code (decision OB-4); routed rows: the code as recorded |  |
| observation_source_concept_id | icd_code | admissions and drgcodes: 0 (local values, decision M-5 of measurement); routed rows: source_concept, not found -> 0 |  |
| unit_source_value |  |  |  |
| qualifier_source_value |  |  |  |
| value_source_value |  |  |  |
| observation_event_id |  |  |  |
| obs_event_field_concept_id |  |  |  |

### Reading from labevents

Spec config/mappings/mimic_iv_demo/observation.yaml v1.0.0 (tested). Grain: one row per admission and recorded value of insurance, marital_status and language; one row per drgcodes row; plus one row per source row and standard target whose domain is Observation, routed from diagnoses_icd, procedures_icd, hcpcsevents and labevents (decision EV-2)

![](md_files/image31.png)

| Destination Field | Source field | Logic | Comment field |
| --- | --- | --- | --- |
| observation_id |  |  |  |
| person_id | subject_id | CAST(subject_id AS integer) of the source row |  |
| observation_concept_id | itemid | admissions fields and drgcodes: the fixed concept of concepts.observation_by_field (decision OB-1); routed rows: their standard target |  |
| observation_date | charttime | CAST(event_start AS date) (see derived) |  |
| observation_datetime | charttime | event_start (see derived) |  |
| observation_type_concept_id |  |  |  |
| value_as_number | valuenum | labevents.valuenum for a routed lab row; NULL otherwise |  |
| value_as_string |  |  |  |
| value_as_concept_id |  |  |  |
| qualifier_concept_id |  |  |  |
| unit_concept_id | valueuom | routed lab row: as in measurement; NULL otherwise |  |
| provider_id |  |  |  |
| visit_occurrence_id | hadm_id | CAST(hadm_id AS integer) of the source row; a routed lab row as in measurement (decision M-2) |  |
| visit_detail_id |  |  |  |
| observation_source_value | itemid | admissions: the field label 'Insurance', 'Marital status' or 'Language' (as the OHDSI reference); drgcodes: drg_type ':' drg_code (decision OB-4); routed rows: the code as recorded |  |
| observation_source_concept_id |  |  |  |
| unit_source_value | valueuom | routed lab row: NULLIF(TRIM(valueuom), ''); NULL otherwise |  |
| qualifier_source_value |  |  |  |
| value_source_value | value | LEFT(recorded value, 50) for admissions and drgcodes; labevents.value for a routed lab row; NULL otherwise |  |
| observation_event_id |  |  |  |
| obs_event_field_concept_id |  |  |  |

