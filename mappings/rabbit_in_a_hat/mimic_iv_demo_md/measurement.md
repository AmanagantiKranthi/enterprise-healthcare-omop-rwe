## Table name: measurement

### Reading from labevents

Spec config/mappings/mimic_iv_demo/measurement.yaml v1.0.0 (tested). Grain: one row per source row and standard target concept whose domain is Measurement, from labevents and (routed) diagnoses_icd, procedures_icd and hcpcsevents; labevents rows whose item has no target stay here with measurement_concept_id = 0

![](md_files/image21.png)

| Destination Field | Source field | Logic | Comment field |
| --- | --- | --- | --- |
| measurement_id | labevent_id | ROW_NUMBER() OVER (ORDER BY source rank, key 1, key 2, key 3, measurement_concept_id) (decision EV-1) |  |
| person_id | subject_id | CAST(subject_id AS integer) of the source row |  |
| measurement_concept_id | itemid | labevents: target of the custom map custom_maps.lab_item for CAST(itemid AS text) (decision M-1); billing codes: standard_target as in their own spec; no target -> 0 |  |
| measurement_date | charttime | CAST(event_start AS date) (see derived) |  |
| measurement_datetime | charttime | event_start (see derived) |  |
| measurement_time |  |  |  |
| measurement_type_concept_id |  |  |  |
| operator_concept_id | value | lookup operator on labevents.value (prefix); a value without an operator -> NULL (decision M-3) |  |
| value_as_number | valuenum | labevents.valuenum (NULL for other sources) |  |
| value_as_concept_id |  |  |  |
| unit_concept_id | valueuom | labevents: valueuom empty -> NULL; else the valid standard UCUM concept whose concept_code = TRIM(valueuom); else the target of custom_maps.unit; else 0 (decision M-4). Other sources: NULL |  |
| range_low | ref_range_lower | labevents.ref_range_lower |  |
| range_high | ref_range_upper | labevents.ref_range_upper |  |
| provider_id |  |  |  |
| visit_occurrence_id | hadm_id<br>charttime | CAST(hadm_id AS integer); labevents without hadm_id: the admission of the same person whose visit window [LEAST(edregtime, admittime), dischtime] contains charttime, the earliest such visit; none -> NULL (decision M-2)<br>CAST(hadm_id AS integer); labevents without hadm_id: the admission of the same person whose visit window [LEAST(edregtime, admittime), dischtime] contains charttime, the earliest such visit; none -> NULL (decision M-2) |  |
| visit_detail_id |  |  |  |
| measurement_source_value | itemid | labevents: CAST(itemid AS text); billing codes: the code as recorded |  |
| measurement_source_concept_id |  |  |  |
| unit_source_value | valueuom | NULLIF(TRIM(labevents.valueuom), '') |  |
| unit_source_concept_id |  |  |  |
| value_source_value | value | labevents.value (the result as recorded) |  |
| measurement_event_id |  |  |  |
| meas_event_field_concept_id |  |  |  |

### Reading from diagnoses_icd

Spec config/mappings/mimic_iv_demo/measurement.yaml v1.0.0 (tested). Grain: one row per source row and standard target concept whose domain is Measurement, from labevents and (routed) diagnoses_icd, procedures_icd and hcpcsevents; labevents rows whose item has no target stay here with measurement_concept_id = 0

![](md_files/image22.png)

| Destination Field | Source field | Logic | Comment field |
| --- | --- | --- | --- |
| measurement_id | hadm_id | ROW_NUMBER() OVER (ORDER BY source rank, key 1, key 2, key 3, measurement_concept_id) (decision EV-1) |  |
| person_id | subject_id | CAST(subject_id AS integer) of the source row |  |
| measurement_concept_id | icd_code | labevents: target of the custom map custom_maps.lab_item for CAST(itemid AS text) (decision M-1); billing codes: standard_target as in their own spec; no target -> 0 |  |
| measurement_date |  |  |  |
| measurement_datetime |  |  |  |
| measurement_time |  |  |  |
| measurement_type_concept_id |  |  |  |
| operator_concept_id |  |  |  |
| value_as_number |  |  |  |
| value_as_concept_id |  |  |  |
| unit_concept_id |  |  |  |
| range_low |  |  |  |
| range_high |  |  |  |
| provider_id |  |  |  |
| visit_occurrence_id | hadm_id | CAST(hadm_id AS integer); labevents without hadm_id: the admission of the same person whose visit window [LEAST(edregtime, admittime), dischtime] contains charttime, the earliest such visit; none -> NULL (decision M-2) |  |
| visit_detail_id |  |  |  |
| measurement_source_value | icd_code | labevents: CAST(itemid AS text); billing codes: the code as recorded |  |
| measurement_source_concept_id | icd_code | labevents: 0 (a local item has no OMOP concept, decision M-5); billing codes: source_concept; not found -> 0 |  |
| unit_source_value |  |  |  |
| unit_source_concept_id |  |  |  |
| value_source_value |  |  |  |
| measurement_event_id |  |  |  |
| meas_event_field_concept_id |  |  |  |

### Reading from procedures_icd

Spec config/mappings/mimic_iv_demo/measurement.yaml v1.0.0 (tested). Grain: one row per source row and standard target concept whose domain is Measurement, from labevents and (routed) diagnoses_icd, procedures_icd and hcpcsevents; labevents rows whose item has no target stay here with measurement_concept_id = 0

![](md_files/image23.png)

| Destination Field | Source field | Logic | Comment field |
| --- | --- | --- | --- |
| measurement_id | hadm_id | ROW_NUMBER() OVER (ORDER BY source rank, key 1, key 2, key 3, measurement_concept_id) (decision EV-1) |  |
| person_id | subject_id | CAST(subject_id AS integer) of the source row |  |
| measurement_concept_id | icd_code | labevents: target of the custom map custom_maps.lab_item for CAST(itemid AS text) (decision M-1); billing codes: standard_target as in their own spec; no target -> 0 |  |
| measurement_date | chartdate | CAST(event_start AS date) (see derived) |  |
| measurement_datetime | chartdate | event_start (see derived) |  |
| measurement_time |  |  |  |
| measurement_type_concept_id |  |  |  |
| operator_concept_id |  |  |  |
| value_as_number |  |  |  |
| value_as_concept_id |  |  |  |
| unit_concept_id |  |  |  |
| range_low |  |  |  |
| range_high |  |  |  |
| provider_id |  |  |  |
| visit_occurrence_id | hadm_id | CAST(hadm_id AS integer); labevents without hadm_id: the admission of the same person whose visit window [LEAST(edregtime, admittime), dischtime] contains charttime, the earliest such visit; none -> NULL (decision M-2) |  |
| visit_detail_id |  |  |  |
| measurement_source_value | icd_code | labevents: CAST(itemid AS text); billing codes: the code as recorded |  |
| measurement_source_concept_id | icd_code | labevents: 0 (a local item has no OMOP concept, decision M-5); billing codes: source_concept; not found -> 0 |  |
| unit_source_value |  |  |  |
| unit_source_concept_id |  |  |  |
| value_source_value |  |  |  |
| measurement_event_id |  |  |  |
| meas_event_field_concept_id |  |  |  |

### Reading from hcpcsevents

Spec config/mappings/mimic_iv_demo/measurement.yaml v1.0.0 (tested). Grain: one row per source row and standard target concept whose domain is Measurement, from labevents and (routed) diagnoses_icd, procedures_icd and hcpcsevents; labevents rows whose item has no target stay here with measurement_concept_id = 0

![](md_files/image24.png)

| Destination Field | Source field | Logic | Comment field |
| --- | --- | --- | --- |
| measurement_id |  |  |  |
| person_id | subject_id | CAST(subject_id AS integer) of the source row |  |
| measurement_concept_id | hcpcs_cd | labevents: target of the custom map custom_maps.lab_item for CAST(itemid AS text) (decision M-1); billing codes: standard_target as in their own spec; no target -> 0 |  |
| measurement_date |  |  |  |
| measurement_datetime |  |  |  |
| measurement_time |  |  |  |
| measurement_type_concept_id |  |  |  |
| operator_concept_id |  |  |  |
| value_as_number |  |  |  |
| value_as_concept_id |  |  |  |
| unit_concept_id |  |  |  |
| range_low |  |  |  |
| range_high |  |  |  |
| provider_id |  |  |  |
| visit_occurrence_id | hadm_id | CAST(hadm_id AS integer); labevents without hadm_id: the admission of the same person whose visit window [LEAST(edregtime, admittime), dischtime] contains charttime, the earliest such visit; none -> NULL (decision M-2) |  |
| visit_detail_id |  |  |  |
| measurement_source_value | hcpcs_cd | labevents: CAST(itemid AS text); billing codes: the code as recorded |  |
| measurement_source_concept_id | hcpcs_cd | labevents: 0 (a local item has no OMOP concept, decision M-5); billing codes: source_concept; not found -> 0 |  |
| unit_source_value |  |  |  |
| unit_source_concept_id |  |  |  |
| value_source_value |  |  |  |
| measurement_event_id |  |  |  |
| meas_event_field_concept_id |  |  |  |

### Reading from admissions

Spec config/mappings/mimic_iv_demo/measurement.yaml v1.0.0 (tested). Grain: one row per source row and standard target concept whose domain is Measurement, from labevents and (routed) diagnoses_icd, procedures_icd and hcpcsevents; labevents rows whose item has no target stay here with measurement_concept_id = 0

![](md_files/image25.png)

| Destination Field | Source field | Logic | Comment field |
| --- | --- | --- | --- |
| measurement_id |  |  |  |
| person_id |  |  |  |
| measurement_concept_id |  |  |  |
| measurement_date | admittime<br>edregtime | CAST(event_start AS date) (see derived)<br>CAST(event_start AS date) (see derived) |  |
| measurement_datetime | admittime<br>edregtime | event_start (see derived)<br>event_start (see derived) |  |
| measurement_time |  |  |  |
| measurement_type_concept_id |  |  |  |
| operator_concept_id |  |  |  |
| value_as_number |  |  |  |
| value_as_concept_id |  |  |  |
| unit_concept_id |  |  |  |
| range_low |  |  |  |
| range_high |  |  |  |
| provider_id |  |  |  |
| visit_occurrence_id | hadm_id<br>subject_id | CAST(hadm_id AS integer); labevents without hadm_id: the admission of the same person whose visit window [LEAST(edregtime, admittime), dischtime] contains charttime, the earliest such visit; none -> NULL (decision M-2)<br>CAST(hadm_id AS integer); labevents without hadm_id: the admission of the same person whose visit window [LEAST(edregtime, admittime), dischtime] contains charttime, the earliest such visit; none -> NULL (decision M-2) |  |
| visit_detail_id |  |  |  |
| measurement_source_value |  |  |  |
| measurement_source_concept_id |  |  |  |
| unit_source_value |  |  |  |
| unit_source_concept_id |  |  |  |
| value_source_value |  |  |  |
| measurement_event_id |  |  |  |
| meas_event_field_concept_id |  |  |  |

