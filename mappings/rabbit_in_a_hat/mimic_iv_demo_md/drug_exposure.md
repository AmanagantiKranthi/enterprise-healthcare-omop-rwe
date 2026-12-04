## Table name: drug_exposure

### Reading from prescriptions

Spec config/mappings/mimic_iv_demo/drug_exposure.yaml v1.0.0 (tested). Grain: one row per prescriptions row and standard target whose domain is Drug, plus routed rows from procedures_icd, diagnoses_icd and hcpcsevents (decision EV-2); prescriptions rows without any target stay here with drug_concept_id = 0

![](md_files/image11.png)

| Destination Field | Source field | Logic | Comment field |
| --- | --- | --- | --- |
| drug_exposure_id | pharmacy_id<br>drug_type<br>drug | ROW_NUMBER() OVER (ORDER BY source rank, key 1, key 2, key 3, drug_concept_id) (decision EV-1)<br>ROW_NUMBER() OVER (ORDER BY source rank, key 1, key 2, key 3, drug_concept_id) (decision EV-1)<br>ROW_NUMBER() OVER (ORDER BY source rank, key 1, key 2, key 3, drug_concept_id) (decision EV-1) |  |
| person_id | subject_id | CAST(subject_id AS integer) of the source row |  |
| drug_concept_id | ndc<br>drug<br>prod_strength | prescriptions: the NDC's standard targets ('Maps to'); an NDC without a standard target (or no NDC) -> the target of custom_maps.drug_label for drug_label (see derived); else 0 (decision DR-1). Routed rows: their standard target<br>prescriptions: the NDC's standard targets ('Maps to'); an NDC without a standard target (or no NDC) -> the target of custom_maps.drug_label for drug_label (see derived); else 0 (decision DR-1). Routed rows: their standard target<br>prescriptions: the NDC's standard targets ('Maps to'); an NDC without a standard target (or no NDC) -> the target of custom_maps.drug_label for drug_label (see derived); else 0 (decision DR-1). Routed rows: their standard target |  |
| drug_exposure_start_date | starttime | CAST(event_start AS date) |  |
| drug_exposure_start_datetime | starttime | event_start (see derived) |  |
| drug_exposure_end_date | starttime<br>stoptime | CAST(event_end AS date)<br>CAST(event_end AS date) |  |
| drug_exposure_end_datetime | starttime<br>stoptime | event_end (see derived)<br>event_end (see derived) |  |
| verbatim_end_date |  |  |  |
| drug_type_concept_id |  |  |  |
| stop_reason |  |  |  |
| refills |  |  |  |
| quantity | form_val_disp | prescriptions.form_val_disp when it is a plain number (^[0-9]+([.][0-9]+)?$), else NULL (decision DR-3) |  |
| days_supply |  |  |  |
| sig |  |  |  |
| route_concept_id | route | prescriptions: route empty -> NULL; else target of custom_maps.route; else 0. Routed rows: NULL |  |
| lot_number |  |  |  |
| provider_id |  |  |  |
| visit_occurrence_id | hadm_id | CAST(hadm_id AS integer) of the source row |  |
| visit_detail_id |  |  |  |
| drug_source_value | ndc<br>drug<br>prod_strength | prescriptions: the NDC when recorded, else LEFT(drug_label, 50) (decision DR-4); routed rows: the code as recorded<br>prescriptions: the NDC when recorded, else LEFT(drug_label, 50) (decision DR-4); routed rows: the code as recorded<br>prescriptions: the NDC when recorded, else LEFT(drug_label, 50) (decision DR-4); routed rows: the code as recorded |  |
| drug_source_concept_id | ndc | prescriptions: the NDC concept, not found -> 0; routed rows: source_concept, not found -> 0 |  |
| route_source_value | route | NULLIF(TRIM(prescriptions.route), '') |  |
| dose_unit_source_value | form_unit_disp | NULLIF(TRIM(prescriptions.form_unit_disp), '') (unit of quantity) |  |

### Reading from procedures_icd

Spec config/mappings/mimic_iv_demo/drug_exposure.yaml v1.0.0 (tested). Grain: one row per prescriptions row and standard target whose domain is Drug, plus routed rows from procedures_icd, diagnoses_icd and hcpcsevents (decision EV-2); prescriptions rows without any target stay here with drug_concept_id = 0

![](md_files/image12.png)

| Destination Field | Source field | Logic | Comment field |
| --- | --- | --- | --- |
| drug_exposure_id | hadm_id | ROW_NUMBER() OVER (ORDER BY source rank, key 1, key 2, key 3, drug_concept_id) (decision EV-1) |  |
| person_id | subject_id | CAST(subject_id AS integer) of the source row |  |
| drug_concept_id | icd_code | prescriptions: the NDC's standard targets ('Maps to'); an NDC without a standard target (or no NDC) -> the target of custom_maps.drug_label for drug_label (see derived); else 0 (decision DR-1). Routed rows: their standard target |  |
| drug_exposure_start_date | chartdate | CAST(event_start AS date) |  |
| drug_exposure_start_datetime | chartdate | event_start (see derived) |  |
| drug_exposure_end_date | chartdate | CAST(event_end AS date) |  |
| drug_exposure_end_datetime | chartdate | event_end (see derived) |  |
| verbatim_end_date |  |  |  |
| drug_type_concept_id |  |  |  |
| stop_reason |  |  |  |
| refills |  |  |  |
| quantity |  |  |  |
| days_supply |  |  |  |
| sig |  |  |  |
| route_concept_id |  |  |  |
| lot_number |  |  |  |
| provider_id |  |  |  |
| visit_occurrence_id | hadm_id | CAST(hadm_id AS integer) of the source row |  |
| visit_detail_id |  |  |  |
| drug_source_value | icd_code | prescriptions: the NDC when recorded, else LEFT(drug_label, 50) (decision DR-4); routed rows: the code as recorded |  |
| drug_source_concept_id | icd_code | prescriptions: the NDC concept, not found -> 0; routed rows: source_concept, not found -> 0 |  |
| route_source_value |  |  |  |
| dose_unit_source_value |  |  |  |

### Reading from diagnoses_icd

Spec config/mappings/mimic_iv_demo/drug_exposure.yaml v1.0.0 (tested). Grain: one row per prescriptions row and standard target whose domain is Drug, plus routed rows from procedures_icd, diagnoses_icd and hcpcsevents (decision EV-2); prescriptions rows without any target stay here with drug_concept_id = 0

![](md_files/image13.png)

| Destination Field | Source field | Logic | Comment field |
| --- | --- | --- | --- |
| drug_exposure_id |  |  |  |
| person_id | subject_id | CAST(subject_id AS integer) of the source row |  |
| drug_concept_id | icd_code | prescriptions: the NDC's standard targets ('Maps to'); an NDC without a standard target (or no NDC) -> the target of custom_maps.drug_label for drug_label (see derived); else 0 (decision DR-1). Routed rows: their standard target |  |
| drug_exposure_start_date |  |  |  |
| drug_exposure_start_datetime |  |  |  |
| drug_exposure_end_date |  |  |  |
| drug_exposure_end_datetime |  |  |  |
| verbatim_end_date |  |  |  |
| drug_type_concept_id |  |  |  |
| stop_reason |  |  |  |
| refills |  |  |  |
| quantity |  |  |  |
| days_supply |  |  |  |
| sig |  |  |  |
| route_concept_id |  |  |  |
| lot_number |  |  |  |
| provider_id |  |  |  |
| visit_occurrence_id | hadm_id | CAST(hadm_id AS integer) of the source row |  |
| visit_detail_id |  |  |  |
| drug_source_value | icd_code | prescriptions: the NDC when recorded, else LEFT(drug_label, 50) (decision DR-4); routed rows: the code as recorded |  |
| drug_source_concept_id | icd_code | prescriptions: the NDC concept, not found -> 0; routed rows: source_concept, not found -> 0 |  |
| route_source_value |  |  |  |
| dose_unit_source_value |  |  |  |

### Reading from hcpcsevents

Spec config/mappings/mimic_iv_demo/drug_exposure.yaml v1.0.0 (tested). Grain: one row per prescriptions row and standard target whose domain is Drug, plus routed rows from procedures_icd, diagnoses_icd and hcpcsevents (decision EV-2); prescriptions rows without any target stay here with drug_concept_id = 0

![](md_files/image14.png)

| Destination Field | Source field | Logic | Comment field |
| --- | --- | --- | --- |
| drug_exposure_id |  |  |  |
| person_id | subject_id | CAST(subject_id AS integer) of the source row |  |
| drug_concept_id | hcpcs_cd | prescriptions: the NDC's standard targets ('Maps to'); an NDC without a standard target (or no NDC) -> the target of custom_maps.drug_label for drug_label (see derived); else 0 (decision DR-1). Routed rows: their standard target |  |
| drug_exposure_start_date |  |  |  |
| drug_exposure_start_datetime |  |  |  |
| drug_exposure_end_date |  |  |  |
| drug_exposure_end_datetime |  |  |  |
| verbatim_end_date |  |  |  |
| drug_type_concept_id |  |  |  |
| stop_reason |  |  |  |
| refills |  |  |  |
| quantity |  |  |  |
| days_supply |  |  |  |
| sig |  |  |  |
| route_concept_id |  |  |  |
| lot_number |  |  |  |
| provider_id |  |  |  |
| visit_occurrence_id | hadm_id | CAST(hadm_id AS integer) of the source row |  |
| visit_detail_id |  |  |  |
| drug_source_value | hcpcs_cd | prescriptions: the NDC when recorded, else LEFT(drug_label, 50) (decision DR-4); routed rows: the code as recorded |  |
| drug_source_concept_id | hcpcs_cd | prescriptions: the NDC concept, not found -> 0; routed rows: source_concept, not found -> 0 |  |
| route_source_value |  |  |  |
| dose_unit_source_value |  |  |  |

### Reading from pharmacy

Spec config/mappings/mimic_iv_demo/drug_exposure.yaml v1.0.0 (tested). Grain: one row per prescriptions row and standard target whose domain is Drug, plus routed rows from procedures_icd, diagnoses_icd and hcpcsevents (decision EV-2); prescriptions rows without any target stay here with drug_concept_id = 0

![](md_files/image15.png)

| Destination Field | Source field | Logic | Comment field |
| --- | --- | --- | --- |
| drug_exposure_id |  |  |  |
| person_id |  |  |  |
| drug_concept_id | medication | prescriptions: the NDC's standard targets ('Maps to'); an NDC without a standard target (or no NDC) -> the target of custom_maps.drug_label for drug_label (see derived); else 0 (decision DR-1). Routed rows: their standard target |  |
| drug_exposure_start_date |  |  |  |
| drug_exposure_start_datetime |  |  |  |
| drug_exposure_end_date |  |  |  |
| drug_exposure_end_datetime |  |  |  |
| verbatim_end_date |  |  |  |
| drug_type_concept_id |  |  |  |
| stop_reason |  |  |  |
| refills |  |  |  |
| quantity |  |  |  |
| days_supply |  |  |  |
| sig |  |  |  |
| route_concept_id |  |  |  |
| lot_number |  |  |  |
| provider_id |  |  |  |
| visit_occurrence_id |  |  |  |
| visit_detail_id |  |  |  |
| drug_source_value | medication | prescriptions: the NDC when recorded, else LEFT(drug_label, 50) (decision DR-4); routed rows: the code as recorded |  |
| drug_source_concept_id |  |  |  |
| route_source_value |  |  |  |
| dose_unit_source_value |  |  |  |

### Reading from admissions

Spec config/mappings/mimic_iv_demo/drug_exposure.yaml v1.0.0 (tested). Grain: one row per prescriptions row and standard target whose domain is Drug, plus routed rows from procedures_icd, diagnoses_icd and hcpcsevents (decision EV-2); prescriptions rows without any target stay here with drug_concept_id = 0

![](md_files/image16.png)

| Destination Field | Source field | Logic | Comment field |
| --- | --- | --- | --- |
| drug_exposure_id |  |  |  |
| person_id |  |  |  |
| drug_concept_id |  |  |  |
| drug_exposure_start_date | admittime<br>edregtime | CAST(event_start AS date)<br>CAST(event_start AS date) |  |
| drug_exposure_start_datetime | admittime<br>edregtime | event_start (see derived)<br>event_start (see derived) |  |
| drug_exposure_end_date | dischtime | CAST(event_end AS date) |  |
| drug_exposure_end_datetime | dischtime | event_end (see derived) |  |
| verbatim_end_date |  |  |  |
| drug_type_concept_id |  |  |  |
| stop_reason |  |  |  |
| refills |  |  |  |
| quantity |  |  |  |
| days_supply |  |  |  |
| sig |  |  |  |
| route_concept_id |  |  |  |
| lot_number |  |  |  |
| provider_id |  |  |  |
| visit_occurrence_id |  |  |  |
| visit_detail_id |  |  |  |
| drug_source_value |  |  |  |
| drug_source_concept_id |  |  |  |
| route_source_value |  |  |  |
| dose_unit_source_value |  |  |  |

