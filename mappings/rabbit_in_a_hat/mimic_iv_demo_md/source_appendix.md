# Appendix: source tables

### Table: admissions

| Field | Type | Comment |
| --- | --- | --- |
| subject_id | text |  |
| hadm_id | text |  |
| admittime | text |  |
| dischtime | text |  |
| deathtime | text |  |
| admission_type | text |  |
| admit_provider_id | text |  |
| admission_location | text |  |
| discharge_location | text |  |
| insurance | text |  |
| language | text |  |
| marital_status | text |  |
| race | text |  |
| edregtime | text |  |
| edouttime | text |  |
| hospital_expire_flag | text |  |

### Table: caregiver

| Field | Type | Comment |
| --- | --- | --- |
| caregiver_id | text |  |

### Table: chartevents

| Field | Type | Comment |
| --- | --- | --- |
| subject_id | text |  |
| hadm_id | text |  |
| stay_id | text |  |
| caregiver_id | text |  |
| charttime | text |  |
| storetime | text |  |
| itemid | text |  |
| value | text |  |
| valuenum | text |  |
| valueuom | text |  |
| warning | text |  |

### Table: d_hcpcs

| Field | Type | Comment |
| --- | --- | --- |
| code | text |  |
| category | text |  |
| long_description | text |  |
| short_description | text |  |

### Table: d_icd_diagnoses

| Field | Type | Comment |
| --- | --- | --- |
| icd_code | text |  |
| icd_version | text |  |
| long_title | text |  |

### Table: d_icd_procedures

| Field | Type | Comment |
| --- | --- | --- |
| icd_code | text |  |
| icd_version | text |  |
| long_title | text |  |

### Table: d_items

| Field | Type | Comment |
| --- | --- | --- |
| itemid | text |  |
| label | text |  |
| abbreviation | text |  |
| linksto | text |  |
| category | text |  |
| unitname | text |  |
| param_type | text |  |
| lownormalvalue | text |  |
| highnormalvalue | text |  |

### Table: d_labitems

| Field | Type | Comment |
| --- | --- | --- |
| itemid | text |  |
| label | text |  |
| fluid | text |  |
| category | text |  |

### Table: datetimeevents

| Field | Type | Comment |
| --- | --- | --- |
| subject_id | text |  |
| hadm_id | text |  |
| stay_id | text |  |
| caregiver_id | text |  |
| charttime | text |  |
| storetime | text |  |
| itemid | text |  |
| value | text |  |
| valueuom | text |  |
| warning | text |  |

### Table: diagnoses_icd

| Field | Type | Comment |
| --- | --- | --- |
| subject_id | text |  |
| hadm_id | text |  |
| seq_num | text |  |
| icd_code | text |  |
| icd_version | text |  |

### Table: drgcodes

| Field | Type | Comment |
| --- | --- | --- |
| subject_id | text |  |
| hadm_id | text |  |
| drg_type | text |  |
| drg_code | text |  |
| description | text |  |
| drg_severity | text |  |
| drg_mortality | text |  |

### Table: emar

| Field | Type | Comment |
| --- | --- | --- |
| subject_id | text |  |
| hadm_id | text |  |
| emar_id | text |  |
| emar_seq | text |  |
| poe_id | text |  |
| pharmacy_id | text |  |
| enter_provider_id | text |  |
| charttime | text |  |
| medication | text |  |
| event_txt | text |  |
| scheduletime | text |  |
| storetime | text |  |

### Table: emar_detail

| Field | Type | Comment |
| --- | --- | --- |
| subject_id | text |  |
| emar_id | text |  |
| emar_seq | text |  |
| parent_field_ordinal | text |  |
| administration_type | text |  |
| pharmacy_id | text |  |
| barcode_type | text |  |
| reason_for_no_barcode | text |  |
| complete_dose_not_given | text |  |
| dose_due | text |  |
| dose_due_unit | text |  |
| dose_given | text |  |
| dose_given_unit | text |  |
| will_remainder_of_dose_be_given | text |  |
| product_amount_given | text |  |
| product_unit | text |  |
| product_code | text |  |
| product_description | text |  |
| product_description_other | text |  |
| prior_infusion_rate | text |  |
| infusion_rate | text |  |
| infusion_rate_adjustment | text |  |
| infusion_rate_adjustment_amount | text |  |
| infusion_rate_unit | text |  |
| route | text |  |
| infusion_complete | text |  |
| completion_interval | text |  |
| new_iv_bag_hung | text |  |
| continued_infusion_in_other_location | text |  |
| restart_interval | text |  |
| side | text |  |
| site | text |  |
| non_formulary_visual_verification | text |  |

### Table: hcpcsevents

| Field | Type | Comment |
| --- | --- | --- |
| subject_id | text |  |
| hadm_id | text |  |
| chartdate | text |  |
| hcpcs_cd | text |  |
| seq_num | text |  |
| short_description | text |  |

### Table: icustays

| Field | Type | Comment |
| --- | --- | --- |
| subject_id | text |  |
| hadm_id | text |  |
| stay_id | text |  |
| first_careunit | text |  |
| last_careunit | text |  |
| intime | text |  |
| outtime | text |  |
| los | text |  |

### Table: ingredientevents

| Field | Type | Comment |
| --- | --- | --- |
| subject_id | text |  |
| hadm_id | text |  |
| stay_id | text |  |
| caregiver_id | text |  |
| starttime | text |  |
| endtime | text |  |
| storetime | text |  |
| itemid | text |  |
| amount | text |  |
| amountuom | text |  |
| rate | text |  |
| rateuom | text |  |
| orderid | text |  |
| linkorderid | text |  |
| statusdescription | text |  |
| originalamount | text |  |
| originalrate | text |  |

### Table: inputevents

| Field | Type | Comment |
| --- | --- | --- |
| subject_id | text |  |
| hadm_id | text |  |
| stay_id | text |  |
| caregiver_id | text |  |
| starttime | text |  |
| endtime | text |  |
| storetime | text |  |
| itemid | text |  |
| amount | text |  |
| amountuom | text |  |
| rate | text |  |
| rateuom | text |  |
| orderid | text |  |
| linkorderid | text |  |
| ordercategoryname | text |  |
| secondaryordercategoryname | text |  |
| ordercomponenttypedescription | text |  |
| ordercategorydescription | text |  |
| patientweight | text |  |
| totalamount | text |  |
| totalamountuom | text |  |
| isopenbag | text |  |
| continueinnextdept | text |  |
| statusdescription | text |  |
| originalamount | text |  |
| originalrate | text |  |

### Table: labevents

| Field | Type | Comment |
| --- | --- | --- |
| labevent_id | text |  |
| subject_id | text |  |
| hadm_id | text |  |
| specimen_id | text |  |
| itemid | text |  |
| order_provider_id | text |  |
| charttime | text |  |
| storetime | text |  |
| value | text |  |
| valuenum | text |  |
| valueuom | text |  |
| ref_range_lower | text |  |
| ref_range_upper | text |  |
| flag | text |  |
| priority | text |  |
| comments | text |  |

### Table: microbiologyevents

| Field | Type | Comment |
| --- | --- | --- |
| microevent_id | text |  |
| subject_id | text |  |
| hadm_id | text |  |
| micro_specimen_id | text |  |
| order_provider_id | text |  |
| chartdate | text |  |
| charttime | text |  |
| spec_itemid | text |  |
| spec_type_desc | text |  |
| test_seq | text |  |
| storedate | text |  |
| storetime | text |  |
| test_itemid | text |  |
| test_name | text |  |
| org_itemid | text |  |
| org_name | text |  |
| isolate_num | text |  |
| quantity | text |  |
| ab_itemid | text |  |
| ab_name | text |  |
| dilution_text | text |  |
| dilution_comparison | text |  |
| dilution_value | text |  |
| interpretation | text |  |
| comments | text |  |

### Table: omr

| Field | Type | Comment |
| --- | --- | --- |
| subject_id | text |  |
| chartdate | text |  |
| seq_num | text |  |
| result_name | text |  |
| result_value | text |  |

### Table: outputevents

| Field | Type | Comment |
| --- | --- | --- |
| subject_id | text |  |
| hadm_id | text |  |
| stay_id | text |  |
| caregiver_id | text |  |
| charttime | text |  |
| storetime | text |  |
| itemid | text |  |
| value | text |  |
| valueuom | text |  |

### Table: patients

| Field | Type | Comment |
| --- | --- | --- |
| subject_id | text |  |
| gender | text |  |
| anchor_age | text |  |
| anchor_year | text |  |
| anchor_year_group | text |  |
| dod | text |  |

### Table: pharmacy

| Field | Type | Comment |
| --- | --- | --- |
| subject_id | text |  |
| hadm_id | text |  |
| pharmacy_id | text |  |
| poe_id | text |  |
| starttime | text |  |
| stoptime | text |  |
| medication | text |  |
| proc_type | text |  |
| status | text |  |
| entertime | text |  |
| verifiedtime | text |  |
| route | text |  |
| frequency | text |  |
| disp_sched | text |  |
| infusion_type | text |  |
| sliding_scale | text |  |
| lockout_interval | text |  |
| basal_rate | text |  |
| one_hr_max | text |  |
| doses_per_24_hrs | text |  |
| duration | text |  |
| duration_interval | text |  |
| expiration_value | text |  |
| expiration_unit | text |  |
| expirationdate | text |  |
| dispensation | text |  |
| fill_quantity | text |  |

### Table: poe

| Field | Type | Comment |
| --- | --- | --- |
| poe_id | text |  |
| poe_seq | text |  |
| subject_id | text |  |
| hadm_id | text |  |
| ordertime | text |  |
| order_type | text |  |
| order_subtype | text |  |
| transaction_type | text |  |
| discontinue_of_poe_id | text |  |
| discontinued_by_poe_id | text |  |
| order_provider_id | text |  |
| order_status | text |  |

### Table: poe_detail

| Field | Type | Comment |
| --- | --- | --- |
| poe_id | text |  |
| poe_seq | text |  |
| subject_id | text |  |
| field_name | text |  |
| field_value | text |  |

### Table: prescriptions

| Field | Type | Comment |
| --- | --- | --- |
| subject_id | text |  |
| hadm_id | text |  |
| pharmacy_id | text |  |
| poe_id | text |  |
| poe_seq | text |  |
| order_provider_id | text |  |
| starttime | text |  |
| stoptime | text |  |
| drug_type | text |  |
| drug | text |  |
| formulary_drug_cd | text |  |
| gsn | text |  |
| ndc | text |  |
| prod_strength | text |  |
| form_rx | text |  |
| dose_val_rx | text |  |
| dose_unit_rx | text |  |
| form_val_disp | text |  |
| form_unit_disp | text |  |
| doses_per_24_hrs | text |  |
| route | text |  |

### Table: procedureevents

| Field | Type | Comment |
| --- | --- | --- |
| subject_id | text |  |
| hadm_id | text |  |
| stay_id | text |  |
| caregiver_id | text |  |
| starttime | text |  |
| endtime | text |  |
| storetime | text |  |
| itemid | text |  |
| value | text |  |
| valueuom | text |  |
| location | text |  |
| locationcategory | text |  |
| orderid | text |  |
| linkorderid | text |  |
| ordercategoryname | text |  |
| ordercategorydescription | text |  |
| patientweight | text |  |
| isopenbag | text |  |
| continueinnextdept | text |  |
| statusdescription | text |  |
| originalamount | text |  |
| originalrate | text |  |

### Table: procedures_icd

| Field | Type | Comment |
| --- | --- | --- |
| subject_id | text |  |
| hadm_id | text |  |
| seq_num | text |  |
| chartdate | text |  |
| icd_code | text |  |
| icd_version | text |  |

### Table: provider

| Field | Type | Comment |
| --- | --- | --- |
| provider_id | text |  |

### Table: services

| Field | Type | Comment |
| --- | --- | --- |
| subject_id | text |  |
| hadm_id | text |  |
| transfertime | text |  |
| prev_service | text |  |
| curr_service | text |  |

### Table: transfers

| Field | Type | Comment |
| --- | --- | --- |
| subject_id | text |  |
| hadm_id | text |  |
| transfer_id | text |  |
| eventtype | text |  |
| careunit | text |  |
| intime | text |  |
| outtime | text |  |

