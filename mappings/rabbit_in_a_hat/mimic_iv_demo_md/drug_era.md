## Table name: drug_era

### Reading from prescriptions

Spec config/mappings/mimic_iv_demo/drug_era.yaml v1.0.0 (tested). Grain: one row per person, ingredient and span of exposures to drugs containing that ingredient in which no gap between exposures exceeds 30 days

![](md_files/image34.png)

| Destination Field | Source field | Logic | Comment field |
| --- | --- | --- | --- |
| drug_era_id |  |  |  |
| person_id | subject_id | drug_exposure.person_id |  |
| drug_concept_id | ndc<br>drug | ingredient of the exposure's drug_concept_id (vocabulary snapshot drug_ingredient, see derived)<br>ingredient of the exposure's drug_concept_id (vocabulary snapshot drug_ingredient, see derived) |  |
| drug_era_start_date | starttime | MIN(drug_exposure_start_date) of the era |  |
| drug_era_end_date | stoptime | MAX(end) of the era's sub-exposures (see derived) |  |
| drug_exposure_count |  |  |  |
| gap_days |  |  |  |

