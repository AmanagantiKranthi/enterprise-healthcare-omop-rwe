## Table name: observation_period

### Reading from admissions

Spec config/mappings/mimic_iv_demo/observation_period.yaml v1.0.0 (tested). Grain: one row per person with at least one event in the CDM tables written by this ETL (in the demo: every patients.subject_id has admissions)

![](md_files/image3.png)

| Destination Field | Source field | Logic | Comment field |
| --- | --- | --- | --- |
| observation_period_id | subject_id | person_id (decision O-2) |  |
| person_id | subject_id | CAST(admissions.subject_id AS integer) (= person.person_id) |  |
| observation_period_start_date | admittime<br>edregtime | MIN(event_start_date) over the person's events (see derived)<br>MIN(event_start_date) over the person's events (see derived) |  |
| observation_period_end_date | dischtime | MAX(event_end_date) over the person's events (see derived) |  |
| period_type_concept_id |  |  |  |

