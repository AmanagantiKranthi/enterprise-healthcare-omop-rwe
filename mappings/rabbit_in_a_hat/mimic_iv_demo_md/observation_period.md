## Table name: observation_period

### Reading from admissions

Spec config/mappings/mimic_iv_demo/observation_period.yaml v1.1.0 (tested). Grain: one row per person with at least one event in the CDM event tables written by this ETL (in the demo: every patients.subject_id has admissions)

![](md_files/image3.png)

| Destination Field | Source field | Logic | Comment field |
| --- | --- | --- | --- |
| observation_period_id | subject_id | person_id (decision O-2) |  |
| person_id | subject_id | CAST(admissions.subject_id AS integer) (= person.person_id) |  |
| observation_period_start_date | admittime<br>edregtime | MIN(event_start_date) over the person's events (see derived)<br>MIN(event_start_date) over the person's events (see derived) |  |
| observation_period_end_date | dischtime | MAX(event_end_date) over the person's events (see derived) |  |
| period_type_concept_id |  |  |  |

### Reading from labevents

Spec config/mappings/mimic_iv_demo/observation_period.yaml v1.1.0 (tested). Grain: one row per person with at least one event in the CDM event tables written by this ETL (in the demo: every patients.subject_id has admissions)

![](md_files/image4.png)

| Destination Field | Source field | Logic | Comment field |
| --- | --- | --- | --- |
| observation_period_id |  |  |  |
| person_id |  |  |  |
| observation_period_start_date | charttime | MIN(event_start_date) over the person's events (see derived) |  |
| observation_period_end_date | charttime | MAX(event_end_date) over the person's events (see derived) |  |
| period_type_concept_id |  |  |  |

### Reading from prescriptions

Spec config/mappings/mimic_iv_demo/observation_period.yaml v1.1.0 (tested). Grain: one row per person with at least one event in the CDM event tables written by this ETL (in the demo: every patients.subject_id has admissions)

![](md_files/image5.png)

| Destination Field | Source field | Logic | Comment field |
| --- | --- | --- | --- |
| observation_period_id |  |  |  |
| person_id |  |  |  |
| observation_period_start_date | starttime | MIN(event_start_date) over the person's events (see derived) |  |
| observation_period_end_date | starttime<br>stoptime | MAX(event_end_date) over the person's events (see derived)<br>MAX(event_end_date) over the person's events (see derived) |  |
| period_type_concept_id |  |  |  |

### Reading from procedures_icd

Spec config/mappings/mimic_iv_demo/observation_period.yaml v1.1.0 (tested). Grain: one row per person with at least one event in the CDM event tables written by this ETL (in the demo: every patients.subject_id has admissions)

![](md_files/image6.png)

| Destination Field | Source field | Logic | Comment field |
| --- | --- | --- | --- |
| observation_period_id |  |  |  |
| person_id |  |  |  |
| observation_period_start_date | chartdate | MIN(event_start_date) over the person's events (see derived) |  |
| observation_period_end_date | chartdate | MAX(event_end_date) over the person's events (see derived) |  |
| period_type_concept_id |  |  |  |

### Reading from hcpcsevents

Spec config/mappings/mimic_iv_demo/observation_period.yaml v1.1.0 (tested). Grain: one row per person with at least one event in the CDM event tables written by this ETL (in the demo: every patients.subject_id has admissions)

![](md_files/image7.png)

| Destination Field | Source field | Logic | Comment field |
| --- | --- | --- | --- |
| observation_period_id |  |  |  |
| person_id |  |  |  |
| observation_period_start_date | chartdate | MIN(event_start_date) over the person's events (see derived) |  |
| observation_period_end_date | chartdate | MAX(event_end_date) over the person's events (see derived) |  |
| period_type_concept_id |  |  |  |

