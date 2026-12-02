# ADR-001: Target OMOP CDM v5.4

- Status: Accepted (2026-12-02)
- Deciders: project owner

## Context

OMOP CDM v5.5 is released, but tool support differs (inspected 2026-12-02):

| Component | 5.3 | 5.4 | 5.5 |
| --- | --- | --- | --- |
| CommonDataModel DDL (PostgreSQL, Redshift, Spark) | Yes | Yes | Yes |
| Achilles 1.8 (README) | Yes | Yes | Not listed |
| DataQualityDashboard 2.9.1 | Yes | Yes | Thresholds present, untested |
| ETL-Synthea 2.1 | Yes | Yes | No |
| ATLAS / WebAPI 2.x | Yes | Works (new 5.4 tables unused) | No statement found |

## Decision

Build every CDM schema on **v5.4**, using PostgreSQL DDL locally and Redshift DDL on AWS, both
generated from OHDSI/CommonDataModel and pinned to an inspected commit.

## Consequences

- Logic ported from the OHDSI MIMIC ETL (CDM 5.3.1) must apply the 5.3 → 5.4 field renames,
  e.g. `admitting_source_*` → `admitted_from_*`, `discharge_to_*` → `discharged_to_*`.
- The CDM version is a configuration value so a later move to 5.5 stays possible.
