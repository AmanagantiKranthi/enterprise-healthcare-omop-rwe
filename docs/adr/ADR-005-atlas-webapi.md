# ADR-005: OHDSI WebAPI and ATLAS on the project database

- Status: Accepted (2026-12-04)
- Decided by: Claude (AI assistant), under the project owner's blanket approval for Milestone 5; no item-by-item
  owner review recorded
- Author and implementer: Claude (AI assistant); roles per milestone in `docs/project_roles.md`

## Context

- Phase B needs ATLAS for cohort definitions (Type 2 diabetes) and the OHDSI characterization views. ATLAS is a
  browser application; WebAPI is its REST back end and runs the cohort SQL on the CDM.
- Checked on 2026-12-04 in the official repositories: Broadsea 3.5 (commit `01e89a0`, 2026-11-10) pins
  `ohdsi/webapi:2.15.2` and `ohdsi/atlas:2.15.0` "until we add Broadsea support for Atlas/WebAPI 3.0"; WebAPI
  `v3.0.1` exists, ATLAS has no 3.x tag. WebAPI 2.15.2 runs on Java 8 (Temurin) with PostgreSQL JDBC 42.3.10
  (SCRAM authentication supported) and supports `postgresql` as dialect; its results DDL creates tables only if
  they do not exist.
- The CDM (`cdm_mimic`), the vocabulary (`vocab`) and the Achilles/DQD results (`results`) already live in the
  project's PostgreSQL 16 container. Broadsea's default stack would add a second PostgreSQL (`broadsea-atlasdb`, with
  the Eunomia demo), Traefik on port 80, SOLR and HADES.

## Options

| Option | Result | Assessment |
| --- | --- | --- |
| A. Full Broadsea compose | Everything OHDSI ships, on port 80 | Second database and demo data to keep apart from ours; more containers and memory |
| B. Only the WebAPI and ATLAS images in this project's compose file, on the existing database | Two services; WebAPI's tables in schema `webapi` | Smallest change; same database, so WebAPI reads the CDM without copying it |
| C. WebAPI/ATLAS 3.x | Newest | ATLAS 3 not released; Broadsea does not support 3.0 yet |

## Decision

Option B with the Broadsea-pinned versions (WebAPI 2.15.2, ATLAS 2.15.0), pinned by digest like every other image
(`scripts/image_pins.py`).

- WebAPI connects as role `ohdsi_webapi`, not the superuser: owner of schemas `webapi` (Flyway migrations) and
  `webapi_temp`; SELECT on `cdm_mimic` and `vocab`; SELECT and CREATE in `results`, so it owns the cohort tables it
  creates there but cannot change or drop the Achilles and DQD tables. Default privileges keep tables that Achilles
  re-creates readable. Its login is in the git-ignored `.env.webapi` (random password, `scripts/init_webapi_env.py`).
- Source `MIMIC` with four daimons: CDM `cdm_mimic`, Vocabulary `vocab`, Results `results`, Temp `webapi_temp`.
- Local only, one origin: ATLAS on `127.0.0.1:18081` (ports 80 and 8080 are often used by other local tools), and
  ATLAS' nginx serves WebAPI under `/WebAPI/` (`docker/atlas/nginx-default.conf`), as Broadsea does with Traefik.
  WebAPI's own port is not published. WebAPI security provider `DisabledSecurity`.
  (First version, 2026-12-04, `104d7c3`: WebAPI on its own port 18080 with CORS; the browser pane used for the
  checks blocked the cross-port requests with `net::ERR_BLOCKED_BY_CLIENT`, and one origin removes CORS altogether.
  After `3aa5fff`, ATLAS loads source MIMIC in that browser pane; the first page load after the restart still showed
  "Unable to connect" and a reload fixed it, so the first failure may also have come from the pane, not only from
  CORS. One origin is kept because it is Broadsea's layout and needs no CORS.)
- `results.achilles_result_concept_count` (ATLAS record counts) is rebuilt from the Achilles results with WebAPI's
  own DDL after every Achilles run (`scripts/setup_webapi.py counts`).

## Consequences

- No authentication: acceptable only because both ports are bound to 127.0.0.1 on a single-user machine with
  open demo data. Any shared or cloud deployment needs `AtlasRegularSecurity` with a real identity provider
  (Phase D/E security work), TLS and encrypted source credentials (`jasypt`).
- The source credentials are stored by WebAPI in `webapi.source` in clear text (jasypt disabled), readable by the
  database owner and `ohdsi_webapi`; they are the same login as `.env.webapi`, which can read but not change the CDM.
- Moving to WebAPI/ATLAS 3.x later is a separate decision once Broadsea supports it.
- The image `ohdsi/webapi:2.15.2` reports version `2.15.1` (`/WebAPI/info`: artifact `WebAPI 2.15.1-SNAPSHOT`, branch
  `2.15.2`, commit `4ba4a0a7`): the release tag's `pom.xml` still says `2.15.1-SNAPSHOT`. The digest pin identifies
  the image; the evidence records both.
