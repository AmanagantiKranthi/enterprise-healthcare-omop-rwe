# syntax=docker/dockerfile:1
# HADES runtime for Achilles and DataQualityDashboard (docker/compose.yaml, service `hades`).
#
# Base: the official OHDSI image ohdsi/broadsea-hades:1.19.0, built from the HADES-wide release 2025Q3
# (OHDSI/Hades hadesWideReleases/2025Q3/renv.lock: R 4.4.1, DatabaseConnector 7.0.0, Achilles 1.7.2,
# DataQualityDashboard 2.8.0). It is the newest tag on Docker Hub on 2026-12-03 (no image for 2026Q3 / 1.23.0 yet).
# Pinned by the digest Docker Hub lists for the tag (same digest as `latest` on that day).
#
# One change: DataQualityDashboard 2.8.0 -> 2.9.1, installed from the commit of the v2.9.1 tag (the release whose
# threshold files the Week 2 mapping-rate gate uses). Reason: DQD 2.8.1 "fixes schema references causing errors for
# users with cohort and/or vocabulary tables stored outside the CDM schema" (DQD NEWS.md), and this project keeps the
# vocabulary in schema `vocab`, outside `cdm_mimic`. DQD needs no compilation and all its dependencies are already in
# the image from the same renv.lock; dependencies = FALSE leaves every other package exactly as OHDSI built it.
FROM ohdsi/broadsea-hades:1.19.0@sha256:95ade14db0acc2dd25d46e82b937399598b547fcec109e7255b61ab6ecf6868e

ARG DQD_COMMIT=321dc449ce201e2dfd446595ff6d8c16fc78f4d1
RUN R -q -e "remotes::install_github('OHDSI/DataQualityDashboard', ref = '${DQD_COMMIT}', \
                                     dependencies = FALSE, upgrade = 'never', build_vignettes = FALSE)" \
 && R -q -e "library(DataQualityDashboard); \
             stopifnot(as.character(packageVersion('DataQualityDashboard')) == '2.9.1', \
                       identical(packageDescription('DataQualityDashboard')\$RemoteSha, '${DQD_COMMIT}'))"

LABEL org.opencontainers.image.title="omop-hades" \
      org.opencontainers.image.description="broadsea-hades 1.19.0 (HADES 2025Q3) + DQD 2.9.1" \
      org.opencontainers.image.licenses="Apache-2.0"
