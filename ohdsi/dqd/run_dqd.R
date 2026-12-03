# DataQualityDashboard (OHDSI) on an OMOP CDM: conformance, completeness and plausibility checks.
#
# Usage (repository root):
#   docker compose -f docker/compose.yaml --profile hades run --rm hades Rscript ohdsi/dqd/run_dqd.R
#   ... Rscript ohdsi/dqd/run_dqd.R --cdm cdm_mimic --results results --vocab vocab
#
# Output: data/quality/<cdm>/dqd/dqd_results.json (git-ignored; holds row counts per check and the check SQL) and
# the table <results>.dqdashboard_results. Committed evidence (counts only, small counts masked):
#   python3.11 -m omop_lakehouse.quality.dqd_report --cdm cdm_mimic

source("ohdsi/common.R")

args <- parse_args(list(cdm = "cdm_mimic", results = "results", vocab = "vocab"))
cdm <- check_identifier(args$cdm)
results <- check_identifier(args$results)
vocab <- check_identifier(args$vocab)
versions <- check_versions(c("DatabaseConnector", "DataQualityDashboard"))
details <- connection_details()
source_name <- query_value(details, sprintf("SELECT cdm_source_name FROM %s.cdm_source", cdm))
out <- enter_output_folder("data", "quality", cdm, "dqd")
unlink(file.path(out, "errors"), recursive = TRUE)                                   # error reports of this run only

started <- utc_now()
res <- DataQualityDashboard::executeDqChecks(
  connectionDetails = details, cdmDatabaseSchema = cdm, resultsDatabaseSchema = results, vocabDatabaseSchema = vocab,
  cdmSourceName = source_name, cdmVersion = "5.4", numThreads = 1, outputFolder = out,
  outputFile = "dqd_results.json", writeToTable = TRUE, verboseMode = FALSE,
  cohortDatabaseSchema = cdm   # the CDM DDL creates COHORT and COHORT_DEFINITION in the CDM schema
)
o <- res$Overview
summary <- list(
  tool = "DataQualityDashboard", versions = versions, r = R.version.string, cdm_schema = cdm, results_schema = results,
  vocab_schema = vocab, source_name = source_name, started_at = started, seconds = round(res$executionTimeSeconds),
  output = file.path("data", "quality", cdm, "dqd", "dqd_results.json"), overview = o
)
write_summary(file.path(out, "run_summary.json"), summary)
cat(sprintf("\nDQD %s on %s: %d checks, %d passed, %d failed (%d over threshold, %d errors), %.2f%% passed, %d s\n",
            versions$DataQualityDashboard, cdm, o$countTotal, o$countPassed, o$countOverallFailed,
            o$countThresholdFailed, o$countErrorFailed, o$percentPassed, round(res$executionTimeSeconds)))
quit(status = if (o$countErrorFailed == 0) 0 else 1)
