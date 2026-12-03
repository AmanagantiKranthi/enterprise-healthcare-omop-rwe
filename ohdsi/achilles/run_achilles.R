# Achilles (OHDSI) on an OMOP CDM: descriptive statistics in the results schema, used by ATLAS Data Sources.
#
# Usage (repository root):
#   docker compose -f docker/compose.yaml --profile hades run --rm hades Rscript ohdsi/achilles/run_achilles.R
#   ... Rscript ohdsi/achilles/run_achilles.R --cdm cdm_mimic --results results --vocab vocab
#
# Privacy: smallCellCount = 5 (Achilles leaves counts below 5 out of its results); the summary checks that no
# result row below that count remains. Results stay in PostgreSQL and data/quality/<cdm>/achilles/ (git-ignored);
# the committed evidence holds counts only (python3.11 -m omop_lakehouse.quality.dqd_report).

source("ohdsi/common.R")

args <- parse_args(list(cdm = "cdm_mimic", results = "results", vocab = "vocab", small_cell_count = "5"))
cdm <- check_identifier(args$cdm)
results <- check_identifier(args$results)
vocab <- check_identifier(args$vocab)
small <- as.integer(args$small_cell_count)
versions <- check_versions(c("DatabaseConnector", "Achilles"))
details <- connection_details()
source_name <- query_value(details, sprintf("SELECT cdm_source_name FROM %s.cdm_source", cdm))
out <- enter_output_folder("data", "quality", cdm, "achilles")
unlink(list.files(out, pattern = "^errorReportSql.*[.]txt$", full.names = TRUE))   # reports of this run only

started <- utc_now()
t0 <- Sys.time()
Achilles::achilles(
  connectionDetails = details, cdmDatabaseSchema = cdm, resultsDatabaseSchema = results, vocabDatabaseSchema = vocab,
  sourceName = source_name, cdmVersion = "5.4", createTable = TRUE, smallCellCount = small, createIndices = TRUE,
  numThreads = 1, outputFolder = out, verboseMode = FALSE, defaultAnalysesOnly = TRUE
)
seconds <- round(as.numeric(difftime(Sys.time(), t0, units = "secs")))

count <- function(sql) as.numeric(query_value(details, gsub("@results", results, sql, fixed = TRUE)))
below <- function(table) {
  sprintf("SELECT count(*) FROM @results.%s WHERE count_value > 0 AND count_value < %d", table, small)
}
summary <- list(
  tool = "Achilles", versions = versions, r = R.version.string, cdm_schema = cdm, results_schema = results,
  vocab_schema = vocab, source_name = source_name, started_at = started, seconds = seconds, small_cell_count = small,
  analyses = count(paste("SELECT count(*) FROM (SELECT analysis_id FROM @results.achilles_results UNION",
                         "SELECT analysis_id FROM @results.achilles_results_dist) a")),
  result_rows = count("SELECT count(*) FROM @results.achilles_results"),
  dist_rows = count("SELECT count(*) FROM @results.achilles_results_dist"),
  rows_below_small_cell_count = count(below("achilles_results")) + count(below("achilles_results_dist")),
  error_reports = error_reports(out)
)
write_summary(file.path(out, "summary.json"), summary)
unexpected <- length(summary$error_reports$unexpected)
ok <- summary$result_rows > 0 && summary$rows_below_small_cell_count == 0 && unexpected == 0
cat(sprintf(paste("\n%s: Achilles %s on %s -> %s: %d analyses, %d result rows, %d distribution rows,",
                  "%d rows below %d, %d unexpected error reports (%d expected), %d s\n"),
            if (ok) "PASS" else "FAIL", versions$Achilles, cdm, results, summary$analyses, summary$result_rows,
            summary$dist_rows, summary$rows_below_small_cell_count, small, unexpected,
            length(summary$error_reports$expected), seconds))
quit(status = if (ok) 0 else 1)
