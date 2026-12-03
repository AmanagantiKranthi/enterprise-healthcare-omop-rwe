# Shared helpers for the OHDSI R tools run in the `hades` service (docker/compose.yaml, ohdsi/broadsea-hades).
# Database credentials come from the environment (.env through docker compose), never from files in Git, and are
# never printed. Every script checks that the package versions are those of the pinned HADES-wide release.

# docker/hades/Dockerfile: HADES-wide release 2025Q3 (ohdsi/broadsea-hades:1.19.0, R 4.4.1) + DataQualityDashboard 2.9.1
EXPECTED_VERSIONS <- c(DatabaseConnector = "7.0.0", Achilles = "1.7.2", DataQualityDashboard = "2.9.1")

parse_args <- function(defaults) {
  args <- commandArgs(trailingOnly = TRUE)
  values <- defaults
  i <- 1
  while (i <= length(args)) {
    key <- sub("^--", "", args[i])
    if (!startsWith(args[i], "--") || i == length(args) || !(key %in% names(defaults))) {
      stop("unknown or incomplete argument: ", args[i], call. = FALSE)
    }
    values[[key]] <- args[i + 1]
    i <- i + 2
  }
  values
}

check_identifier <- function(x) {
  if (!grepl("^[a-z_][a-z0-9_]*$", x)) stop("unsafe SQL identifier: ", x, call. = FALSE)
  x
}

check_versions <- function(packages) {
  found <- vapply(packages, function(p) as.character(utils::packageVersion(p)), character(1))
  expected <- EXPECTED_VERSIONS[packages]
  bad <- packages[found != expected]
  if (length(bad)) {
    stop("package versions differ from docker/hades/Dockerfile: ",
         paste(sprintf("%s %s (expected %s)", bad, found[bad], expected[bad]), collapse = ", "), call. = FALSE)
  }
  as.list(found)
}

connection_details <- function() {
  env <- Sys.getenv(c("POSTGRES_HOST", "POSTGRES_PORT", "POSTGRES_DB", "POSTGRES_USER", "POSTGRES_PASSWORD"))
  missing <- names(env)[env == ""]
  if (length(missing)) stop("missing environment variables: ", paste(missing, collapse = ", "), call. = FALSE)
  DatabaseConnector::createConnectionDetails(
    dbms = "postgresql",
    server = paste0(env[["POSTGRES_HOST"]], "/", env[["POSTGRES_DB"]]),
    port = as.integer(env[["POSTGRES_PORT"]]),
    user = env[["POSTGRES_USER"]],
    password = env[["POSTGRES_PASSWORD"]],
    pathToDriver = Sys.getenv("DATABASECONNECTOR_JAR_FOLDER")
  )
}

query_value <- function(details, sql) {
  conn <- DatabaseConnector::connect(details)
  on.exit(DatabaseConnector::disconnect(conn))
  DatabaseConnector::querySql(conn, sql)[1, 1]
}

utc_now <- function() format(Sys.time(), "%Y-%m-%dT%H:%M:%SZ", tz = "UTC")

write_summary <- function(path, summary) {
  dir.create(dirname(path), recursive = TRUE, showWarnings = FALSE)
  jsonlite::write_json(summary, path, auto_unbox = TRUE, pretty = TRUE, digits = NA)
}

# DatabaseConnector writes errorReportSql.txt into the working directory when a statement fails. Every script works
# inside its output folder (git-ignored) so such reports never land in the repository root.
enter_output_folder <- function(...) {
  out <- file.path(getwd(), ...)
  dir.create(out, recursive = TRUE, showWarnings = FALSE)
  setwd(out)
  out
}

# Error reports in a folder, split into expected ones and the rest. Expected: Achilles drops its result indexes before
# creating them, and on the first run there is no index to drop ("index ... does not exist" for a DROP INDEX).
error_reports <- function(folder) {
  files <- list.files(folder, pattern = "^errorReportSql.*[.]txt$", full.names = TRUE)
  benign <- vapply(files, function(f) {
    text <- paste(readLines(f, warn = FALSE), collapse = "\n")
    grepl("does not exist", text, fixed = TRUE) && grepl("\nSQL:\ndrop index ", text, ignore.case = TRUE)
  }, logical(1))
  list(expected = as.list(basename(files[benign])), unexpected = as.list(basename(files[!benign])))
}
