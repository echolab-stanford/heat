# ===============================================================================
# UNIT TESTS FOR estimate_shocks() INPUT VALIDATION
# ===============================================================================
#
# Description:
#   Checks that invalid arguments are rejected early with a clear error, and
#   that valid boundary values are accepted. Covers the three places where
#   estimate_shocks() validates its inputs:
#     - validate_inputs(): conditions_list and the numeric/character parameters
#     - validate_estimate_shocks_inputs(): column names, dates, output paths,
#       start_date/stop_date for fixed/both, the hist_lags = 0 note
#     - prepare_climate_context(): product resolution, metadata columns
#
# Test Strategy:
#   - validate_inputs() and validate_estimate_shocks_inputs() are called
#     directly (no parquet processing).
#   - Checks that live further in are reached through estimate_shocks(); every
#     one of them stops before any shocks are computed, so these runs are fast.
#
# Author: Óscar García
# Last Updated: 2026-10-02
#
# ===============================================================================

library(testthat)

required_pkgs <- c("future", "future.callr", "future.apply", "callr")
if (!all(vapply(required_pkgs, requireNamespace, logical(1), quietly = TRUE))) {
  testthat::skip(paste(
    "Skipping input-validation tests: install the following packages first:",
    paste(required_pkgs, collapse = ", ")
  ))
}

library(heat)

parquet_path  <- normalizePath(testthat::test_path("fixtures", "data", "shocks", "synthetic_wide_daily.parquet"))
pol_dates     <- readRDS(testthat::test_path("fixtures", "data", "shocks", "polygon_dates.RDS"))

# Evaluate an expression while discarding its console output (cat()/print()),
# so the expected errors aren't buried in progress messages. Errors still
# propagate, so expect_error() sees them.
quietly <- function(expr) {
  value <- NULL
  utils::capture.output(value <- expr)
  invisible(value)
}

# ===============================================================================
# validate_inputs()
# ===============================================================================

valid_conditions <- list(data_path = parquet_path, geom_id = "poly_1",
                         trans_type = "polynomial", trans_var = "degree_1",
                         product_temp_res = "daily")

valid_validate_args <- list(
  pol_date_pairs = data.frame(geom_id = "poly_1", date = "2015-06-01"),
  conditions_list = valid_conditions,
  window = 30, start = 0, hist_lags = 5, align = "right",
  time_step_size = 30, prop_cores = 0.1, int_threshold = 0,
  window_spec = "dynamic", disjoint = FALSE, max_group_size = 5,
  keep_tails_threshold = 0.5, fixed_range_threshold = 0.7
)

# validate_inputs() with valid arguments, except for the overrides given.
call_validate <- function(...) {
  args <- valid_validate_args
  overrides <- list(...)
  for (n in names(overrides)) args[n] <- list(overrides[[n]])
  do.call(heat:::validate_inputs, args)
}

test_that("validate_inputs() accepts valid arguments, including boundary values", {
  expect_true(quietly(call_validate()))
  expect_true(quietly(call_validate(start = 0, hist_lags = 0)))
  expect_true(quietly(call_validate(time_step_size = 30)))      # == window
  expect_true(quietly(call_validate(prop_cores = 1)))
  expect_true(quietly(call_validate(prop_cores = 0)))            # 0 = sequential
  expect_true(quietly(call_validate(int_threshold = 1)))
  expect_true(quietly(call_validate(align = "left")))
  expect_true(quietly(call_validate(window_spec = "fixed")))
  expect_true(quietly(call_validate(window_spec = "both")))
  expect_true(quietly(call_validate(disjoint = TRUE)))
  expect_true(quietly(call_validate(max_group_size = -1)))     # no limit
  expect_true(quietly(call_validate(max_group_size = 1)))
  expect_true(quietly(call_validate(keep_tails_threshold = 0, fixed_range_threshold = 0)))
  expect_true(quietly(call_validate(keep_tails_threshold = 1, fixed_range_threshold = 1)))
})

test_that("validate_inputs() rejects a malformed conditions_list", {
  expect_error(quietly(call_validate(conditions_list = unlist(valid_conditions))),
               "conditions must be a list", fixed = TRUE)
  expect_error(quietly(call_validate(conditions_list = valid_conditions[names(valid_conditions) != "data_path"])),
               "conditions must contain 'data_path' element", fixed = TRUE)
  expect_error(quietly(call_validate(conditions_list = modifyList(valid_conditions, list(data_path = file.path(tempdir(), "no_such_file.parquet"))))),
               "Data path does not exist", fixed = TRUE)
  expect_error(quietly(call_validate(conditions_list = valid_conditions[names(valid_conditions) != "geom_id"])),
               "must be called geom_id", fixed = TRUE)
})

invalid_parameter_cases <- list(
  list(arg = "window",         values = list(0, -5, 2.5, "30"),       msg = "window must be a positive integer"),
  list(arg = "start",          values = list(-1, 1.5, "0"),           msg = "start must be a non-negative integer"),
  list(arg = "hist_lags",      values = list(-1, 2.5, "5"),           msg = "hist_lags must be a non-negative integer"),
  list(arg = "time_step_size", values = list(0, -7, 1.5, "7"),        msg = "time_step_size must be a positive integer"),
  list(arg = "time_step_size", values = list(31),                     msg = "time_step_size cannot be larger than window"),
  list(arg = "prop_cores",     values = list(-0.1, 1.5, "0.5"),       msg = "prop_cores must be between 0 and 1"),
  list(arg = "int_threshold",  values = list(-0.1, 1.1, "0.5"),       msg = "int_threshold must be between 0 and 1"),
  list(arg = "align",          values = list("center", "up"),         msg = "align must be 'left' or 'right'"),
  list(arg = "window_spec",    values = list("dinamic", "Dynamic", c("dynamic", "fixed"), NA_character_, 1),
       msg = "window_spec must be one of 'dynamic', 'fixed' or 'both'"),
  list(arg = "disjoint",       values = list("yes", "TRUE", NA, c(TRUE, FALSE), 1),
       msg = "disjoint must be TRUE or FALSE"),
  list(arg = "max_group_size", values = list(0, -3, 2.5, "5", NA_real_, c(5, 10)),
       msg = "max_group_size must be -1 (no limit) or a positive integer"),
  list(arg = "keep_tails_threshold",  values = list(-0.1, 1.1, "0.5", NA_real_),
       msg = "keep_tails_threshold must be between 0 and 1"),
  list(arg = "fixed_range_threshold", values = list(-0.1, 1.1, "0.5", NA_real_),
       msg = "fixed_range_threshold must be between 0 and 1")
)

for (case in invalid_parameter_cases) {
  test_that(sprintf("validate_inputs() rejects invalid %s (%s)", case$arg, case$msg), {
    for (v in case$values) {
      args <- stats::setNames(list(v), case$arg)
      expect_error(quietly(do.call(call_validate, args)), case$msg, fixed = TRUE)
    }
  })
}

# ===============================================================================
# validate_estimate_shocks_inputs()
# ===============================================================================

# validate_estimate_shocks_inputs() with valid arguments, except for the
# overrides given.
call_validate_es <- function(...) {
  work_dir <- tempfile("shocks_validation_")
  args <- list(
    pol_date_pairs = pol_dates,
    conditions_list = modifyList(valid_conditions, list(geom_id = unique(pol_dates$polygon_id))),
    geom_id_col_df = "polygon_id", date_id_col_df = "date",
    window = 30, start = 0, hist_lags = 5, align = "right", time_step_size = 30,
    window_spec = "dynamic", int_threshold = 0, prop_cores = 0.1,
    output_path = file.path(work_dir, "output"), error_log_path = file.path(work_dir, "errors"),
    start_date = NULL, stop_date = NULL,
    disjoint = FALSE, max_group_size = 5,
    keep_tails_threshold = 0.5, fixed_range_threshold = 0.7
  )
  overrides <- list(...)
  for (n in names(overrides)) args[n] <- list(overrides[[n]])
  do.call(heat:::validate_estimate_shocks_inputs, args)
}

test_that("validate_estimate_shocks_inputs() renames to geom_id/date, adds pol_date_id, and keeps only conditions_list$geom_id", {
  res <- quietly(call_validate_es(conditions_list = modifyList(valid_conditions, list(geom_id = c("poly_1", "poly_2")))))
  expect_setequal(res$geom_id, c("poly_1", "poly_2"))
  expect_false("polygon_id" %in% names(res))
  expect_true(all(c("geom_id", "date", "pol_date_id") %in% names(res)))
  expect_equal(res$pol_date_id[res$geom_id == "poly_1"], "poly_1_2015_06_01")
})

test_that("validate_estimate_shocks_inputs() rejects missing columns and unparseable dates", {
  expect_error(quietly(call_validate_es(geom_id_col_df = "wrong_col")),
               "Column wrong_col not found in pol_date_pairs", fixed = TRUE)
  expect_error(quietly(call_validate_es(date_id_col_df = "wrong_col")),
               "Column wrong_col not found in pol_date_pairs", fixed = TRUE)
  expect_error(quietly(call_validate_es(pol_date_pairs = data.frame(polygon_id = "poly_1", date = "not-a-date"))),
               "Invalid date format", fixed = TRUE)
})

test_that("validate_estimate_shocks_inputs() requires output and error-log paths", {
  expect_error(quietly(call_validate_es(output_path = NULL)),
               "Please provide an output", fixed = TRUE)
  expect_error(quietly(call_validate_es(error_log_path = NULL)),
               "Please provide an output", fixed = TRUE)
})

test_that("validate_estimate_shocks_inputs() requires start_date and stop_date for fixed and both", {
  for (spec in c("fixed", "both")) {
    expect_error(quietly(call_validate_es(window_spec = spec)),
                 "Provide a start date and stop date", fixed = TRUE)
    expect_error(quietly(call_validate_es(window_spec = spec, start_date = "2000-01-01")),
                 "Provide a start date and stop date", fixed = TRUE)
  }
  # dynamic needs neither
  expect_s3_class(quietly(call_validate_es(window_spec = "dynamic")), "data.frame")
})

test_that("validate_estimate_shocks_inputs() requires real, ordered YYYY-MM-DD start_date/stop_date for fixed and both", {
  for (spec in c("fixed", "both")) {
    bad_dates <- list("2000/01/01", "01-01-2000", "2000-02-30", c("2000-01-01", "2001-01-01"), NA_character_)
    for (bd in bad_dates) {
      expect_error(quietly(call_validate_es(window_spec = spec, start_date = bd, stop_date = "2015-12-31")),
                   "start_date must be a single date in YYYY-MM-DD format", fixed = TRUE)
      expect_error(quietly(call_validate_es(window_spec = spec, start_date = "2000-01-01", stop_date = bd)),
                   "stop_date must be a single date in YYYY-MM-DD format", fixed = TRUE)
    }
    expect_error(quietly(call_validate_es(window_spec = spec, start_date = "2015-12-31", stop_date = "2000-01-01")),
                 "start_date must be on or before stop_date", fixed = TRUE)
    # Equal dates and Date-class inputs are accepted
    expect_s3_class(quietly(call_validate_es(window_spec = spec, start_date = "2005-06-01", stop_date = "2005-06-01")), "data.frame")
    expect_s3_class(quietly(call_validate_es(window_spec = spec, start_date = as.Date("2000-01-01"), stop_date = as.Date("2015-12-31"))), "data.frame")
  }
  # dynamic ignores start_date/stop_date entirely, so malformed ones don't matter
  expect_s3_class(quietly(call_validate_es(window_spec = "dynamic", start_date = "2000/01/01", stop_date = "nonsense")), "data.frame")
})

test_that("validate_estimate_shocks_inputs() only accepts real YYYY-MM-DD dates in pol_date_pairs", {
  bad_cases <- list(
    "06/01/2015",                     # used to parse silently as year 0006 via as.Date()'s "%Y/%m/%d" guess
    "2015-02-30",                     # not a real date
    c("2015-06-01", "2015-13-01"),    # one bad value after a good one (used to become NA silently)
    c("2015-06-01", NA)
  )
  for (dates in bad_cases) {
    pd <- data.frame(polygon_id = paste0("poly_", seq_along(dates)), date = dates, stringsAsFactors = FALSE)
    expect_error(quietly(call_validate_es(pol_date_pairs = pd)), "Invalid date format", fixed = TRUE)
  }
  # The error names the offending value(s)
  pd <- data.frame(polygon_id = c("poly_1", "poly_2"), date = c("2015-06-01", "2015-02-30"))
  expect_error(quietly(call_validate_es(pol_date_pairs = pd)), "2015-02-30", fixed = TRUE)

  # A Date-class column is accepted
  pd_date <- data.frame(polygon_id = "poly_1", date = as.Date("2015-06-01"))
  expect_s3_class(quietly(call_validate_es(pol_date_pairs = pd_date)), "data.frame")
})

test_that("validate_estimate_shocks_inputs() stops when no polygon matches conditions_list$geom_id, and reports partial matches", {
  no_match <- modifyList(valid_conditions, list(geom_id = c("not_a_polygon")))
  expect_error(quietly(call_validate_es(conditions_list = no_match)),
               "None of the polygons in pol_date_pairs are listed in conditions_list$geom_id", fixed = TRUE)

  # 22 of the 24 fixture polygons are not listed -> message with the count
  two <- modifyList(valid_conditions, list(geom_id = c("poly_1", "poly_2")))
  expect_output(call_validate_es(conditions_list = two),
                "22 polygon(s) in pol_date_pairs are not in conditions_list$geom_id", fixed = TRUE)

  # A few unlisted polygons are also named
  most <- modifyList(valid_conditions, list(geom_id = setdiff(unique(pol_dates$polygon_id), c("poly_1", "poly_2"))))
  expect_output(call_validate_es(conditions_list = most), "poly_1, poly_2", fixed = TRUE)
})

test_that("validate_estimate_shocks_inputs() prints the hist_lags = 0 note for fixed and both", {
  expect_output(call_validate_es(window_spec = "fixed", hist_lags = 0,
                                 start_date = "2000-01-01", stop_date = "2015-12-31"),
                "hist_lags = 0 has no effect on the fixed historic baseline", fixed = TRUE)
  expect_output(call_validate_es(window_spec = "both", hist_lags = 0,
                                 start_date = "2000-01-01", stop_date = "2015-12-31"),
                "the DYNAMIC half will return NA", fixed = TRUE)
})

# ===============================================================================
# Checks reached through estimate_shocks() (prepare_climate_context())
# ===============================================================================

# estimate_shocks() with valid arguments, except for the overrides given.
call_estimate_shocks <- function(...) {
  work_dir <- tempfile("shocks_validation_es_")
  args <- list(
    pol_date_pairs = pol_dates,
    conditions_list = modifyList(valid_conditions, list(geom_id = unique(pol_dates$polygon_id))),
    geom_id_col_parquet = "geom_id", geom_id_col_df = "polygon_id", date_id_col_df = "date",
    window = 30, start = 0, hist_lags = 5, align = "right", time_step_size = 30,
    window_spec = "dynamic", disjoint = FALSE, int_threshold = 0, prop_cores = 0.1,
    max_group_size = 5, query = "shocks_validation",
    output_path = file.path(work_dir, "output"), error_log_path = file.path(work_dir, "errors")
  )
  overrides <- list(...)
  for (n in names(overrides)) args[n] <- list(overrides[[n]])
  on.exit(unlink(work_dir, recursive = TRUE), add = TRUE)
  do.call(estimate_shocks, args)
}

test_that("estimate_shocks() rejects a missing or unsupported product_temp_res", {
  no_res <- modifyList(valid_conditions, list(geom_id = unique(pol_dates$polygon_id)))
  no_res$product_temp_res <- NULL
  expect_error(quietly(call_estimate_shocks(conditions_list = no_res)),
               "product_temp_res must be specified", fixed = TRUE)

  weekly <- modifyList(no_res, list(product_temp_res = "weekly"))
  expect_error(quietly(call_estimate_shocks(conditions_list = weekly)),
               "product_temp_res must be specified", fixed = TRUE)
})

test_that("estimate_shocks() rejects a product_temp_res that doesn't match the parquet's date columns", {
  monthly <- modifyList(valid_conditions, list(geom_id = unique(pol_dates$polygon_id),
                                               product_temp_res = "monthly"))
  expect_error(quietly(call_estimate_shocks(conditions_list = monthly)),
               "The resolution in the parquet file is different", fixed = TRUE)
})

test_that("estimate_shocks() rejects metadata columns that aren't in the parquet", {
  expect_error(quietly(call_estimate_shocks(met_cols = c("trans_type", "not_a_column"))),
               "These metadata columns are not in the parquet file", fixed = TRUE)
})
