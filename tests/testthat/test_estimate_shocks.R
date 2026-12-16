# ===============================================================================
# UNIT TEST FOR SHOCK ESTIMATION FUNCTIONALITY
# ===============================================================================
#
# Description:
#   This script tests the shock estimation function, estimate_shocks().
#   It checks that the function correctly computes contemporaneous and historic
#   means, standard deviations and their respective shocks for dynamic and fixed
#   window schemes. It also checks that the function correctly identifies, logs,
#   reports and processes faulty values in dates (e.g., NAs, non-overlapping dates, etc.).
#
# Test Strategy:
#   - Creates synthetic parquet in wide format simulating the output of r2e2.
#   - Tests dynamic window case with disjoint and overlapping binning.
#   - Tests fixed window case with disjoint and overlapping binning.
#   - Tests both cases.
#   - Tests that the function handles cases of polygons with dates outside of the parquet´s range,
#     dates that partially overlap with the parquet´s range, or dates that contain NA values.
#   - Verifies that the output is correct (correct path creation, structure, and production of results and error logs).
#
# Author: Óscar García
# Last Updated: 2026-09-03
#
# ===============================================================================

library(testthat)

suppressPackageStartupMessages({
  library(data.table)
  library(arrow)
  library(lubridate)
})

required_pkgs <- c("future", "future.callr", "future.apply", "callr")
if (!all(vapply(required_pkgs, requireNamespace, logical(1), quietly = TRUE))) {
  testthat::skip(paste(
    "Skipping estimate_shocks() tests: install the following packages first:",
    paste(required_pkgs, collapse = ", ")
  ))
}

library(heat)


# Helper functions -- redundant once run via test_dir() (which auto-sources
# helper-*.R itself), kept here so this file also works if run alone.
source(testthat::test_path("helper-shocks_expected_values.R"))

# ---- Load Test Data ----------------------------------------------------------
parquet_path <- normalizePath(testthat::test_path("fixtures", "data", "shocks", "synthetic_wide_daily.parquet"))
dt <- arrow::read_parquet(parquet_path)
pol_dates <- readRDS(testthat::test_path("fixtures", "data", "shocks", "polygon_dates.RDS"))

# All 24 polygon IDs must stay in conditions_list$geom_id -- it's used as an
# early allowlist filter (validate_estimate_shocks_inputs()), BEFORE the
# date-range exclusion check runs, so leaving poly_out_1/poly_out_2 out here
# would silently prevent the excluded_polygons path from ever firing.
all_polygon_ids <- unique(pol_dates$polygon_id)
healthy_polygons <- all_polygon_ids[!grepl("^poly_out_", all_polygon_ids)]
outside_range_polygons <- setdiff(all_polygon_ids, healthy_polygons)

# Speed: each processing group re-reads the parquet, and on this very wide
# fixture (5,847 columns) every read costs ~8 s regardless of how little data
# it pulls. The numbers checked here don't depend on how
# polygons are grouped (each polygon only uses its own windows), so most tests
# put all dates in ONE group via a very large date_tolerance_days (and
# max_group_size = -1, so split_large_groups() doesn't split it again). Real
# multi-group runs are still covered: Test 4 keeps the default 10-day grouping
# (12 groups, incl. a singleton group that fails entirely), Test 8 has a group
# that fails entirely, test_shocks_grouping.R tests the grouping functions, and
# the r2e2 integration test runs with 2 groups.
ONE_GROUP_TOLERANCE <- 10000

# ===============================================================================
# TEST 1: estimate_shocks() -- dynamic window
# ===============================================================================
test_that("estimate_shocks() computes correct contemp/hist means, SDs, and shocks (dynamic, right-aligned, single bin, 5 historical lags)", {

  WINDOW_LENGTH <- 30
  START <- 0
  ALIGN <- "right"
  HIST_LAGS <- 5

  work_dir <- tempfile("shocks_test_dynamic_")
  dir.create(work_dir)
  on.exit(unlink(work_dir, recursive = TRUE), add = TRUE)
  output_path    <- file.path(work_dir, "output")
  error_log_path <- file.path(work_dir, "errors")

  # ---- Compute expected results (healthy polygons only) ----
  expected <- expected_shocks_table(
    dt, pol_dates, healthy_polygons, window_spec = "dynamic",
    window = WINDOW_LENGTH, start = START, align = ALIGN, hist_lags = HIST_LAGS,
    trans_type_id = "polynomial", trans_var_id = "degree_1"
  )

  # ---- Run estimate_shocks() ----
  results <- estimate_shocks(
    pol_dates,
    conditions_list = list(
      data_path = parquet_path,
      geom_id = all_polygon_ids,
      trans_type = "polynomial",
      trans_var = "degree_1",
      product_temp_res = "daily"
    ),
    geom_id_col_parquet = "geom_id",
    geom_id_col_df = "polygon_id",
    date_id_col_df = "date",
    window = WINDOW_LENGTH,
    start = START,
    hist_lags = HIST_LAGS,
    align = ALIGN,
    time_step_size = WINDOW_LENGTH, # single bin
    window_spec = "dynamic",
    disjoint = FALSE,
    int_threshold = 0,
    prop_cores = 0.1,
    max_group_size = -1,                       # no split: with ONE_GROUP_TOLERANCE, a single group
    date_tolerance_days = ONE_GROUP_TOLERANCE,
    query = "shocks_dynamic_t1",
    output_path = output_path,
    error_log_path = error_log_path,
    start_date = NULL, stop_date = NULL
  )

  # ---- Structural checks ----
  # Two error categories expected: excluded_polygons (poly_out_1/poly_out_2,
  # outside the parquet's date range) AND na_in_data (poly_1/poly_2 -- their
  # deliberately-placed NAs at 2010/2012 fall within hist_lags = 5's reach;
  # poly_3/poly_4's NAs need hist_lags >= 10/7 respectively, so they are NOT
  # touched by this particular test).
  expect_setequal(names(results$errors), c("excluded_polygons", "na_in_data"))
  expect_setequal(results$errors$excluded_polygons$geom_id, outside_range_polygons)
  # na_in_data lists the exact NA'd date column(s) per polygon.
  expect_setequal(names(results$errors$na_in_data), c("poly_1", "poly_2"))
  expect_equal(na_dates_for(results$errors$na_in_data, "poly_1"), "2010-05-15")
  expect_equal(na_dates_for(results$errors$na_in_data, "poly_2"), "2012-05-20")

  expect_length(results$output, 1)
  expect_true(file.exists(results$output))

  # ---- Numerical correctness ----
  # Output is in LONG format (one row per geom_id/date/bin/measure, per the
  # package's melt() in get_window_estimates_vectorized());
  # read_actual_shocks() pivots it back to wide.
  expect_equal(read_actual_shocks(results$output), expected, tolerance = 1e-6)
})

# ===============================================================================
# TEST 2: estimate_shocks() -- fixed window
# ===============================================================================
test_that("estimate_shocks() computes correct contemp/hist means, SDs, and shocks (fixed, right-aligned, single bin, full parquet range as the fixed baseline)", {

  WINDOW_LENGTH <- 30
  START <- 0
  ALIGN <- "right"
  HIST_LAGS <- 5 # hist_lags has no effect with window_spec = "fixed": only start_date/stop_date set the historic years.
  START_DATE <- "2000-01-01"
  STOP_DATE  <- "2015-12-31"
  # Defaults. Inert for this fixture: start_date/stop_date exactly
  # bound whole calendar years (Jan 1 to Dec 31), so no candidate year is
  # ever partially clipped and coverage Z is always 100% -- the
  # keep_tails_threshold/fixed_range_threshold mechanism itself already has
  # dedicated edge-case tests in 6.
  KEEP_TAILS_THRESHOLD  <- 0.5
  FIXED_RANGE_THRESHOLD <- 0.7

  work_dir <- tempfile("shocks_test_fixed_")
  dir.create(work_dir)
  on.exit(unlink(work_dir, recursive = TRUE), add = TRUE)
  output_path    <- file.path(work_dir, "output")
  error_log_path <- file.path(work_dir, "errors")

  # ---- Compute expected results (healthy polygons only) ----
  # expected_shocks_table() stop()s if any healthy polygon's fixed baseline
  # would be rejected -- for this fixture every candidate year (2000-2015) is
  # a full calendar year within [start_date, stop_date], so none should be.
  expected <- expected_shocks_table(
    dt, pol_dates, healthy_polygons, window_spec = "fixed",
    window = WINDOW_LENGTH, start = START, align = ALIGN,
    start_date = START_DATE, stop_date = STOP_DATE,
    keep_tails_threshold = KEEP_TAILS_THRESHOLD,
    fixed_range_threshold = FIXED_RANGE_THRESHOLD,
    trans_type_id = "polynomial", trans_var_id = "degree_1"
  )

  # ---- Run estimate_shocks() ----
  results <- estimate_shocks(
    pol_dates,
    conditions_list = list(
      data_path = parquet_path,
      geom_id = all_polygon_ids,
      trans_type = "polynomial",
      trans_var = "degree_1",
      product_temp_res = "daily"
    ),
    geom_id_col_parquet = "geom_id",
    geom_id_col_df = "polygon_id",
    date_id_col_df = "date",
    window = WINDOW_LENGTH,
    start = START,
    hist_lags = HIST_LAGS,
    align = ALIGN,
    time_step_size = WINDOW_LENGTH, # single bin
    window_spec = "fixed",
    disjoint = FALSE,
    int_threshold = 0,
    keep_tails_threshold = KEEP_TAILS_THRESHOLD,
    fixed_range_threshold = FIXED_RANGE_THRESHOLD,
    prop_cores = 0.1, # one worker on typical machines and CI runners (parallel workers need an installed heat)
    max_group_size = -1,                       # no split: with ONE_GROUP_TOLERANCE, a single group
    date_tolerance_days = ONE_GROUP_TOLERANCE,
    query = "shocks_fixed_t2",
    output_path = output_path,
    error_log_path = error_log_path,
    start_date = START_DATE, stop_date = STOP_DATE
  )

  # ---- Structural checks ----
  # Two error categories expected: excluded_polygons (poly_out_1/poly_out_2,
  # outside the parquet's date range) AND na_in_data. Unlike Test 1 (dynamic,
  # hist_lags = 5, which only reaches back to 2010-2014 and so only catches
  # poly_1/poly_2's NAs), the fixed baseline here spans the FULL 2000-2015
  # range, so all four deliberately-NA'd polygons (poly_1: 2010-05-15,
  # poly_2: 2012-05-20, poly_3: 2005-06-01, poly_4: 2008-05-25) fall inside
  # it.
  expect_setequal(names(results$errors), c("excluded_polygons", "na_in_data"))
  expect_setequal(results$errors$excluded_polygons$geom_id, outside_range_polygons)
  # na_in_data is a named list keyed by polygon ID (unlike excluded_polygons,
  # which is a data.frame with a geom_id column) -- confirmed via test run.
  expect_setequal(unique(names(results$errors$na_in_data)), c("poly_1", "poly_2", "poly_3", "poly_4"))
  expect_equal(na_dates_for(results$errors$na_in_data, "poly_1"), "2010-05-15")
  expect_equal(na_dates_for(results$errors$na_in_data, "poly_2"), "2012-05-20")
  expect_equal(na_dates_for(results$errors$na_in_data, "poly_3"), "2005-06-01")
  expect_equal(na_dates_for(results$errors$na_in_data, "poly_4"), "2008-05-25")

  expect_length(results$output, 1)
  expect_true(file.exists(results$output))

  # ---- Numerical correctness ----
  expect_equal(read_actual_shocks(results$output), expected, tolerance = 1e-6)
})

# ===============================================================================
# TEST 3: estimate_shocks() -- both (dynamic + fixed)
# ===============================================================================
# window_spec = "both" just runs shocks() twice (dynamic, then fixed) into a single output, tagged by window_type. No new math, so this
# test reuses the exact same ground truth as Tests 1 and 2 (via
# expected_shocks_table()) and checks that combining the two runs doesn't
# corrupt either half: one output parquet per window_spec, each containing
# only its own window_type; each half matching its single-spec expected
# values; error logs merged into a single list.
test_that("estimate_shocks() with window_spec = 'both' reproduces the dynamic and fixed results in a single output", {

  WINDOW_LENGTH <- 30
  START <- 0
  ALIGN <- "right"
  HIST_LAGS <- 5          # used by the dynamic half; ignored by the fixed half
  START_DATE <- "2000-01-01"
  STOP_DATE  <- "2015-12-31"
  KEEP_TAILS_THRESHOLD  <- 0.5
  FIXED_RANGE_THRESHOLD <- 0.7

  work_dir <- tempfile("shocks_test_both_")
  dir.create(work_dir)
  on.exit(unlink(work_dir, recursive = TRUE), add = TRUE)
  output_path    <- file.path(work_dir, "output")
  error_log_path <- file.path(work_dir, "errors")

  # ---- Compute expected results (same ground truth as Tests 1 and 2) ----
  expected_dynamic <- expected_shocks_table(
    dt, pol_dates, healthy_polygons, window_spec = "dynamic",
    window = WINDOW_LENGTH, start = START, align = ALIGN, hist_lags = HIST_LAGS,
    trans_type_id = "polynomial", trans_var_id = "degree_1"
  )
  expected_fixed <- expected_shocks_table(
    dt, pol_dates, healthy_polygons, window_spec = "fixed",
    window = WINDOW_LENGTH, start = START, align = ALIGN,
    start_date = START_DATE, stop_date = STOP_DATE,
    keep_tails_threshold = KEEP_TAILS_THRESHOLD,
    fixed_range_threshold = FIXED_RANGE_THRESHOLD,
    trans_type_id = "polynomial", trans_var_id = "degree_1"
  )

  # ---- Run estimate_shocks() ----
  results <- estimate_shocks(
    pol_dates,
    conditions_list = list(
      data_path = parquet_path,
      geom_id = all_polygon_ids,
      trans_type = "polynomial",
      trans_var = "degree_1",
      product_temp_res = "daily"
    ),
    geom_id_col_parquet = "geom_id",
    geom_id_col_df = "polygon_id",
    date_id_col_df = "date",
    window = WINDOW_LENGTH,
    start = START,
    hist_lags = HIST_LAGS,
    align = ALIGN,
    time_step_size = WINDOW_LENGTH, # single bin
    window_spec = "both",
    disjoint = FALSE,
    int_threshold = 0,
    keep_tails_threshold = KEEP_TAILS_THRESHOLD,
    fixed_range_threshold = FIXED_RANGE_THRESHOLD,
    prop_cores = 0.1,
    max_group_size = -1,                       # no split: with ONE_GROUP_TOLERANCE, a single group
    date_tolerance_days = ONE_GROUP_TOLERANCE,
    query = "shocks_both_t3",
    output_path = output_path,
    error_log_path = error_log_path,
    start_date = START_DATE, stop_date = STOP_DATE
  )

  # ---- Structural checks ----
  # na_in_data: union of the two runs -- the fixed half alone already reaches
  # all four NA'd polygons (see Test 2), so the union is poly_1..poly_4.
  expect_setequal(names(results$errors), c("excluded_polygons", "na_in_data"))
  expect_setequal(results$errors$excluded_polygons$geom_id, outside_range_polygons)
  expect_setequal(unique(names(results$errors$na_in_data)), c("poly_1", "poly_2", "poly_3", "poly_4"))
  expect_equal(na_dates_for(results$errors$na_in_data, "poly_1"), "2010-05-15")
  expect_equal(na_dates_for(results$errors$na_in_data, "poly_2"), "2012-05-20")
  expect_equal(na_dates_for(results$errors$na_in_data, "poly_3"), "2005-06-01")
  expect_equal(na_dates_for(results$errors$na_in_data, "poly_4"), "2008-05-25")

  # "both" writes one parquet per window_spec (<query>_<window_spec>.parquet,
  # shocks_main.R ~line 908), while error logs are merged into a single list.
  expect_length(results$output, 2)
  expect_true(all(file.exists(results$output)))
  expect_setequal(basename(results$output),
                  c("shocks_both_t3_dynamic.parquet", "shocks_both_t3_fixed.parquet"))

  # ---- Output structure ----
  # Each file must contain only its own window_type (no cross-contamination
  # between the two shocks() runs).
  for (wt in c("dynamic", "fixed")) {
    f <- results$output[basename(results$output) == paste0("shocks_both_t3_", wt, ".parquet")]
    expect_equal(unique(arrow::read_parquet(f)$window_type), wt)
  }

  # ---- Numerical correctness (each half vs. its single-spec ground truth) ----
  # Each file was just confirmed to hold only its own window_type, so each can
  # be read and compared on its own. read_actual_shocks() is not filtered to
  # any polygon set, so this also checks each half contains exactly the
  # healthy polygons, once each.
  file_for <- function(wt) {
    results$output[basename(results$output) == paste0("shocks_both_t3_", wt, ".parquet")]
  }
  expect_equal(read_actual_shocks(file_for("dynamic")), expected_dynamic, tolerance = 1e-6)
  expect_equal(read_actual_shocks(file_for("fixed")),   expected_fixed,   tolerance = 1e-6)
})

# ===============================================================================
# DATA-PROBLEM TESTS (Tests 4-8)
# ===============================================================================
# Shared runner for Tests 4 onwards. Defaults = the same 30-day, right-aligned,
# single-bin window as Tests 1-3, and one processing group (see
# ONE_GROUP_TOLERANCE); only the parameters that vary per scenario need to be
# passed. conditions_list$geom_id is taken from the polygons actually passed in.
run_estimate_shocks <- function(pd, work_dir, query,
                                window_spec = "dynamic", hist_lags = 5,
                                int_threshold = 0,
                                start_date = NULL, stop_date = NULL,
                                keep_tails_threshold = 0.5,
                                fixed_range_threshold = 0.7,
                                align = "right", start = 0,
                                time_step_size = 30, disjoint = FALSE,
                                date_tolerance_days = ONE_GROUP_TOLERANCE,
                                max_group_size = -1) {
  estimate_shocks(
    pd,
    conditions_list = list(
      data_path = parquet_path,
      geom_id = unique(pd$polygon_id),
      trans_type = "polynomial",
      trans_var = "degree_1",
      product_temp_res = "daily"
    ),
    geom_id_col_parquet = "geom_id",
    geom_id_col_df = "polygon_id",
    date_id_col_df = "date",
    window = 30,
    start = start,
    hist_lags = hist_lags,
    align = align,
    time_step_size = time_step_size,
    window_spec = window_spec,
    disjoint = disjoint,
    int_threshold = int_threshold,
    keep_tails_threshold = keep_tails_threshold,
    fixed_range_threshold = fixed_range_threshold,
    prop_cores = 0.1,
    max_group_size = max_group_size,
    date_tolerance_days = date_tolerance_days,
    query = query,
    output_path = file.path(work_dir, "output"),
    error_log_path = file.path(work_dir, "errors"),
    start_date = start_date, stop_date = stop_date
  )
}

# ===============================================================================
# TEST 4: int_threshold excludes a date whose window falls mostly outside the parquet
# ===============================================================================
# Dynamic, hist_lags = 5. Every healthy polygon's full window (contemp + 5
# historic years) is 100% inside the parquet (2000-2015) EXCEPT:
#   - poly_21 (2001-01-10): contemp Dec 12 2000-Jan 10 2001 (30 days, all in);
#     lag 1 = Dec 12 1999-Jan 10 2000 (only Jan 1-10 in = 10 days); lags 2-5
#     all before 2000. 40 of 180 unique days in -> 22.22%.
#   - poly_22 (2004-02-15): lags 1-4 (2003-2000) + contemp in, lag 5 (1999)
#     out. 150 of 180 -> 83.33%.
# int_threshold = 0.5 therefore excludes poly_21 only. Unlike the other tests,
# this one keeps the real 10-day grouping (12 groups): poly_21 is then a
# singleton processing group, so this also exercises the "whole group fails"
# path within a real multi-group run.
test_that("int_threshold excludes exactly the dates below the intersection threshold, and the rest are computed correctly", {

  work_dir <- tempfile("shocks_test_intthr_")
  dir.create(work_dir)
  on.exit(unlink(work_dir, recursive = TRUE), add = TRUE)

  results <- run_estimate_shocks(pol_dates, work_dir, "shocks_intthr_t4", int_threshold = 0.5,
                                 date_tolerance_days = 10, max_group_size = 5)

  # ---- Error logs ----
  expect_setequal(names(results$errors), c("excluded_polygons", "missing_dates", "na_in_data"))
  md <- flatten_missing_dates(results$errors$missing_dates)
  expect_equal(nrow(md), 1)
  expect_equal(md$geom_id, "poly_21")
  expect_equal(md$date, "2001-01-10")
  expect_equal(md$intersection_pct, 100 * 40 / 180, tolerance = 1e-8)
  expect_equal(md$reason, "insufficient_parquet_coverage")

  # ---- Output: everything except poly_21, numerically unchanged ----
  kept <- setdiff(healthy_polygons, "poly_21")
  expected <- expected_shocks_table(
    dt, pol_dates, kept, window_spec = "dynamic",
    window = 30, start = 0, align = "right", hist_lags = 5,
    trans_type_id = "polynomial", trans_var_id = "degree_1"
  )
  expect_length(results$output, 1)
  expect_equal(read_actual_shocks(results$output), expected, tolerance = 1e-6)
})

# ===============================================================================
# TEST 5: int_threshold boundaries
# ===============================================================================
# Same setup as Test 4. poly_22's coverage is exactly 150/180:
#   - int_threshold = 150/180 -> kept (the check is a strict `<`)
#   - int_threshold = 0.9     -> excluded, together with poly_21
test_that("int_threshold is a strict lower bound: exact-coverage dates are kept, lower ones excluded", {

  scenarios <- list(
    list(label = "exact", thr = 150 / 180, excluded = "poly_21"),
    list(label = "high",  thr = 0.9,       excluded = c("poly_21", "poly_22"))
  )

  for (s in scenarios) {
    work_dir <- tempfile(paste0("shocks_test_intthr_", s$label, "_"))
    dir.create(work_dir)
    on.exit(unlink(work_dir, recursive = TRUE), add = TRUE)

    results <- run_estimate_shocks(pol_dates, work_dir, paste0("shocks_intthr_", s$label, "_t5"),
                                   int_threshold = s$thr)

    md <- flatten_missing_dates(results$errors$missing_dates)
    expect_setequal(md$geom_id, s$excluded)
    if ("poly_22" %in% s$excluded) {
      expect_equal(md[geom_id == "poly_22", intersection_pct], 100 * 150 / 180, tolerance = 1e-8)
    }

    kept <- setdiff(healthy_polygons, s$excluded)
    expected <- expected_shocks_table(
      dt, pol_dates, kept, window_spec = "dynamic",
      window = 30, start = 0, align = "right", hist_lags = 5,
      trans_type_id = "polynomial", trans_var_id = "degree_1"
    )
    expect_equal(read_actual_shocks(results$output), expected, tolerance = 1e-6)
  }
})

# ===============================================================================
# TEST 6: fixed baseline rejected / partially accepted, end to end
# ===============================================================================
# window_spec = "fixed", start_date = 2000-01-01, stop_date = 2001-02-15,
# default thresholds (keep_tails 0.5, fixed_range 0.7). Two candidate years
# (2000, 2001), so X = 60 days. Each polygon's 2000 block is fully in range;
# its 2001 block survives only as far as Feb 15 2001:
#   - Accepted, full 2001:   poly_9, poly_13, poly_16, poly_22       (Z = 1)
#   - Accepted, partial 2001: poly_15 (28/30 days, Z = 0.967),
#                             poly_14 (17/30, Z = 0.783),
#                             poly_17 (15/30 = exactly keep_tails_threshold,
#                                      kept since the check is strict `<`,
#                                      Z = 0.75)
#   - Rejected: the other 15 (2001 block entirely after Feb 15 -> dropped,
#     Z = 30/60 = 0.5 < 0.7)
# NOTE: expected hist values use the CURRENT equal-weight
# average across years -- e.g. poly_17's 15-day 2001 counts as much as its
# full 2000. If historic years are ever weighted by their number of valid days (an open question), only
# expected_hist_measure() needs to change; this is the test where the two
# approaches differ most.
test_that("fixed window: baselines below fixed_range_threshold are excluded and logged; partial-year baselines are computed correctly", {

  START_DATE <- "2000-01-01"
  STOP_DATE  <- "2001-02-15"
  accepted <- c("poly_9", "poly_13", "poly_14", "poly_15", "poly_16", "poly_17", "poly_22")
  rejected <- setdiff(healthy_polygons, accepted)

  # ---- Fixture sanity checks (hand calculation above vs. independent helper) ----
  fixed_for <- function(g) {
    expected_fixed_hist_dates(pol_dates[pol_dates$polygon_id == g, "date"],
                              window = 30, start = 0, align = "right",
                              start_date = START_DATE, stop_date = STOP_DATE)
  }
  helper_accepted <- Filter(function(g) fixed_for(g)$accepted, healthy_polygons)
  expect_setequal(helper_accepted, accepted)
  expect_equal(vapply(fixed_for("poly_17")$year_blocks, function(b) sum(!is.na(b)), numeric(1)),
               c(year_2000 = 30, year_2001 = 15))

  # ---- Run ----
  work_dir <- tempfile("shocks_test_fixedcov_")
  dir.create(work_dir)
  on.exit(unlink(work_dir, recursive = TRUE), add = TRUE)

  results <- run_estimate_shocks(pol_dates, work_dir, "shocks_fixedcov_t6",
                                 window_spec = "fixed",
                                 start_date = START_DATE, stop_date = STOP_DATE)

  # ---- Error logs ----
  # No na_in_data: the NA'd polygons (poly_1-4) are all rejected before the
  # NA check, and the accepted ones only use 2000-2001 + their 2014/2015
  # contemp windows, which contain no NAs.
  expect_setequal(names(results$errors), c("excluded_polygons", "missing_dates"))
  md <- flatten_missing_dates(results$errors$missing_dates)
  data.table::setorder(md, geom_id)
  expect_setequal(md$geom_id, rejected)
  expect_equal(nrow(md), length(rejected))
  expect_equal(md$date, as.character(pol_dates$date[match(md$geom_id, pol_dates$polygon_id)]))
  expect_true(all(md$reason == "insufficient_fixed_range_coverage"))
  expect_equal(md$intersection_pct, rep(50, length(rejected)), tolerance = 1e-8)

  # ---- Output: accepted polygons only, numerically correct ----
  expected <- expected_shocks_table(
    dt, pol_dates, accepted, window_spec = "fixed",
    window = 30, start = 0, align = "right",
    start_date = START_DATE, stop_date = STOP_DATE,
    trans_type_id = "polynomial", trans_var_id = "degree_1"
  )
  expect_length(results$output, 1)
  expect_equal(read_actual_shocks(results$output), expected, tolerance = 1e-6)
})

# ===============================================================================
# TEST 7: every polygon-date is outside the parquet's date range
# ===============================================================================
test_that("estimate_shocks() stops with a clear error when every date is outside the parquet's range", {

  work_dir <- tempfile("shocks_test_allout_")
  dir.create(work_dir)
  on.exit(unlink(work_dir, recursive = TRUE), add = TRUE)

  out_only <- pol_dates[pol_dates$polygon_id %in% outside_range_polygons, ]
  expect_error(
    run_estimate_shocks(out_only, work_dir, "shocks_allout_t7"),
    "outside the date range"
  )
})

# ===============================================================================
# TEST 8: nothing survives the thresholds
# ===============================================================================
# poly_out_1 is out of range; poly_21 fails int_threshold = 0.5 (Test 4). The
# run must complete (no crash), write no output parquet, and return both
# error categories with output = "".
test_that("estimate_shocks() completes and reports no output when every polygon is excluded", {

  work_dir <- tempfile("shocks_test_nosurv_")
  dir.create(work_dir)
  on.exit(unlink(work_dir, recursive = TRUE), add = TRUE)

  pd <- pol_dates[pol_dates$polygon_id %in% c("poly_21", "poly_out_1"), ]
  
  expect_warning(
  results <- run_estimate_shocks(pd, work_dir, "shocks_nosurv_t8", int_threshold = 0.5),
  "None of the dates in this processing group could be built"
)

  expect_identical(results$output, "")
  expect_length(dir(file.path(work_dir, "output", "final"), pattern = "\\.parquet$"), 0)

  expect_setequal(names(results$errors), c("excluded_polygons", "missing_dates"))
  expect_equal(results$errors$excluded_polygons$geom_id, "poly_out_1")
  md <- flatten_missing_dates(results$errors$missing_dates)
  expect_equal(md$geom_id, "poly_21")
})

# ===============================================================================
# PARAMETER TESTS (Tests 9-13): bins, alignment, start offset
# ===============================================================================
# All use window = 30, hist_lags = 5 and time_step_size = 7 -> four 7-day bins
# plus a 2-day remainder bin. Single-bin tests (1-8) average the whole window,
# so they can't detect a historic year whose dates are in the wrong ORDER;
# per-bin comparisons can, because each bin selects the same positions in the
# contemporary window and in every historic year's row.
#
# Bin vectors come from heat:::create_bin_scheme(), which has its own unit
# tests; everything else in the expected values is independent of the package.
#
# Runs one scenario on the full fixture and compares every healthy polygon x
# bin against expected_shocks_table(). Returns the actual table invisibly for
# scenario-specific checks.
check_param_scenario <- function(label, expected_bin_names,
                                 window_spec = "dynamic", align = "right", start = 0,
                                 time_step_size = 7, disjoint = TRUE,
                                 start_date = NULL, stop_date = NULL) {
  work_dir <- tempfile(paste0("shocks_test_", label, "_"))
  dir.create(work_dir)
  on.exit(unlink(work_dir, recursive = TRUE), add = TRUE)

  bins <- heat:::create_bin_scheme(30, time_step_size, align, disjoint = disjoint)
  # Sanity check: the bin scheme is the one the test intends.
  expect_equal(names(bins), expected_bin_names)

  results <- run_estimate_shocks(pol_dates, work_dir, paste0("shocks_", label),
                                 window_spec = window_spec, hist_lags = 5,
                                 align = align, start = start,
                                 time_step_size = time_step_size, disjoint = disjoint,
                                 start_date = start_date, stop_date = stop_date)

  expected <- expected_shocks_table(
    dt, pol_dates, healthy_polygons, window_spec = window_spec,
    window = 30, start = start, align = align, hist_lags = 5,
    start_date = start_date, stop_date = stop_date,
    bins = bins,
    trans_type_id = "polynomial", trans_var_id = "degree_1"
  )

  actual <- read_actual_shocks(results$output)
  expect_setequal(unique(actual$time_step_id), expected_bin_names)
  expect_equal(actual, expected, tolerance = 1e-6)
  invisible(actual)
}

# ===============================================================================
# TEST 9: disjoint bins (dynamic, right-aligned)
# ===============================================================================
test_that("disjoint bins: each bin's contemp/hist values use the matching positions (dynamic, right)", {
  check_param_scenario("bins_disjoint_t9",
                       expected_bin_names = c("1_7", "8_14", "15_21", "22_28", "29_30"),
                       disjoint = TRUE)
})

# ===============================================================================
# TEST 10: cumulative (overlapping) bins (dynamic, right-aligned)
# ===============================================================================
test_that("cumulative bins: each bin covers positions 1..k (dynamic, right)", {
  check_param_scenario("bins_cumulative_t10",
                       expected_bin_names = c("1_7", "1_14", "1_21", "1_28", "1_30"),
                       disjoint = FALSE)
})

# ===============================================================================
# TEST 11: disjoint bins with a fixed baseline
# ===============================================================================
# The fixed historic years are built differently from the dynamic ones
# (replicated from the window's month/day pattern, then sorted to match the
# alignment), so their position order needs its own check. Full parquet range
# as in Test 2, so no year is clipped.
test_that("disjoint bins with a fixed baseline: historic positions line up with the contemporary window", {
  check_param_scenario("bins_fixed_t11",
                       expected_bin_names = c("1_7", "8_14", "15_21", "22_28", "29_30"),
                       window_spec = "fixed", disjoint = TRUE,
                       start_date = "2000-01-01", stop_date = "2015-12-31")
})

# ===============================================================================
# TEST 12: left alignment
# ===============================================================================
# Windows run forward from the interview date. Two edge cases in this fixture:
#   - poly_20 (2015-12-07): contemp window Dec 7 2015 - Jan 5 2016 runs past the
#     parquet's end. Positions 26-30 (Jan 1-5 2016) have no data, so bin
#     "29_30" has NO contemporary data at all -> contemp mean/sd and both
#     shocks must be NA (its historic years are all inside the parquet).
#   - poly_22 (2004-02-15): contemp window Feb 15 - Mar 15 2004 includes
#     Feb 29. Team rule: Feb 29 maps to Feb 28 in every historic year (see
#     expected_dynamic_hist_dates()).
test_that("left alignment: forward windows, including a bin with no contemporary data and a Feb 29", {

  # Fixture sanity checks for the two edge cases.
  expect_true("2004-02-29" %in% expected_contemp_dates("2004-02-15", window = 30, start = 0, align = "left"))
  expect_equal(tail(expected_contemp_dates("2015-12-07", window = 30, start = 0, align = "left"), 2),
               c("2016-01-04", "2016-01-05"))

  actual <- check_param_scenario("align_left_t12",
                                 expected_bin_names = c("1_7", "8_14", "15_21", "22_28", "29_30"),
                                 align = "left", disjoint = TRUE)

  p20_empty <- actual[geom_id == "poly_20" & time_step_id == "29_30"]
  expect_true(is.na(p20_empty$contemp_mean))
  expect_true(is.na(p20_empty$contemp_sd))
  expect_true(is.na(p20_empty$mean_shock))
  expect_false(is.na(p20_empty$hist_mean))
})

# ===============================================================================
# TEST 13: start offset
# ===============================================================================
# start = 5 (right-aligned): the window's most recent day is 5 days before the
# interview date, so the interview date and the 4 days before it are excluded.
test_that("start offset: the window is shifted away from the interview date (dynamic, right, start = 5)", {
  expect_equal(expected_contemp_dates("2015-06-01", window = 30, start = 5, align = "right")[1],
               "2015-05-27")
  check_param_scenario("start_offset_t13",
                       expected_bin_names = c("1_7", "8_14", "15_21", "22_28", "29_30"),
                       start = 5, disjoint = TRUE)
})

# ===============================================================================
# TEST 14: defaults
# ===============================================================================
# Only the required arguments: geom_id_col_parquet = "geom_id", start = 0,
# align = "right", time_step_size = window (one bin), disjoint = FALSE,
# int_threshold = 0.9, prop_cores = 0 (sequential), max_group_size = -1,
# query = "shocks", error_log_path = <output_path>/errors.
# poly_1-3 (June 2015) form one group, have 100% coverage (so int_threshold =
# 0.9 keeps them), and poly_1/poly_2's NAs are within hist_lags = 5, so an
# error log is written -- to the default folder.
test_that("estimate_shocks() works with only the required arguments", {

  work_dir <- tempfile("shocks_test_defaults_")
  dir.create(work_dir)
  on.exit(unlink(work_dir, recursive = TRUE), add = TRUE)

  polys <- c("poly_1", "poly_2", "poly_3")
  pd <- pol_dates[pol_dates$polygon_id %in% polys, ]

  results <- estimate_shocks(
    pd,
    conditions_list = list(
      data_path = parquet_path,
      geom_id = polys,
      trans_type = "polynomial",
      trans_var = "degree_1",
      product_temp_res = "daily"
    ),
    geom_id_col_df = "polygon_id",
    date_id_col_df = "date",
    window = 30,
    hist_lags = 5,
    window_spec = "dynamic",
    output_path = file.path(work_dir, "output")
  )

  expect_equal(basename(results$output), "shocks_dynamic.parquet")
  expect_length(list.files(file.path(work_dir, "output", "errors"), pattern = "_all_errors_log\\.RDS$"), 1)
  expect_setequal(names(results$errors$na_in_data), c("poly_1", "poly_2"))

  expected <- expected_shocks_table(
    dt, pol_dates, polys, window_spec = "dynamic",
    window = 30, start = 0, align = "right", hist_lags = 5,
    trans_type_id = "polynomial", trans_var_id = "degree_1"
  )
  expect_equal(read_actual_shocks(results$output), expected, tolerance = 1e-6)
})

