# ===============================================================================
# UNIT TESTS FOR SHOCK ESTIMATION WITH MONTHLY PRODUCTS
# ===============================================================================
#
# Description:
#   Tests estimate_shocks() when product_temp_res = "monthly". Windows are
#   still defined in days; each bin's days are mapped to their months and
#   weighted by their share of the bin's days.
#
# Intended behaviour checked here:
#   - mean = day-weighted mean of the monthly values.
#   - SD = day-weighted SD of the monthly values; NA when only one month is
#     available (a spread can't be computed from one value).
#   - Months missing from the parquet or with NA values are dropped and the
#     remaining weights rescaled.
#   - A bin with no contemporary month in the parquet keeps its historic
#     values (contemp and shocks NA), as for daily products.
#   - One run-level warning reports how many interview-date x bin
#     combinations fall within a single calendar month (SD NA by
#     construction, NOT because of missing data).
#
# Test Strategy:
#   - Same 24 polygons and interview dates as the daily tests, on the monthly
#     fixture (synthetic_wide_monthly.parquet, 2000-01 to 2015-12), with NA
#     months placed for specific cases (see create_test_data_shocks.R).
#   - Ground truth from expected_shocks_table(..., resolution = "monthly"),
#     independent of monthly_shocks().
#
# Author: Óscar García
# Last Updated: 2026-10-14
#
# ===============================================================================

library(testthat)

suppressPackageStartupMessages({
  library(data.table)
  library(arrow)
})

required_pkgs <- c("future", "future.callr", "future.apply", "callr")
if (!all(vapply(required_pkgs, requireNamespace, logical(1), quietly = TRUE))) {
  testthat::skip(paste(
    "Skipping monthly estimate_shocks() tests: install the following packages first:",
    paste(required_pkgs, collapse = ", ")
  ))
}

library(heat)


# Helper functions -- redundant once run via test_dir() (which auto-sources
# helper-*.R itself), kept here so this file also works if run alone.
source(testthat::test_path("helper-shocks_expected_values.R"))

# ---- Load Test Data ----------------------------------------------------------
monthly_parquet_path <- normalizePath(testthat::test_path("fixtures", "data", "shocks", "synthetic_wide_monthly.parquet"))
dtm <- arrow::read_parquet(monthly_parquet_path)
pol_dates <- readRDS(testthat::test_path("fixtures", "data", "shocks", "polygon_dates.RDS"))

all_polygon_ids <- unique(pol_dates$polygon_id)
healthy_polygons <- all_polygon_ids[!grepl("^poly_out_", all_polygon_ids)]
outside_range_polygons <- setdiff(all_polygon_ids, healthy_polygons)

# Monthly value of one polygon (degree_1 row) for one "YYYY-MM" column.
month_value <- function(g, ym) {
  dtm[dtm$geom_id == g & dtm$trans_var == "degree_1", ][[ym]]
}

# The run-level warning's key sentence, for a given count.
single_month_msg <- function(n_single, n_total) {
  sprintf("the SD is NA for %d of %d interview-date x bin combinations", n_single, n_total)
}

# estimate_shocks() on the monthly fixture. Defaults: 30-day right-aligned
# single-bin window, dynamic baseline, hist_lags = 5.
run_monthly <- function(pd, work_dir, query,
                        window_spec = "dynamic", hist_lags = 5,
                        int_threshold = 0,
                        start_date = NULL, stop_date = NULL,
                        align = "right", start = 0,
                        time_step_size = 30, disjoint = FALSE) {
  estimate_shocks(
    pd,
    conditions_list = list(
      data_path = monthly_parquet_path,
      geom_id = unique(pd$polygon_id),
      trans_type = "polynomial",
      trans_var = "degree_1",
      product_temp_res = "monthly"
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
    prop_cores = 0.1,
    max_group_size = 5,
    query = query,
    output_path = file.path(work_dir, "output"),
    error_log_path = file.path(work_dir, "errors"),
    start_date = start_date, stop_date = stop_date
  )
}

new_work_dir <- function(label) {
  work_dir <- tempfile(paste0("shocks_test_monthly_", label, "_"))
  dir.create(work_dir)
  work_dir
}

# ===============================================================================
# TEST M1: dynamic, single bin
# ===============================================================================
# Single-month windows: poly_9 (Jan 1-30 2015) and poly_18 (Jun 1-30 2015) -> 2
# of 22. NA months reached by hist_lags = 5 (2010-2014) or the contemporary
# window: poly_5 (2015-06), poly_6 (2012-07), poly_8 (2011-06, 2011-07).
# poly_7's NA (2003-06) is out of reach.
test_that("monthly, dynamic: day-weighted means/SDs, NA months dropped, single-month SDs NA with a run-level warning", {

  work_dir <- new_work_dir("dynamic")
  on.exit(unlink(work_dir, recursive = TRUE), add = TRUE)

  expect_warning(
    results <- run_monthly(pol_dates, work_dir, "shocks_monthly_m1"),
    single_month_msg(2, 22), fixed = TRUE
  )

  # ---- Error logs ----
  expect_setequal(names(results$errors), c("excluded_polygons", "na_in_data"))
  expect_setequal(results$errors$excluded_polygons$geom_id, outside_range_polygons)
  expect_setequal(names(results$errors$na_in_data), c("poly_5", "poly_6", "poly_8"))
  expect_equal(na_dates_for(results$errors$na_in_data, "poly_5"), "2015-06")
  expect_equal(na_dates_for(results$errors$na_in_data, "poly_6"), "2012-07")
  expect_equal(na_dates_for(results$errors$na_in_data, "poly_8"), c("2011-06", "2011-07"))

  # ---- Numerical correctness ----
  expected <- expected_shocks_table(
    dtm, pol_dates, healthy_polygons, window_spec = "dynamic",
    window = 30, start = 0, align = "right", hist_lags = 5,
    resolution = "monthly",
    trans_type_id = "polynomial", trans_var_id = "degree_1"
  )
  actual <- read_actual_shocks(results$output)
  expect_equal(actual, expected, tolerance = 1e-6)

  # ---- Readable spot checks of the rules ----
  # poly_5: June 2015 is NA, so the contemporary mean is July's value alone
  # (weight rescaled to 1) and its SD is NA (one month left).
  p5 <- actual[geom_id == "poly_5"]
  expect_equal(p5$contemp_mean, month_value("poly_5", "2015-07"), tolerance = 1e-8)
  expect_true(is.na(p5$contemp_sd))
  # poly_9: window entirely in January 2015 -> mean is January's value, SD NA.
  p9 <- actual[geom_id == "poly_9"]
  expect_equal(p9$contemp_mean, month_value("poly_9", "2015-01"), tolerance = 1e-8)
  expect_true(is.na(p9$contemp_sd))
  # poly_1: window May 3 - Jun 1 2015 -> 29/30 May + 1/30 June.
  p1 <- actual[geom_id == "poly_1"]
  expect_equal(p1$contemp_mean,
               29 / 30 * month_value("poly_1", "2015-05") + 1 / 30 * month_value("poly_1", "2015-06"),
               tolerance = 1e-8)
})

# ===============================================================================
# TEST M2: fixed, single bin (full parquet range)
# ===============================================================================
# The fixed baseline spans 2000-2015, so poly_7's 2003-06 NA is now reached too.
test_that("monthly, fixed: day-weighted means/SDs over the full parquet range", {

  work_dir <- new_work_dir("fixed")
  on.exit(unlink(work_dir, recursive = TRUE), add = TRUE)

  expect_warning(
    results <- run_monthly(pol_dates, work_dir, "shocks_monthly_m2", window_spec = "fixed",
                           start_date = "2000-01-01", stop_date = "2015-12-31"),
    single_month_msg(2, 22), fixed = TRUE
  )

  expect_setequal(names(results$errors), c("excluded_polygons", "na_in_data"))
  expect_setequal(names(results$errors$na_in_data), c("poly_5", "poly_6", "poly_7", "poly_8"))
  expect_equal(na_dates_for(results$errors$na_in_data, "poly_7"), "2003-06")

  expected <- expected_shocks_table(
    dtm, pol_dates, healthy_polygons, window_spec = "fixed",
    window = 30, start = 0, align = "right",
    start_date = "2000-01-01", stop_date = "2015-12-31",
    resolution = "monthly",
    trans_type_id = "polynomial", trans_var_id = "degree_1"
  )
  expect_equal(read_actual_shocks(results$output), expected, tolerance = 1e-6)
})

# ===============================================================================
# TESTS M3-M5: bins and alignment
# ===============================================================================
# With 7-day bins, month weights change from bin to bin and most bins fall in
# a single month (counts worked out by hand from the interview dates).
check_monthly_bins <- function(label, n_single, align = "right", disjoint = TRUE) {
  work_dir <- new_work_dir(label)
  on.exit(unlink(work_dir, recursive = TRUE), add = TRUE)

  expect_warning(
    results <- run_monthly(pol_dates, work_dir, paste0("shocks_monthly_", label),
                           align = align, time_step_size = 7, disjoint = disjoint),
    single_month_msg(n_single, 110), fixed = TRUE
  )

  bins <- heat:::create_bin_scheme(30, 7, align, disjoint = disjoint)
  expected <- expected_shocks_table(
    dtm, pol_dates, healthy_polygons, window_spec = "dynamic",
    window = 30, start = 0, align = align, hist_lags = 5,
    bins = bins, resolution = "monthly",
    trans_type_id = "polynomial", trans_var_id = "degree_1"
  )
  actual <- read_actual_shocks(results$output)
  expect_setequal(unique(actual$time_step_id), names(bins))
  expect_equal(actual, expected, tolerance = 1e-6)
  invisible(actual)
}

test_that("monthly, disjoint 7-day bins (right): per-bin month weights", {
  check_monthly_bins("bins_disjoint_m3", n_single = 94, disjoint = TRUE)
})

test_that("monthly, cumulative 7-day bins (right): per-bin month weights", {
  check_monthly_bins("bins_cumulative_m4", n_single = 32, disjoint = FALSE)
})

# poly_20 (2015-12-07, left): Dec 7 2015 - Jan 5 2016. Its 29_30 bin (Jan 4-5
# 2016) has no month in the parquet -> contemp and shocks NA, historic values
# kept (as for daily). Its 22_28 bin (Dec 28 - Jan 3) keeps December
# only -> mean = December's value, SD NA, although the bin spans two months.
test_that("monthly, left alignment: an empty contemporary bin keeps its historic values", {
  actual <- check_monthly_bins("align_left_m5", n_single = 95, align = "left", disjoint = TRUE)

  p20_empty <- actual[geom_id == "poly_20" & time_step_id == "29_30"]
  expect_equal(nrow(p20_empty), 1)
  expect_true(is.na(p20_empty$contemp_mean))
  expect_true(is.na(p20_empty$mean_shock))
  expect_false(is.na(p20_empty$hist_mean))

  p20_dec <- actual[geom_id == "poly_20" & time_step_id == "22_28"]
  expect_equal(p20_dec$contemp_mean, month_value("poly_20", "2015-12"), tolerance = 1e-8)
  expect_true(is.na(p20_dec$contemp_sd))
})

# ===============================================================================
# TEST M6: int_threshold at month level
# ===============================================================================
# For monthly products, coverage is the share of the window's distinct MONTHS
# found in the parquet. poly_21 (2001-01-10, hist_lags = 5): 12 distinct months
# (Dec/Jan pairs for 1995/96 ... 2000/01), 3 in the parquet -> 25%.
# poly_22: 10 of 12 -> 83.33%. int_threshold = 0.5 excludes poly_21 only.
test_that("monthly: int_threshold uses month-level coverage", {

  work_dir <- new_work_dir("intthr")
  on.exit(unlink(work_dir, recursive = TRUE), add = TRUE)

  expect_warning(
    results <- run_monthly(pol_dates, work_dir, "shocks_monthly_m6", int_threshold = 0.5),
    single_month_msg(2, 22), fixed = TRUE
  )

  md <- flatten_missing_dates(results$errors$missing_dates)
  expect_equal(md$geom_id, "poly_21")
  expect_equal(md$intersection_pct, 25, tolerance = 1e-8)

  kept <- setdiff(healthy_polygons, "poly_21")
  expected <- expected_shocks_table(
    dtm, pol_dates, kept, window_spec = "dynamic",
    window = 30, start = 0, align = "right", hist_lags = 5,
    resolution = "monthly",
    trans_type_id = "polynomial", trans_var_id = "degree_1"
  )
  expect_equal(read_actual_shocks(results$output), expected, tolerance = 1e-6)
})
