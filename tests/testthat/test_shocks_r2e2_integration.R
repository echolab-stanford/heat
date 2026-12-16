# ===============================================================================
# INTEGRATION TEST: r2e2() OUTPUT -> estimate_shocks()
# ===============================================================================
#
# Description:
#   Checks that the wide parquets r2e2() writes are exactly what
#   estimate_shocks() reads, end to end, the way a user would chain them:
#   run r2e2() with a save_path, then point estimate_shocks() at the saved
#   daily_wide.parquet / monthly_wide.parquet. Covers what the synthetic
#   fixtures don't: r2e2's real column layout (geom_id renamed from the
#   geometry's own ID column, trans_type/trans_var/trans_call metadata,
#   date-column naming at both resolutions) and several trans_var rows per
#   geometry in one run.
#
# Test Strategy:
#   - A small seeded raster built in memory: 3x3 cells (same extent as the
#     package's test geometries), daily layers 2000-01-01 to 2003-12-31, so
#     there are three full years before the 2003 interview dates for both a
#     dynamic and a fixed historic baseline.
#   - The package's existing test geometries (tests/testthat/fixtures/data/
#     polygons.gpkg with geom_id, points.gpkg with point_id).
#   - r2e2(): polynomial degree 2, out_temp_res = "monthly", out_format =
#     "wide", saved to a temp folder -> daily_wide.parquet and
#     monthly_wide.parquet.
#   - Ground truth: expected_shocks_table() on r2e2's own parquet read back
#     from disk. This does NOT re-test r2e2's aggregation (it has its own
#     tests in tests/testthat/); it tests the hand-off between the two.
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

required_pkgs <- c("future", "future.callr", "future.apply", "callr", "terra", "sf")
if (!all(vapply(required_pkgs, requireNamespace, logical(1), quietly = TRUE))) {
  testthat::skip(paste(
    "Skipping r2e2 integration tests: install the following packages first:",
    paste(required_pkgs, collapse = ", ")
  ))
}

library(heat)

geom_dir      <- testthat::test_path("fixtures", "data")

# Helper functions -- redundant once run via test_dir() (which auto-sources
# helper-*.R itself), kept here so this file also works if run alone.
source(testthat::test_path("helper-shocks_expected_values.R"))

# ---- Raster: 3x3 cells, daily 2000-01-01 to 2003-12-31 ------------------------
raster_dates <- seq(as.Date("2000-01-01"), as.Date("2003-12-31"), by = "1 day")
env_rast <- terra::rast(nrows = 3, ncols = 3, xmin = 0, xmax = 3, ymin = 0, ymax = 3,
                        crs = "EPSG:4326", nlyrs = length(raster_dates))
set.seed(2027)
terra::values(env_rast) <- matrix(round(runif(9 * length(raster_dates), min = -10, max = 30), 3), nrow = 9)
names(env_rast) <- as.character(raster_dates)

# ---- Run r2e2() as a user would --------------------------------------------------
run_r2e2 <- function(geometry_file, geom_id_col, save_path) {
  suppressMessages(r2e2(
    env_rast = env_rast,
    geometry = read_spatial_file(file.path(geom_dir, geometry_file)),
    geom_id_col = geom_id_col,
    trans_type = "polynomial",
    trans_args = list(degree = 2),
    out_temp_res = "monthly",
    out_format = "wide",
    save_path = save_path,
    validation = FALSE,
    save_console_output = FALSE,
    verbose = 0
  ))
}

r2e2_poly_dir  <- tempfile("r2e2_polygons_")
r2e2_point_dir <- tempfile("r2e2_points_")
invisible(run_r2e2("polygons.gpkg", "geom_id", r2e2_poly_dir))
invisible(run_r2e2("points.gpkg", "point_id", r2e2_point_dir))

poly_daily_path    <- file.path(r2e2_poly_dir, "daily_wide.parquet")
poly_monthly_path  <- file.path(r2e2_poly_dir, "monthly_wide.parquet")
point_daily_path   <- file.path(r2e2_point_dir, "daily_wide.parquet")

# Interview dates, all in 2003 -> 3 years of history. Several dates per
# geometry, chosen so that some of a geometry's dates fall in the SAME
# processing group (within the default 10-day tolerance): Jun 15/17/20 form one
# group with poly_1 twice, Feb 10/14 another. With two trans_var rows per
# geometry, this exercises get_window_estimates_vectorized()'s metadata
# re-attachment (rep(1:.N, each = <dates of this polygon in the group>)) with
# each > 1 -- every other test has one date per geometry, so each = 1.
# Every 30-day window spans two months, so the monthly test's single bin never
# falls in one month.
poly_dates <- data.frame(
  geom_id = c("poly_1",     "poly_1",     "poly_1",     "poly_2",     "poly_2"),
  date    = c("2003-06-15", "2003-06-20", "2003-02-10", "2003-06-17", "2003-02-14")
)
point_dates <- data.frame(
  point_id = c("point_1",    "point_1",    "point_2"),
  date     = c("2003-06-15", "2003-06-20", "2003-11-03")
)

TRANS_VARS <- c("degree_1", "degree_2")

# estimate_shocks() on an r2e2 parquet. geom_id_col_parquet is always
# "geom_id" (r2e2 renames the geometry's ID column to that).
run_shocks <- function(pd, id_col_df, parquet_path, resolution, work_dir, query,
                       window_spec = "both", time_step_size = 10, disjoint = TRUE) {
  estimate_shocks(
    pd,
    conditions_list = list(
      data_path = parquet_path,
      geom_id = unique(pd[[id_col_df]]),
      trans_type = "polynomial",
      trans_var = TRANS_VARS,
      product_temp_res = resolution
    ),
    geom_id_col_parquet = "geom_id",
    geom_id_col_df = id_col_df,
    date_id_col_df = "date",
    window = 30, start = 0, hist_lags = 3, align = "right",
    time_step_size = time_step_size, window_spec = window_spec, disjoint = disjoint,
    int_threshold = 0, prop_cores = 0.1, max_group_size = 5,
    query = query,
    output_path = file.path(work_dir, "output"),
    error_log_path = file.path(work_dir, "errors"),
    start_date = "2000-01-01", stop_date = "2002-12-31"
  )
}

# Expected table for one geometry set / window_spec / trans_var, from r2e2's
# own parquet read back from disk. pol_dates must use polygon_id/date, as
# expected_shocks_table() expects.
expected_from_r2e2 <- function(parquet_path, pd_std, window_spec, trans_var, resolution, bins = NULL) {
  d_t <- data.table::as.data.table(arrow::read_parquet(parquet_path))
  expected_shocks_table(
    d_t, pd_std, pd_std$polygon_id, window_spec = window_spec,
    window = 30, start = 0, align = "right", hist_lags = 3,
    start_date = "2000-01-01", stop_date = "2002-12-31",
    bins = bins, resolution = resolution,
    trans_type_id = "polynomial", trans_var_id = trans_var
  )
}

output_file <- function(results, query, spec) {
  results$output[basename(results$output) == paste0(query, "_", spec, ".parquet")]
}

# ===============================================================================
# r2e2 output layout
# ===============================================================================
test_that("r2e2() writes the wide parquets estimate_shocks() expects", {
  for (p in c(poly_daily_path, poly_monthly_path, point_daily_path)) expect_true(file.exists(p))

  daily <- arrow::read_parquet(poly_daily_path)
  expect_true(all(c("geom_id", "trans_type", "trans_var") %in% names(daily)))
  expect_setequal(daily$geom_id, c("poly_1", "poly_2"))
  expect_setequal(daily$trans_var, TRANS_VARS)
  expect_true(all(c("2000-01-01", "2003-12-31") %in% names(daily)))

  monthly <- arrow::read_parquet(poly_monthly_path)
  expect_true(all(c("2000-01", "2003-12") %in% names(monthly)))

  # Points: the ID column is renamed to geom_id, whatever the geometry used.
  points <- arrow::read_parquet(point_daily_path)
  expect_true("geom_id" %in% names(points))
  expect_false("point_id" %in% names(points))
  expect_setequal(points$geom_id, c("point_1", "point_2"))
})

# ===============================================================================
# Daily, polygons, both baselines, 10-day bins, two trans_var rows
# ===============================================================================
test_that("daily r2e2 output (polygons): both baselines and both trans_vars match the ground truth", {
  work_dir <- tempfile("shocks_r2e2_daily_")
  dir.create(work_dir)
  on.exit(unlink(work_dir, recursive = TRUE), add = TRUE)

  results <- run_shocks(poly_dates, "geom_id", poly_daily_path, "daily", work_dir, "r2e2_daily")

  # No exclusions or NAs anywhere -> no error log at all.
  expect_null(results$errors)
  expect_length(results$output, 2)

  pd_std <- data.frame(polygon_id = poly_dates$geom_id, date = poly_dates$date)
  bins <- heat:::create_bin_scheme(30, 10, "right", disjoint = TRUE)
  for (spec in c("dynamic", "fixed")) {
    f <- output_file(results, "r2e2_daily", spec)
    out_long <- data.table::as.data.table(arrow::read_parquet(f))
    expect_setequal(unique(out_long$trans_var), TRANS_VARS)
    # Every polygon-date pair appears for both trans_vars: 5 pairs x 3 bins x
    # 6 measures per trans_var.
    expect_equal(as.vector(table(out_long$trans_var)[TRANS_VARS]), c(90L, 90L))
    for (tv in TRANS_VARS) {
      expect_equal(read_actual_shocks(f, trans_var_id = tv),
                   expected_from_r2e2(poly_daily_path, pd_std, spec, tv, "daily", bins = bins),
                   tolerance = 1e-6, label = paste("daily", spec, tv))
    }
  }
})

# ===============================================================================
# Monthly, polygons (monthly_wide.parquet from the same r2e2 call)
# ===============================================================================
test_that("monthly r2e2 output (polygons): both baselines and both trans_vars match the ground truth", {
  work_dir <- tempfile("shocks_r2e2_monthly_")
  dir.create(work_dir)
  on.exit(unlink(work_dir, recursive = TRUE), add = TRUE)

  # Single 30-day bin: both windows span two months, so SDs are defined and
  # no single-month warning is expected.
  results <- run_shocks(poly_dates, "geom_id", poly_monthly_path, "monthly", work_dir, "r2e2_monthly",
                        time_step_size = 30, disjoint = FALSE)

  expect_null(results$errors)
  pd_std <- data.frame(polygon_id = poly_dates$geom_id, date = poly_dates$date)
  for (spec in c("dynamic", "fixed")) {
    f <- output_file(results, "r2e2_monthly", spec)
    for (tv in TRANS_VARS) {
      actual <- read_actual_shocks(f, trans_var_id = tv)
      expect_false(any(is.na(actual$contemp_sd)))
      expect_equal(actual,
                   expected_from_r2e2(poly_monthly_path, pd_std, spec, tv, "monthly"),
                   tolerance = 1e-6, label = paste("monthly", spec, tv))
    }
  }
})

# ===============================================================================
# Daily, points: geometry ID column (point_id) differs from the parquet's (geom_id)
# ===============================================================================
test_that("daily r2e2 output (points): point_id in the dataframe maps onto r2e2's geom_id", {
  work_dir <- tempfile("shocks_r2e2_points_")
  dir.create(work_dir)
  on.exit(unlink(work_dir, recursive = TRUE), add = TRUE)

  results <- run_shocks(point_dates, "point_id", point_daily_path, "daily", work_dir, "r2e2_points",
                        window_spec = "dynamic")

  expect_null(results$errors)
  pd_std <- data.frame(polygon_id = point_dates$point_id, date = point_dates$date)
  bins <- heat:::create_bin_scheme(30, 10, "right", disjoint = TRUE)
  for (tv in TRANS_VARS) {
    actual <- read_actual_shocks(results$output, trans_var_id = tv)
    expect_setequal(unique(actual$geom_id), c("point_1", "point_2"))
    expect_equal(actual,
                 expected_from_r2e2(point_daily_path, pd_std, "dynamic", tv, "daily", bins = bins),
                 tolerance = 1e-6, label = paste("points", tv))
  }
})
