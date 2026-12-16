# ===============================================================================
# UNIT TESTS FOR THE SHOCKS VALIDATION FUNCTIONS
# ===============================================================================
#
# Description:
#   Tests validate_global_summaries() and validate_measure_distributions()
#   (R/shocks_validation.R) on a small synthetic table shaped like
#   estimate_shocks() output -- no parquet or estimate_shocks() run needed.
#
# Test Strategy:
#   - 5 geometries x 2 dates x 2 trans_var x 2 window_type x 3 bins x 6
#     measures. degree_2 values are scaled by 1000, so pooling trans_vars
#     would be obvious.
#   - Summaries: one row per measure x combination, correct statistics, NA
#     handling, filters, numeric bin order, input not modified.
#   - Plots: one faceted plot per measure, paginated by max_panels, panels in
#     display order, all-NA measures skipped.
#
# Author: Óscar García
# Last Updated: 2026-11-26
#
# ===============================================================================

library(testthat)
library(heat)

MEASURES <- c("contemp_mean", "contemp_sd", "hist_mean", "hist_sd", "mean_shock", "sd_shock")

make_results <- function() {
  grid <- expand.grid(
    geom_id = paste0("g", 1:5),
    date = c("2015-06-01", "2015-07-01"),
    trans_var = c("degree_1", "degree_2"),
    window_type = c("dynamic", "fixed"),
    time_step_id = c("15_21", "1_7", "8_14"),     # deliberately not in numeric order
    measure = MEASURES,
    stringsAsFactors = FALSE
  )
  grid$trans_type <- "polynomial"
  set.seed(42)
  grid$value <- ifelse(grid$trans_var == "degree_2", 1000, 1) * stats::rnorm(nrow(grid))
  data.table::as.data.table(grid)[, c("geom_id", "date", "trans_type", "trans_var",
                                      "window_type", "time_step_id", "measure", "value")]
}

quietly <- function(expr) {
  value <- NULL
  utils::capture.output(value <- expr)
  invisible(value)
}

# ===============================================================================
# validate_global_summaries()
# ===============================================================================

test_that("validate_global_summaries() returns one row per measure and combination", {
  res <- make_results()
  s <- quietly(validate_global_summaries(res))

  expect_equal(nrow(s), 6 * 2 * 2 * 3)          # measures x trans_var x window_type x bins
  expect_true(all(c("measure", "trans_type", "trans_var", "window_type", "time_step_id",
                    "n", "n_na", "n_zero", "mean", "sd", "min", "q25", "median", "q75", "max") %in% names(s)))
  expect_true(all(s$n == 10))                   # 5 geometries x 2 dates
})

test_that("validate_global_summaries() does not pool trans_vars, baselines or bins", {
  res <- make_results()
  s <- quietly(validate_global_summaries(res))

  sel <- res$measure == "mean_shock" & res$trans_var == "degree_2" &
    res$window_type == "fixed" & res$time_step_id == "8_14"
  row <- s[s$measure == "mean_shock" & s$trans_var == "degree_2" &
             s$window_type == "fixed" & s$time_step_id == "8_14"]
  expect_equal(nrow(row), 1)
  expect_equal(row$mean, mean(res$value[sel]))
  expect_equal(row$sd, stats::sd(res$value[sel]))
  expect_equal(row$median, stats::median(res$value[sel]))
})

test_that("validate_global_summaries() counts NAs and returns NA (not NaN) for all-NA combinations", {
  res <- make_results()
  all_na <- res$measure == "contemp_sd" & res$trans_var == "degree_1" &
    res$window_type == "dynamic" & res$time_step_id == "1_7"
  res$value[all_na] <- NA
  s <- quietly(validate_global_summaries(res))

  row <- s[s$measure == "contemp_sd" & s$trans_var == "degree_1" &
             s$window_type == "dynamic" & s$time_step_id == "1_7"]
  expect_equal(row$n_na, 10)
  expect_true(is.na(row$mean) && !is.nan(row$mean))
  expect_true(is.na(row$max))
})

test_that("validate_global_summaries() filters by trans_var and window_type", {
  res <- make_results()
  expect_equal(nrow(quietly(validate_global_summaries(res, trans_var = "degree_1"))), 36)
  expect_equal(nrow(quietly(validate_global_summaries(res, window_type = "fixed"))), 36)
  s <- quietly(validate_global_summaries(res, trans_var = "degree_2", window_type = "dynamic"))
  expect_equal(nrow(s), 18)
  expect_setequal(unique(s$trans_var), "degree_2")
  expect_setequal(unique(s$window_type), "dynamic")
  expect_error(quietly(validate_global_summaries(res, trans_var = "degree_9")), "No rows left")
})

test_that("validate_global_summaries() orders bins numerically", {
  s <- quietly(validate_global_summaries(make_results()))
  one <- s[s$measure == "mean_shock" & s$trans_var == "degree_1" & s$window_type == "dynamic"]
  expect_equal(one$time_step_id, c("1_7", "8_14", "15_21"))
})

test_that("validate_global_summaries() accepts a plain data frame and factor measures, and does not modify its input", {
  res <- make_results()
  df <- as.data.frame(res)
  df$measure <- factor(df$measure)
  df_before <- df
  dt_before <- data.table::copy(res)

  expect_equal(nrow(quietly(validate_global_summaries(df))), 72)
  expect_identical(df, df_before)
  quietly(validate_global_summaries(res))
  expect_identical(res, dt_before)
})

test_that("validate_global_summaries() rejects input that isn't estimate_shocks() output", {
  expect_error(validate_global_summaries(list(a = 1)), "must be a data frame")
  expect_error(validate_global_summaries(data.frame(measure = "x", value = 1)), "missing column")
})

# ===============================================================================
# validate_measure_distributions()
# ===============================================================================

test_that("validate_measure_distributions() makes one faceted plot per measure, panels in display order", {
  skip_if_not_installed("ggplot2")
  plots <- quietly(validate_measure_distributions(make_results(), show_plots = FALSE))

  expect_equal(names(plots), MEASURES)
  expect_true(all(vapply(plots, length, integer(1)) == 1))      # 12 panels <= default max_panels
  p <- plots$mean_shock[[1]]
  expect_s3_class(p, "ggplot")
  expect_equal(levels(p$data$panel)[1:3], c("polynomial | degree_1 | dynamic | 1_7",
                                            "polynomial | degree_1 | dynamic | 8_14",
                                            "polynomial | degree_1 | dynamic | 15_21"))
  expect_equal(nlevels(p$data$panel), 12)
  expect_error(ggplot2::ggplot_build(p), NA)                    # the plot actually builds
})

test_that("validate_measure_distributions() paginates when panels exceed max_panels", {
  skip_if_not_installed("ggplot2")
  plots <- quietly(validate_measure_distributions(make_results(), show_plots = FALSE, max_panels = 5))

  pages <- plots$hist_mean
  expect_length(pages, 3)                                       # 12 panels -> 5 + 5 + 2
  expect_equal(vapply(pages, function(p) nlevels(p$data$panel), integer(1)),
               c(page_1 = 5L, page_2 = 5L, page_3 = 2L))
  expect_equal(pages[[2]]$labels$title, "Distribution of hist_mean (2 of 3)")
  # Pages don't overlap and together cover all 12 combinations
  all_panels <- unlist(lapply(pages, function(p) levels(p$data$panel)))
  expect_equal(length(unique(all_panels)), 12)
})

test_that("validate_measure_distributions() skips measures without values and applies filters", {
  skip_if_not_installed("ggplot2")
  res <- make_results()
  res$value[res$measure == "sd_shock"] <- NA
  plots <- quietly(validate_measure_distributions(res, show_plots = FALSE, trans_var = "degree_1"))

  expect_false("sd_shock" %in% names(plots))
  expect_equal(nlevels(plots$mean_shock[[1]]$data$panel), 6)    # 1 trans_var x 2 window types x 3 bins
  expect_error(quietly(validate_measure_distributions(res, max_panels = 0)), "max_panels must be a positive integer")
})

# ===============================================================================
# shocks_errors_table()
# ===============================================================================

# Synthetic error list with the shapes estimate_shocks() returns (see
# aggregate_shocks_errors() and get_data()).
make_errors <- function() {
  list(
    excluded_polygons = data.frame(geom_id = c("p_out1", "p_out2"),
                                   date = c("1998-05-10", "2017-03-01"),
                                   pol_date_id = c("p_out1_1998_05_10", "p_out2_2017_03_01")),
    missing_dates = list(
      list("2001-01-10" = list(polygons = "p21", intersection_pct = 100 * 40 / 180)),
      list("2015-06-01" = list(polygons = c("p1", "p2"), intersection_pct = 50,
                               reason = "insufficient_fixed_range_coverage",
                               message = "coverage below fixed_range_threshold"))
    ),
    # "both" logs a polygon once per baseline
    na_in_data = list(p3 = c("2010-05-15"), p4 = c("2008-05-25", "2009-05-25"), p3 = c("2010-05-15", "2011-05-15"))
  )
}

test_that("shocks_errors_table() flattens all three error types into one table", {
  errs <- quietly(shocks_errors_table(make_errors()))

  expect_equal(names(errs), c("error_type", "geom_id", "date", "reason", "coverage_pct", "detail"))
  expect_equal(nrow(errs), 2 + 3 + 2)
  expect_equal(as.vector(table(errs$error_type)[c("excluded_polygons", "missing_dates", "na_in_data")]), c(2L, 3L, 2L))

  ex <- errs[errs$error_type == "excluded_polygons"]
  expect_setequal(ex$geom_id, c("p_out1", "p_out2"))
  expect_true(all(ex$reason == "outside_parquet_date_range"))

  md <- errs[errs$error_type == "missing_dates"]
  expect_equal(md[md$geom_id == "p21"]$reason, "insufficient_parquet_coverage")   # no reason field = int_threshold
  expect_equal(md[md$geom_id == "p21"]$coverage_pct, 100 * 40 / 180)
  expect_equal(md[md$geom_id == "p21"]$date, "2001-01-10")
  expect_equal(md[md$geom_id == "p1"]$reason, "insufficient_fixed_range_coverage")
  expect_equal(md[md$geom_id == "p2"]$detail, "coverage below fixed_range_threshold")

  na <- errs[errs$error_type == "na_in_data"]
  expect_true(all(is.na(na$date)))
  expect_equal(na[na$geom_id == "p3"]$detail, "2010-05-15, 2011-05-15")            # duplicates merged
  expect_equal(na[na$geom_id == "p4"]$detail, "2008-05-25, 2009-05-25")
})

test_that("shocks_errors_table() accepts the whole result, the errors element, or the saved log", {
  result <- list(output = "some/path.parquet", errors = make_errors())
  log_path <- tempfile(fileext = ".RDS")
  saveRDS(make_errors(), log_path)
  on.exit(unlink(log_path), add = TRUE)

  from_errors <- quietly(shocks_errors_table(make_errors()))
  expect_identical(quietly(shocks_errors_table(result)), from_errors)
  expect_identical(quietly(shocks_errors_table(log_path)), from_errors)
})

test_that("shocks_errors_table() handles no errors and rejects other input", {
  none <- quietly(shocks_errors_table(list(output = "x.parquet", errors = NULL)))
  expect_equal(nrow(none), 0)
  expect_equal(names(none), c("error_type", "geom_id", "date", "reason", "coverage_pct", "detail"))
  expect_output(shocks_errors_table(NULL), "No errors recorded")

  expect_error(shocks_errors_table(data.frame(a = 1)), "errors must be")
  expect_error(shocks_errors_table(list(something_else = 1)), "Unrecognised entries")
  expect_error(shocks_errors_table(file.path(tempdir(), "no_such_log.RDS")), "not found")
})

test_that("shocks_errors_table() prints counts by type and reason", {
  expect_output(shocks_errors_table(make_errors()), "insufficient_fixed_range_coverage")
  expect_output(shocks_errors_table(make_errors()), "Affected: 7 geometries; 5 geometry-dates not processed")
})

test_that("shocks_errors_table() reads real estimate_shocks() errors", {
  required_pkgs <- c("future", "future.callr", "future.apply", "callr")
  skip_if_not(all(vapply(required_pkgs, requireNamespace, logical(1), quietly = TRUE)),
              "parallelization packages not installed")

  # Fixture: poly_out_1 is outside the parquet's dates; poly_21 fails
  # int_threshold = 0.5 (22.22% coverage); poly_1 has an NA on 2010-05-15,
  # reached by hist_lags = 5.
  pol_dates <- readRDS(testthat::test_path("fixtures", "data", "shocks", "polygon_dates.RDS"))
  pd <- pol_dates[pol_dates$polygon_id %in% c("poly_out_1", "poly_21", "poly_1"), ]
  work_dir <- tempfile("shocks_errors_table_")
  on.exit(unlink(work_dir, recursive = TRUE), add = TRUE)

  expect_warning(
    shocks <- quietly(estimate_shocks(
      pd,
      conditions_list = list(
        data_path = normalizePath(testthat::test_path("fixtures", "data", "shocks", "synthetic_wide_daily.parquet")),
        geom_id = unique(pd$polygon_id), trans_type = "polynomial", trans_var = "degree_1",
        product_temp_res = "daily"
      ),
      geom_id_col_parquet = "geom_id", geom_id_col_df = "polygon_id", date_id_col_df = "date",
      window = 30, start = 0, hist_lags = 5, align = "right", time_step_size = 30,
      window_spec = "dynamic", disjoint = FALSE, int_threshold = 0.5, prop_cores = 0.01,
      max_group_size = 5, query = "errors_table_test",
      output_path = file.path(work_dir, "output"), error_log_path = file.path(work_dir, "errors")
    )),
    "None of the dates in this processing group could be built"
  )

  errs <- quietly(shocks_errors_table(shocks))
  expect_equal(errs[errs$error_type == "excluded_polygons"]$geom_id, "poly_out_1")
  expect_equal(errs[errs$error_type == "excluded_polygons"]$date, "1998-05-10")
  md <- errs[errs$error_type == "missing_dates"]
  expect_equal(md$geom_id, "poly_21")
  expect_equal(md$reason, "insufficient_parquet_coverage")
  expect_equal(md$coverage_pct, 100 * 40 / 180, tolerance = 1e-8)
  expect_equal(errs[errs$error_type == "na_in_data"]$geom_id, "poly_1")
  expect_equal(errs[errs$error_type == "na_in_data"]$detail, "2010-05-15")

  # The saved log gives the same table
  log_file <- list.files(file.path(work_dir, "errors"), pattern = "_all_errors_log\\.RDS$", full.names = TRUE)
  expect_length(log_file, 1)
  expect_identical(quietly(shocks_errors_table(log_file)), errs)
})
