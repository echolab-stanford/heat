# ===============================================================================
# INDEPENDENT HAND CHECK OF estimate_shocks()
# ===============================================================================
#
# Description:
#   The other shocks tests compare estimate_shocks() with ground truth from
#   helper-shocks_expected_values.R. Both encode the same documented rules,
#   written by the same reviewers, so a shared misunderstanding would go
#   unnoticed. This test guards against that: the expected values below were
#   computed independently (on 2026-12-16) directly from the fixture's raw
#   values, in separate code written from the documented rules only, without the
#   helper:
#     - window: the 30 days ending on the interview date (2015-05-03 to
#       2015-06-01 for poly_1);
#     - historic years: the same calendar days in each of the 10 previous years
#       (2005-2014);
#     - contemp mean/SD: mean and sample SD (n - 1) of the 30 values;
#     - hist mean/SD: mean and sample SD of each year's values, ignoring
#       missing values (poly_1 has an NA on 2010-05-15, so 2010 uses 29 values),
#       then the plain average of the 10 yearly values;
#     - shocks: contemp minus hist.
#   The values are hard-coded on purpose. If this test fails, either the
#   package or the documented rules changed: check which before updating them.
#
# Author: Óscar García
# Last Updated: 2026-12-16
#
# ===============================================================================

library(testthat)

required_pkgs <- c("future", "future.callr", "future.apply", "callr")
if (!all(vapply(required_pkgs, requireNamespace, logical(1), quietly = TRUE))) {
  testthat::skip(paste(
    "Skipping the hand check: install the following packages first:",
    paste(required_pkgs, collapse = ", ")
  ))
}

library(heat)

test_that("estimate_shocks() matches values computed by hand for poly_1 (dynamic, 30 days, 10 historic years)", {

  # Computed by hand (see header), poly_1, degree_1, interview date 2015-06-01
  hand <- c(
    contemp_mean = 10.1314333333333,
    contemp_sd   = 12.5030782794046,
    hist_mean    = 10.9620743678161,
    hist_sd      = 11.337400488484,
    mean_shock   = -0.830641034482758,
    sd_shock     = 1.16567779092067
  )

  work_dir <- tempfile("shocks_hand_check_")
  dir.create(work_dir)
  on.exit(unlink(work_dir, recursive = TRUE), add = TRUE)

  pol_dates <- readRDS(testthat::test_path("fixtures", "data", "shocks", "polygon_dates.RDS"))
  pd <- pol_dates[pol_dates$polygon_id == "poly_1", ]

  results <- estimate_shocks(
    pd,
    conditions_list = list(
      data_path = normalizePath(testthat::test_path("fixtures", "data", "shocks", "synthetic_wide_daily.parquet")),
      geom_id = "poly_1",
      trans_type = "polynomial",
      trans_var = "degree_1",
      product_temp_res = "daily"
    ),
    geom_id_col_df = "polygon_id",
    date_id_col_df = "date",
    window = 30,
    hist_lags = 10,
    window_spec = "dynamic",
    output_path = file.path(work_dir, "output")
  )

  out <- as.data.frame(arrow::read_parquet(results$output))
  expect_equal(unique(out$geom_id), "poly_1")
  expect_equal(unique(out$date), "2015-06-01")

  package_values <- stats::setNames(out$value, as.character(out$measure))[names(hand)]
  expect_equal(package_values, hand, tolerance = 1e-10)
})
