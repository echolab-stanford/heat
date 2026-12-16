# ===============================================================================
# CREATE TEST DATA FOR UNIT TESTS
# ===============================================================================
#
# Description:
#   This script creates minimal test data for unit testing the shocks estimation pipeline. It generates:
#   - A daily parquet file in the wide format (synthetic_wide_daily.parquet)
#   - A monthly parquet file in the wide format (synthetic_wide_monthly.parquet)
#   - A .RDS file with one interview date per polygon (polygon_dates.RDS)
#
# WARNING:
#   This script will OVERWRITE existing test data files!
#   Only run this when you intentionally want to recreate the test data.
#
# Last Updated: 2026-09-01 12:59:15 CET
# Author: Óscar García
#
# Output Structure:
#   tests/testthat/fixtures/data/shocks/
#     ├── synthetic_wide_daily.parquet   (48 rows: 24 polygons x 2 trans_var; daily 2000-01-01 to 2015-12-31)
#     ├── synthetic_wide_monthly.parquet (48 rows; monthly 2000-01 to 2015-12)
#     └── polygon_dates.RDS              (one interview date per polygon)
#
# ===============================================================================

library(data.table)
library(arrow)

#' Build a synthetic wide-format daily or monthly parquet for shocks testing
#'
#' @param data_dir Output directory.
#' @param start_date, end_date Date range (character, "YYYY-MM-DD"). Make this
#'   span enough years to cover a 5-10 year fixed baseline PLUS room for
#'   deliberate partial-tail-year cases at either end. For monthly, use the
#'   first day of the first and last month (e.g. "2015-12-01").
#' @param resolution "daily" (one "YYYY-MM-DD" column per day) or "monthly"
#'   (one "YYYY-MM" column per month), matching r2e2's wide output.
#' @param geom_ids Vector of polygon/point IDs.
#' @param trans_combos List of list(trans_type=, trans_var=) -- one row per
#'   geom_id x trans_combo, mirroring a real wide parquet where a single
#'   geometry can have multiple transformed variables.
#' @param na_cells Optional data.frame(geom_id=, date=) of specific cells to
#'   force to NA, for exercising the na_in_data error path deliberately
#'   rather than by chance.
#' @param seed_base Integer seed offset; each row gets its own seed
#'   (seed_base + row index) so every row's full date series is independently
#'   reproducible from just knowing this function's inputs.
#' @return list(path=, dt=, dates=) -- dt is the in-memory data.table BEFORE
#'   NA injection is subtracted from it for verification purposes; keep this
#'   around in your test so you can independently compute expected
#'   mean()/sd() directly from these known values (see note below).
#' 
build_synthetic_wide_parquet <- function(
    data_dir,
    start_date = "2000-01-01",
    end_date   = "2015-12-31",
    geom_ids   = c("poly_1", "poly_2", "poly_3"),
    trans_combos = list(
      list(trans_type = "polynomial", trans_var = "degree_1"),
      list(trans_type = "polynomial", trans_var = "degree_2")
    ),
    na_cells = NULL,
    seed_base = 2026,
    file_name = "synthetic_wide_daily.parquet",
    resolution = "daily"
) {

  resolution <- match.arg(resolution, c("daily", "monthly"))
  if (resolution == "daily") {
    dates <- seq(as.Date(start_date), as.Date(end_date), by = "1 day")
    date_cols <- as.character(dates)
  } else {
    dates <- seq(as.Date(start_date), as.Date(end_date), by = "1 month")
    date_cols <- format(dates, "%Y-%m")
  }

  rows <- list()
  row_i <- 1
  for (g in geom_ids) {
    for (tc in trans_combos) {
      # Seeded per (geom_id, trans_combo) row -- NOT per date -- so the
      # entire date series for a row is reproducible from row_i alone, and
      # every row is visibly different from every other.
      set.seed(seed_base + row_i)
      values <- round(runif(length(dates), min = -10, max = 30), 3)
      names(values) <- date_cols

      rows[[row_i]] <- c(
        list(geom_id = g, trans_type = tc$trans_type, trans_var = tc$trans_var),
        as.list(values)
      )
      row_i <- row_i + 1
    }
  }

  dt <- data.table::rbindlist(rows, use.names = TRUE)

  # Deliberate NAs at known (geom_id, date) coordinates, for the na_in_data
  # error path. Applied on top of the returned dt, so `dt` in the return
  # value reflects the FINAL on-disk state (post-NA) -- use it as-is for
  # ground truth, remembering which cells you deliberately NA'd.
  if (!is.null(na_cells)) {
    for (i in seq_len(nrow(na_cells))) {
      g <- na_cells$geom_id[i]
      d <- as.character(na_cells$date[i])
      if (!d %in% names(dt)) stop("NA cell date outside the generated date range: ", d)
      dt[geom_id == g, (d) := NA_real_]
    }
  }

  dir.create(data_dir, recursive = TRUE, showWarnings = FALSE)
  out_path <- file.path(data_dir, file_name)
  arrow::write_parquet(dt, out_path)

  list(path = out_path, dt = dt, dates = dates)
}


# Create vector with polygon ids
N_POLYGONS_IN <- 22
N_POLYGONS_OUT <- 2                          # Polygons with dates that are not found in the parquet
geom_ids_vect <- c(
  paste0("poly_", c(1:N_POLYGONS_IN)), 
  paste0("poly_out_", c(1:N_POLYGONS_OUT))
)

# Create data.frame indicating which polygons have NAs and in which date cells
na_cells_df <- data.frame(
  geom_id = c("poly_1", "poly_2", "poly_3", "poly_4"),
  date = as.Date(c("2010-05-15", "2012-05-20", "2005-06-01", "2008-05-25"))
)

# Build wide parquet
# Run from the package root (e.g. with heat.Rproj open), so test_path() resolves
# to tests/testthat/.
shocks_data_dir <- testthat::test_path("fixtures", "data", "shocks")

built <- build_synthetic_wide_parquet(
  data_dir = shocks_data_dir, 
  start_date = "2000-01-01", 
  end_date = "2015-12-31", 
  geom_ids = geom_ids_vect, 
  na_cells = na_cells_df,
  file_name = "synthetic_wide_daily.parquet"
)

# Monthly parquet: same polygons and trans rows, "YYYY-MM" columns from
# 2000-01 to 2015-12. Interview dates (polygon_dates.RDS) and windows stay in
# days; each bin's days are mapped to months and weighted by their share of
# the bin's days. Different seed_base from the daily parquet, so the values
# aren't just the first 192 daily values again.
#
# NA cells, one per case (30-day right-aligned windows shown as days per month):
#   - poly_5 (2015-07-11: Jun 19 d, Jul 11 d): 2015-06 NA -> contemp uses July
#     only (weight rescaled to 1), so contemp SD is NA (single month).
#   - poly_6 (2015-07-14: Jun 16 d, Jul 14 d): 2012-07 NA -> one historic year
#     (dynamic, hist_lags = 5 reaches 2010-2014) has June only.
#   - poly_7 (2015-07-03: Jun 27 d, Jul 3 d): 2003-06 NA -> only reached by a
#     fixed baseline spanning 2003, not by hist_lags = 5.
#   - poly_8 (2015-07-29: Jun 1 d, Jul 29 d): 2011-06 AND 2011-07 NA -> that
#     historic year has no values at all and drops out of the average.
na_cells_monthly_df <- data.frame(
  geom_id = c("poly_5",  "poly_6",  "poly_7",  "poly_8",  "poly_8"),
  date    = c("2015-06", "2012-07", "2003-06", "2011-06", "2011-07")
)

built_monthly <- build_synthetic_wide_parquet(
  data_dir = shocks_data_dir,
  start_date = "2000-01-01",
  end_date = "2015-12-01",
  geom_ids = geom_ids_vect,
  na_cells = na_cells_monthly_df,
  seed_base = 3026,
  file_name = "synthetic_wide_monthly.parquet",
  resolution = "monthly"
)

# Create polygon-date object
polygon_dates_vect = c(
  c("2015-06-01", "2015-06-10", "2015-06-15", "2015-06-07"), 
  c("2015-07-11", "2015-07-14", "2015-07-03", "2015-07-29"), 
  c("2015-01-30", "2015-01-12", "2015-01-06", "2015-01-04"), 
  c("2015-02-01", "2015-02-28", "2015-02-17", "2015-02-03"), 
  c("2014-03-02", "2015-06-30", "2014-12-02", "2015-12-07"), 
  # Polygons with partial intersection
  c("2001-01-10"), c("2004-02-15"),
  # Polygons with date outside parquet range
  c("1998-05-10", "2017-03-01") 
)

saveRDS(
  data.frame(
    polygon_id = geom_ids_vect, 
    date = polygon_dates_vect
  ), 
  file = file.path(shocks_data_dir, "polygon_dates.RDS")
)




