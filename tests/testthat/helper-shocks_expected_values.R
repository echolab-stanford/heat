# ===============================================================================
# INDEPENDENT GROUND-TRUTH HELPERS for the comprehensive estimate_shocks() tests
# ===============================================================================
#
# These helpers independently re-derive "what estimate_shocks() SHOULD
# return" directly from a known data.table (e.g. the synthetic parquet, read
# back from disk), using plain date arithmetic and base R aggregation. They
# deliberately do NOT call window_seq(), daily_shocks(), monthly_shocks(),
# get_data(), shocks(), or estimate_shocks() -- those are the functions
# under test, and calling them here would make "expected" circular.
#
# Currently daily-resolution only (date columns "YYYY-MM-DD"). A monthly
# variant can mirror this once the monthly parquet exists.

#' Reconstruct the contemporary window's date columns, independent of window_seq().
#' Order matches window_seq()'s own output (right-aligned = interview_date
#' backwards; left-aligned = forwards), so it can be indexed with the same
#' bin vectors create_bin_scheme() produces.
#' Leap-day rule (team decision): an interview date of Feb 29 is treated as
#' Feb 28 before building the window.
expected_contemp_dates <- function(interview_date, window, start, align) {
  d <- as.Date(sub("-02-29$", "-02-28", as.character(interview_date)))
  anchor <- if (align == "right") d - start else d + start
  by <- if (align == "right") "-1 day" else "1 day"
  as.character(seq(from = anchor, by = by, length.out = window))
}

#' Reconstruct the "dynamic" historic window: one full-length block per
#' historic year (shift the whole contemp window back by 1..hist_lags full
#' years, same day-of-year pattern), independent of window_seq().
#' Leap-day rule (team decision): a Feb 29 in the contemporary window maps to
#' Feb 28 in EVERY historic year -- including leap years such as 2000. When
#' Feb 28 is also in the window, that year's block then contains Feb 28 twice;
#' expected_measure() drops the duplicate, as the package does via intersect().
#' @return Named list, "lag_<N>" (N = years back), one character vector of
#'   `window` dates per year.
expected_dynamic_hist_dates <- function(interview_date, window, start, align, hist_lags) {
  contemp_dates <- as.Date(expected_contemp_dates(interview_date, window, start, align))
  month_day <- format(contemp_dates, "-%m-%d")
  month_day[month_day == "-02-29"] <- "-02-28"
  lapply(setNames(hist_lags:1, paste0("lag_", hist_lags:1)), function(offset) {
    as.character(as.Date(paste0(
      as.numeric(format(contemp_dates, "%Y")) - offset,
      month_day
    )))
  })
}

#' Reconstruct the "fixed" historic window, independently re-deriving the
#' full keep_tails_threshold / fixed_range_threshold algorithm -- NOT by calling window_seq().
#' @return list(year_blocks = named list "year_<Y>" of NA-padded character
#'   vectors, coverage = Z, accepted = Z >= fixed_range_threshold).
expected_fixed_hist_dates <- function(interview_date, window, start, align,
                                       start_date, stop_date,
                                       keep_tails_threshold = 0.5,
                                       fixed_range_threshold = 0.7) {
  contemp <- expected_contemp_dates(interview_date, window, start, align)
  pattern_month_day <- format(min(as.Date(contemp)), "-%m-%d")

  start_year <- as.numeric(format(as.Date(start_date), "%Y"))
  stop_year  <- as.numeric(format(as.Date(stop_date), "%Y"))
  candidate_years <- start_year:stop_year
  n_years <- length(candidate_years)

  year_blocks <- lapply(candidate_years, function(y) {
    full <- seq(from = as.Date(paste0(y, pattern_month_day)), by = "1 day", length.out = window)
    if (align == "right") full <- sort(full, decreasing = TRUE)
    chr <- as.character(full)
    in_range <- full >= as.Date(start_date) & full <= as.Date(stop_date)
    chr[!in_range] <- NA_character_
    chr
  })
  names(year_blocks) <- paste0("year_", candidate_years)

  for (idx in unique(c(1, n_years))) {
    coverage_y <- sum(!is.na(year_blocks[[idx]])) / window
    if (coverage_y < keep_tails_threshold) year_blocks[[idx]] <- rep(NA_character_, window)
  }

  X <- n_years * window
  Y <- sum(!is.na(unlist(year_blocks)))
  Z <- if (X == 0) 0 else Y / X

  list(year_blocks = year_blocks, coverage = Z, accepted = Z >= fixed_range_threshold)
}

#' Aggregate one measure for one polygon over a set of date columns, directly
#' from the known data.table -- independent of daily_shocks()/monthly_shocks().
#' @param bin Optional logical vector (from create_bin_scheme()) to subset
#'   date_cols before aggregating, for multi-bin tests. NULL = whole window.
expected_measure <- function(d_t, geometry_id, date_cols, bin = NULL, fn = mean,
                              trans_type_id = NULL, trans_var_id = NULL) {
  
  if (!is.null(bin)) date_cols <- date_cols[bin]

  row <- d_t[d_t$geom_id == geometry_id, ]
  if (!is.null(trans_type_id)) row <- row[row$trans_type == trans_type_id, ]
  if (!is.null(trans_var_id))  row <- row[row$trans_var  == trans_var_id, ]
  if (nrow(row) != 1) stop("expected_measure(): expected exactly 1 matching row, got ", nrow(row))

  # unique(): each day counts at most once (see the leap-day note on
  # expected_dynamic_hist_dates()).
  valid_cols <- unique(date_cols[!is.na(date_cols)])
  valid_cols <- valid_cols[valid_cols %in% names(row)]
  if (length(valid_cols) == 0) return(NA_real_)

  fn(as.numeric(row[1, ..valid_cols]), na.rm = TRUE)
}

#' Aggregate a HISTORIC measure the way daily_shocks()/monthly_shocks() do:
#' each year's own mean/sd computed independently, then averaged across
#' years with equal weight (NOT pooled across all raw values). Whether years should instead be weighted by their number of valid days is an open question.
expected_hist_measure <- function(dt, geometry_id, year_blocks, bin = NULL, fn = mean,
                                   trans_type_id = NULL, trans_var_id = NULL) {
  yearly <- sapply(year_blocks, function(cols) {
    if (!is.null(bin)) cols <- cols[bin]
    if (all(is.na(cols))) return(NA_real_)
    expected_measure(dt, geometry_id, cols, fn = fn, trans_type = trans_type_id, trans_var = trans_var_id)
  })
  mean(yearly, na.rm = TRUE)
}

#' MONTHLY products: mean and SD of one bin (contemporary window or one
#' historic year) from a monthly wide data.table -- independent of
#' monthly_shocks(). Intended behaviour:
#'   - Each of the bin's DAYS is mapped to its month; a month's weight is its
#'     share of the bin's days (NA days, e.g. clipped fixed-baseline days, are
#'     dropped first).
#'   - Months not in the parquet, or whose value is NA, are dropped and the
#'     remaining weights rescaled to sum to 1.
#'   - mean = sum(w * x); SD = weighted SD sqrt(sum(w * (x - mean)^2)), or NA
#'     when only ONE month remains (a spread can't be computed from one value).
#'   - No months left -> mean and SD are NA.
#' @param daily_dates Character vector of "YYYY-MM-DD" dates (one window's
#'   positions, in window order).
#' @return Named numeric c(mean = , sd = ).
expected_monthly_stats <- function(d_t, geometry_id, daily_dates, bin = NULL,
                                   trans_type_id = NULL, trans_var_id = NULL) {
  if (!is.null(bin)) daily_dates <- daily_dates[bin]
  daily_dates <- daily_dates[!is.na(daily_dates)]
  if (length(daily_dates) == 0) return(c(mean = NA_real_, sd = NA_real_))

  row <- d_t[d_t$geom_id == geometry_id, ]
  if (!is.null(trans_type_id)) row <- row[row$trans_type == trans_type_id, ]
  if (!is.null(trans_var_id))  row <- row[row$trans_var  == trans_var_id, ]
  if (nrow(row) != 1) stop("expected_monthly_stats(): expected exactly 1 matching row, got ", nrow(row))

  months <- format(as.Date(daily_dates), "%Y-%m")
  share  <- table(months) / length(months)
  m <- names(share)
  w <- as.numeric(share)
  x <- vapply(m, function(mm) if (mm %in% names(row)) as.numeric(row[[mm]][1]) else NA_real_, numeric(1))

  keep <- !is.na(x)
  if (!any(keep)) return(c(mean = NA_real_, sd = NA_real_))
  x <- unname(x[keep])
  w <- w[keep] / sum(w[keep])

  mu <- sum(w * x)
  s  <- if (length(x) == 1) NA_real_ else sqrt(sum(w * (x - mu)^2))
  c(mean = mu, sd = s)
}

#' MONTHLY historic baseline: expected_monthly_stats() per historic year, then
#' the equal-weight average across years of the yearly means and of the
#' yearly SDs (NA years dropped) -- same structure as the daily baseline. If
#' every year is NA, the result is NA (not the NaN that mean(na.rm = TRUE)
#' gives for an all-NA vector).
expected_monthly_hist_stats <- function(d_t, geometry_id, year_blocks, bin = NULL,
                                        trans_type_id = NULL, trans_var_id = NULL) {
  yearly <- vapply(year_blocks, function(cols) {
    expected_monthly_stats(d_t, geometry_id, cols, bin = bin,
                           trans_type_id = trans_type_id, trans_var_id = trans_var_id)
  }, numeric(2))
  avg <- function(v) if (all(is.na(v))) NA_real_ else mean(v, na.rm = TRUE)
  c(mean = avg(yearly["mean", ]), sd = avg(yearly["sd", ]))
}

#' Build the full expected (wide) shocks table for a set of polygons under a
#' single window_spec ("dynamic" or "fixed"), one row per polygon, sorted by
#' geom_id. Shared by the dynamic, fixed, and "both" tests so that "both" is
#' checked against exactly the same ground truth as the single-spec runs.
#' @param d_t The known wide data.table (e.g. the synthetic parquet read back).
#' @param pol_dates data.frame with polygon_id/date columns (one date per polygon).
#' @param polygons Character vector of polygon IDs to compute expected values for.
#' @param window_spec "dynamic" (uses hist_lags) or "fixed" (uses start_date,
#'   stop_date, keep_tails_threshold, fixed_range_threshold).
#' @param bins Named list of logical position vectors (e.g. from
#'   create_bin_scheme()); names become time_step_id. NULL = a single bin
#'   covering the whole window, named "1_<window>" (what create_bin_scheme()
#'   returns when time_step_size == window).
#' @param resolution "daily" (expected_measure()/expected_hist_measure()) or
#'   "monthly" (expected_monthly_stats()/expected_monthly_hist_stats()); d_t
#'   must be the matching parquet.
#' @return data.table with geom_id, time_step_id, contemp_mean, contemp_sd,
#'   hist_mean, hist_sd, mean_shock, sd_shock, sorted by geom_id/time_step_id.
expected_shocks_table <- function(d_t, pol_dates, polygons, window_spec,
                                  window, start, align,
                                  hist_lags = NULL,
                                  start_date = NULL, stop_date = NULL,
                                  keep_tails_threshold = 0.5,
                                  fixed_range_threshold = 0.7,
                                  bins = NULL,
                                  resolution = "daily",
                                  trans_type_id = NULL, trans_var_id = NULL) {

  window_spec <- match.arg(window_spec, c("dynamic", "fixed"))
  resolution  <- match.arg(resolution, c("daily", "monthly"))
  if (is.null(bins)) bins <- stats::setNames(list(rep(TRUE, window)), paste0("1_", window))

  # One expected row per polygon-DATE pair (and bin): a polygon may have
  # several interview dates.
  pairs <- pol_dates[pol_dates$polygon_id %in% polygons, c("polygon_id", "date")]

  expected <- data.table::rbindlist(lapply(seq_len(nrow(pairs)), function(i) {

    g <- pairs$polygon_id[i]
    d <- as.character(pairs$date[i])
    contemp_cols <- expected_contemp_dates(d, window = window, start = start, align = align)

    if (window_spec == "dynamic") {
      hist_blocks <- expected_dynamic_hist_dates(d, window = window, start = start,
                                                 align = align, hist_lags = hist_lags)
    } else {
      fixed_result <- expected_fixed_hist_dates(
        d, window = window, start = start, align = align,
        start_date = start_date, stop_date = stop_date,
        keep_tails_threshold = keep_tails_threshold,
        fixed_range_threshold = fixed_range_threshold
      )
      # A rejected fixed baseline means this polygon wouldn't have normal
      # output at all -- fail loudly rather than silently returning a row
      # that can never match.
      if (!fixed_result$accepted) {
        stop("expected_shocks_table(): fixed baseline rejected for ", g,
             " (coverage = ", round(fixed_result$coverage, 3), ")")
      }
      hist_blocks <- fixed_result$year_blocks
    }

    data.table::rbindlist(lapply(names(bins), function(bin_name) {
      b <- bins[[bin_name]]
      if (resolution == "daily") {
        cm <- expected_measure(d_t, g, contemp_cols, bin = b, fn = mean,
                               trans_type_id = trans_type_id, trans_var_id = trans_var_id)
        cs <- expected_measure(d_t, g, contemp_cols, bin = b, fn = sd,
                               trans_type_id = trans_type_id, trans_var_id = trans_var_id)
        hm <- expected_hist_measure(d_t, g, hist_blocks, bin = b, fn = mean,
                                    trans_type_id = trans_type_id, trans_var_id = trans_var_id)
        hs <- expected_hist_measure(d_t, g, hist_blocks, bin = b, fn = sd,
                                    trans_type_id = trans_type_id, trans_var_id = trans_var_id)
      } else {
        contemp <- expected_monthly_stats(d_t, g, contemp_cols, bin = b,
                                          trans_type_id = trans_type_id, trans_var_id = trans_var_id)
        hist    <- expected_monthly_hist_stats(d_t, g, hist_blocks, bin = b,
                                               trans_type_id = trans_type_id, trans_var_id = trans_var_id)
        cm <- unname(contemp["mean"]); cs <- unname(contemp["sd"])
        hm <- unname(hist["mean"]);    hs <- unname(hist["sd"])
      }

      data.table::data.table(geom_id = g, date = d, time_step_id = bin_name,
                             contemp_mean = cm, contemp_sd = cs,
                             hist_mean = hm, hist_sd = hs,
                             mean_shock = cm - hm, sd_shock = cs - hs)
    }))
  }))

  data.table::setorder(expected, geom_id, date, time_step_id)
  expected
}

# ===============================================================================
# OUTPUT-PARSING HELPERS (read what estimate_shocks() returned into flat tables)
# ===============================================================================

shock_measure_cols <- c("contemp_mean", "contemp_sd", "hist_mean", "hist_sd",
                        "mean_shock", "sd_shock")

#' Read estimate_shocks() output parquet(s) (long format) back into one wide
#' row per polygon and bin, sorted by geom_id/time_step_id, keyless --
#' directly comparable to expected_shocks_table(). For single-window_spec runs
#' only. Deliberately NOT filtered to any polygon set, so unexpected extra
#' polygons in the output make the comparison fail.
#' @param trans_var_id Optional: keep only this trans_var (needed when a run
#'   queried several trans_var rows per polygon, which would otherwise collide
#'   in the dcast).
read_actual_shocks <- function(paths, trans_var_id = NULL) {
  out_long <- data.table::rbindlist(lapply(paths, arrow::read_parquet))
  if (!is.null(trans_var_id)) out_long <- out_long[out_long$trans_var == trans_var_id, ]
  out_wide <- data.table::dcast(out_long, geom_id + date + window_type + time_step_id ~ measure,
                                value.var = "value")
  actual <- out_wide[, c("geom_id", "date", "time_step_id", shock_measure_cols), with = FALSE]
  data.table::set(actual, j = "date", value = as.character(actual$date))
  data.table::setorder(actual, geom_id, date, time_step_id)
  data.table::setkey(actual, NULL)
  actual
}

#' Flatten results$errors$missing_dates into one row per excluded polygon-date.
#' Asserts the documented entry shape, list(<date> = list(polygons,
#' intersection_pct, [reason, message])), and stops with a clear message if
#' an entry has a different shape (e.g. one level flatter).
#' @return data.table with geom_id, date, intersection_pct, reason (entries
#'   without a `reason` field are the plain int_threshold exclusions, labelled
#'   "insufficient_parquet_coverage" -- same default get_data() uses).
flatten_missing_dates <- function(md) {
  data.table::rbindlist(lapply(seq_along(md), function(i) {
    e <- md[[i]]
    well_formed <- is.list(e) && length(e) == 1 && !is.null(names(e)) &&
      is.list(e[[1]]) && !is.null(e[[1]]$polygons)
    if (!well_formed) {
      stop("flatten_missing_dates(): entry ", i, " (name: '", names(md)[i],
           "') is not in the expected list(<date> = list(polygons, intersection_pct, ...)) shape.")
    }
    info <- e[[1]]
    data.table::data.table(
      geom_id = info$polygons,
      date = names(e),
      intersection_pct = info$intersection_pct,
      reason = if (is.null(info$reason)) "insufficient_parquet_coverage" else info$reason
    )
  }))
}

#' NA'd date columns logged in results$errors$na_in_data for one polygon.
#' Merges duplicate entries (window_spec = "both" logs the same polygon once
#' per run).
na_dates_for <- function(na_in_data, geometry_id) {
  sort(unique(unlist(na_in_data[names(na_in_data) == geometry_id])))
}