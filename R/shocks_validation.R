#' Summarise the shocks measures
#'
#' @description
#' Prints summary statistics and NA counts for each measure in the output of
#' estimate_shocks(), separately for every combination of the output's
#' identifying columns other than geometry and date -- typically trans_type,
#' trans_var, window_type and time_step_id (bin). Values on different scales
#' (e.g. degree_1 and degree_2) or from different baselines are therefore never
#' pooled together.
#'
#' @param results_data A data frame (or data.table) read from the output parquet
#'   of estimate_shocks(), e.g. `arrow::read_parquet(shocks$output)`. When
#'   window_spec = "both" produced two files, they can be combined with `rbind()`.
#' @param trans_var Optional character vector: keep only these trans_var values.
#' @param window_type Optional character vector: keep only these window types
#'   ("dynamic", "fixed").
#'
#' @return Invisibly, a data.table with one row per measure and combination and
#'   columns n, n_na, n_zero, mean, sd, min, q25, median, q75 and max. The same
#'   table is printed, one block per measure.
#'
#' @examples
#' \dontrun{
#'   results <- arrow::read_parquet(shocks$output)
#'   validate_global_summaries(results)
#'   validate_global_summaries(results, trans_var = "degree_1", window_type = "dynamic")
#' }
#' @export
validate_global_summaries <- function(results_data, trans_var = NULL, window_type = NULL) {

  dt <- prepare_shocks_results(results_data, trans_var = trans_var, window_type = window_type)
  group_cols <- shocks_group_cols(dt)

  # NA-safe statistics (a combination can have only NA values, e.g. single-month SDs)
  na_safe <- function(f) function(v) if (all(is.na(v))) NA_real_ else f(v[!is.na(v)])
  q <- function(p) na_safe(function(v) stats::quantile(v, p, names = FALSE))

  summaries <- dt[, list(
    n      = .N,
    n_na   = sum(is.na(value)),
    n_zero = sum(value == 0, na.rm = TRUE),
    mean   = na_safe(mean)(value),
    sd     = na_safe(stats::sd)(value),
    min    = na_safe(min)(value),
    q25    = q(0.25)(value),
    median = q(0.50)(value),
    q75    = q(0.75)(value),
    max    = na_safe(max)(value)
  ), by = c("measure", group_cols)]
  summaries <- order_shocks_combinations(summaries, group_cols)

  cat("=== SUMMARIES BY MEASURE AND", paste(group_cols, collapse = " x "), "===\n\n")
  for (measure_name in ordered_measures(summaries$measure)) {
    cat("Measure:", measure_name, "\n")
    print(summaries[summaries$measure == measure_name, setdiff(names(summaries), "measure"), with = FALSE],
          row.names = FALSE)
    cat("\n")
  }

  invisible(summaries)
}

#' Plot the distribution of each shocks measure
#'
#' @description
#' Draws the density of each measure in the output of estimate_shocks(), with
#' one panel per combination of the output's identifying columns other than
#' geometry and date (typically trans_type, trans_var, window_type and
#' time_step_id), so values on different scales or from different baselines are
#' never pooled. Each panel shows the mean (red, dashed), median (green, dashed)
#' and 5th/95th percentiles (orange, dotted).
#'
#' To keep plots readable when there are many bins, each measure's panels are
#' split into pages of at most `max_panels`: combinations are ordered by
#' transformation and window type, then by bin, and every page is a separate
#' plot titled "(k of K)". Requires the ggplot2 package.
#'
#' @param results_data A data frame (or data.table) read from the output parquet
#'   of estimate_shocks(), e.g. `arrow::read_parquet(shocks$output)`. When
#'   window_spec = "both" produced two files, they can be combined with `rbind()`.
#' @param show_plots A boolean indicating whether to print the plots.
#' @param max_panels A positive integer: the maximum number of panels per plot (default 12).
#' @param trans_var Optional character vector: keep only these trans_var values.
#' @param window_type Optional character vector: keep only these window types
#'   ("dynamic", "fixed").
#'
#' @return A named list with one element per measure, each a list of ggplot
#'   objects (one per page). Measures with no non-NA values are skipped.
#'
#' @examples
#' \dontrun{
#'   results <- arrow::read_parquet(shocks$output)
#'   plots <- validate_measure_distributions(results)
#'   plots$mean_shock[[1]]       # first page of the mean_shock plots
#'   validate_measure_distributions(results, max_panels = 6, trans_var = "degree_1")
#' }
#' @export
validate_measure_distributions <- function(results_data, show_plots = TRUE, max_panels = 12,
                                           trans_var = NULL, window_type = NULL) {

  if (!requireNamespace("ggplot2", quietly = TRUE)) {
    stop("validate_measure_distributions() needs the ggplot2 package. Install it with install.packages(\"ggplot2\").")
  }
  if (!is.numeric(max_panels) || length(max_panels) != 1 || is.na(max_panels) ||
      max_panels < 1 || max_panels != floor(max_panels)) {
    stop("max_panels must be a positive integer")
  }

  dt <- prepare_shocks_results(results_data, trans_var = trans_var, window_type = window_type)
  group_cols <- shocks_group_cols(dt)

  # One panel label per combination, with levels in display order
  combos <- order_shocks_combinations(unique(dt[, group_cols, with = FALSE]), group_cols)
  combo_labels <- do.call(paste, c(combos, sep = " | "))
  dt[, panel := factor(do.call(paste, c(.SD, sep = " | ")), levels = combo_labels), .SDcols = group_cols]

  cat("=== MEASURE DISTRIBUTION PLOTS ===\n\n")
  plots_list <- list()

  for (measure_name in ordered_measures(dt$measure)) {

    dm <- dt[dt$measure == measure_name & !is.na(dt$value)]
    if (nrow(dm) == 0) {
      cat("Skipping", measure_name, ": no non-NA values.\n")
      next
    }

    panels <- levels(droplevels(dm$panel))
    pages <- split(panels, ceiling(seq_along(panels) / max_panels))
    n_pages <- length(pages)
    cat("Creating", n_pages, "plot(s) for", measure_name, "(", length(panels), "panels )\n")

    plots_list[[measure_name]] <- lapply(seq_len(n_pages), function(k) {
      dk <- dm[dm$panel %in% pages[[k]]]
      dk[, panel := factor(as.character(panel), levels = pages[[k]])]
      stats_k <- dk[, list(
        mean = mean(value),
        median = stats::median(value),
        q05 = stats::quantile(value, 0.05, names = FALSE),
        q95 = stats::quantile(value, 0.95, names = FALSE)
      ), by = "panel"]

      title <- paste("Distribution of", measure_name)
      if (n_pages > 1) title <- paste0(title, " (", k, " of ", n_pages, ")")

      ggplot2::ggplot(dk, ggplot2::aes(x = value)) +
        ggplot2::geom_density(fill = "lightblue", alpha = 0.7, color = "darkblue") +
        ggplot2::geom_vline(data = stats_k, ggplot2::aes(xintercept = mean),
                            color = "red", linetype = "dashed", linewidth = 0.8) +
        ggplot2::geom_vline(data = stats_k, ggplot2::aes(xintercept = median),
                            color = "green", linetype = "dashed", linewidth = 0.8) +
        ggplot2::geom_vline(data = stats_k, ggplot2::aes(xintercept = q05),
                            color = "orange", linetype = "dotted", linewidth = 0.6) +
        ggplot2::geom_vline(data = stats_k, ggplot2::aes(xintercept = q95),
                            color = "orange", linetype = "dotted", linewidth = 0.6) +
        ggplot2::facet_wrap(~ panel, scales = "free") +
        ggplot2::labs(
          title = title,
          subtitle = "Mean (red, dashed), median (green, dashed), 5th and 95th percentiles (orange, dotted)",
          x = "Value", y = "Density"
        ) +
        ggplot2::theme_minimal() +
        ggplot2::theme(
          plot.title = ggplot2::element_text(hjust = 0.5, size = 14, face = "bold"),
          plot.subtitle = ggplot2::element_text(hjust = 0.5, size = 9),
          strip.text = ggplot2::element_text(size = 8)
        )
    })
    names(plots_list[[measure_name]]) <- paste0("page_", seq_len(n_pages))

    if (show_plots) {
      for (p in plots_list[[measure_name]]) print(p)
    }
  }

  cat("\nGenerated plots for", length(plots_list), "measure(s). Each element of the returned list holds that measure's page(s).\n")
  plots_list
}

#' Turn the estimate_shocks() error list into one table
#'
#' @description
#' estimate_shocks() returns its errors as a list with up to three entries of
#' different shapes (excluded_polygons, missing_dates, na_in_data). This
#' function flattens them into a single table with one row per problem and
#' prints a short summary (counts by error type and reason, and how many
#' geometries and geometry-dates are affected).
#'
#' Reasons:
#' - "outside_parquet_date_range": the date falls outside the parquet's dates
#'   (error_type "excluded_polygons");
#' - "insufficient_parquet_coverage": the window and baseline do not have
#'   enough days in the parquet, according to int_threshold ("missing_dates");
#' - "insufficient_fixed_range_coverage": the fixed baseline covers too little
#'   of the start_date to stop_date range ("missing_dates");
#' - "na_values_in_data": some of the days used have NA values; the geometry is
#'   still processed, ignoring them ("na_in_data").
#'
#' Two limits come from how the errors are recorded: na_in_data entries are
#' identified by geometry only, so their date is NA; and with
#' window_spec = "both" the errors of the two baselines are merged, so a
#' missing_dates entry with reason "insufficient_parquet_coverage" does not say
#' which baseline excluded it.
#'
#' @param errors The errors returned by estimate_shocks(): either the whole
#'   result (a list with output and errors), its errors element, or the path to
#'   the saved error log (the "_all_errors_log.RDS" file in error_log_path).
#'
#' @return Invisibly, a data.table with columns error_type, geom_id, date
#'   (interview date as "YYYY-MM-DD"; NA for na_in_data), reason, coverage_pct
#'   (for missing_dates: the coverage reached, in percent) and detail (for
#'   na_in_data: the date columns with NA values; for fixed-baseline rejections:
#'   the explanation). Zero rows if there are no errors.
#'
#' @examples
#' \dontrun{
#'   errs <- shocks_errors_table(shocks)
#'   table(errs$reason)
#'
#'   # Remove the interviews that could not be processed from the input
#'   excluded <- errs[errs$error_type != "na_in_data", ]
#'   clean_pairs <- pol_dates[!paste(pol_dates$poly_id, pol_dates$interview_date) %in%
#'                              paste(excluded$geom_id, excluded$date), ]
#' }
#' @export
shocks_errors_table <- function(errors) {

  # Accept the whole estimate_shocks() result, its errors element, or the saved log
  if (is.character(errors) && length(errors) == 1) {
    if (!file.exists(errors)) stop("Error log file not found: ", errors)
    errors <- readRDS(errors)
  }
  if (is.list(errors) && !is.data.frame(errors) && "errors" %in% names(errors) && "output" %in% names(errors)) {
    errors <- errors$errors
  }
  if (!is.null(errors) && (!is.list(errors) || is.data.frame(errors))) {
    stop("errors must be the result of estimate_shocks(), its errors element, or the path to the saved error log.")
  }
  unknown <- setdiff(names(errors), c("excluded_polygons", "missing_dates", "na_in_data"))
  if (length(unknown) > 0) {
    stop("Unrecognised entries in the error list: ", paste(unknown, collapse = ", "))
  }

  empty <- data.table::data.table(error_type = character(0), geom_id = character(0), date = character(0),
                                  reason = character(0), coverage_pct = numeric(0), detail = character(0))
  parts <- list(empty)

  # --- Out of the parquet's date range: a data frame of polygon-date pairs
  ex <- errors$excluded_polygons
  if (!is.null(ex) && nrow(ex) > 0) {
    parts[[length(parts) + 1]] <- data.table::data.table(
      error_type = "excluded_polygons",
      geom_id = as.character(ex$geom_id),
      date = as.character(ex$date),
      reason = "outside_parquet_date_range",
      coverage_pct = NA_real_,
      detail = NA_character_
    )
  }

  # --- Not enough coverage: list(<date> = list(polygons, intersection_pct, [reason, message]))
  md <- errors$missing_dates
  if (length(md) > 0) {
    parts <- c(parts, lapply(md, function(entry) {
      info <- entry[[1]]
      data.table::data.table(
        error_type = "missing_dates",
        geom_id = as.character(info$polygons),
        date = names(entry)[1],
        reason = if (is.null(info$reason)) "insufficient_parquet_coverage" else info$reason,
        coverage_pct = as.numeric(info$intersection_pct),
        detail = if (is.null(info$message)) NA_character_ else info$message
      )
    }))
  }

  # --- NA values: polygon -> date columns with NAs (a polygon can appear once
  # per baseline with window_spec = "both"; merged into one row)
  na <- errors$na_in_data
  if (length(na) > 0) {
    polys <- unique(names(na))
    parts[[length(parts) + 1]] <- data.table::data.table(
      error_type = "na_in_data",
      geom_id = polys,
      date = NA_character_,
      reason = "na_values_in_data",
      coverage_pct = NA_real_,
      detail = vapply(polys, function(p) {
        paste(sort(unique(unlist(na[names(na) == p]))), collapse = ", ")
      }, character(1), USE.NAMES = FALSE)
    )
  }

  tbl <- data.table::rbindlist(parts, use.names = TRUE)
  data.table::setorderv(tbl, c("error_type", "geom_id", "date"), na.last = TRUE)

  # --- Summary
  cat("=== ESTIMATE_SHOCKS ERRORS ===\n")
  if (nrow(tbl) == 0) {
    cat("No errors recorded.\n")
  } else {
    counts <- tbl[, list(rows = .N, geometries = data.table::uniqueN(geom_id)), by = c("error_type", "reason")]
    print(counts, row.names = FALSE)
    dated <- tbl[!is.na(tbl$date)]
    cat(sprintf("\nAffected: %d geometries; %d geometry-dates not processed (excluded or insufficient coverage).\n",
                data.table::uniqueN(tbl$geom_id), nrow(unique(dated[, c("geom_id", "date"), with = FALSE]))))
    if ("na_in_data" %in% tbl$error_type) {
      cat("Geometries with NA values are still processed (NA days are ignored).\n")
    }
  }

  invisible(tbl)
}

#' Check and copy estimate_shocks() results for the validation functions
#'
#' @description
#' Internal helper: checks that results_data looks like estimate_shocks()
#' output, converts it to a data.table (a copy, so the caller's object is never
#' modified), converts measure to character, and applies the optional
#' trans_var / window_type filters.
#'
#' @param results_data A data frame (or data.table) read from the output parquet of estimate_shocks().
#' @param trans_var Optional character vector of trans_var values to keep.
#' @param window_type Optional character vector of window types to keep.
#'
#' @return A data.table.
prepare_shocks_results <- function(results_data, trans_var = NULL, window_type = NULL) {

  if (!is.data.frame(results_data)) {
    stop("results_data must be a data frame read from the output of estimate_shocks(), e.g. arrow::read_parquet(shocks$output).")
  }
  missing_cols <- setdiff(c("geom_id", "date", "measure", "value"), names(results_data))
  if (length(missing_cols) > 0) {
    stop("results_data does not look like estimate_shocks() output; missing column(s): ",
         paste(missing_cols, collapse = ", "))
  }

  dt <- data.table::copy(data.table::as.data.table(results_data))
  dt[, measure := as.character(measure)]

  # Filters are computed outside dt[...] so that the argument names
  # (trans_var, window_type) can't be confused with the columns of the same name.
  if (!is.null(trans_var)) {
    if (!"trans_var" %in% names(dt)) stop("results_data has no trans_var column to filter on.")
    keep <- dt[["trans_var"]] %in% trans_var
    dt <- dt[keep]
  }
  if (!is.null(window_type)) {
    if (!"window_type" %in% names(dt)) stop("results_data has no window_type column to filter on.")
    keep <- dt[["window_type"]] %in% window_type
    dt <- dt[keep]
  }
  if (nrow(dt) == 0) stop("No rows left after filtering by trans_var / window_type.")

  dt
}

#' Identifying columns that define a combination in estimate_shocks() results
#'
#' @description
#' Internal helper: every column except geom_id, date, measure and value, i.e.
#' the metadata columns (e.g. trans_type, trans_var), window_type and
#' time_step_id.
#'
#' @param dt A data.table as returned by prepare_shocks_results().
#'
#' @return A character vector of column names.
shocks_group_cols <- function(dt) {
  setdiff(names(dt), c("geom_id", "date", "measure", "value", "panel"))
}

#' Order combinations for display, with bins in numeric order
#'
#' @description
#' Internal helper: orders a table of combinations by its identifying columns,
#' with time_step_id ordered numerically by bin start and end ("1_7", "8_14",
#' "15_21", ...) rather than alphabetically.
#'
#' @param tbl A data.table with the columns in group_cols (and possibly others).
#' @param group_cols A character vector of identifying columns.
#'
#' @return tbl, reordered (by reference) and returned.
order_shocks_combinations <- function(tbl, group_cols) {
  order_cols <- setdiff(group_cols, "time_step_id")
  if ("time_step_id" %in% group_cols) {
    ids <- as.character(tbl[["time_step_id"]])
    tbl[, bin_start__ := suppressWarnings(as.numeric(sub("_.*$", "", ids)))]
    tbl[, bin_end__ := suppressWarnings(as.numeric(sub("^.*_", "", ids)))]
    order_cols <- c(order_cols, "bin_start__", "bin_end__")
  }
  if ("measure" %in% names(tbl)) order_cols <- c("measure", order_cols)
  data.table::setorderv(tbl, order_cols, na.last = TRUE)
  if ("time_step_id" %in% group_cols) tbl[, c("bin_start__", "bin_end__") := NULL]
  tbl
}

#' Measures in their natural display order
#'
#' @description
#' Internal helper: the six estimate_shocks() measures in their usual order
#' (contemporary, historic, shocks), followed by any other measure names found.
#'
#' @param measures A character vector of measure names.
#'
#' @return A character vector of unique measure names.
ordered_measures <- function(measures) {
  standard <- c("contemp_mean", "contemp_sd", "hist_mean", "hist_sd", "mean_shock", "sd_shock")
  present <- unique(as.character(measures))
  c(intersect(standard, present), setdiff(present, standard))
}
