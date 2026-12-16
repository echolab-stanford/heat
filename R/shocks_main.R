#' @importFrom stringr str_replace_all
#' @importFrom arrow open_dataset write_parquet
#' @importFrom data.table rbindlist data.table setorder setDT melt
#' @importFrom purrr map2 reduce
#' @importFrom rlang expr sym
#' @importFrom dplyr select any_of collect filter mutate pull
NULL


#' Wrapper function for shock estimation
#' 
#' @description
#' Wrapper function to estimates deviations in climate exposure relative to a baseline
#'
#' @param pol_date_pairs A dataframe with unique geometry id and date pairs. The geometry IDs must correspond to those
#'                       in the parquet file with climate measures. Dates must be in date format (eg: "YYYY-MM-DD"). 
#'                       
#' @param conditions_list A named list of conditions to query the parquet file with climate measures. The named conditions 
#'                        should be: 
#'                        1. data_path: A character string with the path to the parquet file.
#'                        2. geom_id: A vector of unique geometry IDs.
#'                        3. trans_type: A character string indicating the type of transformations to be included (e.g., "polynomial").
#'                        4. trans_var: A character string indicating the degrees of the transformation to include.
#'                        5. product_temp_res: A character indicating the temporal resolution of the product. Must be one of the following: "daily" or "monthly" ("yearly" not supported yet). 
#' @param geom_id_col_parquet A character string with the name of the column in the parquet file that identifies the geometries. Default "geom_id", the name r2e2() always uses.
#' @param geom_id_col_df A character string with the name of the column in pol_date_pairs that identifies the geometries.
#' @param date_id_col_df A character string with the name of the column in pol_date_pairs that holds the dates ("YYYY-MM-DD").
#' @param window An integer indicating the length of the data sequence (i.e., the number of temporal units in the data sequence, such as the number of days).
#' @param start An integer indicating the offset in days with respect to the polygon date (default 0). start = 0 anchors the window at the polygon date itself (included as the window's most recent date for align = "right", or its earliest date for align = "left"). start = N (N >= 1) shifts the window N days away from the polygon date, excluding it and the days closer to it from the window entirely.
#' @param hist_lags An integer indicating the number of years to construct the historical baseline. Used when window_spec is "dynamic" or "both" to determine the number of historic years. Has NO effect when window_spec is "fixed" -- the fixed baseline is controlled entirely by start_date/stop_date instead, and is still built even if hist_lags = 0 (a console message notes this when it happens).
#' @param align A character string indicating whether the sequence is left- or right-aligned with respect to the polygon date (default "right").
#'               Left-alignment means that the sequence contains dates AFTER the polygon date. Right-alignment means that the sequence includes dates BEFORE the polygon date.
#' @param time_step_size An integer indicating the number of days in each temporal bin that divides the date sequence (e.g., 10 splits a 30-day window into three bins). Default is the window length: a single bin covering the whole window.
#' @param disjoint A boolean indicating whether the bins are disjoint (days 1-10, 11-20, ...) or cumulative (days 1-10, 1-20, ...). Default is cumulative (disjoint = FALSE). Has no effect with a single bin.
#' @param window_spec A character string indicating whether the historical baseline is dynamic, fixed or both. Must be either "dynamic", "fixed", or "both".
#' @param start_date A character string in date format ("YYYY-MM-DD") indicating the start date of the historical window. Only required if window_spec = "fixed" or window_spec = "both".
#' @param stop_date A character string in date format ("YYYY-MM-DD") indicating the end date of the historical window. Only required if window_spec = "fixed" or window_spec = "both".
#' @param met_cols A vector of columns names in the parquet file that are used as metadata columns.
#' @param max_group_size The maximum number of geometry-date pairs in each processing group, or -1 (default) for no limit. Pairs are first grouped by date proximity (date_tolerance_days); any group larger than max_group_size is then split into chunks of at most that size. Each group reads the parquet once, so -1 (fewer, larger groups) is usually fastest; set a limit only if a group's data does not fit in memory (e.g. very many geometries interviewed on nearby dates with long baselines).
#' @param date_tolerance_days An integer: geometry-date pairs whose dates are at most this many days apart (comparing each date with the previous one, after sorting) are processed in the same group, so they share one read of the parquet. Default 10.
#' @param int_threshold A number between 0 and 1: the minimum share of a date's window and historic baseline days that must be present in the parquet for that date to be processed (default 0.9). Dates below it are excluded and reported in the error log (missing_dates).
#' @param prop_cores A number between 0 and 1: the proportion of available cores to use as parallel workers, i.e. max(1, floor(prop_cores x cores)) workers. Default 0, which runs sequentially (one worker, in the current R session). Parallel workers each read the parquet separately and need heat to be installed; start sequentially and use few workers.
#' @param keep_tails_threshold A float number (0-1) used only when window_spec = "fixed" or "both". The minimum fraction of a boundary year's days (the first and/or last candidate year in the requested start_date/stop_date range) that must fall within that range for the year to be kept at all; below this, the entire boundary year is dropped (replaced with NA) rather than kept as a barely-there sliver. Middle years are never gated by this (they are always fully within range by construction). Default is 0.5.
#' @param fixed_range_threshold A float number (0-1) used only when window_spec = "fixed" or "both". The minimum global coverage (Y/X, where X is the theoretical day count across every candidate year in the requested range and Y is how many of those days are actually usable after clipping/dropping boundary years) required to build the fixed historic baseline for a given date; below this, the date is excluded and an "insufficient_fixed_range_coverage" condition/error entry is logged instead. Default is 0.7.
#' @param query A character string used to name the output file(s), `<query>_<window_type>.parquet`. Default "shocks".
#' @param output_path A character string with the path to the folder where the output should be stored.
#' @param error_log_path A character string with the path to the folder where the error logs are stored. Default: an "errors" subfolder of output_path.
#'
#' @details
#' The function performs the following operations: 
#' - Input validation
#' - Groups polygons by date proximity. This helps decrease the size of the parquet query (i.e., polygons with dates close to each other share date columns, reducing the number of total columns)
#' - Executes the estimation of exposure to climate shocks
#' - Produces error logs, which register different kinds of anomalies. Check below. 
#' - Saves error logs and the results in a long format.  
#' - The error logs register the following anomalies:
#'   1. Dates not in the product's range
#'   2. Not enough data to build historical baselines (according to the int_threshold parameter), and
#'   3. Missing data in the parquet files.
#'
#' Monthly products (product_temp_res = "monthly"): window and bins are still defined in days. Each bin's days are
#' mapped to their months, and each month is weighted by its share of the bin's days (e.g. a 30-day window with
#' 29 days in May and 1 in June gives May a weight of 29/30). Months missing from the parquet or with NA values are
#' dropped and the remaining weights rescaled. The mean is the weighted mean of the monthly values; the SD is the
#' weighted SD of the monthly values around that mean -- the spread across the months the bin touches, NOT
#' day-to-day variability -- and carries little information when only 1-2 months are involved. When a bin has a
#' single month, its SD is NA; bins that fall within a single calendar month are reported in one warning per run,
#' to distinguish these NAs from missing data. Historic measures are computed per year and averaged across years,
#' as for daily products.
#'
#' Performance: each processing group reads the parquet file once, and every read decompresses the needed date
#' columns for all rows of the file. Run time is therefore driven mainly by the number of groups and the number of
#' date columns needed (window length x number of historic years, plus the date span of the group), rather than by
#' the number of polygons. In practice:
#' - Prefer few, large groups: keep max_group_size large (or -1) unless memory is limited, and keep
#'   date_tolerance_days at its default or higher.
#' - Parallel workers each read the file separately and compete for disk access, so more workers can make runs
#'   slower. Start sequential and use few workers.
#' - Longer historic baselines (more hist_lags, or a longer start_date-stop_date range) mean more date columns per
#'   read, so every read gets heavier.
#' - Writing the parquet sorted by geometry ID with many small row groups (e.g. arrow::write_parquet(...,
#'   chunk_size = 1000) after sorting) lets Arrow skip row groups that hold none of a group's polygons, which makes
#'   each read much cheaper.
#'
#' @return A list with:
#' - output: the path(s) to the output parquet file(s), one per baseline (two with window_spec = "both"), or "" if
#'   no valid estimate could be produced;
#' - errors: a list with up to three entries (excluded_polygons, missing_dates, na_in_data; see Details), or NULL if
#'   no errors or anomalies were recorded. shocks_errors_table() turns it into a single table.
#'
#' NULL is returned if nothing could be estimated and no errors were recorded.
#'
#' @examples
#' \dontrun{
#' # Inputs: a wide parquet written by r2e2() (out_format = "wide", with a save_path),
#' # and a data frame with one row per geometry and date
#' pol_dates <- data.frame(
#'   poly_id = c("region_1", "region_2", "region_1"),
#'   interview_date = c("2015-06-01", "2015-06-10", "2016-03-15")
#' )
#' conditions <- list(
#'   data_path = "path/to/daily_wide.parquet",
#'   geom_id = unique(pol_dates$poly_id),
#'   trans_type = "polynomial",
#'   trans_var = c("degree_1", "degree_2"),
#'   product_temp_res = "daily"
#' )
#'
#' # 1. Dynamic baseline: the 30 days before each interview, against the same 30 days
#' #    in each of the 10 previous years (all other arguments use their defaults)
#' shocks_dynamic <- estimate_shocks(
#'   pol_date_pairs = pol_dates, conditions_list = conditions,
#'   geom_id_col_df = "poly_id", date_id_col_df = "interview_date",
#'   window = 30, window_spec = "dynamic", hist_lags = 10,
#'   query = "shocks_dynamic", output_path = "path/to/output"
#' )
#'
#' # 2. Fixed baseline: the same 30-day window in every year from 1981 to 2010, identical
#' #    for all geometries (hist_lags has no effect here)
#' shocks_fixed <- estimate_shocks(
#'   pol_date_pairs = pol_dates, conditions_list = conditions,
#'   geom_id_col_df = "poly_id", date_id_col_df = "interview_date",
#'   window = 30, window_spec = "fixed", hist_lags = 0,
#'   start_date = "1981-01-01", stop_date = "2010-12-31",
#'   query = "shocks_fixed", output_path = "path/to/output"
#' )
#'
#' # 3. Both baselines in one call: one output file per baseline
#' shocks_both <- estimate_shocks(
#'   pol_date_pairs = pol_dates, conditions_list = conditions,
#'   geom_id_col_df = "poly_id", date_id_col_df = "interview_date",
#'   window = 30, window_spec = "both", hist_lags = 10,
#'   start_date = "1981-01-01", stop_date = "2010-12-31",
#'   query = "shocks_both", output_path = "path/to/output"
#' )
#' shocks_both$output   # ".../shocks_both_dynamic.parquet" and ".../shocks_both_fixed.parquet"
#'
#' # 4. Bins: split the 30-day window into 7-day bins (1_7, 8_14, 15_21, 22_28) plus a
#' #    2-day remainder (29_30). Without disjoint = TRUE the bins are cumulative
#' #    (1_7, 1_14, 1_21, 1_28, 1_30).
#' shocks_bins <- estimate_shocks(
#'   pol_date_pairs = pol_dates, conditions_list = conditions,
#'   geom_id_col_df = "poly_id", date_id_col_df = "interview_date",
#'   window = 30, time_step_size = 7, disjoint = TRUE,
#'   window_spec = "dynamic", hist_lags = 10,
#'   query = "shocks_bins", output_path = "path/to/output"
#' )
#'
#' # 5. The 30 days AFTER each date, starting one week later (days 7 to 36 after it)
#' shocks_after <- estimate_shocks(
#'   pol_date_pairs = pol_dates, conditions_list = conditions,
#'   geom_id_col_df = "poly_id", date_id_col_df = "interview_date",
#'   window = 30, start = 7, align = "left",
#'   window_spec = "dynamic", hist_lags = 10,
#'   query = "shocks_after", output_path = "path/to/output"
#' )
#'
#' # 6. A product only available at monthly resolution: the window is still in days;
#' #    each month is weighted by its share of the window's days (see Details)
#' conditions_monthly <- modifyList(conditions, list(
#'   data_path = "path/to/monthly_wide.parquet",
#'   product_temp_res = "monthly"
#' ))
#' shocks_monthly <- estimate_shocks(
#'   pol_date_pairs = pol_dates, conditions_list = conditions_monthly,
#'   geom_id_col_df = "poly_id", date_id_col_df = "interview_date",
#'   window = 30, window_spec = "dynamic", hist_lags = 10,
#'   query = "shocks_monthly", output_path = "path/to/output"
#' )
#'
#' # 7. Large runs: use a quarter of the available cores as parallel workers, and cap
#' #    groups at 500 geometry-date pairs if one group's data does not fit in memory
#' #    (see Details, Performance)
#' shocks_large <- estimate_shocks(
#'   pol_date_pairs = pol_dates, conditions_list = conditions,
#'   geom_id_col_df = "poly_id", date_id_col_df = "interview_date",
#'   window = 30, window_spec = "dynamic", hist_lags = 10,
#'   prop_cores = 0.25, max_group_size = 500,
#'   query = "shocks_large", output_path = "path/to/output"
#' )
#'
#' # Inspecting the results
#' results <- arrow::read_parquet(shocks_dynamic$output)
#' shocks_errors_table(shocks_dynamic)          # what could not be processed, and why
#' validate_global_summaries(results)           # summaries per measure and combination
#' validate_measure_distributions(results)      # density plots per measure
#' }
#'
#' @export
estimate_shocks <- function(
    pol_date_pairs,
    conditions_list,
    geom_id_col_parquet = "geom_id",
    geom_id_col_df,
    date_id_col_df,
    window,
    start = 0,
    hist_lags,
    align = "right",
    time_step_size = window,
    window_spec,
    disjoint = FALSE,
    int_threshold = 0.9,
    prop_cores = 0,
    max_group_size = -1,
    query = "shocks",
    output_path,
    error_log_path = file.path(output_path, "errors"),
    start_date = NULL,
    stop_date = NULL,
    met_cols = c("trans_type", "trans_var"),
    date_tolerance_days = 10,
    keep_tails_threshold = 0.5,
    fixed_range_threshold = 0.7
    ){

  # ------------------------ Input Validation ----------------------
  pol_date_pairs <- validate_estimate_shocks_inputs(
    pol_date_pairs = pol_date_pairs,
    conditions_list = conditions_list,
    geom_id_col_df = geom_id_col_df,
    date_id_col_df = date_id_col_df,
    window = window,
    start = start,
    hist_lags = hist_lags,
    align = align,
    time_step_size = time_step_size,
    window_spec = window_spec,
    int_threshold = int_threshold,
    prop_cores = prop_cores,
    output_path = output_path,
    error_log_path = error_log_path,
    start_date = start_date,
    stop_date = stop_date,
    disjoint = disjoint,
    max_group_size = max_group_size,
    keep_tails_threshold = keep_tails_threshold,
    fixed_range_threshold = fixed_range_threshold
  )

  # ------------------------ Climate data context ----------------------
  climate_context <- prepare_climate_context(
    pol_date_pairs = pol_date_pairs,
    conditions_list = conditions_list,
    geom_id_col_parquet = geom_id_col_parquet,
    met_cols = met_cols,
    window_spec = window_spec,
    start_date = start_date,
    stop_date = stop_date,
    int_threshold = int_threshold,
    query = query,
    output_path = output_path,
    error_log_path = error_log_path
  )
  pol_date_pairs <- climate_context$pol_date_pairs
  prod_res <- climate_context$prod_res
  climate_dates <- climate_context$climate_dates
  excluded_pols <- climate_context$excluded_pols

  # ------------------------------ Pre Processing ----------------------------------
  grouping <- group_polygons_for_processing(
    pol_date_pairs = pol_date_pairs,
    date_tolerance_days = date_tolerance_days,
    max_group_size = max_group_size,
    prop_cores = prop_cores
  )
  pol_date_pairs_grouped <- grouping$pol_date_pairs_grouped
  n_groups <- grouping$n_groups
  n_workers <- grouping$n_workers

  # Monthly products: one warning (not one per polygon-bin) if some bins fall
  # within a single calendar month, whose SD is then NA by construction rather
  # than because of missing data. 
  if (prod_res == "monthly"){
    warn_single_month_bins(pol_date_pairs, window = window, start = start, align = align,
                           time_step_size = time_step_size, disjoint = disjoint)
  }

  #  -------------------------- Shocks estimation ---------------------------
  # Build the list of (window_spec, start_date, stop_date) combinations to
  # run: one for "dynamic" or "fixed" alone, two (dynamic then fixed, same
  # order as before) for "both". 
  window_spec_runs <- switch(
    window_spec,
    "dynamic" = list(list(spec = "dynamic", start_date = NULL, stop_date = NULL)),
    "fixed"   = list(list(spec = "fixed", start_date = start_date, stop_date = stop_date)),
    "both"    = list(
      list(spec = "dynamic", start_date = NULL, stop_date = NULL),
      list(spec = "fixed", start_date = start_date, stop_date = stop_date)
    )
  )

  for (run in window_spec_runs) {
    cat("Estimating shocks with", run$spec, "window \n")
    shocks(
      pol_date_pairs_grouped = pol_date_pairs_grouped,
      conditions = conditions_list,
      geom_id_col = geom_id_col_parquet,
      window = window,
      start = start,
      hist_lags = hist_lags,
      align = align,
      time_step_size = time_step_size,
      window_spec = run$spec,
      prod_res = prod_res,
      start_date = run$start_date,
      stop_date = run$stop_date,
      met_cols = met_cols,
      climate_dates = climate_dates,
      int_threshold = int_threshold,
      keep_tails_threshold = keep_tails_threshold,
      fixed_range_threshold = fixed_range_threshold,
      query = query,
      n_groups = n_groups,
      disjoint = disjoint,
      n_workers = n_workers,
      output_path = output_path,
      error_log_path = error_log_path
    )
  }

  # ------------------------- Error logs ---------------------------------
  aggregate_shocks_errors(
    error_log_path = error_log_path,
    output_path = output_path,
    query = query,
    window_spec = window_spec,
    int_threshold = int_threshold,
    excluded_pols = excluded_pols
  )
}


#' Validate and prepare estimate_shocks() inputs
#'
#' @description
#' Runs estimate_shocks()'s pure input-validation checks (no parquet I/O):
#' checks that the Suggests-tier parallelization packages are installed,
#' renames pol_date_pairs to the standard geom_id/date columns and adds the
#' composite pol_date_id (via create_pairs()), filters pol_date_pairs to the
#' geometries listed in conditions_list, and validates the numeric/character
#' parameters (via validate_inputs()) plus the output/error-log paths and the
#' start_date/stop_date requirement for window_spec = "fixed"/"both". Also
#' prints the hist_lags = 0 note when window_spec is "fixed"/"both" 
#'
#' @param pol_date_pairs A dataframe with unique geometry id and date pairs. Inherited from estimate_shocks.
#' @param conditions_list A named list of conditions to query the parquet file with climate measures. Inherited from estimate_shocks.
#' @param geom_id_col_df a character string indicating the name of the column in the that identifies the geometries. Inherited from estimate_shocks.
#' @param date_id_col_df a character string indicating the name of the column in the dataframe that identifies the dates. Inherited from estimate_shocks.
#' @param window An integer indicating the length of the data sequence. Inherited from estimate_shocks.
#' @param start An integer indicating the offset in days with respect to the polygon date. Inherited from estimate_shocks.
#' @param hist_lags An integer indicating the number of years to construct the historical baseline. Inherited from estimate_shocks.
#' @param align A character string indicating whether the sequence is left- or right-aligned with respect to the polygon date. Inherited from estimate_shocks.
#' @param time_step_size An integer indicating the number of days in each temporal bin that divides the date sequence. Inherited from estimate_shocks.
#' @param window_spec A character string indicating whether the historical baseline is dynamic, fixed or both. Inherited from estimate_shocks.
#' @param int_threshold A float number indicating the minimum threshold that date sequences must intersect with the date columns in the parquet file to be considered valid. Inherited from estimate_shocks.
#' @param prop_cores A float number indicating the proportion of cores to use for parallelization. Inherited from estimate_shocks.
#' @param output_path A character string with the path to the folder where the output should be stored. Inherited from estimate_shocks.
#' @param error_log_path A character string with the path to the folder where the error logs are stored. Inherited from estimate_shocks.
#' @param start_date A character string in date format ("YYYY-MM-DD") indicating the start date of the historical window. Only required if window_spec = "fixed" or window_spec = "both". Inherited from estimate_shocks.
#' @param stop_date A character string in date format ("YYYY-MM-DD") indicating the end date of the historical window. Only required if window_spec = "fixed" or window_spec = "both". Inherited from estimate_shocks.
#' @param disjoint A single TRUE or FALSE indicating whether the bins are disjoint or cumulative. Inherited from estimate_shocks.
#' @param max_group_size -1 (no limit) or a positive integer indicating the maximum number of polygons in each processing group. Inherited from estimate_shocks.
#' @param keep_tails_threshold A float number between 0 and 1. Only used when window_spec = "fixed" or "both". Inherited from estimate_shocks.
#' @param fixed_range_threshold A float number between 0 and 1. Only used when window_spec = "fixed" or "both". Inherited from estimate_shocks.
#'
#' @return pol_date_pairs, renamed to the standard geom_id/date columns (with pol_date_id added) and filtered to the geometries present in conditions_list$geom_id.
validate_estimate_shocks_inputs <- function(
    pol_date_pairs,
    conditions_list,
    geom_id_col_df,
    date_id_col_df,
    window,
    start,
    hist_lags,
    align,
    time_step_size,
    window_spec,
    int_threshold,
    prop_cores,
    output_path,
    error_log_path,
    start_date,
    stop_date,
    disjoint,
    max_group_size,
    keep_tails_threshold,
    fixed_range_threshold
){

  # Ensure all required packages are installed
  check_packages()

  # Add polygon-date unique ID for downstream processing
  pol_date_pairs <- create_pairs(pol_date_pairs, geom_id_col = geom_id_col_df, date_id_col = date_id_col_df) # Add renaming columns ids

  # Validate inputs. Runs before the geom_id filter below so that a
  # conditions_list without geom_id gets its own clear error, rather than the
  # "no polygons match" one.
  validate_inputs(pol_date_pairs, conditions_list, window, start, hist_lags, align, time_step_size, prop_cores, int_threshold,
                  window_spec = window_spec, disjoint = disjoint, max_group_size = max_group_size,
                  keep_tails_threshold = keep_tails_threshold, fixed_range_threshold = fixed_range_threshold)

  # Filter-out polygons not in conditions list
  keep_geoms <- conditions_list[["geom_id"]]
  dropped_geoms <- setdiff(unique(pol_date_pairs$geom_id), keep_geoms)
  pol_date_pairs <- pol_date_pairs %>% filter(geom_id %in% keep_geoms)
  if (nrow(pol_date_pairs) == 0) {
    stop("None of the polygons in pol_date_pairs are listed in conditions_list$geom_id. Check that both use the same polygon IDs.")
  }
  if (length(dropped_geoms) > 0) {
    cat(paste0(
      length(dropped_geoms), " polygon(s) in pol_date_pairs are not in conditions_list$geom_id and will not be processed",
      if (length(dropped_geoms) <= 10) paste0(": ", paste(dropped_geoms, collapse = ", ")),
      ".\n"
    ))
  }
  print(paste("Rows pol_date pairs:", nrow(pol_date_pairs)))

  if(is.null(output_path) | is.null(error_log_path)){stop("Please provide an output and/or and error log path.")}
  if(window_spec %in% c("fixed", "both") && (is.null(start_date) | is.null(stop_date))){stop("Provide a start date and stop date if window_spec is fixed or both.")}

  # start_date/stop_date must be real YYYY-MM-DD dates, in order (fixed/both
  # only -- dynamic ignores them). 
  if (window_spec %in% c("fixed", "both")) {
    for (nm in c("start_date", "stop_date")) {
      v <- as.character(get(nm))
      if (length(v) != 1 || is.na(v) || !grepl("^\\d{4}-\\d{2}-\\d{2}$", v) || is.na(as.Date(v, format = "%Y-%m-%d"))) {
        stop(nm, " must be a single date in YYYY-MM-DD format (e.g., 2000-01-01)")
      }
    }
    if (as.Date(start_date) > as.Date(stop_date)) {
      stop("start_date must be on or before stop_date")
    }
  }
  if(window_spec %in% c("fixed", "both") && hist_lags == 0){
    cat("------------------------------------------------------------------------------------------------\n")
    cat("NOTE: hist_lags = 0 has no effect on the fixed historic baseline.\n")
    cat("A fixed historic baseline will still be built between start_date and stop_date, NOT skipped.\n")
    cat("hist_lags only determines whether a *dynamic* historic baseline is built (and how many years); it does not control the fixed baseline, which is controlled entirely by start_date/stop_date.\n")
    if (window_spec == "both"){
      cat("Since window_spec = 'both': the DYNAMIC half will return NA for hist_mean/hist_sd (hist_lags = 0 means 'no dynamic baseline'), while the FIXED half will still be built normally.\n")
    }
    cat("------------------------------------------------------------------------------------------------\n")
  }

  pol_date_pairs
}


#' Prepare the parquet climate-data context for estimate_shocks()
#'
#' @description
#' Opens the wide-format parquet file, filters pol_date_pairs to the
#' geometries actually present in it, derives climate_dates (the parquet's
#' actual date columns) and excluded_pols (polygon-dates outside the
#' parquet's date range) for both daily and monthly resolutions, validates
#' the parquet's metadata columns and the fixed-window range, creates the
#' output/error-log directories, and clears out any error logs AND any
#' output parquet(s) matching this run's `query` left over from a previous
#' run.
#'
#' @param pol_date_pairs pol_date_pairs as returned by validate_estimate_shocks_inputs() (already renamed/filtered).
#' @param conditions_list A named list of conditions to query the parquet file with climate measures. Inherited from estimate_shocks.
#' @param geom_id_col_parquet a character string indicating the name of the column in the parquet file that identifies the geometries. Inherited from estimate_shocks.
#' @param met_cols A vector of columns names in the parquet file that are used as metadata columns. Inherited from estimate_shocks.
#' @param window_spec A character string indicating whether the historical baseline is dynamic, fixed or both. Inherited from estimate_shocks.
#' @param start_date A character string in date format ("YYYY-MM-DD") indicating the start date of the historical window. Only required if window_spec = "fixed" or window_spec = "both". Inherited from estimate_shocks.
#' @param stop_date A character string in date format ("YYYY-MM-DD") indicating the end date of the historical window. Only required if window_spec = "fixed" or window_spec = "both". Inherited from estimate_shocks.
#' @param int_threshold A float number indicating the minimum threshold that date sequences must intersect with the date columns in the parquet file to be considered valid. Inherited from estimate_shocks.
#' @param query A character string with the name given to the output. Inherited from estimate_shocks.
#' @param output_path A character string with the path to the folder where the output should be stored. Inherited from estimate_shocks.
#' @param error_log_path A character string with the path to the folder where the error logs are stored. Inherited from estimate_shocks.
#'
#' @return A named list with:
#' - pol_date_pairs: further filtered to geometries present in the parquet and within its date range
#' - prod_res: the product's temporal resolution ("daily" or "monthly")
#' - climate_dates: the parquet's actual date columns
#' - excluded_pols: polygon-date pairs excluded because their date fell outside the parquet's date range (needed later for error reporting)
prepare_climate_context <- function(
    pol_date_pairs,
    conditions_list,
    geom_id_col_parquet,
    met_cols,
    window_spec,
    start_date,
    stop_date,
    int_threshold,
    query,
    output_path,
    error_log_path
){

  # Ensure product resolution is specified
  prod_res <- conditions_list[["product_temp_res"]]
  if (is.null(prod_res) || length(prod_res) == 0 || !(prod_res %in% c("daily", "monthly"))) {
    stop("product_temp_res must be specified in the conditions list as daily or monthly.")
  }

  # Create intermediary directories for outputs and error logs if they do not already exist
  required_folders <- list(
    output = c("intermediate", "final"),
    errors = c("intermediate")
  )

  create_dirs(output_path, required_folders$output)
  create_dirs(error_log_path, required_folders$errors)

  cat("Intermediate parquet files will be written to", file.path(output_path, "intermediate"), " and then deleted.\n")
  cat("The final parquet file will be written to", file.path(output_path, "final"), ".\n")
  cat("If errors are found, the error log will be returned and written to", file.path(error_log_path), ".\n")

  # Make sure the data path is included in the conditions list
  if (is.null(conditions_list$data_path) || conditions_list$data_path == "") {
    stop("Please provide the path to the parquet file by including it in the conditions list with the name data_path")
  }

  # Exclude geometry-interview dates for which we do not have climate data in the parquet file and geometries not in the parquet
  tryCatch({
    # Load parquet
    p <- arrow::open_dataset(conditions_list$data_path)
  }, error = function(e) {
    stop("Could not open the parquet file: ", e$message)
  })

  geoms_in_parquet <- p %>% dplyr::select(dplyr::any_of(geom_id_col_parquet)) %>% dplyr::pull(as_vector = TRUE) %>% unique()
  pol_date_pairs <- pol_date_pairs %>% dplyr::filter(geom_id %in% geoms_in_parquet)
  print(paste("Processing", nrow(pol_date_pairs), "geometry-date pairs."))


  if (prod_res == "daily"){
    climate_dates <- colnames(p)[grepl("^\\d{4}-\\d{2}-\\d{2}$", colnames(p))]
    if (length(climate_dates) == 0){stop("The resolution in the parquet file is different from that indicated in the conditions list.")}
    print("Current date range in parquet:")
    print(paste("From:", min(climate_dates), "To:", max(climate_dates)))
    print("Date range in polygon-date dataframe:")
    print(paste("From:", min(pol_date_pairs$date), "To:", max(pol_date_pairs$date)))
    min_d <- as.Date(min(climate_dates))
    max_d <- as.Date(max(climate_dates))

    orig_nrow <- nrow(pol_date_pairs)
    excluded_pols <- pol_date_pairs[as.Date(pol_date_pairs$date) < min_d | as.Date(pol_date_pairs$date) > max_d, ]
    excluded_dates <- excluded_pols$date
    pol_date_pairs <- pol_date_pairs[as.Date(pol_date_pairs$date) >= min_d & as.Date(pol_date_pairs$date) <= max_d, ]

    filtered_nrow <- nrow(pol_date_pairs)
    if(filtered_nrow == 0){stop("There are no polygons to process as all the interview dates are outside the date range of the parquet file.")}
    print(paste("Kept", filtered_nrow, "out of", orig_nrow, "polygon-date pairs (the dropped polygon-dates were out of range) | ~", 100 * round((filtered_nrow/orig_nrow), 2), "% kept."))

    # Explicitly print dates not found in dataset
    if (length(excluded_dates) == 0) {
      print("Dates excluded: no dates excluded")
    } else {
      print(paste("Dates excluded:", sort(unique(excluded_dates))))
    }

  } else if (prod_res == "monthly"){
    climate_dates <- colnames(p)[grepl("^\\d{4}-\\d{2}$", colnames(p))]
    if (length(climate_dates) == 0){stop("The resolution in the parquet file is different from that indicated in the conditions list.")}
    print("Current date range in parquet:")
    print(paste("From:", min(climate_dates), "To:", max(climate_dates)))
    pol_date_pairs$date_month_fmt <- as.character(format(as.Date(pol_date_pairs$date), "%Y-%m"))
    print("Date range in polygon-date dataframe:")
    print(paste("From:", min(pol_date_pairs$date_month_fmt), "To:", max(pol_date_pairs$date_month_fmt)))
    # "YYYY-MM" strings cannot be parsed by as.Date() directly (no day
    # component), so pad with "-01" to get a comparable Date. This only
    # affects these local comparison variables -- climate_dates itself is
    # left untouched so it still matches the parquet's actual column names.
    min_d <- as.Date(paste0(min(climate_dates), "-01"))
    max_d <- as.Date(paste0(max(climate_dates), "-01"))

    orig_nrow <- nrow(pol_date_pairs)
    excluded_pols <- pol_date_pairs[as.Date(paste0(pol_date_pairs$date_month_fmt, "-01")) < min_d | as.Date(paste0(pol_date_pairs$date_month_fmt, "-01")) > max_d, ]
    excluded_dates <- excluded_pols$date
    pol_date_pairs <- pol_date_pairs[as.Date(paste0(pol_date_pairs$date_month_fmt, "-01")) >= min_d & as.Date(paste0(pol_date_pairs$date_month_fmt, "-01")) <= max_d, ]

    filtered_nrow <- nrow(pol_date_pairs)
    if(filtered_nrow == 0){stop("No polygons to process as the interview dates are outside the date range of the parquet file.")}
    print(paste("Kept", filtered_nrow, "out of", orig_nrow, "polygon-date pairs (dropped polygons were out of range) | ~", 100 * round((filtered_nrow/orig_nrow), 2), "% kept."))

    # Explicitly print dates not found in dataset
    if (length(excluded_dates) == 0) {
      print("Dates excluded: no dates excluded")
    } else {
      print(paste("Dates excluded:", sort(unique(excluded_dates))))
    }
  }

  # Check metadata columns are correct
  metadata_cols <- setdiff(colnames(p), climate_dates)
  miss_cols_metad_b <- sapply(met_cols, function(x){if(x %in% metadata_cols){return(FALSE)} else {return(TRUE)}})
  miss_cols_metad <- met_cols[miss_cols_metad_b]
  if (length(miss_cols_metad) > 0){
    stop(paste("These metadata columns are not in the parquet file:", miss_cols_metad))
  }

  # Check that historic fixed window range is in the parquet
  if (window_spec == "fixed" | window_spec == "both"){
    if (prod_res == "daily"){
      if (as.Date(start_date) < as.Date(min_d)){
        cat("------------------------------------------------------------------------------------------------\n")
        cat("WARNING:\n The fixed window starts outside of the product's range.\n Some sequences will be lost if they do not meet the intersection threshold of", 100 * int_threshold, "%.\n")
        cat("------------------------------------------------------------------------------------------------\n")
      }
    } else if(prod_res == "monthly"){
      if (as.Date(paste0(as.character(format(as.Date(start_date), "%Y-%m")), "-01")) < min_d){
        cat("------------------------------------------------------------------------------------------------\n")
        cat("WARNING:\n The fixed window starts outside of the product's range.\n Some sequences will be lost if they do not meet the intersection threshold of", 100 * int_threshold, "%.\n")
        cat("------------------------------------------------------------------------------------------------\n")
      }
    }
  }

  # Erase previous error logs if they exist
  previous_logs <- dir(path = file.path(error_log_path, "intermediate"), pattern = ".*error_log_", full.names = TRUE)
  if(length(previous_logs) !=0){
    cat("WARNING: deleting all previously existing error logs found in", file.path(error_log_path, "intermediate") ,".\n")
    unlink(previous_logs, recursive = TRUE)
  }

  # Erase previous final output parquet(s) matching this run's query, if any
  # exist. Without this, a run that produces zero valid output (e.g. every
  # polygon-date gets excluded) would leave aggregate_shocks_errors()'s
  # dir()-based "does an output file already exist" check silently finding a
  # STALE file from an earlier, successful run with the same query name --
  # reporting old data as if it were this run's real output, with no error
  # or warning to indicate it's stale.
  previous_outputs <- dir(path = file.path(output_path, "final"), pattern = paste0(query, ".*\\.parquet$"), full.names = TRUE)
  if(length(previous_outputs) != 0){
    cat("WARNING: deleting all previously existing output parquet(s) matching query '", query, "' found in", file.path(output_path, "final") ,".\n")
    unlink(previous_outputs, recursive = TRUE)
  }

  list(
    pol_date_pairs = pol_date_pairs,
    prod_res = prod_res,
    climate_dates = climate_dates,
    excluded_pols = excluded_pols
  )
}


#' Group polygon-date pairs for processing and configure workers
#'
#' @description
#' Groups pol_date_pairs by date proximity (so nearby polygon-dates share
#' parquet date-column queries), splits any oversized groups, and computes
#' how many workers to use for the shocks-estimation step.
#'
#' @param pol_date_pairs pol_date_pairs as returned by prepare_climate_context() (already filtered to the parquet's geometries and date range).
#' @param date_tolerance_days An integer indicating the maximum number of dates that two polygon interviews should be apart to consider them part of two different polygon groups. Inherited from estimate_shocks.
#' @param max_group_size A positive integer indicating the maximum number of polygons in each processing group, or -1 for no limit. Inherited from estimate_shocks.
#' @param prop_cores A float number indicating the proportion of cores to use for parallelization. Inherited from estimate_shocks.
#'
#' @return A named list with:
#' - pol_date_pairs_grouped: pol_date_pairs with a date_group column added
#' - n_groups: the total number of processing groups
#' - n_workers: the number of workers to use (n_workers = 1 triggers the in-process sequential fallback in shocks())
group_polygons_for_processing <- function(
    pol_date_pairs,
    date_tolerance_days,
    max_group_size,
    prop_cores
){

  # Group polygons by date
  print(paste("Grouping polygons by date proximity (tolerance:", date_tolerance_days, "days)"))
  pol_date_pairs_grouped <- group_polygons_by_date(pol_date_pairs, tolerance_days = date_tolerance_days)

  # Ensure all groups have at most max_group_size_polygons
  pol_date_pairs_grouped <- split_large_groups(pol_date_pairs_grouped, max_group_size)

  # Show grouping results
  n_groups <- max(pol_date_pairs_grouped$date_group)
  group_sizes <- table(pol_date_pairs_grouped$date_group)

  print(paste("Created", n_groups, "date groups."))
  print("Group sizes:")
  print(as.vector(group_sizes))

  # Set workers
  n_workers <- max(1, floor(prop_cores * future::availableCores()))
  cat("Using", n_workers, "cores.\n")

  list(
    pol_date_pairs_grouped = pol_date_pairs_grouped,
    n_groups = n_groups,
    n_workers = n_workers
  )
}


#' Aggregate estimate_shocks() error logs and determine the final output
#'
#' @description
#' Reads back the intermediate missing_cols_error_log_*/NA_data_error_log_*
#' RDS files written during shocks estimation, combines them with
#' excluded_pols (computed earlier in prepare_climate_context()) into a
#' single named error list, saves it to error_log_path, removes the
#' intermediate files, and determines the path(s) to the final output
#' parquet(s).
#'
#' @param error_log_path A character string with the path to the folder where the error logs are stored. Inherited from estimate_shocks.
#' @param output_path A character string with the path to the folder where the output should be stored. Inherited from estimate_shocks.
#' @param query A character string with the name given to the output. Inherited from estimate_shocks.
#' @param window_spec A character string indicating whether the historical baseline is dynamic, fixed or both. Inherited from estimate_shocks.
#' @param int_threshold A float number indicating the minimum threshold that date sequences must intersect with the date columns in the parquet file to be considered valid. Inherited from estimate_shocks.
#' @param excluded_pols Polygon-date pairs excluded because their date fell outside the parquet's date range, as returned by prepare_climate_context().
#'
#' @return A list with:
#' - output: path(s) to the final output parquet file(s), or "" if none were created
#' - errors: a named list of error logs, or NULL if no errors/anomalies were recorded
aggregate_shocks_errors <- function(
    error_log_path,
    output_path,
    query,
    window_spec,
    int_threshold,
    excluded_pols
){

  miss_cols_error_logs <- dir(path = file.path(error_log_path, "intermediate"), pattern = "missing_cols_error_log_", full.names = TRUE)
  na_cols_error_logs <- dir(path = file.path(error_log_path, "intermediate"), pattern = "NA_data_error_log_", full.names = TRUE)
  final_error_list <- list()

  # Add excluded polygons
  if (nrow(excluded_pols) != 0) {
    cat("------------------------------------------------------------------------------------------------\n")
    cat("Some polygons were excluded because their date was outside of the product's range.")
    cat("Returning a named list. Use [[errors]][[excluded_polygons]] to inspect the dates and the associated polygons that were excluded.\n")
    final_error_list[["excluded_polygons"]] <- excluded_pols

  }
  if (length(miss_cols_error_logs) != 0){
    cat("------------------------------------------------------------------------------------------------\n")
    cat("WARNING:\nThere are error logs concerning missing dates in the parquet file:\n")
    cat("Some date sequences did not meet the minimum threshold of ", 100 * int_threshold ," % of intersection with the date columns in the product's range.\n")
    cat("The polygons with these dates were excluded from processing and analysis. Check the error log list.\n")
    cat("Returning a named list. Use [[errors]][[missing_dates]] to inspect the dates and the associated polygons that were excluded.\n")
    cat("The error log list was exported to: ", error_log_path ,".\n")
    cat("------------------------------------------------------------------------------------------------\n")
    miss_cols_error_log_list <- lapply(miss_cols_error_logs, readRDS)
    final_error_list[["missing_dates"]] <- do.call(c, miss_cols_error_log_list)
    file.remove(miss_cols_error_logs)
  }

  if (length(na_cols_error_logs) != 0){
    cat("------------------------------------------------------------------------------------------------\n")
    cat("WARNING:\nThere are error logs concerning NAs in the raw data:\n")
    cat("Some polygons had NAs in their raw data columns.\n")
    cat("Returning a named list. Use [[na_in_data]] to inspect these cases.\n")
    cat("The individual error log lists were exported to: ", error_log_path ,".\n")
    cat("------------------------------------------------------------------------------------------------\n")
    na_cols_error_log_list <- lapply(na_cols_error_logs, readRDS)
    final_error_list[["na_in_data"]] <- do.call(c, na_cols_error_log_list)
    file.remove(na_cols_error_logs)
  }

  if (length(final_error_list) > 0){
    saveRDS(final_error_list, file = file.path(error_log_path, paste0(query, "_", window_spec, "_all_errors_log.RDS")))
    cat("Returning error log list.\n")
    if (length(dir(path = file.path(output_path, "final"), pattern = paste0(query, ".*\\.parquet$"), full.names = TRUE)) > 0){
      cat("Output for valid polygons and sequences was exported to", paste0(output_path, "/final\n"))
      output_desc <- dir(path = file.path(output_path, "final"), pattern = paste0(query, ".*\\.parquet$"), full.names = TRUE)
    } else {
      cat("Error creating the final parquet file. Check the error logs.\n")
      output_desc <- ""
    }
    return(
      list(
        output = output_desc,
        errors = final_error_list)
      )
  }

  if (length(dir(path = file.path(output_path, "final"), pattern = paste0(query, ".*\\.parquet$"), full.names = TRUE)) > 0){
    cat("Output was successfully exported to", paste0(output_path, "/final\n"))
    cat("No NA values in the raw data were found. All date sequences were valid as per the intersection threshold. No error log is returned or produced.\n")
    return(
      list(
        output = dir(path = file.path(output_path, "final"), pattern = paste0(query, ".*\\.parquet$"), full.names = TRUE),
        errors = NULL
        )
      )
  } else {
    cat("Error creating the final parquet file. Check the error logs.\n")
    return(NULL)
  }
}


#' Function to estimate climate shocks
#' 
#' @description
#' This function estimates the climate shocks as well as the climate measures (i.e., mean, SD) for each polygon-date pair. 
#' Several arguments used in this function are inherited from the estimate_shocks function. 
#' 
#' @param n_groups An integer indicating the total number of polygon groups. Estimated by the estimate_shocks function. 
#' @param n_workers An integer indicating how many cores are used for parallelization. Inherited from estimate_shocks.
#' @param pol_date_pairs_grouped A dataframe with unique geometry id and date pairs and a group id. The geometry IDs must correspond to those
#'                               in the parquet file with climate measures. Dates must be in date format (eg: "YYYY-MM-DD"). Inherited from estimate_shocks.
#'                       
#' @param conditions_list A named list of conditions to query the parquet file with climate measures. Inherited from estimate_shocks.
#' @param geom_id_col a character string indicating the name of the column in the parquet file that identifies the geometries
#' @param window An integer indicating the length of the data sequence. Inherited from estimate_shocks.
#' @param start An integer indicating the offset in days with respect to the polygon date. start = 0 anchors the window at the polygon date itself (included as the window's most recent date for align = "right", or its earliest date for align = "left"). start = N (N >= 1) shifts the window N days away from the polygon date, excluding it and the days closer to it from the window entirely. Inherited from estimate_shocks.
#' @param hist_lags An integer indicating the number of years to construct the historical baseline. Used when window_spec is "dynamic" or "both" to determine the number of historic years. Has NO effect when window_spec is "fixed" -- the fixed baseline is controlled entirely by start_date/stop_date instead, and is still built even if hist_lags = 0 (a console message notes this when it happens). Inherited from estimate_shocks.
#' @param align A character string indicating whether the sequence is left- or right-aligned with respect to the polygon date. Inherited from estimate_shocks.
#'               Left-alignment means that the sequence contains dates AFTER the polygon date. Right-alignment means that the sequence includes dates BEFORE the polygon date. Inherited from estimate_shocks. 
#' @param time_step_size An integer indicating the number of days in each temporal bin that divides the date sequence. Inherited from estimate_shocks.
#' @param disjoint A boolean indicating whether the bins are disjoint or overlapping. Inherited from estimate_shocks.
#' @param window_spec A character string indicating whether the historical baseline is dynamic, fixed or both. Inherited from estimate_shocks.
#' @param start_date A character string in date format ("YYYY-MM-DD") indicating the start date of the historical window. Only required if window_spec = "fixed" or window_spec = "both". Inherited from estimate_shocks.
#' @param stop_date A character string in date format ("YYYY-MM-DD") indicating the end date of the historical window. Only required if window_spec = "fixed" or window_spec = "both". Inherited from estimate_shocks.
#' @param met_cols A vector of columns names in the parquet file that are used as metadata columns. Inherited from estimate_shocks.
#' @param max_group_size A positive integer indicating the maximum number of polygons in each processing group, or -1 for no limit. Inherited from estimate_shocks.
#' @param date_tolerance_days An integer indicating the maximum number of dates that two polygon interviews should be apart to consider them part of two different polygon groups. Inherited from estimate_shocks.
#' @param int_threshold A float number indicating the minimum threshold that date sequences must intersect with the date columns in the parquet file to be considered valid. Inherited from estimate_shocks.
#' @param prop_cores A float number indicating the proportion of cores to use for parallelization. Inherited from estimate_shocks.
#' @param keep_tails_threshold A float number (0-1) controlling how boundary years are gated for the fixed historic baseline. Only used when window_spec = "fixed" or "both". Inherited from estimate_shocks.
#' @param fixed_range_threshold A float number (0-1) controlling the minimum global coverage required to build the fixed historic baseline. Only used when window_spec = "fixed" or "both". Inherited from estimate_shocks.
#' @param query A character string with the name given to the output. Inherited from estimate_shocks.
#' @param output_path A character string with the path to the folder where the output should be stored. Inherited from estimate_shocks.
#' @param error_log_path A character string with the path to the folder where the error logs are stored. Inherited from estimate_shocks.
#' @details
#' This function exports intermediate parquet files with climate measures and shocks, as well as any error lists if produced.
#' The function performs the following operations: 
#' - Estimates the number of binds within the date sequence according to the bin width. Automatically adjusts for unequal bin sizes. 
#' - Process in parallel (or sequentially if n_workers = 1) the estimation of shocks for the polygon groups. 
#' - Loads data from the parquet file corresponding only to the polygons in a specific group and according to the conditions list.
#' - Checks for NA in original parquet file and produces error logs indicating which polygons and dates have NAs, if any. 
#' - Estimates climate measures and shocks for each polygon-date pair, according to the conditions list and the binning structure. 
#' - Stores temporal intermediate parquet files in the intermediate folder. 
#' - Returns a list with metadata about the intermediate objects' and the error logs' paths. 
#'
#' @return A list with metadata (i.e., file paths to intermediate parquet files and error logs).
shocks <- function(
    n_groups, 
    n_workers,  
    pol_date_pairs_grouped, 
    conditions_list, 
    geom_id_col,
    window, 
    start, 
    hist_lags, 
    align, 
    time_step_size, 
    window_spec, 
    prod_res,
    start_date, 
    stop_date, 
    met_cols,
    climate_dates,
    int_threshold,
    query,
    output_path,
    error_log_path,
    disjoint = FALSE,
    keep_tails_threshold = 0.5,
    fixed_range_threshold = 0.7
){

  # Define bin scheme
  bin_scheme <- tryCatch({
    create_bin_scheme(window = window, time_step_size = time_step_size, align = align, disjoint = disjoint)
  }, error = function(e) {
    stop(paste("Error creating bin scheme:", e$message))
  })
  

  if (n_workers > 1) {
    future::plan(future.callr::callr, workers = n_workers)
  } else {
    future::plan(future::sequential)
  }

  chunk_results <- tryCatch({
    future.apply::future_lapply(
      1:n_groups, 
      function(group_id) {
        
        # Get the subset of pol_date_pairs for this chunk
        chunk_pol_date_pairs <- pol_date_pairs_grouped[pol_date_pairs_grouped$date_group == group_id, ]
        
        # Extract data for this chunk only
        chunk_main_df <- tryCatch({
          get_data(
            group = group_id,
            pol_date_pairs = chunk_pol_date_pairs, 
            conditions_list = conditions_list, 
            geom_id_col,
            window = window, 
            start = start, 
            hist_lags = hist_lags, 
            align = align,
            time_step = prod_res,
            window_spec = window_spec,
            start_date = start_date,
            stop_date = stop_date,
            climate_dates = climate_dates,
            int_threshold = int_threshold,
            keep_tails_threshold = keep_tails_threshold,
            fixed_range_threshold = fixed_range_threshold,
            error_log_path = error_log_path
          )
        }, error = function(e) {
          warning(paste("Error getting data for chunk:", e$message))
          return(NULL)
        })
        
        if (is.null(chunk_main_df)){
          cat("No valid sequences for group", group_id,"using the current threshold. Check the error log.\n")
          return(NULL)
        }

        # # Clear any secondary index on chunk_main_df before filtering it by geom_id: an invalid index ("index exists but is invalid") was observed here. 
        data.table::setindex(chunk_main_df, NULL)
        
        # Polygons to process
        # --- Read in cases where polygon-dates did not pass the threshold limit
        suppressWarnings(
          error_list <- tryCatch({
            readRDS(
              file.path(error_log_path, paste0("intermediate/", "missing_cols_error_log_", group_id, "_" , window_spec, ".RDS"))
            )
          }, 
          error = function(e){
            return(NULL)
          })
        )
        
        if (!is.null(error_list)){
          
          problematic_combinations <- data.frame(
            geom_id = character(0),
            date = character(0),
            int_pct = numeric(0),
            stringsAsFactors = FALSE
            )
          
          for (error_case in error_list) {
            
            error_date <- names(error_case)
            error_polygons <- error_case[[error_date]]$polygons
            error_int <- error_case[[error_date]]$intersection_pct
            
            problematic_combinations <- rbind(
              problematic_combinations,
              data.frame(
                geom_id = error_polygons,
                date = rep(error_date, length(error_polygons)),
                int_pct = rep(error_int, length(error_polygons)),
                stringsAsFactors = FALSE
              )
            )
          }
          
          problematic_combinations <- create_pairs(problematic_combinations)
          chunk_pol_date_pairs <- chunk_pol_date_pairs[!chunk_pol_date_pairs$pol_date_id %in% problematic_combinations$pol_date_id, ]
    
        }

        # Extract polygon ids to process
        unique_polygons <- unique(chunk_pol_date_pairs$geom_id)
        
        # Process ALL polygons in this group
        all_polygon_results <- lapply(unique_polygons, function(polygon_id) {
          
          # Get dates for this specific polygon
          polygon_dates <- chunk_pol_date_pairs[chunk_pol_date_pairs$geom_id == polygon_id, ]
          
          # Pre compute dates
          windows_data <- lapply(
            polygon_dates$date, 
            function(d) {
              # hist_lags = 0 and window_spec = "dynamic" are both hardcoded
              # here (regardless of the real hist_lags/window_spec for this
              # run) purely to hit window_seq()'s "no historic baseline"
              # shortcut and get back just the contemporary window -- this
              # calculation doesn't depend on window_spec at all. 

              current_ds <- window_seq(d = as.character(d), start = start, window = window,
                                       align = align, hist_lags = 0, window_spec = "dynamic",
                                       start_date = start_date, stop_date = stop_date)
              
              dates_mat <- window_seq(d, start = start, window = window, align = align,
                                      hist_lags = hist_lags, window_spec = window_spec,
                                      start_date = start_date, stop_date = stop_date,
                                      keep_tails_threshold = keep_tails_threshold,
                                      fixed_range_threshold = fixed_range_threshold,
                                      only_hist = TRUE) # Only return historic sequences

              dates_mat <- matrix(dates_mat, ncol = length(current_ds), byrow = TRUE)
              list(date = d, current_ds = current_ds, dates_mat = dates_mat)
            })
          
          # Filter data for this polygon
          poly_data <- chunk_main_df[geom_id == polygon_id]
          
          # Check for NAs in data
          na_check_results <- check_na_in_date_sequences(
            windows_data = windows_data,
            polygon_id = polygon_id,
            main_dt = poly_data,
            metad_cols = met_cols,
            climate_dates = climate_dates,
            time_step = prod_res
          )
          
          # Process all bins for this polygon
          shocks_results <- lapply(names(bin_scheme), function(bin_name) {
            bin <- bin_scheme[[bin_name]]
            
            get_window_estimates_vectorized(
              polygon_id = polygon_id,
              all_windows_data = windows_data,
              bin = bin,  
              bin_name = bin_name,
              main_dt = poly_data, 
              pol_date_pairs_set = polygon_dates, 
              start = start,
              window = window, 
              hist_lags = hist_lags, 
              time_step = prod_res, 
              align = align, 
              window_spec = window_spec, 
              start_date = start_date, 
              stop_date = stop_date, 
              metad_cols = met_cols, 
              climate_dates = climate_dates
            )
          })
          
          # Combine bins for this polygon
          f_data <- data.table::rbindlist(shocks_results)
          
          return(list(data = f_data, na_errors = na_check_results))
        })

        # Extract data and error logs
        # Combine data for all polygons in this group
        all_shocks <- data.table::rbindlist(lapply(all_polygon_results, `[[`, "data"))
        
        # Extract error list
        errors_list <- do.call(
          c, 
          lapply(
            all_polygon_results, 
            function(x){
              x_vals <- x[["na_errors"]]
              if (isFALSE(x_vals)) { return(NULL) } else { return(x_vals) }
            })
        )
        
        errors_list <- Filter(Negate(is.null), errors_list)
        
        # Export existing error logs, if any
        if (length(errors_list) > 0){
          error_export_int_path <- file.path(error_log_path, "intermediate")
          saveRDS(errors_list, file = file.path(error_export_int_path, paste0("NA_data_error_log_", group_id, "_", window_spec, ".RDS")))
        }
        
        # Write data.table with shocks and return only metadata
        data_export_int_path <- file.path(output_path, "intermediate")
        chunk_file_path <- file.path(data_export_int_path, paste0("chunk_", group_id, "_", window_spec, ".parquet"))
        arrow::write_parquet(all_shocks, chunk_file_path)
        gc(verbose = FALSE)
        
        return(list(
          group_id = group_id, 
          polygon_ids = unique_polygons,
          file_path = chunk_file_path
        ))
      },
      future.seed = TRUE
    ) # End of future_lapply
  }, error = function(e) {
    stop(paste("Error in chunked processing for chunk:", e$message))
  }) # End of Try Catch
  
  future::plan(future::sequential); gc(verbose = FALSE)
  cat("All groups have been processed. \n")
  
  # Combine all results
  data_export_final_path <- file.path(output_path, "final")
  final_file_path <- file.path(data_export_final_path, paste0(query, "_", window_spec, ".parquet"))
  # Failed groups return NULL (see the is.null(chunk_main_df) check above).
  # sapply() cannot cleanly simplify a mix of NULL and real list results into
  # a character vector -- it silently falls back to returning a list, which
  # would make is.character(chunk_files) FALSE below and discard every
  # successful group's output just because one other group failed. Filter
  # out the failed groups first so partial failures don't wipe out valid
  # results.
  chunk_files <- unlist(lapply(chunk_results, function(x) if (is.null(x)) NULL else x$file_path))

  # Combine datasets on disk
  if (!is.character(chunk_files) || length(chunk_files) == 0) {
    cat("No valid chunk files were created. Check error logs.\n") 
    return(NULL)
  }
  cat("Combining results into a single parquet file. \n")
  all_data <- arrow::open_dataset(chunk_files)
  arrow::write_parquet(all_data, final_file_path)
  
  # Remove intermediate files
  print("Cleaning intermediate objects.")
  file.remove(chunk_files)
  
  # Return metadata
  return(TRUE)
}


#' Inner function to estimate climate measures and shocks from data.table objects
#' @param polygon_id A character string with polygon identifier
#' @param all_windows_data lA ist with contemporary and historic date sequences for a given polygon-date pair
#' @param bin A boolean vector with binning structure
#' @param bin_name A character string indicating the bin name
#' @param main_dt A data.table object with climate data for a given polygon-date pair
#' @param pol_date_pairs_set A subset of the polygon-dates dataframe
#' @param climate_dates A vector with the parquet file date columns
#' @param time_step product's resolution. Inherited from shocks. 
#' @param window An integer indicating the length of the data sequence. Inherited from shocks
#' @param start An integer indicating the offset in days with respect to the polygon date. start = 0 anchors the window at the polygon date itself (included as the window's most recent date for align = "right", or its earliest date for align = "left"). start = N (N >= 1) shifts the window N days away from the polygon date, excluding it and the days closer to it from the window entirely. Inherited from shocks.
#' @param hist_lags An integer indicating the number of years to construct the historical baseline. Used when window_spec is "dynamic" or "both" to determine the number of historic years. Has NO effect when window_spec is "fixed" -- the fixed baseline is controlled entirely by start_date/stop_date instead, and is still built even if hist_lags = 0 (a console message notes this when it happens). Inherited from shocks.
#' @param align A character string indicating whether the sequence is left- or right-aligned with respect to the polygon date. Inherited from estimate_shocks.
#'               Left-alignment means that the sequence contains dates AFTER the polygon date. Right-alignment means that the sequence includes dates BEFORE the polygon date. Inherited from shocks. 
#' @param window_spec A character string indicating whether the historical baseline is dynamic, fixed or both. Inherited from shocks.
#' @param start_date A character string in date format ("YYYY-MM-DD") indicating the start date of the historical window. Only required if window_spec = "fixed" or window_spec = "both". Inherited from shocks.
#' @param stop_date A character string in date format ("YYYY-MM-DD") indicating the end date of the historical window. Only required if window_spec = "fixed" or window_spec = "both". Inherited from shocks.
#' @param metad_cols A vector of columns names in the parquet file that are used as metadata columns. Inherited from shocks.
#'   
#' @returns: A data.table object with climate measures and shocks for a given polygon id
get_window_estimates_vectorized <- function(
    polygon_id, 
    all_windows_data, 
    bin, 
    bin_name, 
    main_dt, 
    pol_date_pairs_set,
    start,
    window, 
    time_step, 
    align, 
    hist_lags, 
    window_spec,
    start_date, 
    stop_date, 
    metad_cols, 
    climate_dates
) {
  
  # Ensure we get all dates for a specific polygon at once
  poly_dates <- pol_date_pairs_set[pol_date_pairs_set$geom_id == polygon_id, ]$date
  
  # Get unique date columns needed
  all_date_columns <- unique(
    unlist(
      lapply(all_windows_data, function(x) {c(x$current_ds, as.vector(x$dates_mat))})
    )
  )

  # window_seq() always returns daily dates regardless of resolution. For
  # monthly climate products, climate_dates holds "YYYY-MM" columns, so we
  # must convert before intersecting, or every date would fail to match and
  # no climate columns would be loaded (mirrors the conversion monthly_shocks()
  # does for its own date list).
  if (time_step == "monthly") {
    all_date_columns <- unique(as.character(format(as.Date(all_date_columns), "%Y-%m")))
  }

  # Subset all the necessary columns for the polygon-date pairs in question
  all_date_columns <- intersect(all_date_columns, climate_dates)
  polygon_data <- main_dt[geom_id == polygon_id, .SD, .SDcols = c(all_date_columns, metad_cols)]
  
  # Process all date-transformation combinations in one data.table operation
  results <- polygon_data[, {
    
    # Process each date for this transformation
    date_results <- lapply(all_windows_data, function(window_info) {
      d <- window_info$date
      current_ds <- window_info$current_ds
      dates_mat <- window_info$dates_mat
      
      if (time_step == "daily") {
        contemp_mean_val <- daily_shocks(polygon_id = polygon_id, current_ds = current_ds, dates_mat = dates_mat,
                                         bin = bin, return_measure = "contemp_avg", target_df = .SD, climate_dates = climate_dates,
                                         hist_lags = hist_lags, window_spec = window_spec)
        contemp_sd_val <- daily_shocks(polygon_id = polygon_id, current_ds = current_ds, dates_mat = dates_mat,
                                       bin = bin, return_measure = "contemp_sd", target_df = .SD, climate_dates = climate_dates,
                                       hist_lags = hist_lags, window_spec = window_spec)
        hist_mean_val <- daily_shocks(polygon_id = polygon_id, current_ds = current_ds, dates_mat = dates_mat,
                                      bin = bin, return_measure = "hist_avg", target_df = .SD, climate_dates = climate_dates,
                                      hist_lags = hist_lags, window_spec = window_spec)
        hist_sd_val <- daily_shocks(polygon_id = polygon_id, current_ds = current_ds, dates_mat = dates_mat,
                                    bin = bin, return_measure = "hist_sd", target_df = .SD, climate_dates = climate_dates,
                                    hist_lags = hist_lags, window_spec = window_spec)
      } else if (time_step == "monthly") {

        # Month weights (each month's share of the bin's days) are computed
        # inside monthly_shocks() via monthly_window_stats(), separately for
        # the contemporary window and each historic year. 
        contemp_mean_val <- monthly_shocks(polygon_id = polygon_id, current_ds = current_ds, dates_mat = dates_mat, bin = bin, return_measure = "contemp_avg", target_df = .SD, climate_dates = climate_dates, hist_lags = hist_lags, window_spec = window_spec)
        contemp_sd_val <- monthly_shocks(polygon_id = polygon_id, current_ds = current_ds, dates_mat = dates_mat, bin = bin, return_measure = "contemp_sd", target_df = .SD, climate_dates = climate_dates, hist_lags = hist_lags, window_spec = window_spec)
        hist_mean_val <- monthly_shocks(polygon_id = polygon_id, current_ds = current_ds, dates_mat = dates_mat, bin = bin, return_measure = "hist_avg", target_df = .SD, climate_dates = climate_dates, hist_lags = hist_lags, window_spec = window_spec)
        hist_sd_val <- monthly_shocks(polygon_id = polygon_id, current_ds = current_ds, dates_mat = dates_mat, bin = bin, return_measure = "hist_sd", target_df = .SD, climate_dates = climate_dates, hist_lags = hist_lags, window_spec = window_spec)

      }
      
      # Return wide format for this date
      data.table::data.table(
        date = as.character(d),
        contemp_mean = contemp_mean_val,
        contemp_sd = contemp_sd_val,
        hist_mean = hist_mean_val,
        hist_sd = hist_sd_val,
        mean_shock = contemp_mean_val - hist_mean_val,
        sd_shock = contemp_sd_val - hist_sd_val
      )
    })
    
    # Combine all dates for this transformation
    data.table::rbindlist(date_results)
    
  }, by = .I]
  
  # Add metadata and identifiers
  results[, geom_id := polygon_id]
  results[, time_step_id := bin_name]
  results[, window_type := window_spec]
  
  # Add metadata columns
  metadata_expanded <- polygon_data[, .SD, .SDcols = metad_cols]
  results <- cbind(results, metadata_expanded[rep(1:.N, each = length(poly_dates))])
  
  # Pivot from wide to long
  id_vars <- c("geom_id", "date", metad_cols, "window_type", "time_step_id")
  measure_vars <- c("contemp_mean", "contemp_sd", "hist_mean", "hist_sd", "mean_shock", "sd_shock")
  
  data_pivoted <- data.table::melt(results, id.vars = id_vars, measure.vars = measure_vars, variable.name = "measure")
  
  # Arrrange
  order_cols <- intersect(c("geom_id", "date", metad_cols, "measure"), names(data_pivoted))
  data.table::setorderv(data_pivoted, cols = order_cols)
  
  return(data_pivoted) 
}


#' Function to estimate daily shocks
#'
#' @description
#' This function estimates climate shocks when the product's resolution is daily. 
#' 
#' @param polygon_id A character string with the polygon identifier. Only used to identify the polygon in warning messages if a measure cannot be computed. Inherited.
#' @param current_ds A vector of contemporary sequence of dates
#' @param dates_mat A matrix where each row corresponds to a historical sequence of dates
#' @param bin The bin id within the bin structure.
#' @param return_measure A character indicating which climate measure to return. Must be: "contemp_avg", "contemp_sd", "historic_avg", "historic_sd")
#' @param target_df A data.table object to perform the calculations on
#' @param climate_dates A vector with the parquet file climate dates. Inherited.
#' @param hist_lags An integer indicating the number of lags to build the historical baseline. Inherited.
#' @param window_spec A character string indicating whether the historical baseline is dynamic or fixed. Inherited. Used only to determine whether hist_lags = 0 means "no historical baseline requested" (true for "dynamic") or is inapplicable (true for "fixed", where the baseline is controlled by start_date/stop_date instead).
#'
#' @returns the value of the indicated historical measure
daily_shocks <- function(polygon_id, current_ds, dates_mat, bin, return_measure, target_df, climate_dates, hist_lags, window_spec){

  # Extract date columns corresponding to current bin
  date_columns <- current_ds[bin]

  # Get only columns that are in the parquet
  date_columns <- intersect(date_columns, climate_dates)

  # No contemporary date of this bin is in the parquet (e.g. the window runs
  # past the product's end): contemp measures are NA -- same as the per-year
  # check for historic years below. Without this, apply() over zero columns
  # returns a zero-length vector, data.table() then builds a zero-row result,
  # and this polygon-bin's row lost its geom_id and time_step_id in the
  # output. 
  has_contemp_data <- length(date_columns) > 0

  # Current measures with error handling
  # --- Contemp. mean
  window_avg <- NA_real_
  if (has_contemp_data) {
    window_avg <- tryCatch({
      apply(target_df[, ..date_columns], 1, mean, na.rm = TRUE)
    }, error = function(e) {
      # Unexpected error -- surface it instead of silently returning NA.
      warning(sprintf("Polygon %s: error computing contemp_mean: %s", polygon_id, e$message))
      NA
    })
  }
  if (return_measure == "contemp_avg"){return(window_avg)}

  # --- Contemp. SD
  window_sd <- NA_real_
  if (has_contemp_data) {
    window_sd <- tryCatch({
      apply(target_df[, ..date_columns], 1, sd, na.rm = TRUE)
    }, error = function(e) {
      warning(sprintf("Polygon %s: error computing contemp_sd: %s", polygon_id, e$message))
      NA
    })
  }
  if (return_measure == "contemp_sd"){return(window_sd)}
  
  # Historical measures. hist_lags = 0 only means "no historical baseline
  # requested" for window_spec = "dynamic" -- for "fixed", the baseline is
  # controlled by start_date/stop_date, not hist_lags, so dates_mat is still
  # populated and should still be used. 
  if (hist_lags == 0 && window_spec == "dynamic"){
    hist_mean <- NA
    hist_sd <- NA

    if (return_measure == "hist_avg"){return(hist_mean)}
    if (return_measure == "hist_sd"){return(hist_sd)}

  }

  # --- Hist. mean
  yearly_mean <- tryCatch({
    sapply(1:nrow(dates_mat), function(i){
      m <- dates_mat[i, ]
      d_cols <- m[bin]
      # Check if bin columns are in parquet
      d_cols <- intersect(d_cols, climate_dates)
      if (length(d_cols) == 0){return(NA)}
      apply(target_df[, ..d_cols], 1, mean, na.rm = TRUE) # This is essentially the same as assigning NA to dates not in the parquet and then taking the average with na.rm = T
    })
  }, error = function(e) {
    # Unexpected error during at least one historic year's computation --
    # discards ALL historic years for this polygon-bin (not just the failing
    # one), by design: an error here means something unexpected happened, so
    # we can't vouch for the other years' correctness either. The expected
    # "year missing from parquet" case is already handled per-year above
    # (via the length(d_cols) == 0 check) and never reaches this catch.
    warning(sprintf("Polygon %s: error computing hist_mean (all historic years discarded for this bin): %s", polygon_id, e$message))
    rep(NA, nrow(dates_mat))
  })

  hist_mean <- mean(yearly_mean, na.rm = TRUE)
  if (return_measure == "hist_avg"){return(hist_mean)}

  # --- Hist. SD
  yearly_sd <- tryCatch({
    sapply(1:nrow(dates_mat), function(i){
      m <- dates_mat[i, ]
      d_cols <- m[bin]
      d_cols <- intersect(d_cols, climate_dates)
      if (length(d_cols) == 0){return(NA)}
      apply(target_df[, ..d_cols], 1, sd, na.rm = TRUE)
    })
  }, error = function(e) {
    # Idem -- see the hist_mean catch above.
    warning(sprintf("Polygon %s: error computing hist_sd (all historic years discarded for this bin): %s", polygon_id, e$message))
    rep(NA, nrow(dates_mat))
  })
  
  hist_sd <- mean(yearly_sd, na.rm = TRUE)
  if (return_measure == "hist_sd"){return(hist_sd)}
}

#' Function to estimate monthly shocks
#'
#' @description
#' This function estimates climate shocks when the product's resolution is monthly.
#' Windows are defined in days; each bin's days are mapped to their months and
#' every month is weighted by its share of the bin's days (see
#' monthly_window_stats()). The contemporary measures use the contemporary
#' window; the historic measures are computed for each historic year and then
#' averaged across years with equal weight, as for daily products.
#'
#' @param polygon_id A character string with the polygon identifier. Only used to identify the polygon in warning messages if a measure cannot be computed. Inherited.
#' @param current_ds A vector of contemporary sequence of dates
#' @param dates_mat A matrix where each row corresponds to a historical sequence of dates
#' @param bin The bin id within the bin structure.
#' @param return_measure A character indicating which climate measure to return. Must be: "contemp_avg", "contemp_sd", "historic_avg", "historic_sd")
#' @param target_df A data.table object to perform the calculations on
#' @param climate_dates A vector with the parquet file climate dates. Inherited.
#' @param hist_lags An integer indicating the number of lags to build the historical baseline. Inherited.
#' @param window_spec A character string indicating whether the historical baseline is dynamic or fixed. Inherited. Used only to determine whether hist_lags = 0 means "no historical baseline requested" (true for "dynamic") or is inapplicable (true for "fixed", where the baseline is controlled by start_date/stop_date instead).
#'
#' @returns the value of the indicated historical measure
monthly_shocks <- function(polygon_id, current_ds, dates_mat, bin, return_measure, target_df, climate_dates, hist_lags, window_spec){

  # --- Contemporary measures
  # A bin with no contemporary month in the parquet gives NA here, but the
  # historic measures below are still computed (as for daily products).

  if (return_measure %in% c("contemp_avg", "contemp_sd")){
    contemp <- tryCatch({
      monthly_window_stats(current_ds[bin], target_df, climate_dates)
    }, error = function(e) {
      # Unexpected error -- surface it instead of silently returning NA.
      warning(sprintf("Polygon %s: error computing %s: %s", polygon_id, return_measure, e$message))
      list(mean = NA_real_, sd = NA_real_)
    })
    if (return_measure == "contemp_avg"){return(contemp$mean)}
    return(contemp$sd)
  }

  # --- Historical measures. hist_lags = 0 only means "no historical baseline
  # requested" for window_spec = "dynamic" -- for "fixed", the baseline is
  # controlled by start_date/stop_date, not hist_lags, so dates_mat is still
  # populated and should still be used. 
  if (hist_lags == 0 && window_spec == "dynamic"){return(NA_real_)}

  yearly_vals <- tryCatch({
    lapply(seq_len(nrow(dates_mat)), function(i){
      monthly_window_stats(dates_mat[i, ][bin], target_df, climate_dates)
    })
  }, error = function(e) {
    # Idem to daily_shocks()'s hist_mean/hist_sd catches: an unexpected
    # error here discards ALL historic years for this polygon-bin (not just
    # the failing one) by design -- the expected "no data for this year"
    # case is already handled per-year by monthly_window_stats() and never
    # reaches this catch.
    warning(sprintf("Polygon %s: error computing %s (all historic years discarded for this bin): %s", polygon_id, return_measure, e$message))
    list(list(mean = NA_real_, sd = NA_real_))
  })

  measure <- if (return_measure == "hist_avg") "mean" else "sd"
  yearly <- vapply(yearly_vals, function(y) y[[measure]], numeric(1))

  # Equal-weight average across historic years. NA (not the NaN that
  # mean(na.rm = TRUE) gives) when no year has a value -- e.g. every year's
  # bin falls within a single month, so every yearly SD is NA.
  if (all(is.na(yearly))){return(NA_real_)}
  mean(yearly, na.rm = TRUE)
}


#' Function to check for NAs in date sequences for each row
#' 
#' @description
#' This function checks if there are any NAs in the data corresponding to a given date sequence
#' 
#' @param windows_data A data.table object with data corresponding to a given window sequence.
#' @param polygon_id A character string indicating the ID of the geometry.
#' @param main_dt The data.table object to subset the sequence data from.
#' @param metad_cols A vector with the name of the metadata columns in the parquet file.
#' @param climate_dates A vector with the parquet file date columns
#' @param time_step Product's resolution ("daily" or "monthly"). Inherited from shocks.
#'
#' @returns: named list if there are any NA values found for a given polygon and date sequences. Otherwise, returns FALSE (no NAs found)
check_na_in_date_sequences <- function(windows_data, polygon_id, main_dt, metad_cols, climate_dates, time_step) {

  # Get all unique date columns needed across all sequences
  all_date_columns <- unique(
    unlist(
      lapply(windows_data, function(x) {
        c(x$current_ds, as.vector(x$dates_mat))
      })
    )
  )

  # Initialize return structure
  polygon_key <- as.character(polygon_id)

  # window_seq() always returns daily dates regardless of resolution; convert
  # to "YYYY-MM" before intersecting for monthly products, or every date
  # would fail to match and NA-checking would silently do nothing.
  if (time_step == "monthly") {
    all_date_columns <- unique(as.character(format(as.Date(all_date_columns), "%Y-%m")))
  }

  # Only keep columns that exist in the climate data
  all_date_columns <- intersect(all_date_columns, climate_dates)
  
  # Filter data for this polygon
  polygon_data <- main_dt[geom_id == polygon_id, .SD, .SDcols = c(all_date_columns, metad_cols)]
  
  if (nrow(polygon_data) == 0) {
    warning(paste("Polygon", polygon_id, "had no data."))
    result_list <- list()
    result_list[[polygon_key]] <- all_date_columns  # All dates are "missing" if no data
    return(result_list)
  }
  
  # Only check date columns (exclude metadata columns from NA check)
  date_columns_in_data <- intersect(all_date_columns, names(polygon_data))
  
  if (length(date_columns_in_data) == 0) {
    return(FALSE)  # No date columns to check
  }
  
  # Check for NAs across all date columns efficiently
  na_vect <- polygon_data[, lapply(.SD, anyNA), .SDcols = date_columns_in_data]
  na_cols <- names(na_vect)[unlist(na_vect)]
  
  # Return results
  if (length(na_cols) > 0) {
    result_list <- list()
    result_list[[polygon_key]] <- na_cols
    return(result_list)
  }
  
  return(FALSE)  # No NAs found
}

#' Function to retrieve the data from the parquet file
#'
#' @param group An integer indicating the group to which a polygon belongs. This number is assigned by the estimate_shocks function. 
#' @param pol_date_pairs A dataframe with unique geometry id and date pairs and a group id. The geometry IDs must correspond to those
#'                       in the parquet file with climate measures. Dates must be in date format (eg: "YYYY-MM-DD"). Inherited from estimate_shocks.
#'                       
#' @param geom_id_col a character string indicating the name of the column in the parquet file that identifies the geometries
#' @param conditions_list A named list of conditions to query the parquet file with climate measures. Inherited from estimate_shocks.
#' @param start An integer indicating the offset in days with respect to the polygon date. start = 0 anchors the window at the polygon date itself (included as the window's most recent date for align = "right", or its earliest date for align = "left"). start = N (N >= 1) shifts the window N days away from the polygon date, excluding it and the days closer to it from the window entirely. Inherited from estimate_shocks.
#' @param window An integer indicating the length of the data sequence. Inherited from estimate_shocks.
#' @param time_step A character indicating the product's resolution
#' @param align A character string indicating whether the sequence is left- or right-aligned with respect to the polygon date. Inherited from estimate_shocks.
#'               Left-alignment means that the sequence contains dates AFTER the polygon date. Right-alignment means that the sequence includes dates BEFORE the polygon date. Inherited from estimate_shocks. 
#' @param hist_lags An integer indicating the number of years to construct the historical baseline. Used when window_spec is "dynamic" or "both" to determine the number of historic years. Has NO effect when window_spec is "fixed" -- the fixed baseline is controlled entirely by start_date/stop_date instead, and is still built even if hist_lags = 0 (a console message notes this when it happens). Inherited from estimate_shocks.
#' @param window_spec A character string indicating whether the historical baseline is dynamic, fixed or both. Inherited from estimate_shocks.
#' @param start_date A character string in date format ("YYYY-MM-DD") indicating the start date of the historical window. Only required if window_spec = "fixed" or window_spec = "both". Inherited from estimate_shocks.
#' @param stop_date A character string in date format ("YYYY-MM-DD") indicating the end date of the historical window. Only required if window_spec = "fixed" or window_spec = "both". Inherited from estimate_shocks.
#' @param climate_dates A vector with the parquet file date columns.
#' @param int_threshold A float number indicating the minimum threshold that date sequences must intersect with the date columns in the parquet file to be considered valid. Inherited from estimate_shocks.
#' @param keep_tails_threshold A float number (0-1) controlling how boundary years are gated for the fixed historic baseline. Only used when window_spec = "fixed" or "both". Inherited from estimate_shocks.
#' @param fixed_range_threshold A float number (0-1) controlling the minimum global coverage required to build the fixed historic baseline. Only used when window_spec = "fixed" or "both". Inherited from estimate_shocks.
#' @param error_log_path A character string with the path to the folder where the error logs are stored. Inherited from estimate_shocks.
#'
#'
#' @returns a data.table object with selected date columns (as defined in the windows_seq function) and polygons.
get_data <- function(
    group,
    pol_date_pairs,
    geom_id_col,
    conditions_list,
    start,
    window,
    time_step,
    align,
    hist_lags,
    window_spec,
    start_date,
    stop_date,
    climate_dates,
    int_threshold,
    keep_tails_threshold,
    fixed_range_threshold,
    error_log_path
){
  
  # --- Vector of unique interview days
  unique_dates <- unique(pol_date_pairs$date)
  
  # --- Extract the vector of date columns if the percentage of intersection exceeds the specified threshold
  dates_checks <- lapply(
    unique_dates, 
    function(u_date){
      
      # Get window sequence. For window_spec = "fixed", this can raise an
      # "insufficient_fixed_range_coverage" condition (see window_seq()) if
      # the fixed historic baseline's global coverage (Y/X, after applying
      # keep_tails_threshold to the boundary years) falls below
      # fixed_range_threshold for this date -- caught below and routed
      # through the same per-date exclusion mechanism used for insufficient
      # parquet coverage, rather than crashing the whole run.
      u_date <- as.character(u_date)
      check_window <- tryCatch({
        window_seq(d = u_date, start = start, window = window, align = align, hist_lags = hist_lags,
                   window_spec = window_spec, start_date = start_date, stop_date = stop_date,
                   keep_tails_threshold = keep_tails_threshold, fixed_range_threshold = fixed_range_threshold,
                   only_hist = FALSE)
      }, insufficient_fixed_range_coverage = function(e) e)

      # Initialize result lists
      error_list <- list()
      success_list <- list()

      if (inherits(check_window, "insufficient_fixed_range_coverage")){
        problematic_pols <- unique(pol_date_pairs[pol_date_pairs$date == u_date, ]$geom_id)
        # intersection_pct reports the actual global coverage (Z = Y/X) that
        # was computed for the fixed baseline, so this entry carries the same
        # kind of information as the coverage-threshold exclusions below
        # (both are read generically by shocks()), while `reason`/`message`
        # let this specific case be told apart from a plain "not enough data
        # in the parquet" exclusion.
        error_list[[u_date]] <- list(
          polygons = problematic_pols,
          intersection_pct = 100 * check_window$coverage,
          reason = "insufficient_fixed_range_coverage",
          message = conditionMessage(check_window)
        )
        return(list(success = success_list, errors = error_list))
      }

      # Check the percentage of the window sequence that falls within the products range
      if (time_step == "daily"){
        dates_int <- intersect(check_window, climate_dates)
        pct_int <- length(unique(dates_int))/length(unique(check_window))
      }
      if (time_step == "monthly"){
        dates_int <- intersect(as.character(format(as.Date(check_window), "%Y-%m")), climate_dates)
        pct_int <- length(unique(dates_int))/length(unique(as.character(format(as.Date(check_window), "%Y-%m"))))
      }

      # Exclude sequences with a pct of intersection lower than specified threshold
      if (pct_int < int_threshold){
        problematic_pols <- unique(pol_date_pairs[pol_date_pairs$date == u_date, ]$geom_id)
        error_list[[u_date]] <- list(polygons = problematic_pols, intersection_pct = 100 * pct_int)  # Identify problematic polygons
      } else {
        success_list[[u_date]] <- dates_int  # Return only the intersection of dates
      }

      return(list(success = success_list, errors = error_list))
    }
  )
  
  # Extract successful dates
  dates_cols <- unique(
    unlist(
      as.vector(
        sapply(
          dates_checks, 
          function(x){return(x[["success"]])}
        )
      )
    )
  )
  
  # Extract errors. lapply(), not sapply(): when every date in a group fails,
  # each element has length 1 and sapply() would drop one level of nesting,
  # changing the entry shape from list(<date> = list(...)) to
  # <date> = list(...) -- so the shape of the returned missing_dates log
  # depended on whether a whole group failed. 
  errors <- lapply(dates_checks, function(x){return(x[["errors"]])})
  
  errors <-  Filter(function(x){if (length(x) == 0){return(FALSE)} else {return(TRUE)}}, errors)
  
  
  if (length(errors) != 0){
    # Errors can come from two causes: insufficient coverage against the parquet's date range, or -- for
    # window_spec = "fixed" -- an insufficient_fixed_range_coverage condition
    # (the fixed historic baseline's global coverage, after applying
    # keep_tails_threshold to the boundary years, falls below
    # fixed_range_threshold, regardless of what's in the parquet). The
    # console message is built dynamically from what's actually in `errors`
    # so it doesn't claim a specific cause that may not apply to every
    # excluded date -- the saved RDS always has the precise per-date reason
    # regardless of this summary wording.
    # Each entry is list(<date> = list(polygons, intersection_pct, [reason, message])),
    # so x[[1]] steps inside the <date> wrapper to reach `reason`.
    reasons_present <- unique(sapply(errors, function(x) if (!is.null(x[[1]]$reason)) x[[1]]$reason else "insufficient_parquet_coverage"))
    cat("\nGroup", group, "\n")
    if (setequal(reasons_present, "insufficient_fixed_range_coverage")){
      cat("\n WARNING:\n some date sequences could not be built: the fixed historic baseline's coverage of the requested start_date/stop_date range fell below fixed_range_threshold (", 100 * fixed_range_threshold, "% ) for these dates, after applying keep_tails_threshold (", 100 * keep_tails_threshold, "% ) to the boundary years. Check the error log list to inspect which sequences and polygons are dropped, and their actual coverage.\n \n")
    } else if (setequal(reasons_present, "insufficient_parquet_coverage")){
      cat("\n WARNING:\n some dates sequences do not reach the minimum intersection threshold of", 100 * int_threshold ,"% with the product's range. Check the error log list to inspect which sequences and polygons are dropped.\n \n")
    } else {
      cat("\n WARNING:\n some date sequences could not be processed, for a mix of reasons (insufficient parquet coverage and/or insufficient fixed historic baseline coverage). Check the error log list to inspect which sequences and polygons are dropped, and why.\n \n")
    }
    saveRDS(errors, file = file.path(error_log_path, paste0("intermediate/", "missing_cols_error_log_", group, "_" , window_spec, ".RDS")))
  }

  # Stop if no dates can be processed
  if(is.null(dates_cols)){
    saveRDS(errors, file = file.path(error_log_path, paste0("intermediate/", "missing_cols_error_log_", group, "_", window_spec, ".RDS")))
    stop("None of the dates in this processing group could be built -- check the error log for the specific reason(s) per date (e.g. insufficient parquet coverage, or insufficient fixed historic baseline coverage).")
  }
  
  # Note: for time_step == "monthly", dates_cols is already in "YYYY-MM"
  # format at this point -- it was built from dates_int (see the coverage
  # check above), which already converts check_window's daily dates to
  # month format before intersecting with climate_dates. Re-parsing it with
  # as.Date() here would fail, since "YYYY-MM" strings have no day
  # component. No conversion is needed for monthly.
  if (time_step == "yearly"){
    dates_cols <- as.character(format(as.Date(dates_cols), "%Y"))
  }
  
  # Extract path from conditions list
  data_path <- conditions_list[["data_path"]]
  
  # Copy conditions list
  conditions_copy <- conditions_list
  
  # Drop elements to prevent errors when querying the dataset
  conditions_copy[["data_path"]] <- NULL
  conditions_copy[["product_temp_res"]] <- NULL
  
  
  # Create a vector of the expressions of the conditions based on the named conditions list
  filter_expressions <- purrr::map2(
    names(conditions_copy),
    conditions_copy, 
    ~{rlang::expr(!!rlang::sym(.x) %in% !!.y)}
  )
  
  # Combine conditions
  combined_conditions <- purrr::reduce(filter_expressions, function(x, y){rlang::expr(!!x & !!y)})
  
  # Scan the parquet file
  parquet_scan <- arrow::open_dataset(data_path)
  if (!geom_id_col %in% colnames(parquet_scan)){stop("Error: the geom_id column is not present in the parquet file. Please check.")}
  

  # Return selected rows and columns based on conditions
  cols_to_load <- names(conditions_copy)
  if ((!"trans_type" %in% cols_to_load) && ("trans_type" %in% colnames(parquet_scan))){cols_to_load <- c(cols_to_load, "trans_type")}
  if ((!"trans_var" %in% cols_to_load) && ("trans_var" %in% colnames(parquet_scan))){cols_to_load <- c(cols_to_load, "trans_var")}
  data_main <- parquet_scan |>
    dplyr::rename(geom_id = !!rlang::sym(geom_id_col)) |>
    dplyr::select(
      dplyr::any_of(
        c(
          cols_to_load, 
          dates_cols
        )
      )
    ) |>
    dplyr::filter(!!combined_conditions) |>
    dplyr::collect()
  
  # Make sure data is data.table
  data.table::setDT(data_main)
  
  # Return filtered data
  return(data_main)
}

