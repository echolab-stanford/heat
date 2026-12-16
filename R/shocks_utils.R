#' @importFrom stringr str_replace_all
#' @importFrom dplyr filter mutate select any_of
NULL

#' Given a baseline date, return a sequence of dates with a specified alignment, width and lags. 
#'
#' @description
#' This function takes a baseline date an returns and sequence of historic dates. 
#'  
#' @param d A character with dates in format YYYY-MM-DD
#' @param start An integer indicating the offset in days with respect to the polygon date. start = 0 anchors the window at the polygon date itself (included as the window's most recent date for align = "right", or its earliest date for align = "left"). start = N (N >= 1) shifts the window N days away from the polygon date, excluding it and the days closer to it from the window entirely.
#' @param window An integer indicating the size of the date sequences. 
#' @param align A character indicating whether the window sequence is left- or right-aligned with respect to the polygon date. 
#' @param hist_lags An integer indicating the number of historical years in the dynamic baseline.  
#' @param window_spec A character vector indicating whether the historic window is dynamic, fixed or both. 
#' @param start_date A date in the format YYYY-MM-DD indicating the start date of the fixed window. Only required if window_spec = "fixed" or window_spec = "both".
#' @param stop_date A date in the format YYYY-MM-DD indicating the end date of the fixed window. Only required if window_spec = "fixed" or window_spec = "both".
#' @param keep_tails_threshold A float between 0 and 1. Only used when window_spec = "fixed". The first and last calendar years touching the start_date to stop_date range are the only ones that can be partially outside that range (middle years are always fully inside it). A boundary year is kept (with its out-of-range days replaced by NA) only if the fraction of its days that fall within the start_date to stop_date range is >= keep_tails_threshold; otherwise that whole year is dropped. Default is 0.5.
#' @param fixed_range_threshold A float between 0 and 1. Only used when window_spec = "fixed". After keep_tails_threshold is applied to the boundary years, the overall fixed historic window is kept only if the fraction of usable (non-NA) days out of the full theoretical span (every calendar year from start_date's year through stop_date's year, at the window's full length, regardless of which years were dropped above) is >= fixed_range_threshold. Below it, raises an "insufficient_fixed_range_coverage" condition instead of returning a window. Mirrors how the dynamic baseline is already gated by a single global threshold (int_threshold) rather than year-by-year. Default is 0.7.
#' @param only_hist A boolean indicating whether to return only the historical sequences (if TRUE) or not (if FALSE). Default is FALSE.
#'
#' @return A vector of dates. For window_spec = "fixed", raises a condition of
#'   class "insufficient_fixed_range_coverage" (an error, catchable via
#'   tryCatch(..., insufficient_fixed_range_coverage = function(e) ...)) if,
#'   after applying keep_tails_threshold to the boundary years, the overall
#'   fraction of usable days across the full start_date-to-stop_date span
#'   falls below fixed_range_threshold -- this includes, as the extreme case,
#'   the contemporary window's month/day pattern having no valid occurrence
#'   within start_date/stop_date at all. The condition object also carries a
#'   `coverage` field (the fraction actually achieved) for callers that want
#'   it. Callers that want per-date graceful degradation (e.g. get_data())
#'   should catch this specifically rather than letting it propagate as a
#'   generic error.
window_seq <- function(d, start, window, align, hist_lags, window_spec, start_date, stop_date, keep_tails_threshold = 0.5, fixed_range_threshold = 0.7, only_hist = FALSE){
  
  if (!align %in% c("left", "right")) stop("align must be 'left' or 'right'. Center alignment is not currently supported.")
  #if (time_step %in% c("daily")) {time_step <- "day"}
  #if (time_step %in% c("weekly")) {time_step <- "week"}
  #if (time_step %in% c("monthly")) {time_step <- "month"}
  #if (time_step %in% c("yearly")) {time_step <- "year"}
  
  d <- sub('-02-29', '-02-28', d) # treat feb 29 (leap days) as feb 28
  d <- as.Date(d)
  
  # start_d is the anchor of the window: start = 0 anchors it directly at the
  # polygon date `d` (so `d` is included as the window's most-recent date for
  # align = "right", or its earliest date for align = "left"). start = N (for
  # any N >= 1) shifts the anchor N days away from `d`, so `d` itself and the
  # (N-1) days closer to it are excluded from the window entirely. 
  if (align == "right"){
    start_d <- as.Date(d) - start
    d_s <- seq(start_d, by = "-1 day", length.out = window)
  }

  if (align == "left"){
    start_d <- as.Date(d) + start
    d_s <- seq(start_d, by = "1 day", length.out = window)
  }
  
  # hist_lags = 0 means "no historic baseline requested" -- but that only
  # makes sense for "dynamic", where hist_lags is what determines whether (and
  # how many years) a dynamic baseline gets built. For "fixed", the historic
  # baseline is controlled entirely by start_date/stop_date, not by
  # hist_lags -- window_spec = "fixed" inherently implies wanting that fixed
  # baseline, so hist_lags = 0 must not silently skip it. 
  #
  # Note: callers that just want the contemporary window (d_s) regardless of
  # the real window_spec/hist_lags -- e.g. shocks()'s current_ds computation
  # -- should pass hist_lags = 0 *and* window_spec = "dynamic" explicitly to
  # reliably hit this shortcut, rather than relying on hist_lags = 0 alone.
  if (hist_lags == 0 && window_spec == "dynamic"){
    return(sapply(d_s, \(x) as.character(as.Date(x))))
  }
  
  # Final vector of dates
  if (window_spec == "dynamic"){
    hist_lags_v <- sapply(d_s, relative_baseline, hist_lags = hist_lags, width = 0, align = "center")
    if (!is.matrix(hist_lags_v)){
      hist_lags_f <- as.vector(hist_lags_v)
    } else {
      t_m <- t(hist_lags_v)
      hist_lags_f <- as.vector(t_m)
    }
    
    dates_f <- c(
      hist_lags_f,                                                                     # hist_lags of time window | Use as.vector to flatten matrix
      sapply(d_s, \(x) as.character(as.Date(x)))                                       # Window in current year
    )
    
  } else if (window_spec == "fixed"){

    if (is.null(start_date) | is.null(stop_date)){stop("start_date and stop_date must be specified if window_spec is fixed.")}

    window_len <- length(d_s)
    # Month/day pattern of the contemporary window's earliest date -- this is
    # what gets replicated across candidate years below. 
    # Known limitation: if this pattern is itself Feb 29 (a leap day), pasting it onto a non-leap candidate year produces an invalid date
    pattern_month_day <- format(as.Date(min(d_s)), "-%m-%d")

    # Enumerate every calendar year the fixed baseline could possibly draw
    # from: start_date's year through stop_date's year, inclusive. This
    # count (n_years, used as X below) is fixed and deliberately does NOT
    # shrink based on which years end up excluded below -- a short
    # start_date/stop_date span is meant to be more exposed to losing a
    # boundary year than a long one. 
    start_year <- as.numeric(format(as.Date(start_date), "%Y"))
    stop_year <- as.numeric(format(as.Date(stop_date), "%Y"))
    candidate_years <- start_year:stop_year
    n_years <- length(candidate_years)

    # For each candidate year, build that year's full-length window (same
    # month/day pattern, window_len days), then clip it to
    # [start_date, stop_date] -- days outside get replaced with NA IN PLACE
    # (not removed), so every year's row stays exactly window_len long and
    # bin-relative day positions stay aligned with current_ds (needed so
    # matrix(dates_mat, ncol = length(current_ds), byrow = TRUE) in shocks()
    # still reshapes correctly, and so daily_shocks()/monthly_shocks()'s
    # existing "date not in climate_dates" handling naturally treats a
    # clipped-out day the same way it already treats a day missing from the
    # parquet -- no changes needed there).
    year_seqs <- lapply(candidate_years, function(y){
      f_w_seq_y <- seq(from = as.Date(paste0(y, pattern_month_day)), by = "1 day", length.out = window_len)
      if (align == "right"){f_w_seq_y <- sort(f_w_seq_y, decreasing = TRUE)}
      f_w_seq_y_chr <- as.character(f_w_seq_y)
      in_range <- f_w_seq_y >= as.Date(start_date) & f_w_seq_y <= as.Date(stop_date)
      f_w_seq_y_chr[!in_range] <- NA_character_
      f_w_seq_y_chr
    })

    # Only the first and last candidate years can ever be partial (middle
    # years are fully inside [start_date, stop_date] by construction, so
    # gating them would always be a no-op). Below keep_tails_threshold, drop
    # the year entirely (all NA) rather than keep a barely-there sliver.
    for (idx in unique(c(1, n_years))){
      coverage <- sum(!is.na(year_seqs[[idx]])) / window_len
      if (coverage < keep_tails_threshold){
        year_seqs[[idx]] <- rep(NA_character_, window_len)
      }
    }

    hist_lags_f <- unlist(year_seqs)

    # Global coverage check: X is the full theoretical day count across
    # every candidate year, whether or not it ultimately survived
    # keep_tails_threshold above; Y is how many of those days are actually
    # usable after clipping/dropping. Mirrors how the dynamic baseline is
    # already gated by a single global check (int_threshold), rather than
    # year-by-year. 
    X <- n_years * window_len
    Y <- sum(!is.na(hist_lags_f))
    Z <- if (X == 0) 0 else Y / X

    if (Z < fixed_range_threshold){
      # structure()'s first (positional) argument is .Data -- the object to
      # attach attributes to -- and must be a list holding
      # message/call/coverage for this to work as a condition; these can't
      # be passed as ordinary named structure() arguments without .Data.
      stop(structure(
        class = c("insufficient_fixed_range_coverage", "error", "condition"),
        list(
          message = sprintf(
            paste0(
              "Cannot build the fixed historic window for date %s with sufficient coverage: ",
              "only %.1f%% of the requested start_date/stop_date range's days are usable ",
              "(%d of %d), below fixed_range_threshold (%.1f%%). This can happen when the ",
              "requested range is short and/or the boundary years only partially overlap it ",
              "(see keep_tails_threshold, currently %.1f%%)."
            ),
            d, 100 * Z, Y, X, 100 * fixed_range_threshold, 100 * keep_tails_threshold
          ),
          call = sys.call(),
          coverage = Z
        )
      ))
    }

    # Create final vector of dates
    dates_f <- c(
      hist_lags_f,
      sapply(d_s, \(x) as.character(as.Date(x)))
    )
  }
  if (only_hist){return(hist_lags_f)}
  return(dates_f)
}

#' 
#' Create bin structure
#'
#' @description
#' This function creates a list of boolean vectors that indicate the position of the dates that fall into the specified bins.
#'
#' @param window Integer specifying the size of the sequence of dates.
#' @param time_step_size Integer indicating the size of each bin. Within the window. If window %% time_step_size == 0, then n bins of size time_step_size and 1 bin of size y (the remainder) are returned such that window = n * time_step_size + y. Otherwise, n bins of size time_step_size are returned.
#' @param align Character indicating the alignment of the window with respect to the interview date. 
#' @param disjoint whether the bins are disjoint or not. Default is to return overlapping bins. 
#' 
#' @return A named list with boolean vectors representing the bin scheme.
#'   
#' @examples:
#' \dontrun{
#'   create_bin_scheme(10, 5, "right", disjoint = FALSE)
#' }
create_bin_scheme <- function(window, time_step_size, align, disjoint = FALSE){
  
  # Input validation
  if (!align %in% c("left", "right")) {
    stop("align must be 'left' or 'right'. Center alignment is not currently supported.")
  }
  if (window <= 0 || time_step_size <= 0) {
    stop("window and time_step_size must be positive integers")
  }
  if (time_step_size > window) {
    stop("time_step_size cannot be larger than window")
  }
  
  # Estimate number of bins
  if (window %% time_step_size == 0){
    r <- 0
    n_bins <- window/time_step_size
    equal <- TRUE
  } else {
    r <- window %% time_step_size
    n_bins <- (window - r)/time_step_size
    equal <- FALSE
  }
  
  if (disjoint){
    bins <- lapply(
      1:n_bins, 
      function(i){
        bool_vec <- rep(FALSE, window)
        if(i == 1){
          bool_vec[i:time_step_size] <- TRUE
        } else {
          bool_vec[(time_step_size * (i - 1) + 1):(time_step_size * i)] <- TRUE
        } 
        return(bool_vec)
      }
    )
    
    if(!equal && r > 0){
      bool_vec <- rep(FALSE, window)
      bool_vec[(window - r + 1):window] <- TRUE
      bins[[length(bins) + 1]] <- bool_vec
    }
    
    bin_names <- sapply(1:length(bins), function(i){
      if(i <= n_bins){
        if(i == 1){
          b_name <- paste0(1, "_", time_step_size)
        } else {
          b_name <- paste0(time_step_size * (i - 1) + 1, "_", time_step_size * i) 
        }
      } else {
        # Remainder bin
        b_name <- paste0(window - r + 1, "_", window)
      }
      return(b_name)
    })
    
  } else {
    
    bins <- lapply(
      1:n_bins, 
      function(i){
        bool_vec <- rep(FALSE, window)
        bool_vec[1:(i * time_step_size)] <- TRUE
        return(bool_vec)
      }
    )
    
    
    if (!equal && r > 0){
      bool_vec <- rep(FALSE, window)
      bool_vec[1:window] <- TRUE
      bins[[length(bins) + 1]] <- bool_vec
    }
    
    bin_names <- sapply(1:length(bins), function(i){
      if(i <= n_bins){
        paste0("1_", i * time_step_size)
      } else {
        paste0("1_", window)
      }
    })
  }
  
  names(bins) <- bin_names
  return(bins)
  
}


#' Return a dataframe with a column where a unique ID in the form polygonid_date is included
#'
#' @param pol_date_pairs dataframe with unique polygon date pairs
#' @param geom_id_col character string with the name of the column that identifies geometries
#' @param date_id_col character string with the name of the column that identifies dates
#'
#' @return a dataframe equal to the original plus the polygonid_date column
#'
create_pairs <- function(pol_date_pairs, geom_id_col = "geom_id", date_id_col = "date"){
  
  # Input validation
  if (!geom_id_col %in% names(pol_date_pairs)) {
    stop(paste("Column", geom_id_col, "not found in pol_date_pairs"))
  }
  
  if (!date_id_col %in% names(pol_date_pairs)) {
    stop(paste("Column", date_id_col, "not found in pol_date_pairs"))
  }

  # Validate dates: every value must be a real YYYY-MM-DD date. Parsed with an
  # explicit format -- plain as.Date() guesses formats (e.g. reads "06/01/2015"
  # as year 0006 via "%Y/%m/%d") and only errors if the FIRST value is bad,
  # silently turning later bad values into NA. 
  dates_chr <- as.character(pol_date_pairs[[date_id_col]])
  bad <- is.na(dates_chr) | !grepl("^\\d{4}-\\d{2}-\\d{2}$", dates_chr) |
    is.na(as.Date(dates_chr, format = "%Y-%m-%d"))
  if (any(bad)) {
    bad_vals <- unique(dates_chr[bad])
    stop("Invalid date format in pol_date_pairs$", date_id_col, ": ",
         paste(utils::head(bad_vals, 5), collapse = ", "), if (length(bad_vals) > 5) ", ...",
         ". Dates must be in YYYY-MM-DD format (e.g., 2015-06-01).")
  }
  
  # Create the composite ID
  pol_date_pairs$pol_date_id <- 
    paste(
      pol_date_pairs[[geom_id_col]],
      stringr::str_replace_all(pol_date_pairs[[date_id_col]], "-", "_"),
      sep = "_"
    )
  
  # Optional: Remove original columns only if they're not the standard names
  if (geom_id_col != "geom_id") {
    # Create standardized column names
    pol_date_pairs$geom_id <- pol_date_pairs[[geom_id_col]]
    
    # Remove the original columns
    pol_date_pairs <- pol_date_pairs |> 
      dplyr::select(!dplyr::any_of(c(geom_id_col)))
  }

  if (date_id_col != "date") {
    # Create standardized column names
    pol_date_pairs$date <- pol_date_pairs[[date_id_col]]
    
    # Remove the original columns
    pol_date_pairs <- pol_date_pairs |> 
      dplyr::select(!dplyr::any_of(c(date_id_col)))
  }

  return(pol_date_pairs)
}


#' Checks if all optional packages required for parallelized shock estimation are installed.
#'
#' @description
#' This function checks that the Suggests-tier packages required by the shock functions for
#' parallelization (future, future.callr, future.apply, callr) are installed. Packages that are
#' hard Imports of heat (e.g., data.table, arrow, dplyr) are not checked here, since R guarantees
#' they are installed already.
#'
#' @return
#' - NULL
#'
check_packages <- function() {
  required_packages <- c("future", "future.callr", "future.apply", "callr")
  missing_packages <- required_packages[!sapply(required_packages, requireNamespace, quietly = TRUE)]

  if (length(missing_packages) > 0) {
    stop(
      "The following packages are required to run estimate_shocks() but are not installed: ",
      paste(missing_packages, collapse = ", "),
      ". Install them with install.packages(c(",
      paste0('"', missing_packages, '"', collapse = ", "),
      "))."
    )
  }
  cat("All required packages are available!\n")
}

#' Creates groups of polygons to ensure they are all sized max_group_size or smaller
#' 
#' @description
#' This function splits groups of polygons grouped by date proximity into smaller groups to ensure that the max number of polygons per group is respected.
#' 
#' @param grouped_pol_pairs A data.frame with polygons grouped by date proximity. 
#' @param max_polygons_per_group maximum number of polygons allowed per group. 
#' 
#' @return A data.frame with new groupings assigned. 
split_large_groups <- function(grouped_pol_pairs, max_polygons_per_group) {
  
  # Return original grouping if max_polygons_per_group is -1 (this means no limits)
  if (max_polygons_per_group == -1){return(grouped_pol_pairs)}
  # Identify groups that exceed the limit
  group_sizes <- table(grouped_pol_pairs$date_group)
  # Use the table's names (the actual group labels), not which()'s positions
  # in the table -- positions only equal labels when groups are numbered
  # 1...N. 
  large_groups <- as.numeric(names(group_sizes)[group_sizes > max_polygons_per_group])
  
  if (length(large_groups) == 0) {
    return(grouped_pol_pairs)  # No splitting needed
  }
  
  # Split large groups
  result_df <- grouped_pol_pairs
  next_group_id <- max(grouped_pol_pairs$date_group) + 1
  
  for (group_id in large_groups) {
    group_data <- grouped_pol_pairs[grouped_pol_pairs$date_group == group_id, ]
    n_polygons <- nrow(group_data)
    n_subgroups <- ceiling(n_polygons / max_polygons_per_group)
    
    # Create subgroup assignments
    subgroup_assignments <- rep(1:n_subgroups, each = max_polygons_per_group)[1:n_polygons]
    
    # Update group IDs
    for (i in 1:n_subgroups) {
      mask <- result_df$date_group == group_id & 
        seq_len(nrow(result_df)) %in% which(grouped_pol_pairs$date_group == group_id)[subgroup_assignments == i]
      
      if (i == 1) {
        # Keep original group_id for first subgroup
        next
      } else {
        # Assign new group_id for additional subgroups
        result_df$date_group[mask] <- next_group_id
        next_group_id <- next_group_id + 1
      }
    }
  }
  
  return(result_df)
}

#' Function to validate inputs
#' @description
#' This functions validates that the inputs passed to the estimate_shocks function are correct.
#' 
#' @param pol_date_pairs A data.frame with polygons and dates
#' @param conditions_list A named list with conditions to query the parquet file.  
#' @param window An integer indicating wht length of the date sequence
#' @param start An integer indicating the offset in days with respect to the polygon date. start = 0 anchors the window at the polygon date itself (included as the window's most recent date for align = "right", or its earliest date for align = "left"). start = N (N >= 1) shifts the window N days away from the polygon date, excluding it and the days closer to it from the window entirely.
#' @param hist_lags An integer indicating the number of years used to build the dynamic historical window. 
#' @param align A character string indicating whether the sequence is left-, or right-aligned with respect to the polygon date. 
#' @param time_step_size An integer indicating the size of the bins into which the date sequence is divided. 
#' @param prop_cores A number between 0 and 1 indicating the proportion of available cores to use (0 = sequential).
#' @param int_threshold A float number, between 0 and 1, indicating the minimum intersection threshold with the parquet dates needed for a historic sequence to be valid.
#' @param window_spec A character string: "dynamic", "fixed" or "both".
#' @param disjoint A single TRUE or FALSE indicating whether the bins are disjoint (TRUE) or cumulative (FALSE).
#' @param max_group_size -1 (no limit) or a positive integer indicating the maximum number of polygons per processing group.
#' @param keep_tails_threshold A float number, between 0 and 1. Minimum share of a boundary year's days that must fall within start_date/stop_date for that year to be kept in the fixed baseline.
#' @param fixed_range_threshold A float number, between 0 and 1. Minimum share of usable days across the whole fixed baseline for it to be kept.
#'
#' @return TRUE if all inputs are valid; otherwise raises an error.
validate_inputs <- function(pol_date_pairs, conditions_list, window, start, hist_lags, align, time_step_size, prop_cores, int_threshold,
                            window_spec, disjoint, max_group_size, keep_tails_threshold, fixed_range_threshold) {
  
 

  # Validate conditions
  if (!is.list(conditions_list)) {
    stop("conditions must be a list")
  }
  
  if (!"data_path" %in% names(conditions_list)) {
    stop("conditions must contain 'data_path' element")
  }
  
  if (!file.exists(conditions_list$data_path)) {
    stop(paste("Data path does not exist:", conditions_list$data_path))
  }

  if (!"geom_id" %in% names(conditions_list)){stop("The conditions list argument to identify geometries must be called geom_id.")}
  
  # Validate numeric parameters
  if (!is.numeric(window) || window <= 0 || window != floor(window)) {
    stop("window must be a positive integer")
  }
  
  if (!is.numeric(start) || start < 0 || start != floor(start)) {
    stop("start must be a non-negative integer")
  }
  
  if (!is.numeric(hist_lags) || hist_lags < 0 || hist_lags != floor(hist_lags)) {
    stop("hist_lags must be a non-negative integer")
  }
  
  if (!is.numeric(time_step_size) || time_step_size <= 0 || time_step_size != floor(time_step_size)) {
    stop("time_step_size must be a positive integer")
  }
  
  if (time_step_size > window) {
    stop("time_step_size cannot be larger than window")
  }
  
  # 0 is allowed and means sequential: workers = max(1, floor(prop_cores * cores))
  if (!is.numeric(prop_cores) || prop_cores < 0 || prop_cores > 1) {
    stop("prop_cores must be between 0 and 1")
  }
  
  if (!is.numeric(int_threshold) || int_threshold < 0 || int_threshold > 1) {
    stop("int_threshold must be between 0 and 1")
  }
  
  
  # Validate align
  if (!align %in% c("left", "right")) {
    stop("align must be 'left' or 'right'. Center alignment is not currently supported.")
  }

  # Validate window_spec (a typo would otherwise make estimate_shocks() run no
  # estimation at all and only fail at the very end)
  if (!is.character(window_spec) || length(window_spec) != 1 || !window_spec %in% c("dynamic", "fixed", "both")) {
    stop("window_spec must be one of 'dynamic', 'fixed' or 'both'")
  }

  # Validate disjoint (otherwise only used deep inside create_bin_scheme())
  if (!is.logical(disjoint) || length(disjoint) != 1 || is.na(disjoint)) {
    stop("disjoint must be TRUE or FALSE")
  }

  # Validate max_group_size (0, negative values other than -1, or decimals
  # break split_large_groups())
  if (!is.numeric(max_group_size) || length(max_group_size) != 1 || is.na(max_group_size) ||
      !(max_group_size == -1 || (max_group_size >= 1 && max_group_size == floor(max_group_size)))) {
    stop("max_group_size must be -1 (no limit) or a positive integer")
  }

  # Validate fixed-baseline thresholds
  if (!is.numeric(keep_tails_threshold) || length(keep_tails_threshold) != 1 || is.na(keep_tails_threshold) ||
      keep_tails_threshold < 0 || keep_tails_threshold > 1) {
    stop("keep_tails_threshold must be between 0 and 1")
  }

  if (!is.numeric(fixed_range_threshold) || length(fixed_range_threshold) != 1 || is.na(fixed_range_threshold) ||
      fixed_range_threshold < 0 || fixed_range_threshold > 1) {
    stop("fixed_range_threshold must be between 0 and 1")
  }

  cat("All input validations passed\n")
  return(TRUE)
}


#' Function to group polygons by date proximity
#' 
#' @description
#' This function groups polygons by date proximity, as indicated by the tolerance_days argument
#' 
#' @param pol_date_pairs A data.frame with polygons and dates. 
#' @param tolerance_days An integer indicating the maximum separation in time units tolerated for polygons to be grouped together.
#'    
#' @return A data.frame with the polygon groupings by date.

group_polygons_by_date <- function(pol_date_pairs, tolerance_days = 7) {
  
  if (nrow(pol_date_pairs) == 0) return(pol_date_pairs)
  
  # Convert dates to Date objects
  pol_date_pairs$date_obj <- as.Date(pol_date_pairs$date)
  
  # Sort by date
  pol_date_pairs <- pol_date_pairs[order(pol_date_pairs$date_obj), ]
  
  # Initialize groups
  pol_date_pairs$date_group <- 1
  current_group <- 1
  
  # Group subsequent polygons
  if (nrow(pol_date_pairs) > 1) {
    for (i in 2:nrow(pol_date_pairs)) {
      # Calculate days difference from previous polygon
      days_diff <- as.numeric(pol_date_pairs$date_obj[i] - pol_date_pairs$date_obj[i-1])
      
      if (!is.na(days_diff) && days_diff <= tolerance_days) {
        # Same group
        pol_date_pairs$date_group[i] <- current_group
      } else {
        # New group
        current_group <- current_group + 1
        pol_date_pairs$date_group[i] <- current_group
      }
    }
  }
  
  # Remove temporary date_obj column
  pol_date_pairs$date_obj <- NULL
  
  return(pol_date_pairs)
}

#' Day-weighted mean and SD of monthly values for one window or bin
#'
#' @description
#' Used by monthly_shocks() for the contemporary window and for each historic
#' year. Windows are defined in days: each day is mapped to its month, and each
#' month is weighted by its share of the window's days. Months that are not in
#' the parquet, or whose value is NA, are dropped and the remaining weights are
#' rescaled to sum to 1. The SD is the weighted SD of the monthly values around
#' the weighted mean; it is NA when only one month is left, since a spread
#' cannot be computed from a single value. 
#'
#' @param daily_dates A character vector of dates ("YYYY-MM-DD") in the window or bin. NA entries (e.g. clipped fixed-baseline days) are ignored.
#' @param target_df A one-row data.table with the polygon's monthly values ("YYYY-MM" columns).
#' @param climate_dates A character vector with the parquet's "YYYY-MM" columns.
#'
#' @return A list with `mean` and `sd` (both NA when no month with data is left).
monthly_window_stats <- function(daily_dates, target_df, climate_dates){

  daily_dates <- daily_dates[!is.na(daily_dates)]
  if (length(daily_dates) == 0){return(list(mean = NA_real_, sd = NA_real_))}

  # Each month's share of the window's days
  months <- as.character(format(as.Date(daily_dates), "%Y-%m"))
  share <- table(months) / length(months)
  m <- names(share)
  w <- as.numeric(share)

  # Monthly values; NA for months not in the parquet
  x <- rep(NA_real_, length(m))
  in_parquet <- m %in% climate_dates
  x[in_parquet] <- vapply(m[in_parquet], function(mm) as.numeric(target_df[[mm]][1]), numeric(1))

  # Drop months without a value and rescale the remaining weights
  keep <- !is.na(x)
  if (!any(keep)){return(list(mean = NA_real_, sd = NA_real_))}
  x <- x[keep]
  w <- w[keep] / sum(w[keep])

  w_mean <- sum(w * x)
  w_sd <- if (length(x) == 1) NA_real_ else sqrt(sum(w * (x - w_mean)^2))
  list(mean = w_mean, sd = w_sd)
}

#' Warn once about monthly bins that fall within a single calendar month
#'
#' @description
#' For monthly products, a bin whose days all fall within one calendar month
#' has a single monthly value, so its SD (contemporary and historic) is NA by
#' construction. This is decided by the interview dates and the bin scheme
#' alone -- not by the data -- so it is checked once, before processing, and
#' reported in a single warning that makes clear these NAs are not caused by
#' missing data. The historic years share the contemporary window's month/day
#' pattern, so checking the contemporary window covers them too.
#'
#' @param pol_date_pairs A data.frame with the polygon-date pairs to process (date column in "YYYY-MM-DD").
#' @param window An integer indicating the length of the date sequence.
#' @param start An integer indicating the offset in days with respect to the polygon date.
#' @param align A character string, "left" or "right".
#' @param time_step_size An integer indicating the size of the bins.
#' @param disjoint A single TRUE or FALSE indicating whether the bins are disjoint.
#'
#' @return Invisibly, the number of interview-date x bin combinations within a single month. Raises a warning if it is greater than 0.
warn_single_month_bins <- function(pol_date_pairs, window, start, align, time_step_size, disjoint){

  bins <- create_bin_scheme(window, time_step_size, align, disjoint = disjoint)
  dates <- unique(as.character(pol_date_pairs$date))

  # One row per interview date, one column per bin: TRUE if the bin's days
  # fall within a single calendar month
  single_month <- do.call(rbind, lapply(dates, function(d){
    current_ds <- window_seq(d = d, start = start, window = window, align = align,
                             hist_lags = 0, window_spec = "dynamic",
                             start_date = NULL, stop_date = NULL)
    vapply(bins, function(b){
      length(unique(format(as.Date(current_ds[b]), "%Y-%m"))) == 1
    }, logical(1))
  }))

  n_single <- sum(single_month)
  if (n_single > 0){
    bins_hit <- names(bins)[colSums(single_month) > 0]
    warning(sprintf(paste(
      "Monthly product: the SD is NA for %d of %d interview-date x bin combinations (bins: %s)",
      "because all the days of each of these bins fall within a single calendar month, so there is",
      "only one monthly value to compute a spread from. The same applies to the historic SD of these bins.",
      "These NAs are NOT caused by missing data (missing values are reported in errors$na_in_data)."),
      n_single, length(single_month), paste(bins_hit, collapse = ", ")), call. = FALSE)
  }
  invisible(n_single)
}

#' Function to create a relative baseline
#' 
#' @description
#' This function takes as input a date and creates a relative baseline following the hist_lags, width and align parameters. 
#' 
#' @param d date in YYYY-MM-DD format
#' @param hist_lags An integer indicating how many year lags are used to build the historical window
#' @param width An integer indicating the size of the window sequence
#' @param align An integer indicating how the window sequence is aligned with respect to the date
#' @return A vector of dates 
#' @examples 
#' \dontrun{
#' historic_baseline <- relative_baseline("2000-01-01", hist_lags = 10, width = 10, align = "center")
#' }
relative_baseline <- function(d, hist_lags = 10, width = 5, align = 'center') {
  
  d <- sub('-02-29', '-02-28', d) # treat feb 29 (leap days) as feb 28
  if (hist_lags > 0) {
    # Find start date by subtracting years
    d <- as.Date(paste0(as.numeric(substr(d, 1, 4)) - hist_lags, substr(d, 5, 10))) 
    # Get sequence of dates
    d <- seq(d, by = 'year', length.out = hist_lags) 
  } else {
    # If hist_lags is 0, 'd' is already the correct starting date
    d <- as.Date(d)
  }
  
  if (align=='center') {r <- floor(width/2); w <- -r:r}
  if (align=='right') {w <- -(width-1):0}
  if (align=='left') {w <- 0:(width-1)}
  as.character(as.Date(sapply(d, \(x) x + w)))
}



#' Create intermediate directories if they do not already exist
#' 
#' @description
#' Checks if a directory exists and creates it if not
#' 
#' @param base_path A character string indicating the base folder path
#' @param subfolders A vector with subfolders to create inside the baseline path. 
#' 
#' @return Creates, if necessary, the baseline folders and its respective subfolders
create_dirs <- function(base_path, subfolders){
  
  if (!dir.exists(base_path)){
    message(base_path, " does not exist. Creating it from scratch along with the required the sub-folders.\n")
  }
  
  for (subfolder in subfolders){
    full_path <- file.path(base_path, subfolder)
    dir.create(full_path, recursive = TRUE, showWarnings = FALSE)
  }
  
}
