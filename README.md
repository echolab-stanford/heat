# `heat` : Harmonized Environmental Exposure Aggregation Tools

[![](https://zenodo.org/badge/1113902927.svg)](https://doi.org/10.5281/zenodo.17882617)
[![R Tests](https://github.com/echolab-stanford/heat/actions/workflows/r-tests.yml/badge.svg)](https://github.com/echolab-stanford/heat/actions/workflows/r-tests.yml)

The `heat` R package provides a comprehensive set of tools to compute environmental exposures for administrative boundaries or point locations. Its main aggregation function, `r2e2`, supports various nonlinear transformations (e.g., polynomial, splines, binning), temporal aggregations (e.g., daily, monthly, yearly), and scales efficiently to large raster datasets spanning multiple decades.

## Installation

``` r

# Install remotes if needed
if (!requireNamespace("remotes", quietly = TRUE)) {
  install.packages("remotes")
}

# Install heat
devtools::install_github("echolab-stanford/heat")
```

## Quick Start

### Example 1: Polynomial Transformation and Aggregation to Monthly 
``` r
library(heat)
library(sf)
library(terra)

# Load dataframe containing an sf geometry (polygons or points)
regions <- st_read("regions.shp")

# Load environmental raster
temperature <- rast("temperature.tif")

# Polynomial transformation and aggregation to monthly 
exposures <- r2e2(
  env_rast = temperature,            # Environmental raster
  geometry = regions,                # Spatial geometries
  trans_type = "polynomial",         # Transformation type
  degree = 4,                        # Polynomial degree
  out_temp_res = "monthly"           # Aggregate to monthly
)
```
```r
# Access results
head(exposures$monthly_long)

#>   geom_id  trans_type    date  year month   degree_1 degree_2   degree_3 degree_4
#>    <char>      <char>  <fctr> <int> <int>      <num>    <num>      <num>    <num> 
#>  region_1  polynomial 1999-12  1999    12  0.3703647 35.44290  42.662160 2277.396 
#>  region_1  polynomial 2000-01  2000     1 -0.9477844 37.63980 -50.418337 2270.166
#>  region_1  polynomial 2000-02  2000     2 -1.2895124 36.79065 -75.434199 2400.315
#>  region_2  polynomial 1999-12  1999    12  0.1551976 31.36412  33.632878 1814.176
#>  region_2  polynomial 2000-01  2000     1  0.4783851 28.49742   7.187916 1652.574
```

### Example 2: Binning with Secondary Weights

``` r
# Population-weighted temperature aggregation
exposures <- r2e2(
  env_rast = "path/to/temperature/",           # A directory name works too
  sec_weight_rast = "path/to/population/",     # ... also for secondary weights
  geometry = "path/to/regions.shp",            # ... and spatial geometries
  geom_id_col = "region_id",                   # Optional: keep only ID column
  start_date = "2000-01-01",                   # Optional: Filter raster date range
  end_date = "2020-12-31",                     # Default: full date range
  out_format = "all",                          # Both 'long' and 'wide' output               
  trans_type = "bin",                          # Bin transformation
  breaks = c(-10, 0, 10, 20, 30),              # Bin breaks
  out_temp_res = "daily",                      # Keep daily resolution
  save_path = "path/to/output",                # Save outputs locally
  verbose = 2                                  # Show detailed messages
)
```

## `r2e2()`: Raster to Environmental Exposures

The `r2e2` function of the `heat` package aggregates environmental raster data to environmental exposures following these three steps:

1. **Transformation**: Applies the specified nonlinear transformation to each raster cell's time series.
2. **Spatial Aggregation**: Averages the transformed raster values over each geometry using `exactextractr`, optionally using secondary weights.
3. **Temporal Aggregation**: Aggregates the spatially averaged values to the desired temporal resolution (e.g., monthly, yearly).

For a great explanation of these operations and why their order matters, please refer to [Lidell et al. (2025)](https://www.sciencedirect.com/science/article/pii/S1364815224002639). The `r2e2` part of the `heat` package closely aligns in purpose with their `stagg` package but aims to provide a faster, more robust approach. `heat` also extends the `stagg` functionality with these additional features:



-  Batch processing: Enables fast processing across multiple decades on regular laptops and high-performance computing clusters
-  Smart restart: Automatically resumes from last successful batch when re-running after interruption (see performance tips below)
-  Built-in plots to validate the quality of the output and visualize the exposure distributions
-  Integrated support for time-varying secondary weights (e.g., yearly population counts)
-  Raster interpolations: Mean daily temperature, or sinusoidal hourly temperature, interpolated from daily min and max temperature
-  Long and wide output formats
-  User provided custom transformation functions on top of standard built-in transformations (Polynomial, Splines, Binning)
-  Custom arguments can be passed to the transformation functions and the spatial aggregation via `exact_extract()` to customize the processing

We are currently finishing up additional functions downstream of `r2e2` such as calculating unit specific lags. 

### Transformation Types

| Type               | Description              | Function        | Required Arguments    |
|--------------------|--------------------------|------------------|-----------------------|
| `"none"`           | No transformation        | -                | -                     |
| `"polynomial"`     | Polynomial     | `stats::poly()`  | `degree = <integer>`  |
| `"natural_spline"` | Natural cubic spline     | `splines::ns()`  | `knots = c(...)`      |
| `"b_spline"`       | B-spline           | `splines::bs()`  | `knots = c(...)`      |
| `"bin"`            | Binning   | `heat::create_bins()`           | `breaks = c(...)`     |





### Input Data Requirements

#### Environmental Raster

A raster (`SpatRaster` object), or a directory name of either GeoTIFF (`.tif`) or NetCDF (`.nc`) raster files meeting the following requirements:

-   Longitude Format: Must use -180 to 180 degrees (not 0 to 360). Use `terra::rotate()` to convert if needed.
-   Layer Names: Must be dates in format `YYYY-MM-DD HH:MM`, `YYYY-MM-DD`, `YYYY-MM`, or `YYYY` (e.g., `2020-01-15 12:00`, `2020-01-15`, `2020-01`, `2020`). It also works if the time dimension (`terra::time(raster)`) instead of the layernames contains the time steps.
-   Coverage: Will be cropped to the geometry's extent automatically but must overlap with it.
-   Subdaily Aggregation: Sub-daily data (e.g. hourly) can be aggregated to daily using `daily_agg_fun = "mean"` or `"sum"`. This step is done before the transformation and speeds up the processing without introducing bias. 

These requirements are automatically checked within `r2e2()`, but can be checked separately:

``` r
# Validate raster structure
env_rast <- rast("path/to/climate/data/")
check_raster(env_rast)                     # Checks longitude, layer names, temporal resolution
```

#### Secondary Weight Rasters (Optional)

Used to weight spatial aggregation (e.g., population-weighted averages). Same format and requirements as environmental raster data, except:

-   Values: Should be positive (e.g., population counts, crop areas)
-   CRS: Ideally matches environmental raster CRS. If not, will be reprojected to match environmental raster CRS using bilinear projection.
-   Resolution: Will be resampled (using `terra::resample(.., method = "average")`) to match environmental raster resolution.

**Note**: Secondary weight layers split up the environmental raster into weighting periods. Each weight layer creates a separate period with the layers of the environmental raster that are closest to it in time. 


#### Spatial Geometries

A `sf` object (polygons or points) or path to spatial file (`.gpkg`, `.shp`, `.geojson`, `.json`, `.fgb`, `.rds`, `.parquet`) meeting the following requirements:

-   CRS: Any valid CRS is accepted, will be reprojected to match environmental raster CRS automatically.
-   ID Column: Ideally a unique identifier column (specified via `geom_id_col`). If no ID column is provided, the row index will be used and all columns retained.
-   Geometry Type: POLYGON, MULTIPOLYGON, POINT, or MULTIPOINT

Validation is executed automatically within `r2e2()`, but can be run separately:
``` r
# Validate and clean spatial geometries
regions <- st_read("regions.gpkg")
validated_regions <- check_spatial_file(regions)  # Checks CRS, validates geometries
```



### Output Formats

Depending on the input resolution and chosen temporal aggregation, results include:

-   `daily_long`: Long format (rows: geometry-date pairs) in daily resolution.
-   `daily_wide`: Wide format (rows: geometry, columns: dates) in daily resolution. 
-   `monthly_long`: Long format in monthly resolution. See Example 1 above.
-    ...
-   `yearly_wide`: Wide format in yearly resolution
-   `area_weights`: Area weights for each geometry-cell pair

**Example:** 

- Input: daily data, `out_temp_res = "monthly"` → outputs: `daily_wide`, `daily_long`, `monthly_wide`, `monthly_long`.
- Choose output format with `out_format = "wide"`, `"long"`, or `"all"`. 
- Saved files use the same naming: `daily_long.parquet`, `monthly_wide.parquet`, etc.


## Validation

### Built-in Validation

Enable built-in validation to visualize and verify your results during processing:

``` r
exposures <- r2e2(
  env_rast = temperature,
  geometry = regions,
  geom_id_col = "region_id",
  trans_type = "polynomial",
  degree = 4,
  out_temp_res = "monthly",
  validation = TRUE,                         # Generate validation plots
  validation_var = "degree_1",               # Variable to visualize
  validation_var_name = "Temperature (°C)",  # Variable name for plots
  verbose = 1
)
```

### Validation after processing

Validation can also be run separately on existing results:

``` r
# Validate after processing
validate_r2e2(
  results = exposures,                       # Output from r2e2()
  geometry = regions,
  geom_id_col = "region_id",
  validation_var = "degree_1",               # Variable to visualize
  validation_var_name = "Temperature (°C)"   # Variable name for plots
)
```

Validation produces plots showing: 

- Maps of spatial averages and missing values
- Time series visualizing trends over the years
- Summary statistics and seasonal distributions 
- Grid cell alignment verification 
- Cell count diagnostics


## Interpolation

For raster datasets with only daily minimum and maximum values (e.g., `tmin` and `tmax`), `heat` provides interpolation functions to estimate hourly or mean daily values:

- **`mean_interpol()`**: Simple average of min and max for daily mean values
- **`sinusoidal_interpol()`**: Sinusoidal curve fitting for hourly estimates

### Example: Interpolating to Hourly Temperature

``` r
# Interpolate hourly temperature from tmin and tmax
hourly_temp <- interpol_min_max(
  min_rast = "path/to/tmin/",
  max_rast = "path/to/tmax/",
  geometry = regions,
  start_date = "2020-01-01",
  end_date = "2020-12-31",
  interpol_fun = sinusoidal_interpol   # Use sinusoidal interpolation
)

# Get binned distribution within a day from the hourly data
exposures <- r2e2(
  env_rast = hourly_temp,
  geometry = regions,
  trans_type = "bin",
  breaks = c(-10, 0, 10, 20, 30),
  out_temp_res = "daily"                 # Aggregate back to daily
)
```
## Performance Tips

-   Use `max_cells` to control memory usage. Default are 30 million (`3e7`) cells processed at once. Lower values will decrease memory usage.
-   Set `verbose = 2` for detailed progress information and debugging.
-   For points, the package automatically uses an optimized extraction method
-   Enable smart restart, which automatically resumes from the last successful batch when re-running after an interruption. This is enabled by default when a `save_path` is provided, `save_batch_output = TRUE`, and `overwrite_batch_output = FALSE`.
-   If the polygons are far apart, e.g. spanning multiple countries or continents, the soon to be released `r2e2_country()` function will accelerate processing by splitting the raster by country.


## Climate shocks: `estimate_shocks()`

`estimate_shocks()` measures how unusual the climate was around a set of dates for a given location: for example, the 30 days before a survey interview in a household. For every location (i.e., a geometry) and date, it i) computes the mean and standard deviation of a climate variable in a window around that date, ii) computes the same statistics for the same window in past years (the historic baseline), and iii) reports the difference between the contemporaneous and the historic measures.

**What you need**

1. A **wide-format parquet produced by `r2e2()`** (`out_format = "wide"` or `"all"`, with a `save_path`): one row per geometry and transformation, and one column per date.
2. A **data frame with one row per geometry and date**: a geometry ID column matching the parquet's geometry IDs, and a date column in `YYYY-MM-DD` format. A geometry can appear with several dates.

**What you get**

A **long-format parquet** with one row per geometry, date, bin and measure, where the measures are `contemp_mean`, `contemp_sd`, `hist_mean`, `hist_sd`, `mean_shock` (`contemp_mean - hist_mean`) and `sd_shock` (`contemp_sd - hist_sd`), plus a list of the dates and geometries that could not be processed, and why.

### Inputs

``` r
# Geometry-date pairs: here, one interview date per polygon
head(pol_dates)

#>   poly_id interview_date
#> 1  poly_1     2015-06-01
#> 2  poly_2     2015-06-10
#> 3  poly_3     2015-06-15
```

``` r
# Wide parquet from r2e2(): ID and metadata columns, then one column per day
names(arrow::open_dataset("path/to/daily_wide.parquet"))[1:6]

#> [1] "geom_id"    "trans_type" "trans_var"  "2000-01-01" "2000-01-02" "2000-01-03"
```

### Example 1: the 30 days before each interview, against the same days in the 10 previous years

In this case, the contemporaneous window for each interview is created by taking the 30 days up to and including the interview date, and the historic window by reproducing those same calendar days in each of the 10 years before the interview's year. 

``` r
shocks <- estimate_shocks(
  pol_date_pairs = pol_dates,
  conditions_list = list(
    data_path = "path/to/daily_wide.parquet",   # r2e2 output
    geom_id = unique(pol_dates$poly_id),        # geometries to process
    trans_type = "polynomial",                  # which r2e2 transformation rows to use (here: polynomial degree 1, the raw values)
    trans_var = "degree_1",
    product_temp_res = "daily"                  # resolution of the parquet produced by r2e2
  ),
  geom_id_col_df = "poly_id",                   # ID column in pol_dates
  date_id_col_df = "interview_date",            # date column in pol_dates
  window = 30,                                  # 30-day window, by default ending on the date
  window_spec = "dynamic",                      # baseline: same window in previous years...
  hist_lags = 10,                               # ...the 10 years before each date
  output_path = "path/to/output"
)

head(arrow::read_parquet(shocks$output))

#>    geom_id       date trans_type trans_var window_type time_step_id      measure     value
#>     <char>     <char>     <char>    <char>      <char>       <char>       <fctr>     <num>
#> 1:  poly_1 2015-06-01 polynomial  degree_1     dynamic         1_30 contemp_mean 10.131433
#> 2:  poly_1 2015-06-01 polynomial  degree_1     dynamic         1_30   contemp_sd 12.503078
#> 3:  poly_1 2015-06-01 polynomial  degree_1     dynamic         1_30    hist_mean 10.962074
#> 4:  poly_1 2015-06-01 polynomial  degree_1     dynamic         1_30      hist_sd 11.337400
#> 5:  poly_1 2015-06-01 polynomial  degree_1     dynamic         1_30   mean_shock -0.830641
#> 6:  poly_1 2015-06-01 polynomial  degree_1     dynamic         1_30     sd_shock  1.165678
```

Every other argument of the function has a default: the window ends on the interview date and covers the 30 days up to it (`start = 0`, `align = "right"`), forms a single bin instead of being split into several bins (`time_step_size = window`), and is processed only if at least 90% of the days in the window and its historic baseline are in the parquet (`int_threshold = 0.9`). The run will be sequential instead of parallel (`prop_cores = 0`), and errors are logged in `output_path/errors`. See `?estimate_shocks` for all arguments.

### Example 2: a fixed baseline

Another option is to build the historic baseline for each interview by reproducing its 30-day window within a fixed period, which applies equally to all interviews (e.g., from 1981 to 2010). Only these arguments change:

``` r
  window_spec = "fixed",                        # same period for every date
  start_date = "1981-01-01",                    # baseline period
  stop_date  = "2010-12-31",
```

(`hist_lags` is still required by the call but has no effect with a fixed baseline.)

`window_spec = "both"` computes both historical baselines in one call and writes one output file per baseline. Other options split the window into bins (`time_step_size`, `disjoint`), shift it away from the date (`start`), or look at the days after the date (`align = "left"`); see `?estimate_shocks` for all arguments and more examples.

### What is returned

`estimate_shocks()` returns a list with two elements: i) `output`, indicating the path(s) to the output parquet, and ii) `errors`, a list with up to three entries:

- `excluded_polygons`: geometry-dates outside the parquet's date range;
- `missing_dates`: dates whose window and baseline don't have enough days in the parquet (per `int_threshold`), or whose fixed baseline covers too little of the requested period;
- `na_in_data`: geometries with missing values in the days used. In such cases, the missing days are ignored and the measures are computed from the remaining non-missing days only (for monthly products, from the remaining months).

`shocks_errors_table()` turns this list into a single table with one row per problem (geometry, interview date, reason, coverage reached) and prints a short summary, which makes it easy to see what was left out and to remove those interviews from your own data:

``` r
errs <- shocks_errors_table(shocks)
table(errs$reason)
```

### Monthly products

For products only available at monthly resolution (`product_temp_res = "monthly"` in the conditions list), the window is still defined in days. Each month is weighted by its share of the window's days: a 30-day window with 29 days in May and 1 in June weights May by 29/30. The mean is the weighted mean of the monthly values, and the standard deviation is the weighted spread of those values, which carries little information when a window touches only one or two months. A window or bin with only one monthly value (for example, one that falls within a single calendar month) has no spread, so its SD is `NA`; when that happens because of how the bins fall, `estimate_shocks()` reports it in one warning.

### Performance tips

Depending on the size of the parquet file produced by r2e2, processing all geometries and dates in one read can exhaust memory. The function allows the user to group geometries by date proximity and set the maximum number of geometry-date pairs per group to prevent memory overflow. While this keeps memory usage controlled, it increases running times, even when parallelization is allowed. This is because the parquet is read once per processing group, and each read loads the needed date columns for all rows of the file. Run time therefore depends mainly on the number of groups and on how many date columns are needed, more than on the number of geometries:

- prefer few, large groups: keep `max_group_size = -1` (the default, no limit) unless a group's data does not fit in memory;
- run sequentially (`prop_cores = 0`, the default) or with few workers, since parallel workers each read the file and compete for the disk;
- longer windows and longer baselines mean more columns per read;
- a parquet sorted by geometry ID with small row groups is much faster to read for a subset of geometries.

### Checking the results

Two helpers give a quick overview of the output, separately for each measure and each combination of transformation, baseline and bin, so that values on different scales or from different baselines are never mixed:

``` r
results <- arrow::read_parquet(shocks$output)
validate_global_summaries(results)       # summary statistics and NA counts; also returned as a table
validate_measure_distributions(results)  # one density plot per measure, one panel per combination
```

With `window_spec = "both"`, read both output files: `results <- data.table::rbindlist(lapply(shocks$output, arrow::read_parquet))`.

With many bins, `validate_measure_distributions()` splits each measure's panels into several plots of at most `max_panels` panels (12 by default). Both functions accept `trans_var` and `window_type` filters.


**Installation Note for Positron Users**: If you encounter progress bar issues in the Positron IDE, install the development version of `progress`:

``` r
devtools::install_github("r-lib/progress")
devtools::install_github("echolab-stanford/heat")
```

## Citation

If you use this package in your research, please cite:

``` r
Wallstein, Jonas, Brandon de la Cuesta, and Marshall Burke. 
"Heat: An R Package for Calculating Environmental Exposures". 
Zenodo, December 10, 2025. 
https://doi.org/10.5281/zenodo.17882618.
```

BibTeX entry:

```bibtex
@software{wallstein_heat_2025,
  author       = {Wallstein, Jonas and de la Cuesta, Brandon and Burke, Marshall},
  title        = {Heat: An R Package for Calculating Environmental Exposures},
  month        = dec,
  year         = 2025,
  publisher    = {Zenodo},
  doi          = {10.5281/zenodo.17882618},
  url          = {https://doi.org/10.5281/zenodo.17882618}
}
```

## Issues & Contributions

Report bugs or request features on [GitHub Issues](https://github.com/echolab-stanford/heat/issues).
