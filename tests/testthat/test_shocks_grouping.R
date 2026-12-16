# ===============================================================================
# UNIT TESTS FOR POLYGON GROUPING
# ===============================================================================
#
# Description:
#   Tests group_polygons_by_date() and split_large_groups(), which decide how
#   polygon-date pairs are batched into processing groups (one parquet query
#   per group). Both are tested directly, without running estimate_shocks().
#
# Test Strategy:
#   - Small hand-built inputs for each rule (tolerance boundary, chaining,
#     sorting, identical dates, column handling, split sizes and new IDs).
#   - The real fixture (22 in-range polygons), whose expected grouping was
#     worked out by hand and matches the group sizes logged by
#     estimate_shocks() in test_estimate_shocks.R.
#
# Author: Óscar García
# Last Updated: 2026-10-02
#
# ===============================================================================

library(testthat)
library(heat)

pol_dates     <- readRDS(testthat::test_path("fixtures", "data", "shocks", "polygon_dates.RDS"))

# group_polygons_by_date() expects the standard geom_id/date columns that
# create_pairs() produces inside estimate_shocks().
healthy <- pol_dates[!grepl("^poly_out_", pol_dates$polygon_id), ]
fixture_pairs <- data.frame(geom_id = healthy$polygon_id, date = as.character(healthy$date),
                            stringsAsFactors = FALSE)

# Polygon IDs per group, as a list in group-ID order (and date order within).
members <- function(grouped) {
  unname(split(grouped$geom_id, grouped$date_group)[as.character(sort(unique(grouped$date_group)))])
}

# ===============================================================================
# group_polygons_by_date()
# ===============================================================================

test_that("group_polygons_by_date() returns an empty input unchanged", {
  empty <- data.frame(geom_id = character(0), date = character(0))
  expect_identical(heat:::group_polygons_by_date(empty, tolerance_days = 10), empty)
})

test_that("group_polygons_by_date() puts a single polygon in group 1", {
  res <- heat:::group_polygons_by_date(data.frame(geom_id = "a", date = "2015-06-01"), tolerance_days = 10)
  expect_equal(res$date_group, 1)
})

test_that("group_polygons_by_date(): a gap equal to the tolerance stays in the same group; one day more starts a new group", {
  pairs <- data.frame(geom_id = c("a", "b", "c"),
                      date = c("2015-06-01", "2015-06-11", "2015-06-22"))  # gaps of 10 and 11 days
  res <- heat:::group_polygons_by_date(pairs, tolerance_days = 10)
  expect_equal(res$date_group, c(1, 1, 2))
})

test_that("group_polygons_by_date() chains: each date is compared with the previous one, so a group can span more than the tolerance", {
  # Gaps of 8 days each, tolerance 10: one group spanning 16 days. This is
  # the current (single-linkage) behaviour -- groups are cut only where two
  # CONSECUTIVE dates are more than tolerance_days apart.
  pairs <- data.frame(geom_id = c("a", "b", "c"),
                      date = c("2015-06-01", "2015-06-09", "2015-06-17"))
  res <- heat:::group_polygons_by_date(pairs, tolerance_days = 10)
  expect_equal(res$date_group, c(1, 1, 1))
})

test_that("group_polygons_by_date() sorts by date and numbers groups in date order", {
  pairs <- data.frame(geom_id = c("late", "early", "mid"),
                      date = c("2015-12-01", "2015-01-01", "2015-06-01"))
  res <- heat:::group_polygons_by_date(pairs, tolerance_days = 10)
  expect_equal(res$geom_id, c("early", "mid", "late"))
  expect_equal(res$date_group, c(1, 2, 3))
})

test_that("group_polygons_by_date() keeps polygons sharing a date in the same group", {
  pairs <- data.frame(geom_id = c("a", "b", "c"),
                      date = c("2015-06-01", "2015-06-01", "2015-06-01"))
  res <- heat:::group_polygons_by_date(pairs, tolerance_days = 0)
  expect_equal(res$date_group, c(1, 1, 1))
})

test_that("group_polygons_by_date() adds date_group, keeps the other columns, and drops its temporary column", {
  pairs <- data.frame(geom_id = c("a", "b"), date = c("2015-06-01", "2015-06-02"),
                      pol_date_id = c("a_2015_06_01", "b_2015_06_02"))
  res <- heat:::group_polygons_by_date(pairs, tolerance_days = 10)
  expect_setequal(names(res), c("geom_id", "date", "pol_date_id", "date_group"))
  expect_equal(res$pol_date_id, pairs$pol_date_id)
})

test_that("group_polygons_by_date() reproduces the fixture's 12 groups at tolerance 10", {
  res <- heat:::group_polygons_by_date(fixture_pairs, tolerance_days = 10)
  expect_equal(members(res), list(
    "poly_21",
    "poly_22",
    "poly_17",
    "poly_19",
    c("poly_12", "poly_11", "poly_10"),
    c("poly_9", "poly_13", "poly_16"),
    "poly_15",
    "poly_14",
    c("poly_1", "poly_4", "poly_2", "poly_3"),   # 06-01 to 06-15: spans 14 days via chaining
    c("poly_18", "poly_7", "poly_5", "poly_6"),  # 06-30 to 07-14: spans 14 days via chaining
    "poly_8",
    "poly_20"
  ))
})

test_that("group_polygons_by_date() splits the fixture differently at tolerance 7", {
  # poly_7 (07-03) and poly_5 (07-11) are 8 days apart: together at
  # tolerance 10, separate at tolerance 7. Everything else is unchanged.
  res <- heat:::group_polygons_by_date(fixture_pairs, tolerance_days = 7)
  m <- members(res)
  expect_length(m, 13)
  expect_true(list(c("poly_18", "poly_7")) %in% m)
  expect_true(list(c("poly_5", "poly_6")) %in% m)
})

# ===============================================================================
# split_large_groups()
# ===============================================================================

# Hand-built grouped input: group 1 has 7 polygons, group 2 has 2.
grouped_small <- data.frame(
  geom_id = c(paste0("a", 1:7), "b1", "b2"),
  date_group = c(rep(1, 7), 2, 2),
  stringsAsFactors = FALSE
)

test_that("split_large_groups() returns the input unchanged when max_polygons_per_group = -1 (no limit)", {
  expect_identical(heat:::split_large_groups(grouped_small, -1), grouped_small)
})

test_that("split_large_groups() returns the input unchanged when no group exceeds the limit", {
  expect_identical(heat:::split_large_groups(grouped_small, 7), grouped_small)  # 7 == largest group: not split
})

test_that("split_large_groups() splits a large group in row order: the first chunk keeps its ID, the rest get new IDs after the current maximum", {
  res <- heat:::split_large_groups(grouped_small, 3)
  expect_equal(res$geom_id, grouped_small$geom_id)        # rows are relabelled, not reordered
  expect_equal(res$date_group, c(1, 1, 1, 3, 3, 3, 4, 2, 2))
  expect_true(all(table(res$date_group) <= 3))
})

test_that("split_large_groups() keeps group IDs contiguous (n_groups is computed as max(date_group))", {
  res <- heat:::split_large_groups(grouped_small, 2)
  expect_equal(sort(unique(res$date_group)), seq_len(max(res$date_group)))
  expect_true(all(table(res$date_group) <= 2))
  expect_equal(nrow(res), nrow(grouped_small))
})

test_that("split_large_groups() uses group labels, not table positions, so non-contiguous labels are split correctly", {
  # Labels 1, 2, 5. Group 5 (3rd entry in table(date_group)) is too large.
  # Using which()'s positions instead of the labels would look for a (non-existent) group 3 and leave group 5 unsplit
  grouped <- data.frame(geom_id = c("a", "b", "c1", "c2", "c3"),
                        date_group = c(1, 2, 5, 5, 5))
  res <- heat:::split_large_groups(grouped, 2)
  expect_true(all(table(res$date_group) <= 2))
  expect_equal(res$date_group, c(1, 2, 5, 5, 6))   # first chunk keeps 5, overflow gets max + 1 = 6
})

test_that("split_large_groups() splits the fixture's groups correctly at max_polygons_per_group = 2", {
  # Groups larger than 2 are 5 and 6 (3 polygons) and 9 and 10 (4 polygons),
  # processed in that order, so their overflow chunks become groups 13-16.
  grouped <- heat:::group_polygons_by_date(fixture_pairs, tolerance_days = 10)
  res <- heat:::split_large_groups(grouped, 2)

  expect_equal(max(res$date_group), 16)
  expect_equal(sort(unique(res$date_group)), 1:16)
  expect_true(all(table(res$date_group) <= 2))

  group_of <- function(g) res$date_group[res$geom_id == g]
  expect_equal(vapply(c("poly_12", "poly_11", "poly_10"), group_of, numeric(1)), c(poly_12 = 5, poly_11 = 5, poly_10 = 13))
  expect_equal(vapply(c("poly_9", "poly_13", "poly_16"), group_of, numeric(1)),  c(poly_9 = 6, poly_13 = 6, poly_16 = 14))
  expect_equal(vapply(c("poly_1", "poly_4", "poly_2", "poly_3"), group_of, numeric(1)),
               c(poly_1 = 9, poly_4 = 9, poly_2 = 15, poly_3 = 15))
  expect_equal(vapply(c("poly_18", "poly_7", "poly_5", "poly_6"), group_of, numeric(1)),
               c(poly_18 = 10, poly_7 = 10, poly_5 = 16, poly_6 = 16))
})
