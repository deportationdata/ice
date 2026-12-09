# ---- Packages ----
library(tidyverse)
library(tidylog)
library(pointblank)

# ---- Functions ----
source("code/functions/save_outputs.R")
source("code/functions/is_not_blank_or_redacted.R")

# ---- Read in source data ----
joined_arrests_detention_stays <- arrow::read_parquet("data/joined-arrests-detention-stays-latest.parquet")
removals <- arrow::read_parquet("data/removals-latest.parquet")

# ---- Deduplicate removals: one per episode ----
removals_deduped <-
  removals |>
  filter(!duplicate_drop_row == TRUE) |>
  select(
    -duplicate_episode_count,
    -duplicate_episode_first,
    -duplicate_episode_last,
    -duplicate_likely
  ) |>
  mutate(removal_ID = row_number()) |>
  # flag all columns from removals table with "_removal"
  rename_with(~ str_c(.x, "_removal"), -c(removal_ID, unique_identifier))

# ---- Match stays to removals ----

stay_removal_pairs <-
  joined_arrests_detention_stays |>
  select(stay_ID, unique_identifier, stay_book_out_date_time) |>
  inner_join(
    removals_deduped |>
      filter(!is.na(unique_identifier)) |>
      select(removal_ID, unique_identifier, departed_date_removal),
    by = "unique_identifier",
    relationship = "many-to-many"
  ) |>
  mutate(
    time_diff = as.numeric(difftime(
      stay_book_out_date_time,
      departed_date_removal,
      units = "hours"
    ))
  ) |>
  # keep removals 5 days before to 10 days after the stay_book_out_date_time
  filter(time_diff <= 24 * 5, time_diff >= 24 * -10) |>
  # then keep the closest removal per book-out and the closest book-out per removal
  slice_min(
    order_by = abs(time_diff),
    n = 1,
    with_ties = FALSE,
    by = stay_ID
  ) |>
  slice_min(
    order_by = abs(time_diff),
    n = 1,
    with_ties = FALSE,
    by = removal_ID
  ) |>
  select(stay_ID, removal_ID)

# ---- Merge stays onto removals ----
n_pre <- nrow(joined_arrests_detention_stays)

joined_arrests_detention_stays_removals <-
  joined_arrests_detention_stays |>
  left_join(
    removals_deduped |>
      select(-unique_identifier) |>
      inner_join(stay_removal_pairs, by = "removal_ID"),
    by = "stay_ID",
    relationship = "one-to-one"
  ) |>
  mutate(is_removal = stay_release_reason %in% c("Removed", "Voluntary departure", "Voluntary Return", "Title 42 Return"),
         row_joined = row_number())

stopifnot(nrow(joined_arrests_detention_stays_removals) == n_pre)

# # Write out merge results for intermediary analysis
joined_arrests_detention_stays_removals |>
  arrow::write_parquet(here::here("data/joined-arrests-detention-stays-removals-diff.parquet"))

# Validate merge in tiers and retain clean removal info

# Tier 0: Currently detained
# Rule: Drop removal info

joined_arrests_detention_stays_removals <- joined_arrests_detention_stays_removals |>
  mutate(is_removal = stay_release_reason %in% c("Removed", "Voluntary departure", "Voluntary Return", "Title 42 Return"),
         row_joined = row_number(),
         )

t0 <- joined_arrests_detention_stays_removals |>
  filter(!is.na(stay_ID),
         is.na(stay_book_out_date_time)) |>
  mutate(tier = "T0: Currently detained",
         departed_date_clean = NA,
         departure_country_clean = NA,
         port_of_departure_clean = NA,
         docket_aor_clean = NA,
         removal_info_source = NA)

joined_clean <- t0 |>
  arrange(unique_identifier)

joined_remainder <- joined_arrests_detention_stays_removals |>
  filter(!row_joined %in% joined_clean$row_joined)

# Tier 1: Stay matched to removal, detention table agrees with removal table
# Rule: Retain fields from removal table

t1 <- joined_remainder |>
  filter(is_removal == TRUE, # is removal
         !is.na(removal_ID), # positive match
         !is.na(departed_date), # removal info via detentions table
         departed_date == departed_date_removal, # removal info agrees
         departure_country == departure_country_removal # removal info agrees
         ) |>
  mutate(tier = "T1: Good match",
         departed_date_clean = departed_date_removal,
         departure_country_clean = departure_country_removal,
         port_of_departure_clean = port_of_departure_removal,
         docket_aor_clean = docket_aor_removal,
         removal_info_source = "Removals table")

stopifnot(sum(is.na(t1$unique_identifier)) == 0) # No missing unique IDs
stopifnot(sum(duplicated(t1$stay_ID)) == 0) # No duplicated stay IDs
stopifnot(sum(duplicated(t1$removal_ID)) == 0) # No duplicated removal IDs

joined_clean <- rbind(joined_clean, t1) |>
  arrange(unique_identifier)

joined_remainder <- joined_arrests_detention_stays_removals |>
  filter(!row_joined %in% joined_clean$row_joined)

stopifnot(nrow(joined_clean) + nrow(joined_remainder) == nrow(joined_arrests_detention_stays_removals))

# Tier 2: Stay doesn't end in removal, no removal info available
# Rule: No removal info

t2 <- joined_remainder |>
  filter(!stay_release_reason %in% c("Removed", "Voluntary departure", "Voluntary Return", "Title 42 Return"), # is not removal
         is.na(removal_ID), # negative match
         !joined_remainder$unique_identifier %in% removals$unique_identifier, # not present in removals table
         is.na(departed_date), # no removal info via detentions table
         is.na(departed_date == departed_date_removal)  # removal info comparison null
         ) |>
  mutate(tier = "T2: Not removal, no removal info",
         departed_date_clean = NA,
         departure_country_clean = NA,
         port_of_departure_clean = NA,
         docket_aor_clean = NA,
         removal_info_source = NA)

stopifnot(sum(is.na(t2$unique_identifier)) == 0) # No missing unique IDs
stopifnot(sum(t2$unique_identifier %in% t1$unique_identifier, na.rm = TRUE) == 0) # No overlap with T1

joined_clean <- rbind(joined_clean, t2) |>
  arrange(unique_identifier)

joined_remainder <- joined_arrests_detention_stays_removals |>
  filter(!row_joined %in% joined_clean$row_joined)

stopifnot(nrow(joined_clean) + nrow(joined_remainder) == nrow(joined_arrests_detention_stays_removals))

# Tier 3: Remainder of trivially unmatchable removals
# No removal info available

t3 <- joined_remainder |>
    filter(is.na(departed_date),
           is.na(departure_country),
           !joined_remainder$unique_identifier %in% removals$unique_identifier, # not present in removals table
           !is.na(unique_identifier)
         ) |>
    mutate(tier = "T3: Unmatched removal, missing info",
           departed_date_clean = NA,
           departure_country_clean = NA,
           port_of_departure_clean = NA,
           docket_aor_clean = NA,
           removal_info_source = NA)

stopifnot(sum(t3$unique_identifier %in% t1$unique_identifier, na.rm=TRUE) == 0) # No overlap with T1 because no other associated removal

joined_clean <- rbind(joined_clean, t3) |>
  arrange(unique_identifier)

joined_remainder <- joined_arrests_detention_stays_removals |>
  filter(!row_joined %in% joined_clean$row_joined)

stopifnot(nrow(joined_clean) + nrow(joined_remainder) == nrow(joined_arrests_detention_stays_removals))

# Tier 4: Remaining arrests without detention
# Rule: Keep arrest table removal info

t4 <- joined_remainder |>
  filter(is.na(stay_ID)) |>
  mutate(tier = "T4: Remaining arrests without detention",
         departed_date_clean = departed_date,
         departure_country_clean = departure_country,
         port_of_departure_clean = NA,
         docket_aor_clean = NA,
         removal_info_source = case_when(!is.na(departed_date) ~ "Arrests table",
                                         TRUE ~ NA))

joined_clean <- rbind(joined_clean, t4) |>
  arrange(unique_identifier)

joined_remainder <- joined_arrests_detention_stays_removals |>
  filter(!row_joined %in% joined_clean$row_joined)

stopifnot(nrow(joined_clean) + nrow(joined_remainder) == nrow(joined_arrests_detention_stays_removals))

# Tier 5: Matched removals lacking departed date via detentions table
# Rule: Retain fields from removal table

t5 <- joined_remainder |>
  filter(is_removal == TRUE,
         is.na(departed_date),
         !is.na(removal_ID)) |>
  mutate(tier = "T5: Matched removals lacking departed date via detentions table",
         departed_date_clean = departed_date_removal,
         departure_country_clean = departure_country_removal,
         port_of_departure_clean = port_of_departure_removal,
         docket_aor_clean = docket_aor_removal,
         removal_info_source = "Removals table")

joined_clean <- rbind(joined_clean, t5) |>
  arrange(unique_identifier)

joined_remainder <- joined_arrests_detention_stays_removals |>
  filter(!row_joined %in% joined_clean$row_joined)

stopifnot(nrow(joined_clean) + nrow(joined_remainder) == nrow(joined_arrests_detention_stays_removals))

# T6: Matched removals which differ from departed date via detentions table
# Rule: Retain fields from removal table

t6 <- joined_remainder |>
  filter(is_removal == TRUE,
         !is.na(removal_ID)) |>
  mutate(tier = "T6: Matched removals which differ from departed date via detentions table",
         departed_date_clean = departed_date_removal,
         departure_country_clean = departure_country_removal,
         port_of_departure_clean = port_of_departure_removal,
         docket_aor_clean = docket_aor_removal,
         removal_info_source = "Removals table")

joined_clean <- rbind(joined_clean, t6) |>
  arrange(unique_identifier)

joined_remainder <- joined_arrests_detention_stays_removals |>
  filter(!row_joined %in% joined_clean$row_joined)

stopifnot(nrow(joined_clean) + nrow(joined_remainder) == nrow(joined_arrests_detention_stays_removals))

# T7: Remaining unmatched removals
# Rule: Retain fields from detention table if present

t7 <- joined_remainder |>
  filter(is_removal == TRUE,
         is.na(removal_ID)) |>
  mutate(tier = "T7: Remaining unmatched removals",
         departed_date_clean = departed_date,
         departure_country_clean = departure_country,
         port_of_departure_clean = NA,
         docket_aor_clean = NA,
         removal_info_source = case_when(!is.na(departed_date) ~ "Detentions table",
                                          TRUE ~ NA))

joined_clean <- rbind(joined_clean, t7) |>
  arrange(unique_identifier)

joined_remainder <- joined_arrests_detention_stays_removals |>
  filter(!row_joined %in% joined_clean$row_joined)

stopifnot(nrow(joined_clean) + nrow(joined_remainder) == nrow(joined_arrests_detention_stays_removals))

# T8: Remaining matched non-removals
# Rule: Drop removal info

t8 <- joined_remainder |>
  filter(is_removal == FALSE,
         !is.na(removal_ID)) |>
  mutate(tier = "T8: Remaining matched non-removals",
         departed_date_clean = NA,
         departure_country_clean = NA,
         port_of_departure_clean = NA,
         docket_aor_clean = NA,
         removal_info_source = NA)

joined_clean <- rbind(joined_clean, t8) |>
  arrange(unique_identifier)

joined_remainder <- joined_arrests_detention_stays_removals |>
  filter(!row_joined %in% joined_clean$row_joined)

# T9: Remaining unmatched non-removals
# Rule: Drop removal info

t9 <- joined_remainder |>
  filter(is_removal == FALSE,
         is.na(removal_ID)) |>
  mutate(tier = "T9: Remaining unmatched non-removals",
        departed_date_clean = NA,
        departure_country_clean = NA,
        port_of_departure_clean = NA,
        docket_aor_clean = NA,
        removal_info_source = NA)

joined_clean <- rbind(joined_clean, t9) |>
  mutate(departed_date_clean = as.Date(departed_date_clean)) |>
  arrange(unique_identifier)

joined_remainder <- joined_arrests_detention_stays_removals |>
  filter(!row_joined %in% joined_clean$row_joined)

stopifnot(nrow(joined_remainder) == 0)

rm(joined_remainder, joined_arrests_detention_stays_removals)

joined_clean <- joined_clean |>
  select(-all_of(ends_with("_removal")), -row_joined) |>
  select(-departed_date, -departure_country) |>
  rename_with(~ str_remove(.x, "_clean"))

# Also drop `removal_ID`, `tier` for production

# Additional validation checks?

joined_clean |>
  arrow::write_parquet(here::here("data/joined-arrests-detention-stays-removals.parquet"))

# END.
