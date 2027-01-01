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
    # Latter event first
    time_diff = as.numeric(difftime(
      departed_date_removal,
      stay_book_out_date_time,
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
  mutate(is_removal = stay_release_reason %in% 
          c("Removed",
            "Voluntary departure",
            "Voluntary Return",
            "Title 42 Return"),
         row_joined = row_number())

stopifnot(nrow(joined_arrests_detention_stays_removals) == n_pre)

# Reconstruct clean table with merged fields from removals in tiers

# Tier 0: Arrests without detention
t0 <- joined_arrests_detention_stays_removals |>
  filter(is.na(stay_ID) # Arrest not matched to detention stay
        )|> 
  # Retain removal info if present
  mutate(departed_date_clean = departed_date, 
         departure_country_clean = departure_country,
         port_of_departure_clean = NA, # Create empty fields for rbind
         docket_aor_clean = NA,
         removal_info_source = "Arrests table")

joined_clean <- t0 |>
  arrange(unique_identifier)

joined_remainder <- joined_arrests_detention_stays_removals |>
  filter(!row_joined %in% joined_clean$row_joined)

# Tier 1: Detention stays not ending in removal
t1 <- joined_remainder |>
  filter(!is.na(stay_ID), # Arrest matched to detention stay
         is_removal == FALSE # Stay does not end in removal
        ) |> 
  # No removal info retained
  mutate(departed_date_clean = NA,
         departure_country_clean = NA,
         port_of_departure_clean = NA,
         docket_aor_clean = NA,
         removal_info_source = NA)

joined_clean <- rbind(joined_clean, t1) |>
  arrange(unique_identifier)

joined_remainder <- joined_arrests_detention_stays_removals |>
  filter(!row_joined %in% joined_clean$row_joined)

# Tier 2: Detention stays ending in removal and matched to removal

t2 <- joined_remainder |>
  filter(is_removal == TRUE, # Detention stay ends in removal
    !is.na(removal_ID) # Detention stay matched to removal
        ) |>
  # Retain removal fields from removals table
  mutate(departed_date_clean = departed_date_removal,
         departure_country_clean = departure_country_removal,
         port_of_departure_clean = port_of_departure_removal,
         docket_aor_clean = docket_aor_removal,
         removal_info_source = "Removals table")

joined_clean <- rbind(joined_clean, t2) |>
  arrange(unique_identifier)

joined_remainder <- joined_arrests_detention_stays_removals |>
  filter(!row_joined %in% joined_clean$row_joined)

# Tier 3: Remaining detention stays ending in removal but not matched

t3 <- joined_remainder |>
  filter(is_removal == TRUE, # Detenion stay ending in removal
         is.na(removal_ID) # Stay not matched to removal
         ) |>
  # Retain removal info if present
  mutate(departed_date_clean = departed_date,
         departure_country_clean = departure_country,
         port_of_departure_clean = NA,
         docket_aor_clean = NA,
         removal_info_source = "Detentions table")

joined_clean <- rbind(joined_clean, t3) |>
  arrange(unique_identifier)

joined_remainder <- joined_arrests_detention_stays_removals |>
  filter(!row_joined %in% joined_clean$row_joined)

stopifnot(nrow(joined_remainder) == 0)
stopifnot(nrow(joined_clean) == nrow(joined_arrests_detention_stays_removals))

joined_clean <- joined_clean |>
  # Above flags `removal_info_source` even for records with no removal info so drop that here
  mutate(removal_info_source = case_when(!is.na(departed_date_clean) ~ removal_info_source,
                                         is.na(departed_date_clean) ~ NA)) |>
  select(-all_of(ends_with("_removal")), -row_joined) |>
  select(-departed_date, -departure_country) |>
  rename_with(~ str_remove(.x, "_clean"))

# Also drop `removal_ID`, `tier` for production

# Additional validation checks?

joined_clean |>
  arrow::write_parquet(here::here("data/joined-arrests-detention-stays-removals.parquet"))

# END.
