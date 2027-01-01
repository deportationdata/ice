# ---- Packages ----
library(tidyverse)
library(tidylog)
library(pointblank)
library(igraph)

# ---- Functions ----
source("code/functions/save_outputs.R")
source("code/functions/is_not_blank_or_redacted.R")

# ---- Read in source data ----
detention_stays <- arrow::read_parquet("data/detention-stays-latest.parquet")
arrests <- arrow::read_parquet("data/arrests-latest.parquet")
removals <- arrow::read_parquet("data/removals-latest.parquet")

# ---- Check: source data ----
detention_stays |>
  col_exists(
    c(
      stay_ID,
      unique_identifier,
      stay_book_in_date_time,
      stay_book_out_date_time,
      final_program
    )
  ) |>
  rows_distinct(
    stay_ID,
    actions = action_levels(warn_at = 0.0001, stop_at = 0.001)
  ) |>
  col_vals_not_null(
    stay_ID,
    actions = action_levels(warn_at = 0.001, stop_at = 0.01)
  ) |>
  col_vals_not_null(
    stay_book_in_date_time,
    actions = action_levels(warn_at = 0.01, stop_at = 0.05)
  ) |>
  invisible()

arrests |>
  col_exists(
    c(
      unique_identifier,
      apprehension_date_time,
      apprehension_method,
      apprehension_criminality,
      apprehension_aor,
      duplicate_episode_first,
      file_original,
      row_original,
      sheet_original
    )
  ) |>
  col_vals_not_null(
    apprehension_date_time,
    actions = action_levels(warn_at = 0.01, stop_at = 0.05)
  ) |>
  invisible()

removals |>
  col_exists(
    c(
      unique_identifier,
      departed_date,
      departure_country,
      port_of_departure,
      docket_aor,
      file_original,
      row_original,
      sheet_original
    )
  ) |>
  col_vals_not_null(
    departed_date,
    actions = action_levels(warn_at = 0.01, stop_at = 0.05)
  ) |>
  invisible()

# ---- Deduplicate arrests: one per episode ----
arrests_deduped <-
  arrests |>
  filter(!duplicate_drop_row == TRUE) |>
  select(
    -duplicate_episode_identifier,
    -duplicate_episode_first,
    -duplicate_likely,
    -apprehension_state_original,
    -duplicate_drop_row
  ) |>
  mutate(arrest_ID = row_number())

stopifnot(nrow(arrests_deduped) == length(unique(arrests_deduped$arrest_ID)))

# ---- Deduplicate removals: one per episode ----

removals_deduped <-
  removals |>
  filter(!duplicate_drop_row == TRUE) |>
  select(
    -duplicate_episode_count,
    -duplicate_episode_first,
    -duplicate_episode_last,
    -duplicate_likely,
    -duplicate_drop_row
  ) |>
  mutate(removal_ID = row_number())

# Add flag for `apprehension_program_group`
ice_programs <- c(
  "ERO Criminal Alien Program",
  "Alternatives to Detention",
  "Non-Detained Docket Control",
  "Fugitive Operations",
  "Mobile Criminal Alien Team",
  "Detention and Deportation",
  "Detained Docket Control",
  "Juvenile",
  "287G Program",
  "287g Task Force",
  "ERO Criminal Prosecutions",
  "Law Enforcement Area Response Units",
  "Violent Criminal Alien Section",
  "Joint Criminal Alien Response Team"
)

hsi_programs <- c(
  "Homeland Security Investigations",
  "HSI Criminal Arrest Only")

cbp_programs <- c(
  "Border Patrol",
  "Inspections - Land",
  "Inspections - Sea",
  "Inspections - Air"
)

other_programs <- c(
  "Adjudications",
  "Asylum",
  "Examinations",
  "Quick Response Team",
  "DHS HQ I & A",
  "DHS HQ Civil Rights and Liberties",
  "Default program area for interface records",
  "PICS Default Value - for user initialization only",
  "Non-User Fee Investigations",
  "User Fee Investigations",
  "Intelligence",
  "Joint Terrorism Task Force"
)

removals_deduped <- removals_deduped |>
  mutate(
    final_program_group = case_when(
      is.na(final_program) ~ NA,
      final_program %in% cbp_programs ~ "CBP",
      final_program %in% hsi_programs ~ "ICE - HSI/investigations",
      final_program %in% other_programs ~ "other",
      final_program %in% ice_programs ~ "ICE"
    ),
    apprehension_program_group = case_when(
      is.na(latest_apprehension_program) ~ NA,
      latest_apprehension_program %in% cbp_programs ~ "CBP",
      latest_apprehension_program %in% hsi_programs ~ "ICE - HSI/investigations",
      latest_apprehension_program %in% other_programs ~ "other",
      final_program %in% ice_programs ~ "ICE"
    )
  )

detention_stays <- detention_stays |>
  mutate(
    final_program_group = case_when(
      is.na(final_program) ~ NA,
      final_program %in% cbp_programs ~ "CBP",
      final_program %in% hsi_programs ~ "ICE - HSI/investigations",
      final_program %in% other_programs ~ "other",
      final_program %in% ice_programs ~ "ICE"
    )
  )
# Make arrests table `final_program_group` consistent with above;
# all are ERO or ERO reprocessed
# NOTE: Use derived column for production?
arrests_deduped$final_program_group <- "ICE - ERO"

# ---- Match arrests to removals via `apprehension_date` ----

arrest_removal_candidates <-
  arrests_deduped |>
  filter(!is.na(unique_identifier), !is.na(apprehension_date)) |>
  select(arrest_ID, unique_identifier, apprehension_date) |>
  inner_join(
    removals_deduped |> select(removal_ID, unique_identifier, apprehension_date, departed_date),
    by = c("unique_identifier", "apprehension_date"),
    relationship = "many-to-many"
  )

# Check: how often is the match not one-to-one?
arrest_removal_candidates |> add_count(arrest_ID, name = "removals_per_arrest") |>
  add_count(removal_ID, name = "arrests_per_removal") |>
  count(removals_per_arrest, arrests_per_removal)

arrest_removal_pairs <-
  arrest_removal_candidates |>
  # a removal can't result from an arrest that came after it
  filter(departed_date >= apprehension_date) |>
  slice_min(departed_date, n = 1, with_ties = FALSE, by = arrest_ID) |>
  select(arrest_ID, removal_ID)

# ---- Match stays to removals: book-out date vs departed date ----
stay_removal_candidates <-
  detention_stays |>
  filter(!is.na(stay_ID), !is.na(unique_identifier)) |>
  select(stay_ID, unique_identifier, stay_book_out_date_time) |>
  inner_join(
    removals_deduped |>
      select(removal_ID, unique_identifier, departed_date),
    by = "unique_identifier",
    relationship = "many-to-many"
  ) |>
  # positive = departed after book-out
  mutate(
    days_to_departure = as.numeric(
      departed_date - as_date(stay_book_out_date_time)
    )
  ) |>
  # keep departures 5 days before to 10 days after book-out
  filter(between(days_to_departure, -5, 10))

# Check: how often is the match not one-to-one?
stay_removal_candidates |>
  add_count(stay_ID, name = "removals_per_stay") |>
  add_count(removal_ID, name = "stays_per_removal") |>
  count(removals_per_stay, stays_per_removal)

stay_removal_pairs <-
  stay_removal_candidates |>
  # closest removal per stay, then closest stay per removal
  slice_min(abs(days_to_departure), n = 1, with_ties = FALSE, by = stay_ID) |>
  slice_min(abs(days_to_departure), n = 1, with_ties = FALSE, by = removal_ID) |>
  select(stay_ID, removal_ID)

# ---- Match stays to arrests: book-in vs apprehension ----
stay_arrest_candidates <-
  detention_stays |>
  filter(!is.na(stay_ID), !is.na(unique_identifier)) |>
  select(stay_ID, unique_identifier, stay_book_in_date_time) |>
  inner_join(
    arrests_deduped |>
      select(arrest_ID, unique_identifier, apprehension_date_time),
    by = "unique_identifier",
    relationship = "many-to-many"
  ) |>
  mutate(
    time_diff = as.numeric(difftime(
      apprehension_date_time, stay_book_in_date_time, units = "hours"
    ))
  ) |>
  # keep arrests 10 days before to 5 days after book-in
  filter(between(time_diff, 24 * -10, 24 * 5))

match_check <- stay_arrest_candidates |>
  add_count(stay_ID, name = "arrests_per_stay") |>
  add_count(arrest_ID, name = "stays_per_arrest") |>
  count(arrests_per_stay, stays_per_arrest) |>
  mutate(pct = n / sum(n))

stay_arrest_pairs <- stay_arrest_candidates |>
  # closest arrest per stay, then closest stay per arrest
  slice_min(abs(time_diff), n = 1, with_ties = FALSE, by = stay_ID) |>
  slice_min(abs(time_diff), n = 1, with_ties = FALSE, by = arrest_ID) |>
  select(stay_ID, arrest_ID)

# ---- Check: stay-arrest pairs ----
stay_arrest_pairs |>
  rows_distinct(
    stay_ID,
    actions = action_levels(warn_at = 0.0001, stop_at = 0.001)
  ) |>
  rows_distinct(
    arrest_ID,
    actions = action_levels(warn_at = 0.0001, stop_at = 0.001)
  ) |>
  col_vals_not_null(
    stay_ID,
    actions = action_levels(warn_at = 0.001, stop_at = 0.01)
  ) |>
  col_vals_not_null(
    arrest_ID,
    actions = action_levels(warn_at = 0.001, stop_at = 0.01)
  ) |>
  invisible()

# ---- Check: all pairs are one-to-one ----
stopifnot(
  !anyDuplicated(stay_removal_pairs$stay_ID),
  !anyDuplicated(stay_removal_pairs$removal_ID),
  !anyDuplicated(stay_arrest_pairs$stay_ID),
  !anyDuplicated(stay_arrest_pairs$arrest_ID),
  !anyDuplicated(arrest_removal_pairs$arrest_ID),
  !anyDuplicated(arrest_removal_pairs$removal_ID)
)

# ---- Link each arrest to at most one stay and one removal ----
arrest_links <-
  arrests_deduped |>
  select(arrest_ID) |>
  left_join(stay_arrest_pairs, by = "arrest_ID") |>
  left_join(arrest_removal_pairs, by = "arrest_ID") |>
  # fill from the stay, unless that removal already belongs to another arrest
  left_join(
    stay_removal_pairs |>
      filter(!removal_ID %in% arrest_removal_pairs$removal_ID) |>
      rename(removal_ID_stay = removal_ID),
    by = "stay_ID"
  ) |>
  mutate(
    removal_link = case_when(
      !is.na(removal_ID) ~ "apprehension date",
      !is.na(removal_ID_stay) ~ "via stay",
      TRUE ~ "none"
    ),
    removal_ID = coalesce(removal_ID, removal_ID_stay)
  ) |>
  select(-removal_ID_stay)

stopifnot(
  nrow(arrest_links) == nrow(arrests_deduped),
  !anyDuplicated(na.omit(arrest_links$stay_ID)),
  !anyDuplicated(na.omit(arrest_links$removal_ID))
)

# ---- Flag arrest link status ----

# Note other categories above e.g. "Withdrawal"
removal_release_reasons <- c(
  "Removed", "Voluntary departure", "Voluntary Return", "Title 42 Return"
)

arrest_status <-
  arrest_links |>
  left_join(
    arrests_deduped |>
      select(arrest_ID, unique_identifier, apprehension_date, departed_date_arrest = departed_date),
    by = "arrest_ID"
  ) |>
  left_join(
    detention_stays |>
      filter(!is.na(stay_ID)) |>
      select(stay_ID, stay_release_reason, departed_date_stay = departed_date),
    by = "stay_ID"
  ) |>
  mutate(
    departed_date_own = coalesce(departed_date_stay, departed_date_arrest),
    stay_ended_in_removal = stay_release_reason %in% removal_release_reasons
  )

# removals already linked to an arrest, with +/-5 days' leeway
linked_removals <-
  removals_deduped |>
  filter(removal_ID %in% arrest_links$removal_ID) |>
  transmute(unique_identifier, from = departed_date - 5, to = departed_date + 5)

counted_elsewhere <-
  arrest_status |>
  filter(is.na(removal_ID)) |>
  semi_join(
    linked_removals,
    join_by(unique_identifier, between(departed_date_own, from, to)),
    na_matches = "never"
  ) |>
  pull(arrest_ID)

arrest_status <-
  arrest_status |>
  mutate(
    removal_status = case_when(
      !is.na(removal_ID) ~ "linked removal",
      # this stay's removal was assigned to a different arrest
      stay_ID %in% stay_removal_pairs$stay_ID ~ "removal linked to another arrest",
      # valid departed date
      departed_date_own >= apprehension_date & arrest_ID %in% counted_elsewhere ~
        "removal linked to another arrest",
      departed_date_own >= apprehension_date ~ "departed date only, no linked removal",
      # no valid departed date, but the stay ended in removal
      stay_ended_in_removal ~ "release reason only, no linked removal",
      departed_date_own < apprehension_date ~ "departed date predates arrest",
      TRUE ~ "no removal information"
    )
  )

# Claude: How to count removals with this
# 
# Main count: "linked removal" only.
# Upper estimate: add "departed date only, no linked removal", and
# "release reason only, no linked removal" which are probably 
# real removals without a matching record.
# Never add "removal linked to another arrest": Counting every arrest with a
# departed date would count some removals more than once.

arrest_links <- arrest_links |>
  left_join(arrest_status |>
    select(arrest_ID, departed_date_own, stay_ended_in_removal, removal_status),
    by = "arrest_ID")

# ---- Join fields to arrest_links ----

# Claude: Arrest-level table (one row per arrest, all arrests kept)

# Attach the matched stay, if there is one.
# Attach the removal matched on apprehension date.
# If there isn't one, use the removal matched to the arrest's stay, unless that removal already belongs to another arrest.

# `removal_link` records which route was used, `removal_status` records whether a removal linked

# Arrests with no linked removal are flagged in `removal_status`, using the departed date from the stay, or from the arrest if the stay has none:

# No removal information: no departed date
# Departed date predates arrest: probably left over from an earlier removal
# Removal linked to another arrest: within 5 days of a removal for the same person that's linked to a different arrest, so don't count it again
# Departed date only, no linked removal: probably a real removal with no matching record

add_suffix <- function(data, suffix, keep) {
  data |> rename_with(~ str_c(.x, suffix), -any_of(keep))
}

arrest_level_all <-
  arrests_deduped |>
  add_suffix("_arrest", keep = c("arrest_ID", "unique_identifier")) |>
  left_join(arrest_links, by = "arrest_ID") |>
  left_join(
    detention_stays |>
      filter(!is.na(stay_ID)) |>
      select(-unique_identifier) |>
      add_suffix("_stay", keep = "stay_ID"),
    by = "stay_ID",
    relationship = "many-to-one"
  ) |>
  left_join(
    removals_deduped |>
      select(-unique_identifier) |>
      add_suffix("_removal", keep = "removal_ID"),
    by = "removal_ID",
    relationship = "many-to-one"
  ) |>
  mutate(
    has_detention_stay = !is.na(stay_ID),
    has_removal = !is.na(removal_ID)
  ) |>
  mutate(
    departed_source = case_when(
      removal_status == "linked removal" ~ "removals",
      removal_status == "departed date only, no linked removal" &
        !is.na(departed_date_stay) ~ "stays",
      removal_status == "departed date only, no linked removal" ~ "arrests",
      TRUE ~ NA_character_
    )
  )

stopifnot(
  nrow(arrest_level_all) == nrow(arrests_deduped),
  !anyDuplicated(arrest_level_all$arrest_ID),
  !any(is.na(arrest_level_all$departed_date_removal[arrest_level_all$has_removal]))
)

# ---- Choose shared fields ----
arrest_level <-
  arrest_level_all |>
  mutate(
    # personal details and case progress: latest table with a value
    birth_year = coalesce(birth_year_removal, birth_year_stay, birth_year_arrest),
    gender = coalesce(gender_removal, gender_stay, gender_arrest),
    citizenship_country = coalesce(
      citizenship_country_removal, citizenship_country_stay, citizenship_country_arrest
    ),
    case_status = coalesce(case_status_removal, case_status_stay, case_status_arrest),
    case_category = coalesce(case_category_removal, case_category_stay, case_category_arrest),
    # `case_threat_level` contains text "NA" values from original files;
    # this carries information (no threat designation), don't convert to missing.
    case_threat_level = coalesce(
      case_threat_level_removal, case_threat_level_stay, case_threat_level_arrest
    ),
    entry_status = coalesce(
      entry_status_removal, entry_status_stay
    ),
    entry_date = coalesce(entry_date_removal, entry_date_stay),
    msc_charge = coalesce(
      msc_charge_removal, msc_charge_stay
    ),
    conviction = coalesce(
      conviction_removal, conviction_stay
    ),

    # final order: both fields from one table; skip stays (date often blank)
    final_order_yes_no = if_else(
      has_removal, final_order_yes_no_removal, final_order_yes_no_arrest
    ),
    final_order_date = if_else(
      has_removal, final_order_date_removal, final_order_date_arrest
    ),

    # program: flag based on source (meaning differs between tables)
    apprehension_final_program = final_program_arrest,
    apprehension_final_program_group = final_program_group_arrest,
    removal_final_program_code = final_program_code_removal,
    removal_final_program_group = final_program_group_removal,
    removal_final_program = final_program_removal,
    stay_final_program = final_program_stay,
    stay_final_program_group = final_program_group_stay,

    # departure: source depends on removal status
    departed_source = case_when(
      removal_status == "linked removal" ~ "removals",
      removal_status == "departed date only, no linked removal" &
        !is.na(departed_date_stay) ~ "stays",
      removal_status == "departed date only, no linked removal" ~ "arrests"
    ),
    departed_date = case_when(
      departed_source == "removals" ~ departed_date_removal,
      departed_source == "stays" ~ departed_date_stay,
      departed_source == "arrests" ~ departed_date_arrest
    ),
    departure_country = case_when(
      departed_source == "removals" ~ departure_country_removal,
      departed_source == "stays" ~ departure_country_stay,
      departed_source == "arrests" ~ departure_country_arrest
    )
  )

# ---- Checks ----
stopifnot(
  nrow(arrest_level) == nrow(arrest_level_all),
  # a date exists exactly when a source was chosen
  all(is.na(arrest_level$departed_date) == is.na(arrest_level$departed_source)),
  # every linked removal uses the removals table
  all((arrest_level$departed_source %in% "removals") == arrest_level$has_removal)
)

arrest_level |> count(removal_status, departed_source)

# ---- Select final output fields ----
# drop all three source versions of these
resolved <- c(
  "birth_year", "gender", "citizenship_country", "case_status", "case_category",
  "case_threat_level", "final_order_yes_no", "final_order_date", "departed_date",
  "departure_country", "msc_charge", "conviction", "entry_status", "entry_date",
  "final_program", "final_program_group", "duplicate_drop_row"
)

# fields excluded from final table
drop_fields <- c(
  "arrest_ID", "removal_ID", "departed_date_own",
  "apprehension_final_program_group_stay",
  "apprehension_date_removal", "apprehension_city_removal", "apprehension_state_removal",
  "apprehension_program_group_removal",
  "final_program_code_removal", "latest_apprehension_program_code_removal",
  "anonymized_identifier_nona_removal"
)

# names that should keep their ending
keep_names <- c(
  "has_detention_stay", "has_removal", "stay_ended_in_removal",
  "file_original_arrest", "sheet_original_arrest", "row_original_arrest",
  "file_original_removal", "sheet_original_removal", "row_original_removal"
)

# removals-only fields to label with a "removal_" prefix
removal_only <- c(
  "toa_case_category", "case_criminality", "docket_aor", "final_charge_code",
  "final_charge_section", "msc_charge_date", "msc_charge_code", "msc_conviction_date",
  "msc_criminal_charge_status", "prior_deport_yes_no", "processing_disposition",
  "arresting_agency", "latest_apprehension_program"
)

arrest_level_final <- arrest_level |>
  select(-any_of(c(
    str_c(resolved, "_arrest"), str_c(resolved, "_stay"), str_c(resolved, "_removal"),
    drop_fields
  ))) |>
  # remove source suffixes, then label fields whose source isn't obvious
  rename_with(~ str_remove(.x, "_(arrest|stay|removal)$"), -any_of(keep_names)) |>
  rename(stay_final_charge = final_charge) |>
  rename_with(~ str_c("removal_", .x), all_of(removal_only)) |>
  rename_with(
    ~ str_c("detention_", .x),
    matches("^(city|state|county|core_based|federal_court).*_(first|longest|last)$")
  ) |>
  relocate(
    # person
    unique_identifier, birth_year, gender, citizenship_country,
    # arrest
    starts_with("apprehension_"), event_landmark,
    # case
    starts_with("case_"), starts_with("final_order_"),
    entry_status, entry_date, msc_charge, conviction,
    # links and outcome
    has_detention_stay, has_removal, removal_status, removal_link,
    departed_date, departure_country, departed_source, port_of_departure,
    removal_final_program, removal_final_program_group,
    # stay
    stay_ID, starts_with("stay_")
  ) |>
  # source file references last
  relocate(matches("^(file|sheet|row)_original_"), .after = last_col())

# ---- Check: final output ----
stopifnot(
  nrow(arrest_level_final) == nrow(arrests_deduped),
  sum(arrest_level_final$has_detention_stay) == nrow(stay_arrest_pairs),
  sum(arrest_level_final$has_removal) == sum(!is.na(arrest_links$removal_ID))
)

arrest_level_final |>
  write_parquet(here::here("data/arrest-level-full-join-latest.parquet"))

# END.