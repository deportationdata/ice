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
ice_programs <- unique(arrests_deduped$final_program)

hsi_programs <- c(
  "Homeland Security Investigations", "HSI Criminal Arrest Only"
)

other_programs <- c(
  "Adjudications", "Asylum", "Examinations", "Quick Response Team",
  "DHS HQ I & A", "DHS HQ Civil Rights and Liberties",
  "Default program area for interface records",
  "PICS Default Value - for user initialization only",
  "Non-User Fee Investigations", "User Fee Investigations",
  "Intelligence", "Joint Terrorism Task Force"
)

removals_deduped <- removals_deduped |>
  mutate(
    final_program_group = case_when(
      is.na(final_program) ~ NA,
      str_detect(final_program, "Border Patrol|Inspections") ~ "CBP",
      final_program %in% hsi_programs ~ "ICE - HSI/investigations",
      final_program %in% other_programs ~ "other",
      TRUE ~ "ICE - ERO"
    ),
    apprehension_program_group = case_when(
      is.na(latest_apprehension_program) ~ NA,
      str_detect(latest_apprehension_program, "Border Patrol|Inspections") ~ "CBP",
      latest_apprehension_program %in% hsi_programs ~ "ICE - HSI/investigations",
      latest_apprehension_program %in% other_programs ~ "other",
      TRUE ~ "ICE - ERO"
    )
  )

detention_stays <- detention_stays |>
  mutate(
    final_program_group = case_when(
      is.na(final_program) ~ NA,
      str_detect(final_program, "Border Patrol|Inspections") ~ "CBP",
      final_program %in% hsi_programs ~ "ICE - HSI/investigations",
      final_program %in% other_programs ~ "other",
      TRUE ~ "ICE - ERO"
    )
  )
 # Make arrests table `final_program_group` consistent with above;
# all are ERO or ERO reprocessed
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
stay_arrest_pairs <-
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
  filter(between(time_diff, 24 * -10, 24 * 5)) |>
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
  !anyDuplicated(stay_arrest_pairs$arrest_ID)
)

# ---- Diagnostics ----

# 1. possible matches lost to match order: neither side ended up linked
# Only one is a record with an anomalous detention stay the week after purported removal,
# both linked to same removal, which is matched with previous stay.
stay_removal_candidates |>
  filter(
    !stay_ID %in% stay_removal_pairs$stay_ID,
    !removal_ID %in% stay_removal_pairs$removal_ID
  ) |>
  nrow()

# 2. do links agree with the recorded release reason?
# 98% of detention stays with `stay_release_reason` == "Removed" linked with removal
detention_stays |>
  mutate(linked = if_else(stay_ID %in% stay_removal_pairs$stay_ID, "linked", "not_linked")) |>
  count(stay_release_reason, linked) |>
  pivot_wider(names_from = linked, values_from = n, values_fill = 0) |>
  mutate(pct_linked = linked / (linked + not_linked)) |>
  arrange(desc(linked + not_linked)) |>
  print(n = Inf)

# Join arrests to removals via stay
stay_route <-
  inner_join(stay_arrest_pairs, stay_removal_pairs, by = "stay_ID") |>
  select(arrest_ID, removal_ID_stay = removal_ID)

# Compare arrests joined to removals directly versus arrests joined to 
# removals via stay (previous approach). 92% of matches agree, use stay
# route as well to bring linkage up to 99% with only 124 disagreements.
full_join(arrest_removal_pairs, stay_route, by = "arrest_ID") |>
  mutate(
    result = case_when(
      is.na(removal_ID_stay) ~ "date match only",
      is.na(removal_ID) ~ "stay route only",
      removal_ID == removal_ID_stay ~ "agree",
      TRUE ~ "disagree"
    )
  ) |>
  count(result) |>
  mutate(pct = n / sum(n)) |>
  print()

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

# ---- Arrest link characterstics ----

# Removal linkage source by whether has detention stay
arrest_links |>
  count(has_detention_stay = !is.na(stay_ID), removal_link) |>
  mutate(pct = n / sum(n))

# Characterstics of unlinked arrests: largest group of these appear to be people with active
# IJ cases, never detained or removed
dat <- arrest_links |>
  filter(is.na(stay_ID), removal_link == "none") |>
  left_join(
    arrests_deduped |>
      select(arrest_ID, unique_identifier, apprehension_date, departed_date),
    by = "arrest_ID"
  ) |>
  mutate(
    status = case_when(
      is.na(unique_identifier) ~ "no identifier",
      !unique_identifier %in% detention_stays$unique_identifier &
        !unique_identifier %in% removals_deduped$unique_identifier ~
        "person not in stays or removals",
      TRUE ~ "person in stays or removals, not linked"
    ),
    departed = case_when(
      is.na(departed_date) ~ "no departed date",
      departed_date < apprehension_date ~ "departed before arrest",
      TRUE ~ "departed after arrest"
    )
  )

tab <- dat |>
  count(status, departed) |>
  mutate(pct = n / sum(n),
         pct_of_total = n / nrow(arrest_links)) |>
  print()

dat |>
  mutate(week = floor_date(apprehension_date, unit = "weeks")) |>
  count(week, status)

# Mostly active cases
arrests_deduped |>
  filter(arrest_ID %in% dat$arrest_ID) |>
  count(case_status) |>
  arrange(desc(n))

# Mostly ongoing IJ proceedings
arrests_deduped |>
  filter(arrest_ID %in% dat$arrest_ID) |>
  count(case_category) |>
  arrange(desc(n))

# ---- Flag arrest link status ----
# Leave this in production table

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

# removals already linked to an arrest, with 5 days' leeway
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

arrest_status |>
  count(removal_status,
    has_detention_stay = !is.na(stay_ID),
    has_removal = !is.na(removal_ID)) |>
  mutate(pct = n / sum(n))

arrest_links <- arrest_links |>
  left_join(arrest_status |>
    select(arrest_ID, departed_date_own, stay_ended_in_removal, removal_status),
    by = "arrest_ID")

arrest_links |> count(removal_link, removal_status) |>
  print()

# ---- Join fields to arrest_links ----

# Claude: Arrest-level table (one row per arrest, all arrests kept)

# Attach the matched stay, if there is one.
# Attach the removal matched on apprehension date.
# If there isn't one, use the removal matched to the arrest's stay, unless that removal already belongs to another arrest.

# removal_link records which route was used, removal_status records whether a removal linked

# Arrests with no linked removal are flagged in removal_status, using the departed date from the stay, or from the arrest if the stay has none:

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

# ---- Consistency within tables ----

check_consistency <- function(data, table_name,
                              fields = c(
                                "birth_year",
                                "gender",
                                "citizenship_country")) {
  map(fields, \(f) {
    d <- data |>
      select(unique_identifier, value = all_of(f)) |>
      filter(!is.na(unique_identifier), !is.na(value))

    # people with at least two records that have a value
    repeat_people <- d |> count(unique_identifier) |> filter(n > 1)

    values_per_person <- d |>
      semi_join(repeat_people, by = "unique_identifier") |>
      distinct() |>
      count(unique_identifier, name = "n_values")

    tibble(
      table = table_name,
      field = f,
      repeat_people = nrow(values_per_person),
      inconsistent = sum(values_per_person$n_values > 1),
      pct_inconsistent = inconsistent / repeat_people,
      max_values = max(values_per_person$n_values, 0)
    )
  }) |>
    list_rbind()
}

consistency <- bind_rows(
  check_consistency(arrests_deduped, "arrests"),
  check_consistency(detention_stays, "stays"),
  check_consistency(removals_deduped, "removals")
)

# Stays and removals are more internally consistent than arrests

consistency |> arrange(field, table)

# # To examine inconsistent records
# show_inconsistent <- function(data, field, date) {
#   data |>
#     filter(!is.na(unique_identifier), !is.na({{ field }})) |>
#     filter(n_distinct({{ field }}) > 1, .by = unique_identifier) |>
#     select(unique_identifier, {{ date }}, {{ field }}, any_of("file_original")) |>
#     arrange(unique_identifier, {{ date }})
# }

# show_inconsistent(arrests_deduped, birth_year, apprehension_date)

# ---- Consistency of shared fields across tables ----

compare_field <- function(data, field) {
  list(c("arrest", "stay"), c("arrest", "removal"), c("stay", "removal")) |>
    map(\(p) {
      # only rows where both records are linked
      d <- data
      if ("stay" %in% p) d <- d[d$has_detention_stay, ]
      if ("removal" %in% p) d <- d[d$has_removal, ]

      x <- d[[str_c(field, "_", p[1])]]
      y <- d[[str_c(field, "_", p[2])]]
      if (is.character(x)) x <- na_if(x, "NA")
      if (is.character(y)) y <- na_if(y, "NA")
      both <- !is.na(x) & !is.na(y)

      tibble(
        field = field,
        pair = str_c(p, collapse = " vs "),
        n_both = sum(both),
        n_differ = sum(x[both] != y[both]),
        pct_agree = 1 - n_differ / n_both,
        only_first = sum(!is.na(x) & is.na(y)),
        only_second = sum(is.na(x) & !is.na(y))
      )
    }) |>
    list_rbind()
}

# find every field that appears in all three tables
shared_fields <-
  c("_arrest", "_stay", "_removal") |>
  # c("_stay", "_removal") |> # Compare fields shared by stays and removals tables
  map(\(s) {
    names(arrest_level_all) |>
      str_subset(str_c(s, "$")) |>
      str_remove(str_c(s, "$"))
  }) |>
  reduce(intersect)

comparison <- shared_fields |>
  map(\(f) compare_field(arrest_level_all, f)) |>
  list_rbind()

# Removals and stays tend to agree and carry more complete personal info
# Final order date often missing in stays
# Final program means something different in removals versus arrests

comparison |> arrange(field) |> print(n = Inf)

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
    removal_final_program = final_program_code_removal,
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
  "arresting_agency_removal", "latest_apprehension_program_removal",
  "file_original_arrest", "sheet_original_arrest", "row_original_arrest",
  "file_original_removal", "sheet_original_removal", "row_original_removal"
)

# removals-only fields to label with a "removal_" prefix
removal_only <- c(
  "toa_case_category", "case_criminality", "docket_aor", "final_charge_code",
  "final_charge_section", "msc_charge_date", "msc_charge_code", "msc_conviction_date",
  "msc_criminal_charge_status", "prior_deport_yes_no", "processing_disposition"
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

names(arrest_level_final)

arrest_level_final |>
  write_parquet(here::here("data/arrest-level-full-join-latest.parquet"))

# Capture remainder of stays with no arrests, removals with no arrests

# Stay-removal linkages on stays not ending in removal per `stay_release_reason`?

# Compare to previous two arrest-level joins

join_v1 <- arrow::read_parquet(here::here("data/joined-arrests-detention-stays-latest.parquet"))
join_v2 <- arrow::read_parquet(here::here("data/joined-arrests-detention-stays-removals.parquet"))

dat <- bind_rows(
  join_v1 |> summarize(has_detention_stay = sum(has_detention_stay),
    has_departed_date = sum(!is.na(departed_date), na.rm=TRUE)) |> mutate(source = "join_v1"),
  join_v2 |> summarize(has_detention_stay = sum(has_detention_stay),
    has_departed_date = sum(!is.na(departed_date), na.rm=TRUE)) |> mutate(source = "join_v2"),
  arrest_level_final |> summarize(has_detention_stay = sum(has_detention_stay),
    has_departed_date = sum(!is.na(departed_date))) |> mutate(source = "join_v3")
)

dat

# ---- Exploration of inclusion patterns ----

# Inclusion patterns: arrests, stays and removals connected by any of the three pairs form one group, and each group is classified by which tables it includes. No route takes priority here.

# Final program values in arrests and stays are consistent with latest_apprehension_program in removals

# ---- All records, one row each ----
records <- bind_rows(
  arrest = arrests_deduped |>
    transmute(
      node = str_c("A", arrest_ID), unique_identifier,
      start = apprehension_date,
      agency = final_program_group
    ),
  stay = detention_stays |>
    filter(!is.na(stay_ID)) |>
    distinct(stay_ID, .keep_all = TRUE) |>
    transmute(
      node = str_c("S", stay_ID), unique_identifier,
      start = as_date(stay_book_in_date_time),
      agency = final_program_group
    ),
  removal = removals_deduped |>
    transmute(
      node = str_c("R", removal_ID), unique_identifier,
      start = coalesce(apprehension_date, departed_date),
      agency = apprehension_program_group # Final program/final program group in removals is different
    ),
  .id = "table"
)

# ---- Group connected records ----
links <- bind_rows(
  stay_arrest_pairs |>
    transmute(from = str_c("S", stay_ID), to = str_c("A", arrest_ID)),
  stay_removal_pairs |>
    transmute(from = str_c("S", stay_ID), to = str_c("R", removal_ID)),
  arrest_removal_pairs |>
    transmute(from = str_c("A", arrest_ID), to = str_c("R", removal_ID))
)

membership <-
  igraph::graph_from_data_frame(
    links, directed = FALSE, vertices = select(records, node)
  ) |>
  igraph::components() |>
  pluck("membership")

records <- records |> mutate(group = unname(membership[node]))

# ---- One row per group ----
first_arrest <- min(arrests_deduped$apprehension_date, na.rm = TRUE)

inclusion <-
  records |>
  count(group, table) |>
  pivot_wider(names_from = table, values_from = n, values_fill = 0) |>
  # earliest date in the group
  left_join(
    records |> arrange(start) |> distinct(group, .keep_all = TRUE) |>
      select(group, unique_identifier, start),
    by = "group"
  ) |>
# agency from the removal, then the stay, then the arrest
  left_join(
    records |>
      filter(!is.na(agency)) |>
      arrange(match(table, c("removal", "stay", "arrest"))) |>
      distinct(group, .keep_all = TRUE) |>
      select(group, agency),
    by = "group"
  ) |>
  mutate(
    pattern = str_c(
      if_else(arrest > 0, "A", "-"),
      if_else(stay > 0, "S", "-"),
      if_else(removal > 0, "R", "-")
    ),
    period = if_else(start < first_arrest, "before_arrests_data", "during_arrests_data"),
    person = case_when(
      is.na(unique_identifier) ~ "no identifier",
      unique_identifier %in% arrests_deduped$unique_identifier ~ "person in arrests",
      TRUE ~ "person not in arrests"
    )
  )

# 1. overall patterns by period of enforcement action start date
inclusion |>
  count(pattern, period) |>
  pivot_wider(names_from = period, values_from = n, values_fill = 0)

# 2. why some groups have no ICE ERO arrest: CBP arrests, ICE HSI arrets, missing IDs
inclusion |>
  filter(arrest == 0, period == "during_arrests_data") |>
  # mutate(agency = case_when(str_detect(agency, "ICE") ~ "ICE",
  #                           str_detect(agency, "CBP") ~ "CBP",
  #                           str_detect(agency, "other") ~ "other",
  #                           str_detect(agency, "missing") ~ "missing",
  #                           TRUE ~ NA)) |>
  count(pattern, agency, person) |>
  mutate(pct = n / sum(n), .by = pattern) |>
  print(n = Inf)

inclusion |>
  filter(arrest == 0, period == "during_arrests_data", str_detect(agency, "ICE")) |>
  count(pattern, agency, person)

# 3. pattern by agency (all records in arrests table carry "ICE")
inclusion |>
  filter(period == "during_arrests_data") |>
  # mutate(agency = case_when(str_detect(agency, "ICE") ~ "ICE",
  #                           str_detect(agency, "CBP") ~ "CBP",
  #                           str_detect(agency, "other") ~ "other",
  #                           str_detect(agency, "missing") ~ "missing",
  #                           TRUE ~ NA)) |>
  count(pattern, agency) |>
  pivot_wider(names_from = agency, values_from = n, values_fill = 0)

# 4. where agency flags disagree
stay_removal_pairs |>
  left_join(
    detention_stays |>
      distinct(stay_ID, .keep_all = TRUE) |>
      select(stay_ID, stay_agency = apprehension_final_program_group),
    by = "stay_ID"
  ) |>
  left_join(
    removals_deduped |> select(removal_ID, removal_agency = apprehension_program_group),
    by = "removal_ID"
  ) |>
  mutate(has_arrest = stay_ID %in% stay_arrest_pairs$stay_ID) |>
  count(has_arrest, stay_agency, removal_agency) |>
  print(n = Inf)

# Plot of inclusion patterns by enforcement episode start date
inclusion |>
  filter(start >= "2022-10-01") |>
  mutate(month = floor_date(start, unit = "months")) |>
  count(month, pattern) |>
  ggplot(aes(x = month, y = n, fill = pattern)) +
  geom_area()

# Plot of agency patterns by enforcement episode start date
inclusion |>
  filter(start >= "2022-10-01") |>
  mutate(month = floor_date(start, unit = "months")) |>
  count(month, agency) |>
  ggplot(aes(x = month, y = n, fill = agency)) +
  geom_area()
