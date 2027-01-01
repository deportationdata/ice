options(scipen = 999)

# ---- Read in source data ----
detention_stays <- arrow::read_parquet(here::here("data/detention-stays-latest.parquet"))
arrests <- arrow::read_parquet(here::here("data/arrests-latest.parquet"))
removals <- arrow::read_parquet(here::here("data/removals-latest.parquet"))

# ---- Packages ----
library(tidyverse)
library(tidylog)
library(pointblank)
library(igraph)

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
      final_program %in% ice_programs ~ "ICE - ERO"
    ),
    apprehension_program_group = case_when(
      is.na(latest_apprehension_program) ~ NA,
      latest_apprehension_program %in% cbp_programs ~ "CBP",
      latest_apprehension_program %in% hsi_programs ~ "ICE - HSI/investigations",
      latest_apprehension_program %in% other_programs ~ "other",
      final_program %in% ice_programs ~ "ICE - ERO"
    )
  )

detention_stays <- detention_stays |>
  mutate(
    final_program_group = case_when(
      is.na(final_program) ~ NA,
      final_program %in% cbp_programs ~ "CBP",
      final_program %in% hsi_programs ~ "ICE - HSI/investigations",
      final_program %in% other_programs ~ "other",
      final_program %in% ice_programs ~ "ICE - ERO"
    )
  )
# Make arrests table `final_program_group` consistent with above;
# all are ERO or ERO reprocessed
# NOTE: Use derived column for production?
arrests_deduped$final_program_group <- "ICE - ERO"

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
  count(pattern, agency, person) |>
  mutate(pct = n / sum(n), .by = pattern) |>
  print(n = Inf)

inclusion |>
  filter(arrest == 0, period == "during_arrests_data", str_detect(agency, "ICE")) |>
  count(pattern, agency, person)

# 3. pattern by agency (all records in arrests table carry "ICE")
inclusion |>
  filter(period == "during_arrests_data") |>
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
  filter(start >= "2020-10-01") |>
  mutate(month = floor_date(start, unit = "months")) |>
  count(month, pattern) |>
  ggplot(aes(x = month, y = n, fill = pattern)) +
  geom_area()

# Plot of agency patterns by enforcement episode start date
inclusion |>
  filter(start >= "2020-10-01") |>
  mutate(month = floor_date(start, unit = "months")) |>
  count(month, agency) |>
  ggplot(aes(x = month, y = n, fill = agency)) +
  geom_area()
