# lake.dfe_school_census — School census totals, by school and year

## Description

One row per school (LAESTAB) and January census, every school in England, January 2012 to January 2026: headcount and FTE, full-/part-time and sex totals, free school meal eligibility, first language (EAL), ethnicity, boarders, young carers and dual registrations, with the school's type, phase, LA and other characteristics as of that census. Published column names that change over the years are lined up into one set of fields, values are typed, and codes become nulls kept in `suppression_codes`. Year-group headcounts are in [`lake.dfe_school_census_year_groups`](dfe_school_census_year_groups.md); this table carries their sum for checking.

Built from [`incoming.dfe_school_census_values`](../dfe_school_census.md). Joins to [`lake.dfe_school_applications_offers`](dfe_school_applications_offers.md) on `urn` (or `laestab`) and `reception_entry_year = admission_year`.

## Classification

Public. Official statistics; no personal data.

## Owner

Dan (data platform).

## Source & references

DfE "Schools, pupils and their characteristics", school-level underlying data. See the [incoming entry](../dfe_school_census.md).

## License & usage restrictions

Open Government Licence v3.0. Attribute DfE.

## Location

- S3: `s3://dantelore.data.lake/dfe_school_census/`
- Glue: `lake.dfe_school_census`
- Format: Parquet, not partitioned. 365,287 rows (about 24,300 schools a year, of which about 21,900 state-funded)

## Field spec

| Field name | Type | Nullable | Key role | Description |
|---|---|---|---|---|
| academic_year | string | No | | The census's academic year, e.g. `2025/26` for January 2026 |
| census_january_year | int | No | Key | January of the census, e.g. `2026` |
| reception_entry_year | int | No | | September the census's Reception cohort started, e.g. `2025`. Lines up with `admission_year` in the applications table |
| urn | string | No | Join key | URN; changes on academy conversion |
| laestab | string | No | Key | LA code + establishment number. Unique per census |
| school_name | string | Yes | | As at the census |
| old_la_code, new_la_code, la_name, region_code, region_name | string | Yes | | Location; `old_la_code` `869` = West Berkshire |
| phase_type_grouping | string | Yes | | `State-funded primary`, `State-funded secondary`, `State-funded special school`, `State-funded nursery`, `Pupil referral unit` / `State-funded AP school`, `Independent school`, `Non-maintained special school`. Published from 2014; derived from `school_type` for 2012 and 2013 |
| is_phase_type_grouping_derived | boolean | No | | True for 2012 and 2013 |
| is_state_funded | boolean | Yes | | `phase_type_grouping` is state-funded or a PRU / AP school |
| school_type, phase_of_education | string | Yes | | 2012 and 2013 only, as published (e.g. `Maintained Primary`, `primary converter`) |
| type_of_establishment | string | Yes | | E.g. `Community school`, `Academy converter` |
| denomination, admissions_policy, sex_of_school_description, urban_rural, academy_flag, trust, open_date, school_size, middle_school, all_through_school, hospital_school | string | Yes | | As published; several only in later years (`academy_flag` from 2020, `trust` from 2023) |
| parliamentary_constituency_code / _name, ward_code / _name, district_code / _name, school_postcode | string | Yes | | Geography as published that year |
| headcount_of_pupils | int | Yes | | Pupils on roll (sole and dual main registrations). Rounded to the nearest 5 in 2012 and 2013 |
| headcount_female, headcount_male | int | Yes | | Rounded to the nearest 5 in 2012–2014 |
| fte_pupils | double | Yes | | Full-time equivalent |
| full_time_pupils, part_time_pupils | int | Yes | | |
| pupils_of_compulsory_school_age_and_above | int | Yes | | Pupils aged 5 and over at the previous 31 August |
| fsm_eligible, fsm_eligible_percent | int, double | Yes | | Pupils known to be eligible for free school meals (2019: "eligible for and claiming") |
| fsm_pupils_performance_tables, fsm_eligible_performance_tables, fsm_eligible_performance_tables_percent | int, int, double | Yes | | The performance-tables FSM measure (pupils aged 5–15 basis) |
| first_language_english, first_language_other_than_english, first_language_unclassified | int | Yes | | First language; "other than English" is EAL |
| first_language_other_than_english_percent | double | Yes | | |
| ethnicity_* | int | Yes | | Pupils by ethnic group: `white_british`, `irish`, `traveller_of_irish_heritage`, `any_other_white_background`, `gypsy_roma`, `white_and_black_caribbean`, `white_and_black_african`, `white_and_asian`, `any_other_mixed_background`, `indian`, `pakistani`, `bangladeshi`, `any_other_asian_background`, `black_caribbean`, `black_african`, `any_other_black_background`, `chinese`, `any_other_ethnic_group`, `arab_ethnic_group` (2021 only), `unclassified` |
| boarders | int | Yes | | |
| young_carers | int | Yes | | 2023 on |
| dual_subsidiary_registrations | int | Yes | | Pupils whose main registration is at another school; not in the headcount. 2023 on |
| year_group_headcount_sum | int | Yes | | Sum of the school's year-group headcounts; null if any cell is suppressed |
| year_group_cells_suppressed | int | Yes | | Year-group cells holding a code |
| source | string | No | | Where the row came from, e.g. `EES 2025-26` |
| suppression_codes | map<string,string> | No | | For each numeric field whose value was a code: `..` not collected, `x` 1–2 pupils, `>` upper suppression, `z` not applicable, `c` confidential, `blank`. The value is null, never zero. A field the year's file doesn't have is null with no code |

## Common queries

One school's roll and intake mix over time, by LAESTAB:

```sql
select census_january_year, urn, school_name, headcount_of_pupils, fsm_eligible_percent,
       first_language_other_than_english_percent
from lake.dfe_school_census
where laestab = '8692090'
order by census_january_year
```

West Berkshire state-funded primary schools in January 2026:

```sql
select laestab, urn, school_name, headcount_of_pupils, fsm_eligible_percent
from lake.dfe_school_census
where old_la_code = '869' and phase_type_grouping = 'State-funded primary' and census_january_year = 2026
order by school_name
```

## Source ETL / code

`github.com/dantelore/gov-etl`, `dfe_school_census/lake_dfe_school_census.sql` (the published column names behind each field are in the SQL), run by `dfe_school_census_load.py` (also `--lake-only`): deletes the lake folder and rebuilds with an Athena `INSERT`, then runs the quality checks.

Quality checks, run after every build (results 2026-12-04):

| Check | Kind | Result |
|---|---|---|
| Schools per census year equal the incoming schools | Fails the load | Equal: 23,939 (2019) to 24,499 (2026) |
| One row per LAESTAB and census | Fails the load | 0 duplicates |
| Unknown codes in numeric columns | Fails the load (checked on the source files) | None |
| Fields published in both 2012–2018 files that disagree | Reported | Only geography and policy text for a few schools (e.g. constituency for 10 schools in 2015); no counts |
| Year-group sum = headcount, state-funded schools | Reported | 2014–2018, 2024, 2026: every school whose year groups aren't suppressed. 2019–2023 and 2025: 7–30 schools a year differ (total 51–978 pupils). 2012–2013: most differ by a pupil or two because headcount is rounded to 5 |
| No headcount | Reported | 343 school-years (2012–2014, 2019) |
| West Berkshire year groups vs the LA-level data set, state-funded primary and secondary | Reported | Exact match for every year group, both phases, every year 2016–2026 |

## Freshness & update cadence

Rebuilt by the loader after each annual release (June). Built 2026-12-04, January 2012 to January 2026.

## Running costs (estimated)

From the S3 size on 2026-12-04. Method: [gov-etl README](../README.md#running-costs). Each rebuild scans about 0.3 GB for both lake tables (under $0.002), once a year.

| Item | Basis | Est. $/month |
|---|---|---|
| S3 storage | 0.025 GB, 2 objects | <$0.001 |
| **Total** | | **<$0.001** |

## Known issues & caveats

- **January census.** Counts are pupils on roll in mid-January: Reception is about four months after September entry, and Year 7 about four months into secondary school. Pupils who joined or left between September and January are in or out accordingly.
- **URNs change when a school converts to an academy**, so a school's URN series stops and restarts; LAESTAB usually survives conversion. The GIAS predecessor/successor links are the reliable bridge.
- **Dual registration.** Headcount includes sole and dual main registrations; a dually registered pupil (e.g. at a PRU and a mainstream school) is counted at their main school only. Dual subsidiary registrations are a separate field from 2023.
- **Definitions change over time:** 2012–2014 suppress cells of 1–2 pupils; 2012–2013 round headcount to 5 (and 2012–2014 sex totals); `phase_type_grouping` is derived for 2012–2013; FSM in 2019 is "eligible for and claiming"; ethnicity groups were renamed in 2019 and Arab appears only in 2021.
- **SEN isn't here.** SEN support and EHC plan counts are a separate DfE publication ("Special educational needs in England"), not loaded.
- **Independent schools** are included, but their year groups are missing in most years (`..` 2012–2018, `z` 2023, 2024 and 2026); filter on `is_state_funded`.
- Context (type, trust, constituency) is as at each census, not current.

## Interested parties

| Consumer | Contact | Notes |
|---|---|---|
| Thatcham analysis (thatchamplan.co.uk) | Dan | Falling rolls at Thatcham primary schools; intake mix |

## Status

Active.
