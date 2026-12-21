# lake.ons_population_estimates_syoa — Population by area, single year of age and sex

## Description

ONS mid-year (30 June) population estimates for England and Wales, mid-2011 to mid-2025: one row per area, mid-year, sex and single year of age (0–89, and 90 for 90 and over), for every LSOA and MSOA (2021 boundaries, every year) and local authority (April 2023 LADs). Each row carries `reception_entry_year`, the September that age group (mostly) starts Reception, so it lines up with `admission_year` in [`lake.dfe_school_applications_offers`](dfe_school_applications_offers.md) and `reception_entry_year` / `cohort_reception_entry_year` in the census tables.

Built from [`incoming.ons_population_estimates_syoa`](../ons_population_estimates.md): each mid-year from the latest edition that has it.

## Classification

Public. Official statistics; no personal data.

## Owner

Dan (data platform).

## Source & references

ONS small area population estimates (supporting information, single year of age), LSOA and MSOA, and the ONS LA mid-year estimates via Nomis NM_2002_1. See the [incoming entry](../ons_population_estimates.md) for the editions.

## License & usage restrictions

Open Government Licence v3.0. Source: Office for National Statistics. ONS asks that figures quoted in publications are rounded to the nearest 100.

## Location

- S3: `s3://dantelore.data.lake/ons_population_estimates_syoa/area_type=<lsoa|msoa|lad>/`
- Glue: `lake.ons_population_estimates_syoa`
- Format: Parquet, partitioned by `area_type`. 118,200,810 rows: 35,672 LSOAs, 7,264 MSOAs and 361 LAs × 15 mid-years × 2 sexes × 91 ages

## Field spec

| Field name | Type | Nullable | Key role | Description |
|---|---|---|---|---|
| area_code | string | No | Key | LSOA 2021, MSOA 2021 or LAD (April 2023) code |
| area_name | string | No | | From the latest edition the area appears in |
| boundary_vintage | int | No | | `2021` for LSOAs and MSOAs (every year, including mid-2011 to mid-2020); `2023` for LAs |
| lad_code, lad_name | string | No | | The LA the area is in: LAD 2025 codes for LSOAs/MSOAs (from the latest edition), April 2023 for LA rows |
| lad_vintage | int | No | | `2025` or `2023` |
| lad_2023_code | string | No | Join key | LAD April 2023, for every row: join small areas to the LA rows on this |
| mid_year | int | No | Key | 30 June of this year |
| mid_year_date | date | No | | `mid_year`-06-30 |
| sex | string | No | Key | `female`, `male` (sum both for persons) |
| age | int | No | Key | Age in completed years on 30 June; `90` = 90 and over |
| is_age_90_and_over | boolean | No | | |
| population | int | No | | Estimated usual residents, unrounded as published |
| reception_entry_year | int | Yes | Join key | `mid_year - age + 4`: the September that 10 of the 12 birth months in this age group start Reception (see caveats). E.g. 4-year-olds at mid-2025 → 2025, 0-year-olds at mid-2025 → 2029. Null for 90+ |
| edition | string | No | | The incoming edition the row came from |
| published | date | No | | That edition's publication date (download date for Nomis) |
| source | string | No | | |
| area_type | string | No | Partition | `lsoa`, `msoa`, `lad` |

## Common queries

Children by Reception entry year living in West Berkshire's LSOAs, as estimated at mid-2025 (ages 0–4):

```sql
select reception_entry_year, sum(population) as children
from lake.ons_population_estimates_syoa
where area_type = 'lsoa' and lad_2023_code = 'E06000037' and mid_year = 2025 and age between 0 and 4
group by 1 order by 1
```

The same cohort (Reception entry 2025) estimated each year from birth, for one LSOA:

```sql
select mid_year, age, sum(population) as cohort
from lake.ons_population_estimates_syoa
where area_type = 'lsoa' and area_code = 'E01016256' and reception_entry_year = 2025
group by 1, 2 order by 1
```

Population of 4-year-olds near offers for the same entry year (join via the postcode lookup or LSOA of each school):

```sql
select p.reception_entry_year, sum(p.population) as aged_4_at_mid_year
from lake.ons_population_estimates_syoa p
where p.area_type = 'lad' and p.area_code = 'E06000037' and p.age = 4
group by 1 order by 1
```

## Source ETL / code

`github.com/dantelore/gov-etl`, `ons_population_estimates/lake_ons_population_estimates_syoa.sql`, run by `ons_population_estimates_load.py` (also `--lake-only`): deletes the lake folder and rebuilds with an Athena `INSERT`, then runs the quality checks.

Quality checks, run after every build (results 2026-12-04):

| Check | Kind | Result |
|---|---|---|
| Ages sum to the published total, every area and year | Fails the load (checked on the source files) | Every row |
| Counts are non-negative whole numbers: no codes, blanks or suppression | Fails the load (source files) | None found; the files have no suppression |
| Areas and population per mid-year equal the edition picked in incoming; 182 rows per area | Fails the load | Equal, every year and geography |
| One row per area, mid-year, sex and age | Fails the load | 0 duplicates |
| Negative or null estimates | Fails the load | 0 |
| LSOA and MSOA sums = published LA estimate, every LA × sex × age × year | Reported | Exact: 0 of 57,876 cells differ, every year 2011–2025, both geographies |
| West Berkshire (E06000037): LA estimate vs LSOA and MSOA sums | Reported | Equal every year (e.g. mid-2025: 165,523; aged 4: 1,703) |

## Freshness & update cadence

Rebuilt by the loader after each release (annual). Built 2026-12-04, mid-2011 to mid-2025.

## Running costs (estimated)

From the S3 size on 2026-12-04. Method: [gov-etl README](../README.md#running-costs). Each rebuild scans about 0.1 GB (under $0.001).

| Item | Basis | Est. $/month |
|---|---|---|
| S3 storage | 0.16 GB, 6 objects | $0.004 |
| **Total** | | **$0.004** |

## Known issues & caveats

- **Modelled estimates, not counts.** Especially for LSOAs and MSOAs by single year of age: ONS publishes these as supporting information ("building bricks" for aggregating), not Accredited Official Statistics, and says they "cannot be guaranteed to be accurate at this level of detail". An LSOA has about 1,700 people, so a single year of age is often 10–30 people; aggregate (several LSOAs, or several ages) before reading anything into changes.
- **Mid-year date vs the school year.** Estimates are at 30 June; the school year cut-off is 31 August. A single year of age at 30 June spans births 1 July to 30 June, so `reception_entry_year` covers 10 of its 12 birth months; July and August births in that age group started Reception a year earlier. There's no exact September-to-August cohort in these data. Children also start Reception in the September after they turn 4 only if their parents take the place (school is compulsory from the term after a child turns 5), and they may go to school outside the area they live in.
- **Boundaries.** All LSOA and MSOA rows are on 2021 boundaries, mid-2011 onwards, so a series for an area is consistent. To compare with data on 2011 LSOAs use `incoming.ons_census_area_lookup_2011_2021`.
- **Revisions.** Mid-2022 to mid-2024 come from the December 2026 edition (revised to match LA estimates revised in July 2026); mid-2022 also appears in the older back series in incoming, with slightly different figures. Earlier years are from the back series published November 2024.
- **LA codes.** `lad_code` for small areas is the 2025 code; Barnsley and Sheffield differ from April 2023 (`lad_2023_code`), which the LA rows use.
- LA rows include Scotland and Northern Ireland (Nomis UK coverage); small areas are England and Wales only.

## Interested parties

| Consumer | Contact | Notes |
|---|---|---|
| Thatcham analysis (thatchamplan.co.uk) | Dan | Size of the local child cohort feeding each Reception year, against falls in admissions |

## Status

Active.
