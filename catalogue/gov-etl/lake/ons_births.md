# lake.ons_births — Live births by area and period

## Description

Live births in England and Wales by the mother's usual area of residence: one row per area (LSOA, MSOA or local authority), period and boundary vintage, with male/female splits where published and the September those births (mostly) start Reception, so births line up with `admission_year` in [`lake.dfe_school_applications_offers`](dfe_school_applications_offers.md) four years on and with `reception_entry_year` in [`lake.ons_population_estimates_syoa`](ons_population_estimates_syoa.md).

Two period types, never mixed in one row: **mid-year** (1 July to 30 June; LSOA 2000/01 to 2024/25, MSOA and LA to 2020/21) and **calendar year** (LSOA, MSOA and LA, 2013 to 2025). Where births were published on 2011 LSOAs only, the table also has **bridged** rows on 2021 LSOAs, for the 2021 LSOAs whose 2011 LSOAs lie wholly inside them (`is_bridged`).

Built from [`incoming.ons_births`](../ons_births.md).

## Classification

Public. Official statistics; no personal data.

## Owner

Dan (data platform).

## Source & references

ONS user-requested births data by LSOA, MSOA and LA (mid-year) and Nomis NM_206_1 (calendar year). See the [incoming entry](../ons_births.md).

## License & usage restrictions

Open Government Licence v3.0. Source: Office for National Statistics.

## Location

- S3: `s3://dantelore.data.lake/ons_births/`
- Glue: `lake.ons_births`
- Format: Parquet, not partitioned. 2,696,094 rows, of which 1,046,746 bridged (33,766 of 35,672 2021 LSOAs can be bridged exactly)

## Field spec

| Field name | Type | Nullable | Key role | Description |
|---|---|---|---|---|
| area_code | string | No | Key | LSOA, MSOA or LAD code |
| area_name | string | Yes | | As published (null for 1391's MSOAs) |
| boundary_vintage | int | No | Key | `2011` or `2021` for LSOAs/MSOAs; `2021` (mid-year) or `2023` (calendar) for LAs |
| la_code, la_name | string | Yes | | The LA: as published in the LSOA files (LAD codes current at publication); otherwise LAD April 2023 for 2021 LSOAs/MSOAs (from the population estimates) and LAD 2022 for 2011 ones (from the 2011–2021 lookup) |
| period_type | string | No | Key | `mid_year` (1 July to 30 June) or `calendar_year` |
| period_label | string | No | | E.g. `mid-year 2024/25 (1 July 2024 to 30 June 2025)`, `calendar year 2025` |
| period_start, period_end | date | No | | |
| period_end_year | int | No | Key | |
| births | int | No | | Live births to mothers resident in the area |
| births_male, births_female | int | Yes | | Mid-year LSOA rows only |
| excludes_mother_age_unknown | boolean | No | | True for mid-year rows: ONS dropped births with no mother's age (a handful a year) |
| reception_entry_year | int | No | Join key | `period_end_year + 4`: the September most of these births start Reception |
| reception_entry_year_months | int | No | | How many of the period's 12 birth months start Reception that September: 10 for mid-year, 8 for calendar year |
| is_bridged | boolean | No | | True: a 2021 LSOA figure summed from 2011 LSOAs (only where no 2021 LSOA figures were published for the period) |
| bridged_from_lsoas | int | Yes | | Number of 2011 LSOAs summed |
| source | string | No | | Incoming partition, e.g. `ons-adhoc-3760`, `nomis-nm_206_1` |
| published | date | Yes | | Null for Nomis |
| area_type | string | No | | `lsoa`, `msoa`, `lad` |

## Common queries

A consistent mid-year births series on 2021 LSOAs for West Berkshire (published from 2021/22, bridged before):

```sql
select period_end_year, reception_entry_year, sum(births) as births, count(*) as lsoas, count_if(is_bridged) as bridged
from lake.ons_births
where period_type = 'mid_year' and area_type = 'lsoa' and boundary_vintage = 2021 and la_code = 'E06000037'
group by 1, 2 order by 1
```

Births against Reception offers four years later, whole LA (mid-year births, LA total from LSOAs):

```sql
select b.reception_entry_year, sum(b.births) as births
from lake.ons_births b
where b.period_type = 'mid_year' and b.area_type = 'lsoa' and b.la_code = 'E06000037'
  and ((b.boundary_vintage = 2011 and b.period_end_year <= 2021) or (b.boundary_vintage = 2021 and not b.is_bridged))
group by 1 order by 1
```

## Source ETL / code

`github.com/dantelore/gov-etl`, `ons_births/lake_ons_births.sql`, run by `ons_births_load.py` (also `--lake-only`): deletes the lake folder and rebuilds with an Athena `INSERT`, then runs the quality checks. It reads `incoming.ons_census_area_lookup_2011_2021` (bridge) and `incoming.ons_population_estimates_syoa` (LA of each 2021 LSOA/MSOA), so load the population estimates first.

Quality checks, run after every build (results 2026-12-04):

| Check | Kind | Result |
|---|---|---|
| Counts are non-negative whole numbers; area codes well formed; Nomis values all "normal" | Fails the load (source files) | Pass |
| Births per period type, geography and vintage equal incoming | Fails the load | Equal |
| One row per period, area and boundary vintage | Fails the load | 0 duplicates |
| Null or negative births | Fails the load | 0 |
| Male + female = all (mid-year LSOA files) | Reported | Every row |
| LSOA and MSOA sums vs the LA figures, England and Wales | Reported | Calendar years: exact, every year, both vintages. Mid-year: exact except 2000/01 (LSOA file 4 below the LA file) and 2020/21 (LSOA file 165 below the LA and MSOA files, which were extracted later) |
| Per LA: small-area sums vs the LA figure | Reported | Calendar, 2021 areas: all 954 LA-years equal. Calendar, 2011 LSOAs: 3,100 of 3,140 equal (max difference 20; LSOAs that straddle 2023 LA boundaries). Mid-year 2011 LSOAs: 6,726 of 6,951 (max 18) |
| West Berkshire (E06000037): LA births vs LSOA and MSOA sums | Reported | Equal every calendar year (2025: 1,363) and every mid-year 2002–2021 except 2003/04 (LSOAs 1,700, LA 1,701) |
| Bridge test: 2011 LSOAs summed onto exact 2021 LSOAs vs the published 2021 figures, mid-year 2021/22 and 2022/23 | Reported | 33,758 and 33,750 of 33,766 LSOAs equal; total difference 22 and 40 births |

The bridged West Berkshire total is about 95% of the LA's births: the LSOAs that were split in 2021 have no bridged rows.

## Freshness & update cadence

Rebuilt by the loader after each new file (mid-year: once a year around November, added by hand; calendar: Nomis, annual). Built 2026-12-04.

## Running costs (estimated)

From the S3 size on 2026-12-04. Method: [gov-etl README](../README.md#running-costs).

| Item | Basis | Est. $/month |
|---|---|---|
| S3 storage | 0.024 GB, 2 objects | <$0.001 |
| **Total** | | **<$0.001** |

## Known issues & caveats

- **Births vs the school-year cohort.** The Reception class entering in September S was born 1 September (S − 5) to 31 August (S − 4). Mid-year periods (July to June) share 10 of those 12 months; calendar years share 8. `reception_entry_year` is the September most of the period's births start; there is no September-to-August series. Children may also start Reception elsewhere (families move, and school is compulsory only from the term after a child turns 5), so births are a leading indicator, not a cohort count.
- **Period types aren't interchangeable.** Filter on `period_type`; don't add mid-year and calendar-year rows.
- **Boundary vintages.** Filter on `boundary_vintage`; mid-year 2021/22 and 2022/23 are published on both 2011 and 2021 LSOAs, so a careless sum double counts. Bridged rows exist only for 2021 LSOAs that are unchanged or a merger of whole 2011 LSOAs; split or irregularly changed LSOAs have no bridged rows, so a 2021-LSOA total for a wider area before 2021/22 (mid-year) or 2023 (calendar) is incomplete unless you use the 2011 rows (or MSOA 2021 mid-year rows) instead.
- **Mid-year rows exclude births with no recorded mother's age**, so they can be a few lower than official totals.
- **Counts, not estimates**, but by the mother's postcode at registration, allocated to areas through the postcode lookup current at the time.
- Two 2011 LSOAs (`E01008187`, `E01023964`) straddle an LA boundary and are published split by LA in 2021/22 and 2022/23; the lake sums them and gives the LA with most of the births.
- Seven 2021 LSOAs with no births in mid-year 2022/23 are published with a period of `0`; the loader treats them as 2022/23.

## Interested parties

| Consumer | Contact | Notes |
|---|---|---|
| Thatcham analysis (thatchamplan.co.uk) | Dan | Births near Thatcham primary schools, four years ahead of Reception |

## Status

Active.
