# lake.dfe_sen_schools — Special educational needs by school and January census

## Description

One row per school (URN) and January census, every school in the DfE SEN school-level files, January 2011 to January 2026 (about 24,200–24,500 schools a year). Each row has total pupils and pupils with SEN: SEN support (from 2015), School Action and School Action Plus (to 2014), and statements or EHC plans. It also has percentages, primary-need counts by published category (in maps), and the school's SEN provision types and units. Counts published as codes are null, never zero, with the code kept in `suppression_codes`.

Built from [`incoming.dfe_sen_schools_values`](../dfe_sen_schools.md). Joins to [`lake.dfe_school_census`](dfe_school_census.md) on `urn` and `census_year = census_january_year`, to GIAS on `urn`, and carries `lineage_id` from [`lake.gias_school_lineage`](gias_school_lineage.md).

## Classification

Public. Official statistics; small counts suppressed at source.

## Owner

Dan (data platform).

## Source & references

DfE "Special educational needs in England", school-level files. See the [incoming entry](../dfe_sen_schools.md).

## License & usage restrictions

Open Government Licence v3.0. Attribute DfE.

## Location

- S3: `s3://dantelore.data.lake/dfe_sen_schools/`
- Glue: `lake.dfe_sen_schools`
- Format: Parquet, not partitioned. 390,079 rows

## Field spec

| Field name | Type | Nullable | Key role | Description |
|---|---|---|---|---|
| census_year | int | No | Key | January of the census |
| academic_year | string | No | | E.g. `2025/26` for January 2026 |
| urn | string | No | Key | |
| laestab | string | No | Join key | |
| school_name, old_la_code, new_la_code, la_name, region_name | string | Yes | | As published that year |
| phase_type_grouping | string | Yes | | `State-funded primary`, `State-funded secondary`, `State-funded special school`, `Independent school`, `Pupil referral unit` … Null 2011–2013 (those files use other school-type columns, kept in incoming) |
| type_of_establishment | string | Yes | | As published (or the file's school type) |
| total_pupils | int | Yes | | Pupils on roll at the census |
| sen_support | int | Yes | | SEN support, from 2015 |
| school_action, school_action_plus | int | Yes | | To 2014 |
| sen_without_statement | int | Yes | | School Action + School Action Plus as published (2011–2014) |
| statement_or_ehc_plan | int | Yes | | Statement of SEN (to 2014), statement or EHC plan (2015–2019), EHC plan (from 2020) |
| sen_total | int | Yes | | SEN support (or School Action + Action Plus) + statement/EHC plan; null if a part is suppressed |
| pct_sen_support, pct_statement_or_ehc_plan | double | Yes | | Percentages of total pupils |
| primary_need | map<string,int> | No | | To 2019: pupils by primary type of need (key = published category: `asd`, `semh`, `besd`, `slcn` …), covering pupils with a statement/EHC plan plus School Action Plus / SEN support. Empty 2011 and from 2020 |
| ehc_primary_need | map<string,int> | No | | From 2020: pupils with an EHC plan by primary need |
| sen_support_primary_need | map<string,int> | No | | From 2020: pupils on SEN support by primary need |
| provision | map<string,string> | No | | SEN provision types the school has, as published (key = category), where published |
| sen_unit, resourced_provision | string | Yes | | Whether the school has a SEN unit / resourced provision, as published |
| sen_unit_pupils, resourced_provision_pupils | int | Yes | | 2026 only |
| suppression_codes | map<string,string> | No | | For each count published as a code: the code (`x` suppressed, `.` not applicable, `..` not available, `NULL`). The column is null |
| lineage_id | string | Yes | Join key | From `lake.gias_school_lineage` |
| release, source_file | string | No | | Where the row came from |

## Common queries

SEN support and EHC plans for Thatcham's primary schools over time, following each school across URNs:

```sql
select s.census_year, l.lineage_id, max_by(s.school_name, s.census_year) as school,
       sum(s.total_pupils) as pupils, sum(coalesce(s.sen_support, s.school_action + s.school_action_plus)) as sen_support_or_sa,
       sum(s.statement_or_ehc_plan) as statement_or_ehc
from lake.dfe_sen_schools s
join lake.gias_school_lineage l on l.urn = s.urn
join lake.gias_establishments e on e.urn = l.lineage_latest_urn
where e.la_code = '869' and e.town = 'Thatcham' and e.phase_of_education = 'Primary'
group by 1, 2 order by 2, 1
```

## Source ETL / code

`github.com/dantelore/gov-etl`, `dfe_sen_schools/lake_dfe_sen_schools.sql`, run by `dfe_sen_schools_load.py` (also `--lake-only`): deletes the lake folder and rebuilds with an Athena `INSERT`, then runs the checks.

Quality checks (results 2026-12-04):

| Check | Kind | Result |
|---|---|---|
| Columns all known; URNs and LAESTABs well formed and unique per file; counts are numbers or known codes | Fails the load (source files) | Pass, every year |
| Schools per year = incoming | Fails the load | Equal, every year |
| One row per census year and URN | Fails the load | 0 duplicates |
| A suppressed count has a number | Fails the load | None: codes are null |
| Codes per year | Reported | `x` in 9,599–69,844 count cells a year 2011–2018, none after; `..` (not available) every year to 2020 except 2018; `NULL` in 28,921 cells in 2018 and 76,457 in 2026; none 2021–2025 |
| Primary need sums vs SEN support (or Action Plus) + statement/EHC, schools with no codes | Reported | 2019: 1,187,049 vs 1,227,296 (97%). 2020–2026: EHC needs = EHC plans and SEN support needs = SEN support (2026: 493,764 = 493,764; 1,216,754 vs 1,216,756) |
| URNs found in `lake.dfe_school_census` and GIAS (January 2026) | Reported | All 24,499 found in both |
| West Berkshire (869), state-funded schools | Reported | 80–82 schools 2014–2026; EHC plans 815 (statements, 2014) → 1,393 (2026); SEN support 2,425 (2015) → 4,217 (2026) |

## Freshness & update cadence

Rebuilt by the loader after each annual release (June). Built 2026-12-04, January 2011 to January 2026.

## Running costs (estimated)

From the S3 size on 2026-12-04. Method: [gov-etl README](../README.md#running-costs).

| Item | Basis | Est. $/month |
|---|---|---|
| S3 storage | 0.016 GB, 1 object | <$0.001 |
| **Total** | | **<$0.001** |

## Known issues & caveats

- **The 2014–2015 SEN reforms break the series.** School Action / School Action Plus and statements (to 2014) became SEN support and EHC plans (from 2015, with statements converting to EHC plans until 2018). `sen_support` is not a continuation of `school_action + school_action_plus`.
- **Primary-need maps change meaning** (2019 and before: Action Plus / SEN support + statement/EHC together; from 2020: separate EHC and SEN support maps) and categories (BESD to 2014, SEMH from 2015; `nsa` from 2015; `ds` 2026). Kept as published; don't add maps across the breaks.
- **Rounding**: 2011–2017 counts are rounded to the nearest 5 (pupils, and SEN counts from 2013), so small-school percentages are rough. From 2018 they're exact.
- **Suppressed counts** (1 or 2 pupils, and secondary suppression) are null; summing a column over schools undercounts where any school is suppressed.
- January census, so it differs from May SCAP pupil numbers.
- Special schools and independent specialist schools (e.g. Priors Court, The Grange in West Berkshire) have 100% EHC plans; filter on `phase_type_grouping` for mainstream comparisons.

## Interested parties

| Consumer | Contact | Notes |
|---|---|---|
| Thatcham analysis (thatchamplan.co.uk) | Dan | SEN mix by school alongside rolls, capacity and preferences |

## Status

Active.
