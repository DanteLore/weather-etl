# lake.dfe_school_capacity — School net capacity and pupils on roll, by school and SCAP year

## Description

One row per state-funded mainstream school and SCAP year (the May survey: `2024/25` = May 2025), every such school in England, 2009/10 to 2024/25 (no 2019/20: no survey in 2020): net capacity, primary and secondary capacity, pupils on roll, unfilled places and pupils over capacity, with the school's primary and secondary planning areas. Pupils on roll ÷ net capacity gives the share of places filled.

Built from the latest EES release in [`incoming.dfe_school_capacity_school`](../dfe_school_capacity.md), which carries the whole back series. Joins to [`lake.dfe_school_census`](dfe_school_census.md) and [`lake.dfe_school_applications_offers`](dfe_school_applications_offers.md) on `urn` or `laestab`; to the forecasts on the planning area codes.

## Classification

Public. Official statistics; no personal data.

## Owner

Dan (data platform).

## Source & references

DfE "School capacity" (SCAP survey), school-level file. See the [incoming entry](../dfe_school_capacity.md).

## License & usage restrictions

Open Government Licence v3.0. Attribute DfE.

## Location

- S3: `s3://dantelore.data.lake/dfe_school_capacity/`
- Glue: `lake.dfe_school_capacity`
- Format: Parquet, not partitioned. 302,304 rows (about 20,100 schools a year)

## Field spec

| Field name | Type | Nullable | Key role | Description |
|---|---|---|---|---|
| scap_year | string | No | Key | Academic year, e.g. `2024/25` (survey 1 May 2025) |
| scap_year_end | int | No | | `2025` for `2024/25` |
| urn | string | No | Join key | URN at the survey |
| laestab | string | No | Key | LA code + establishment number |
| school_name | string | Yes | | |
| old_la_code, new_la_code, la_name | string | No | | LA (3-digit and GSS codes) |
| region_code, region_name | string | No | | |
| education_phase | string | No | Key | `Primary`, `Secondary` (an all-through school can have a row per phase) |
| school_phase | string | Yes | | Phase as published (`Primary`, `Middle deemed secondary`, `All-through` …) |
| net_capacity | int | Yes | | Net capacity assessment (`school_places`): Reception upwards, sixth form included, nursery excluded |
| primary_capacity, secondary_capacity | int | Yes | | The primary and secondary parts of the capacity. Null (`z`) 2009/10–2011/12 |
| pupils_on_roll | int | Yes | | Reception and above, May census |
| unfilled_places, percent_unfilled_places | int, double | Yes | | Places above the number on roll |
| pupils_over_capacity, percent_pupils_over_capacity | int, double | Yes | | Pupils above capacity |
| primary_planning_area_code, secondary_planning_area_code | string | Yes | Join key | Planning areas (`z` → null). From 2012/13 only |
| rows_for_laestab | int | No | | Rows the LAESTAB has in the year (1, except a few schools split across phases or planning areas) |
| suppression_codes | map<string,string> | No | | For each numeric column published as a code instead of a number: the code (`x` not available, `z` not applicable, `c` confidential). Those columns are null, never zero |
| release | string | No | | Incoming release the row came from |

## Common queries

Share of places filled, Thatcham primary planning area, by year:

```sql
select scap_year, count(*) as schools, sum(net_capacity) as capacity, sum(pupils_on_roll) as on_roll,
       round(100.0 * sum(pupils_on_roll) / sum(net_capacity), 1) as pct_filled
from lake.dfe_school_capacity
where primary_planning_area_code = '8691004'
group by 1 order by 1
```

## Source ETL / code

`github.com/dantelore/gov-etl`, `dfe_school_capacity/lake_dfe_school_capacity.sql`, run by `dfe_school_capacity_load.py` (also `--lake-only`): deletes the lake folder and rebuilds with an Athena `INSERT`, then runs the quality checks.

Quality checks, run after every build (results 2026-12-04):

| Check | Kind | Result |
|---|---|---|
| Values are numbers or known codes; codes well formed | Fails the load (source files) | Pass |
| Rows per year equal the latest incoming release | Fails the load | Equal, every year |
| One row per SCAP year, LAESTAB, phase and planning areas | Fails the load | 0 duplicates |
| School capacity, pupils on roll and school count summed per LA and phase vs the published LA figures | Reported | Capacity and pupils equal for every LA-phase in every year except 2021/22 (298 of 302; max capacity difference 420). School counts differ for 6–7 LA-phases a year from 2021/22 (published LA counts treat split-site schools differently) |
| Codes in numeric columns | Reported | Null with the code in `suppression_codes`: primary/secondary capacity `z` in every row 2009/10–2011/12; otherwise 1–2 schools a year with pupils on roll `x` |
| West Berkshire (869) primary schools by planning area | Reported | 10 planning areas (8691001–8691010), 66 schools to 2020/21 and 67 from 2021/22; Thatcham (8691004): 9 schools, capacity 3,086 / on roll 2,650 in 2018/19, 2,613 / 2,371 in 2024/25 |

## Freshness & update cadence

Rebuilt by the loader after each annual release. Built 2026-12-04, 2009/10 to 2024/25.

## Running costs (estimated)

From the S3 size on 2026-12-04. Method: [gov-etl README](../README.md#running-costs).

| Item | Basis | Est. $/month |
|---|---|---|
| S3 storage | 0.009 GB, 1 object | <$0.001 |
| **Total** | | **<$0.001** |

## Known issues & caveats

- **May snapshot, not January.** Pupils on roll are from the May census, so they differ from `lake.dfe_school_census` (January); compare like with like.
- **Net capacity, not PAN.** Capacity is the DfE net capacity assessment (space-based), not the published admission number × year groups. PAN is not in SCAP, so a fall in places filled can't be split into PAN changes and demand from this table alone.
- **2024/25 capacities were reassessed** under the Net Capacity Assessment programme, so a change from 2023/24 isn't necessarily places built or removed. Check year-on-year jumps in 2024/25 against that before reading them as real.
- **Back series from one release.** All years come from the latest release, which DfE can revise; earlier releases stay in incoming.
- No planning areas before 2012/13; no 2019/20 (no survey in 2020).
- URN changes when a school converts to an academy; use GIAS links to follow a school across URNs.

## Interested parties

| Consumer | Contact | Notes |
|---|---|---|
| Thatcham analysis (thatchamplan.co.uk) | Dan | Falling rolls as a share of places, by school and planning area |

## Status

Active.
