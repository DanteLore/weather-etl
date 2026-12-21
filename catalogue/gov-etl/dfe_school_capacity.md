# DfE School Capacity (SCAP) and LA Pupil Forecasts (incoming)

## Description

The Department for Education's "School capacity" statistics, from the annual School Capacity (SCAP) survey: each May, every LA in England reports the net capacity of each state-funded mainstream school and forecasts pupil numbers by planning area and National Curriculum year group. Three published tables, stored as published (strings, as many releases as exist):

- **School level**: net capacity (school places), primary/secondary capacity, pupils on roll, unfilled places and pupils over capacity, and the school's primary and secondary planning areas. Each EES release carries the back series to 2009/10.
- **National, regional and LA level**: the same measures summed, as published.
- **Pupil forecasts**: actuals for the survey year and the LA's forecasts for the following years, by planning area, LA, region and England, by year group, with forecast places to be funded by housing developer contributions (HDC) and the Housing Infrastructure Fund (HIF). Every vintage is kept: EES releases (surveys 2019, 2021–2025) and the earlier gov.uk releases (surveys 2013–2018).

For analysis use [`lake.dfe_school_capacity`](lake/dfe_school_capacity.md), [`lake.dfe_school_capacity_forecasts`](lake/dfe_school_capacity_forecasts.md) and [`lake.dfe_school_planning_areas`](lake/dfe_school_planning_areas.md).

## Classification

Public. Official statistics; no personal data.

## Owner

Dan. See the gov-etl repo for the code.

## Source & references

| Release (partition) | Source | Survey (May) | Loaded |
|---|---|---|---|
| `ees-2018-19`, `ees-2020-21` … `ees-2024-25` | Explore Education Statistics, "School capacity": https://explore-education-statistics.service.gov.uk/find-statistics/school-capacity (each release's data ZIP, via the EES content API) | 2019, 2021–2025 (no survey in 2020) | School, LA and forecast files |
| `govuk-2013` … `govuk-2018` | gov.uk "School capacity: academic year 2012 to 2013" … "2017 to 2018", the planning-area forecasts underlying data | 2013–2018 | Forecast file only (the school-level back series is in every EES release) |
| `govuk-2011`, `govuk-2012` | gov.uk "School capacity: academic year 2010 to 2011", "2011 to 2012" | 2011, 2012 | Raw file only: forecasts are by pre-2009 county district, not planning area |

EES release `2024-25` is the May 2025 survey; its actuals are for 2024/25. Not published anywhere in SCAP: published admission numbers (PAN).

## License & usage restrictions

Open Government Licence v3.0. Attribute DfE.

## Location

| Table | S3 | Format |
|---|---|---|
| (no Glue table) | `s3://dantelore.data.incoming/dfe_school_capacity_files/release=<release>/<file>` | Source CSVs, workbooks, ZIPs and EES data guidance, byte for byte |
| `incoming.dfe_school_capacity_school` | `s3://dantelore.data.incoming/dfe_school_capacity_school/release=<release>/` | Parquet, partitioned by `release` (EES only) |
| `incoming.dfe_school_capacity_la` | `s3://dantelore.data.incoming/dfe_school_capacity_la/release=<release>/` | Parquet, partitioned by `release` (EES only) |
| `incoming.dfe_school_capacity_forecasts` | `s3://dantelore.data.incoming/dfe_school_capacity_forecasts/release=<release>/` | Parquet, long, partitioned by `release` |

On 2026-12-04: 1,511,142 school rows (6 EES releases, each from 2009/10), 36,900 LA rows, 3,006,829 forecast values (12 vintages).

## Field spec

`incoming.dfe_school_capacity_school` and `_la`: the published columns, all strings, with names lined up across releases (the 2024/25 release added `_count`/`_percent` suffixes, which are dropped): `time_period` (`202425`), region and LA codes and names, `school_urn`, `school_laestab`, `school_name`, `education_phase`, `school_phase`, `school_places`, `primary_capacity`, `secondary_capacity`, `pupils_on_roll`, `unfilled_places`, `percent_unfilled_places`, `pupils_over_capacity`, `percent_pupils_over_capacity`, `primary_planning_area_code`, `secondary_planning_area_code` (LA table: `geographic_level`, `count_schools`, `at_or_over_capacity_schools`, `under_capacity_schools` and the sums), plus `source_file`, `source_row` (int) and `release`.

`incoming.dfe_school_capacity_forecasts`:

| Field name | Type | Description |
|---|---|---|
| source_file, source_row | string, int | Where the value came from |
| survey_year | int | May survey year (the forecast vintage) |
| geographic_level | string | `Planning area`, `Local authority`, `Regional`, `National` |
| region_code, old_la_code, new_la_code, la_name | string | As published |
| planning_area_code, planning_area_name | string | Planning area code (`8691004`; some LAs use letters, e.g. `352SRF1`) and name |
| education_phase | string | `Primary`/`Secondary` where published |
| time_period | string | `202425`: the academic year the actual or forecast is for |
| nc_year_group | string | As published (`Reception`, `Year 01` … `Year 13`, totals) |
| value_label | string | The published measure or column the value came from |
| pupils, forecast_hdc_places, forecast_hif_places | string | Values as published, codes included |
| release | string | Partition key |

## Common queries

West Berkshire's forecast files, by vintage:

```sql
select release, survey_year, count(*) as values_
from incoming.dfe_school_capacity_forecasts
where old_la_code = '869'
group by 1, 2 order by 2
```

## Source ETL / code

`github.com/dantelore/gov-etl`, `dfe_school_capacity/dfe_school_capacity_load.py`. It finds every EES release through the content API and the gov.uk pages through the gov.uk content API. Before uploading it fails on a missing column, a ragged row, a malformed URN, LAESTAB or planning-area code, or a value that is neither a number nor a known code (`x`, `z`, `c`, `u`, `low`, `:`, blank). Reloading a release replaces it. The same script rebuilds the lake tables and runs the quality checks.

```bash
python dfe_school_capacity/dfe_school_capacity_load.py
python dfe_school_capacity/dfe_school_capacity_load.py --lake-only
python dfe_school_capacity/dfe_school_capacity_load.py --checks-only
```

## Freshness & update cadence

Annual: the May survey is published the following spring (2024/25, survey May 2025, published 2026). Rerun the loader; a new EES release is picked up by itself. Loaded 2026-12-04.

## Running costs (estimated)

From the S3 size on 2026-12-04. Method: [gov-etl README](README.md#running-costs).

| Item | Basis | Est. $/month |
|---|---|---|
| S3 storage | 0.56 GB (source files 0.51, Parquet 0.05), 54 objects | $0.013 |
| **Total** | | **$0.013** |

## Known issues & caveats

- **May snapshot.** Pupils on roll are from the May school census (or the LA's own count where the census had none), so they differ from the January census in [`dfe_school_census`](dfe_school_census.md).
- **Capacity is the net capacity assessment**, the DfE method based on room sizes and use, not PAN × year groups. The 2024/25 figures were affected by the Net Capacity Assessment programme (schools reassessed), so the change from 2023/24 isn't places built or removed.
- **Forecasts are the LA's own**, made with each LA's methods (and its view of housing), quality-assured by DfE but not produced by it.
- **Planning areas can be redrawn** between surveys; codes and names are as each release publishes them.
- 2011 and 2012 forecasts are by district, not planning area, and are kept raw only.

## Interested parties

| Consumer | Contact | Notes |
|---|---|---|
| Thatcham analysis (thatchamplan.co.uk) | Dan | Places filled vs capacity, and LA forecasts vs outturn, for Thatcham planning area |

## Status

Active.
