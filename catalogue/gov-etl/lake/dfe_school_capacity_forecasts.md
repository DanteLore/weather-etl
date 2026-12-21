# lake.dfe_school_capacity_forecasts — LA pupil forecasts by planning area, every vintage, with outturn

## Description

The pupil number forecasts each LA in England makes in the May SCAP survey, every vintage from May 2013 to May 2025 (none in 2020): one row per area (planning area, or the whole LA from 2019), phase, forecast vintage, year forecast and NC year group. Each vintage's first year is the actual for that year; the rest are forecasts (up to 7 years ahead). Each row carries the outturn (`actual_pupils`): the actual for that area, year group and year from the vintage made that year. So one table answers both "what was predicted vs what happened" and "what's forecast next".

Built from [`incoming.dfe_school_capacity_forecasts`](../dfe_school_capacity.md). Joins to schools via [`lake.dfe_school_planning_areas`](dfe_school_planning_areas.md) or the planning-area codes in [`lake.dfe_school_capacity`](dfe_school_capacity.md); to the census and births on `cohort_reception_entry_year`.

## Classification

Public. Official statistics; no personal data.

## Owner

Dan (data platform).

## Source & references

DfE "School capacity", LA pupil forecasts: EES releases (surveys 2019, 2021–2025) and gov.uk releases (surveys 2013–2018). See the [incoming entry](../dfe_school_capacity.md).

## License & usage restrictions

Open Government Licence v3.0. Attribute DfE.

## Location

- S3: `s3://dantelore.data.lake/dfe_school_capacity_forecasts/`
- Glue: `lake.dfe_school_capacity_forecasts`
- Format: Parquet, not partitioned. 2,216,279 rows: about 3,400–3,670 planning areas and 151–153 LAs per vintage

## Field spec

| Field name | Type | Nullable | Key role | Description |
|---|---|---|---|---|
| forecast_made_survey_year | int | No | Key | May survey the forecast was made in (the vintage) |
| forecast_made_academic_year | string | No | | E.g. `2024/25` for the May 2025 survey |
| forecast_for_year | string | No | Key | Academic year forecast, e.g. `2027/28` |
| forecast_for_year_end | int | No | | `2028` for `2027/28` |
| years_ahead | int | No | | `forecast_for_year_end - forecast_made_survey_year`: 0 = the actual |
| is_actual | boolean | No | | True for the vintage's own year (pupils on roll), false for forecasts |
| area_type | string | No | Key | `planning_area`, or `la` (EES vintages only) |
| area_code | string | No | Key | Planning area code (`8691004`; some LAs use letters, e.g. `352SRF1`) or 3-digit LA code |
| area_name | string | Yes | | As published in the vintage |
| old_la_code, la_name | string | No | | LA |
| education_phase | string | No | Key | `Primary`, `Secondary`; inferred from the year group where the file doesn't say (R–6 primary) |
| nc_year_group | string | No | Key | `R`, `1` … `13`; EES vintages also `Primary total`, `Secondary total`, `Total` |
| nc_year_group_order | int | No | | 0 (R) … 13; totals 50–52. Sort and filter on this |
| cohort_reception_entry_year | int | Yes | Join key | September the cohort started Reception (null for totals) |
| pupils | int | Yes | | Actual or forecast pupils |
| suppression_code | string | Yes | | A code published instead of a number (none in the current data; `z` and blank cells are left out) |
| forecast_hdc_places, forecast_hif_places | int | Yes | | Forecast places funded by housing developer contributions and the Housing Infrastructure Fund (EES only, where published) |
| actual_pupils | int | Yes | | Outturn for this area, phase, year group and `forecast_for_year`. Null for future years, for 2019/20 (no survey) and where the area code isn't in that year's vintage |
| actual_area_name | string | Yes | | Area name in the outturn vintage, to spot a redrawn area |
| release, source_file | string | No | | Where the row came from |

## Common queries

Thatcham planning area: Reception forecasts by vintage against the outturn:

```sql
select forecast_made_survey_year, forecast_for_year, years_ahead, pupils, actual_pupils
from lake.dfe_school_capacity_forecasts
where area_code = '8691004' and nc_year_group = 'R'
order by 1, 2
```

Forecast error by years ahead, all West Berkshire primary planning areas, Reception:

```sql
select years_ahead, count(*) as forecasts, sum(pupils) as forecast, sum(actual_pupils) as outturn
from lake.dfe_school_capacity_forecasts
where old_la_code = '869' and area_type = 'planning_area' and nc_year_group = 'R' and actual_pupils is not null
group by 1 order by 1
```

## Source ETL / code

`github.com/dantelore/gov-etl`, `dfe_school_capacity/lake_dfe_school_capacity_forecasts.sql`, run by `dfe_school_capacity_load.py` (also `--lake-only`).

Quality checks, run after every build (results 2026-12-04):

| Check | Kind | Result |
|---|---|---|
| One row per vintage, year, area, phase and year group | Fails the load | 0 duplicates |
| Every vintage present, with no null pupils | Reported | 12 vintages (2013–2019, 2021–2025), each 8 years (actual + 7) |
| Each vintage's actual rows vs the outturn column joined back | Reported | Equal for every planning-area year group in every vintage |
| Planning areas summed vs the LA rows (EES vintages) | Reported | Equal, every LA, phase, year group and year (0 of about 17,000 cells per vintage differ) |
| Primary planning-area actuals vs pupils on roll summed over the area's schools in `lake.dfe_school_capacity` | Reported | Close but not identical: in 2024/25, a median difference of 5 pupils (0.06%), exact for about 6% of areas. The forecast actuals include pupils the school file doesn't attribute to the same area |
| West Berkshire: Thatcham (8691004) Reception forecasts by vintage | Reported | Every vintage 2013–2025 present, with outturn where one exists |

## Freshness & update cadence

Rebuilt by the loader after each annual release. Built 2026-12-04, vintages May 2013 to May 2025.

## Running costs (estimated)

From the S3 size on 2026-12-04. Method: [gov-etl README](../README.md#running-costs).

| Item | Basis | Est. $/month |
|---|---|---|
| S3 storage | 0.011 GB, 1 object | <$0.001 |
| **Total** | | **<$0.001** |

## Known issues & caveats

- **The forecasts are the LA's, not DfE's.** Each LA uses its own method (births, migration, housing yields, cohort survival, local knowledge), and methods change between years. DfE checks them but doesn't make them comparable.
- **Planning areas can be redrawn.** A code may disappear or cover different schools in a later vintage; `actual_pupils` is null where the code isn't in the outturn vintage, and `actual_area_name` shows a rename. Compare at LA level (EES vintages) when areas changed.
- **No 2020 survey**, so 2019/20 has no outturn and no vintage was made that year.
- **gov.uk vintages (2013–2018) have no LA rows or totals**; sum the year groups. Their files fill years beyond the horizon and the other phase's year groups with 0, which the build drops (so a genuine 0 in those cells is also dropped).
- **May actuals.** Actuals are pupils on roll in May, from the May census, not January.
- Forecasts for 2011 and 2012 are by district, not planning area, and are in incoming raw files only.

## Interested parties

| Consumer | Contact | Notes |
|---|---|---|
| Thatcham analysis (thatchamplan.co.uk) | Dan | What was predicted for Thatcham vs what happened, and what's forecast next |

## Status

Active.
