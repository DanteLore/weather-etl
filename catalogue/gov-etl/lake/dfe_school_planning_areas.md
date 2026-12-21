# lake.dfe_school_planning_areas — School to planning area, by SCAP year

## Description

Each state-funded mainstream school's primary and secondary planning area in each SCAP year, 2009/10 to 2024/25, with the planning area names. Planning areas are groups of schools each LA uses to plan places; they are the geography of the LA pupil forecasts. Use this to put schools against [`lake.dfe_school_capacity_forecasts`](dfe_school_capacity_forecasts.md).

Built from [`lake.dfe_school_capacity`](dfe_school_capacity.md) (codes) and the forecasts (names).

## Classification

Public. Official statistics; no personal data.

## Owner

Dan (data platform).

## Source & references

DfE "School capacity", school-level file and LA pupil forecasts. See the [incoming entry](../dfe_school_capacity.md).

## License & usage restrictions

Open Government Licence v3.0. Attribute DfE.

## Location

- S3: `s3://dantelore.data.lake/dfe_school_planning_areas/`
- Glue: `lake.dfe_school_planning_areas`
- Format: Parquet, not partitioned. 302,304 rows (one per row of `lake.dfe_school_capacity`)

## Field spec

| Field name | Type | Nullable | Key role | Description |
|---|---|---|---|---|
| scap_year | string | No | Key | E.g. `2024/25` |
| scap_year_end | int | No | | |
| urn | string | No | Join key | |
| laestab | string | No | Key | |
| school_name | string | Yes | | |
| old_la_code, la_name | string | No | | |
| education_phase, school_phase | string | No / Yes | Key | As in `lake.dfe_school_capacity` |
| primary_planning_area_code | string | Yes | | Null before 2012/13 and for schools with no primary places |
| primary_planning_area_name | string | Yes | | From the forecasts of the same survey, or the nearest later one that has the code |
| primary_name_from_survey_year | int | Yes | | The survey the name came from |
| secondary_planning_area_code, secondary_planning_area_name, secondary_name_from_survey_year | string, string, int | Yes | | The same for the secondary planning area |

## Common queries

West Berkshire's planning areas and their schools, 2024/25:

```sql
select primary_planning_area_code, primary_planning_area_name, count(*) as schools
from lake.dfe_school_planning_areas
where old_la_code = '869' and scap_year = '2024/25' and primary_planning_area_code is not null
group by 1, 2 order by 1
```

## Source ETL / code

`github.com/dantelore/gov-etl`, `dfe_school_capacity/lake_dfe_school_planning_areas.sql`, run by `dfe_school_capacity_load.py` (also `--lake-only`). The checks on `lake.dfe_school_capacity` cover it (same rows); on 2026-12-04 every code but one primary planning area code had a name.

West Berkshire (869): primary planning areas 8691001–8691010 (Thatcham is `8691004` "Area 4 - Thatcham Primary"), secondary 8691011–8691013.

## Freshness & update cadence

Rebuilt by the loader after each annual release. Built 2026-12-04.

## Running costs (estimated)

From the S3 size on 2026-12-04. Method: [gov-etl README](../README.md#running-costs).

| Item | Basis | Est. $/month |
|---|---|---|
| S3 storage | 0.007 GB, 1 object | <$0.001 |
| **Total** | | **<$0.001** |

## Known issues & caveats

- **Planning areas are the LA's own and can be redrawn**: a school's planning area, or the schools in one, can change between years. Use the year's row, not the latest.
- **No planning areas before 2012/13** in the school file.
- **Names are borrowed from the forecasts**; for 2019/20 (no survey) and where a code isn't in its own year's forecasts, the name is from a later survey (`*_name_from_survey_year`).

## Interested parties

| Consumer | Contact | Notes |
|---|---|---|
| Thatcham analysis (thatchamplan.co.uk) | Dan | Which schools make up Thatcham's planning area each year |

## Status

Active.
