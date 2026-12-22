# lake.nomis_census_car_availability — Census 2021 cars or vans per household

## Description

Households by number of cars or vans available, one row per area at five levels, with the area's local authority and town.

## Classification

Public. Aggregated Census statistics and area codes; no personal data.

## Owner

Dan. See the gov-etl repo for the code.

## Source & references

ONS Census 2021, TS045, via Nomis (NM_2063_1). See [`incoming.nomis_census_car_availability`](../nomis_census_car_availability.md). Authority and town from [`lake.census_areas`](census_areas.md).

## License & usage restrictions

Open Government Licence v3.0. Attribute ONS / Nomis.

## Location

- S3: `s3://dantelore.data.lake/nomis_census_car_availability/`
- Glue: `lake.nomis_census_car_availability`
- Format: Parquet, not partitioned. 239,785 rows: 188,880 `oa`, 35,672 `lsoa`, 7,264 `msoa`, 7,638 `ward`, 331 `ltla`

## Field spec

| Field name | Type | Nullable | Key role | Description |
|---|---|---|---|---|
| area_code | string | No | Key (with geography_level) | ONS code |
| area_name | string | No |  | Output areas are named by their code |
| la_code, la_name | string | No |  | Local authority (2022) |
| region_name | string | No |  | English region, or `Wales` |
| town_code, town_name | string | Yes |  | Town (2024 built-up area) where most residents live. Null where most live outside any, and for local authorities |
| town_share | double | Yes |  | Share (0 to 1) of residents aged 16+ who live in that town |
| total_households | int | No |  | All households |
| no_car | int | No |  | No cars or vans in household |
| one_car | int | No |  | 1 car or van |
| two_cars | int | No |  | 2 cars or vans |
| three_or_more_cars | int | No |  | 3 or more cars or vans |
| geography_level | string | No | Key | `oa`, `lsoa`, `msoa`, `ward` or `ltla` |

## Common queries

Thatcham households without a car:

```sql
select sum(total_households) as households, sum(no_car) as no_car,
       round(100.0 * sum(no_car) / sum(total_households), 1) as pct_no_car
from lake.nomis_census_car_availability
where geography_level = 'oa' and town_name = 'Thatcham'
```

1,216 of 10,470 households (11.6%).

## Source ETL / code

`github.com/dantelore/gov-etl`, `nomis_census_lake/lake_topic.sql`, run by `nomis_census_lake/nomis_census_lake_load.py`: deletes each table's lake folder, rebuilds it with an Athena `INSERT`, then runs the checks (`--checks-only` to run just those). It reads the `incoming` Census tables and both ONS lookups. `lake_topic.sql` is a template shared by the five topic tables.

Quality checks, run after every build (results 2026-12-22):

| Check | Kind | Result |
|---|---|---|
| Rows, and the sum of every count column, equal incoming | Fails the build | Equal at all five levels |
| One row per area, all with a local authority | Fails the build | Pass |
| Categories add up to the total | Reported | Exactly, every area |

## Freshness & update cadence

Census 2021 snapshot, built 2026-12-22. Static: rebuild only if an incoming table or the SQL changes. The next census is expected in 2031.

## Running costs (estimated)

From the S3 size on 2026-12-22. Method: [gov-etl README](../README.md#running-costs).

| Item | Basis | Est. $/month |
|---|---|---|
| S3 storage | 0.005 GB, 1 object | <$0.001 |
| **Total** | | **<$0.001** |

## Known issues & caveats

- Counts households, not people. `town_share` is a share of residents.
- `three_or_more_cars` is open-ended, so a count of cars is a lower bound.
- **For towns, use `geography_level = 'oa'`**: larger areas follow town edges only roughly.
- Always filter on `geography_level`, or every household is counted five times.
- ONS adjusts small counts, so totals differ slightly between tables and levels.

## Interested parties

| Consumer | Contact | Notes |
|---|---|---|
| Thatcham analysis (thatchamplan.co.uk) | Dan | Car ownership in Thatcham |

## Status

Active.
