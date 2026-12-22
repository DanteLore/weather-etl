# lake.nomis_census_travel_distance — Census 2021 distance travelled to work

## Description

Usual residents aged 16+ in employment by straight-line distance from home to workplace, one row per area at five levels, with the area's local authority and town.

## Classification

Public. Aggregated Census statistics and area codes; no personal data.

## Owner

Dan. See the gov-etl repo for the code.

## Source & references

ONS Census 2021, TS058, via Nomis (NM_2075_1). See [`incoming.nomis_census_travel_distance`](../nomis_census_travel_distance.md). Authority and town from [`lake.census_areas`](census_areas.md).

## License & usage restrictions

Open Government Licence v3.0. Attribute ONS / Nomis.

## Location

- S3: `s3://dantelore.data.lake/nomis_census_travel_distance/`
- Glue: `lake.nomis_census_travel_distance`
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
| total | int | No |  | Usual residents aged 16+ in employment the week before the census |
| under_2km | int | No |  | Less than 2km |
| from_2_to_5km | int | No |  | 2km to less than 5km |
| from_5_to_10km | int | No |  | 5km to less than 10km |
| from_10_to_20km | int | No |  | 10km to less than 20km |
| from_20_to_30km | int | No |  | 20km to less than 30km |
| from_30_to_40km | int | No |  | 30km to less than 40km |
| from_40_to_60km | int | No |  | 40km to less than 60km |
| km_60_and_over | int | No |  | 60km and over |
| work_from_home | int | No |  | Works mainly from home |
| offshore_no_fixed_place_or_abroad | int | No |  | Works mainly at an offshore installation, in no fixed place, or outside the UK |
| geography_level | string | No | Key | `oa`, `lsoa`, `msoa`, `ward` or `ltla` |

## Common queries

Share of Thatcham commuters travelling under 5 km, leaving out home workers:

```sql
select round(100.0 * sum(under_2km + from_2_to_5km) / sum(total - work_from_home), 1) as pct_under_5km
from lake.nomis_census_travel_distance
where geography_level = 'oa' and town_name = 'Thatcham'
```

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
| S3 storage | 0.006 GB, 1 object | <$0.001 |
| **Total** | | **<$0.001** |

## Known issues & caveats

- **Census 2021 was taken during lockdown** (21 March 2021): home working is overstated, and commuting (above all by train and bus, and to distant workplaces) understated against a normal year.
- Distances are straight lines, not by road.
- **For towns, use `geography_level = 'oa'`**: larger areas follow town edges only roughly.
- Always filter on `geography_level`, or everyone is counted five times.
- ONS adjusts small counts, so totals differ slightly between tables and levels.

## Interested parties

| Consumer | Contact | Notes |
|---|---|---|
| Thatcham analysis (thatchamplan.co.uk) | Dan | How far Thatcham residents travel to work |

## Status

Active.
