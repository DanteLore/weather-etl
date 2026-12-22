# lake.census_areas — Census 2021 areas with their town and local authority

## Description

One row per Census 2021 area in England and Wales, at five levels (output area, LSOA, MSOA, 2022 ward, 2022 local authority), with its local authority, region and town. The `lake.nomis_census_*` tables take these columns from here. Use it to list the areas that make up a town, or to add town names to other data keyed on Census codes.

## Classification

Public. Aggregated Census statistics and area codes; no personal data.

## Owner

Dan. See the gov-etl repo for the code.

## Source & references

Built from [`incoming.ons_output_area_lookup_2021`](../ons_output_area_lookup_2021.md) (parents, wards, towns), [`incoming.ons_census_area_lookup_2011_2021`](../ons_census_area_lookup_2011_2021.md) (local authority) and the residents in [`incoming.nomis_census_commute_flows`](../nomis_census_commute_flows.md).

## License & usage restrictions

Open Government Licence v3.0. Source: Office for National Statistics licensed under the OGL. Contains OS data © Crown copyright and database right.

## Location

- S3: `s3://dantelore.data.lake/census_areas/`
- Glue: `lake.census_areas`
- Format: Parquet, not partitioned. 239,785 rows: 188,880 `oa`, 35,672 `lsoa`, 7,264 `msoa`, 7,638 `ward`, 331 `ltla`

## Field spec

| Field name | Type | Nullable | Key role | Description |
|---|---|---|---|---|
| area_code | string | No | Key (with geography_level) | ONS code |
| area_name | string | No |  | Output areas are named by their code |
| la_code, la_name | string | No |  | Local authority, 2022 |
| region_name | string | No |  | English region, or `Wales` |
| town_code, town_name | string | Yes |  | Built-up area (2024) where most residents aged 16+ live. Null if more live outside any built-up area than in the largest one, and for local authorities |
| town_share | double | Yes |  | Share (0 to 1) of the area's residents aged 16+ who live in that town; 1 for output areas |
| lsoa_code | string | Yes |  | Parent LSOA (`oa` and `lsoa` rows) |
| msoa_code | string | Yes |  | Parent MSOA (`oa`, `lsoa` and `msoa` rows) |
| output_areas | int | No |  | Number of output areas |
| residents_16_plus | int | No |  | Usual residents aged 16+ |
| geography_level | string | No | Key | `oa`, `lsoa`, `msoa`, `ward` or `ltla` |

## Common queries

Areas in Thatcham at each level:

```sql
select geography_level, count(*) as areas, sum(residents_16_plus) as residents, min(town_share) as lowest_share
from lake.census_areas
where town_name = 'Thatcham'
group by 1
```

79 output areas (20,559 residents aged 16+, the exact figure), 15 LSOAs, 3 MSOAs (West Berkshire 014, 016 and 017) and 4 wards.

## Source ETL / code

`github.com/dantelore/gov-etl`, `nomis_census_lake/lake_census_areas.sql`, run by `nomis_census_lake/nomis_census_lake_load.py`: deletes each table's lake folder, rebuilds it with an Athena `INSERT`, then runs the checks (`--checks-only` to run just those). It reads the `incoming` Census tables and both ONS lookups.

Quality checks, run after every build (results 2026-12-22):

| Check | Kind | Result |
|---|---|---|
| Expected number of areas per level, no duplicates, all with a local authority | Fails the build | Pass |
| No MSOA in two local authorities; both ONS lookups give each output area the same authority | Fails the build | 0 differences |
| Residents per level | Reported | 48,566,951 at every level |

## Freshness & update cadence

Census 2021 snapshot, built 2026-12-22. Static: rebuild only if an incoming table or the SQL changes. The next census is expected in 2031.

## Running costs (estimated)

From the S3 size on 2026-12-22. Method: [gov-etl README](../README.md#running-costs).

| Item | Basis | Est. $/month |
|---|---|---|
| S3 storage | 0.006 GB, 4 objects | <$0.001 |
| **Total** | | **<$0.001** |

## Known issues & caveats

- **A town is the ONS 2024 built-up area**, not a parish or ward. At output area level it is exact as ONS assigns it. For larger areas it is where most residents live, and `town_share` says how many.
- **Use output areas for town totals where you can.** At MSOA level Thatcham loses the 2,069 residents who live in West Berkshire 011, a mostly rural MSOA of 8,353.
- `town_share` is below 0.5 for 668 LSOAs, 617 MSOAs and 605 wards: several small places share the area.
- Always filter on `geography_level`.

## Interested parties

| Consumer | Contact | Notes |
|---|---|---|
| Thatcham analysis (thatchamplan.co.uk) | Dan | Which areas make up Thatcham |

## Status

Active.
