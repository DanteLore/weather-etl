# lake.nomis_census_industry — Census 2021 industry by ward

## Description

Usual residents aged 16+ in employment by industry (SIC 2007 section), one row per ward in England and Wales, with the ward's local authority and town.

**Occupation or industry of people who both live and work in an area: not in the open data.** ODWP01EW, the source of [`lake.nomis_census_commute_flows`](nomis_census_commute_flows.md), has no occupation or industry, and none of the eight open workplace flow tables does. ONS did produce them, MSOA to MSOA: ODWP05EW (by occupation) and ODWP06EW (by industry). They are **safeguarded**: available only to registered UK Data Service users under its End User Licence, so they can't be loaded here as Public data. The nearest open table is ODWP09EW, flows by approximated social grade (MSOA), which isn't loaded. Multiplying an area's occupation shares by its live-and-work count isn't a substitute: it assumes people who work locally have the same mix of jobs as those who commute. Source: ONS [origin-destination dataset specification](https://www.ons.gov.uk/census/aboutcensus/censusproducts/origindestinationflowdata), checked 2026-12-22.

## Classification

Public. Aggregated Census statistics and area codes; no personal data.

## Owner

Dan. See the gov-etl repo for the code.

## Source & references

ONS Census 2021, TS060, via Nomis (NM_2077_1). See [`incoming.nomis_census_industry`](../nomis_census_industry.md). Authority and town from [`lake.census_areas`](census_areas.md).

## License & usage restrictions

Open Government Licence v3.0. Attribute ONS / Nomis.

## Location

- S3: `s3://dantelore.data.lake/nomis_census_industry/`
- Glue: `lake.nomis_census_industry`
- Format: Parquet, not partitioned. 7,638 rows, one per ward

## Field spec

| Field name | Type | Nullable | Key role | Description |
|---|---|---|---|---|
| area_code | string | No | Key | Ward code (2022 boundaries) |
| area_name | string | No |  | Ward name |
| la_code, la_name | string | No |  | Local authority (2022) |
| region_name | string | No |  | English region, or `Wales` |
| town_code, town_name | string | Yes |  | Town (2024 built-up area) where most residents live. Null where most live outside any |
| town_share | double | Yes |  | Share (0 to 1) of residents aged 16+ who live in that town |
| total | int | No |  | Total residents aged 16+ in employment |
| agriculture_forestry_fishing | int | No |  | SIC section A |
| mining_quarrying | int | No |  | SIC section B |
| manufacturing | int | No |  | SIC section C |
| electricity_gas_steam | int | No |  | SIC section D |
| water_sewerage_waste | int | No |  | SIC section E |
| construction | int | No |  | SIC section F |
| wholesale_retail | int | No |  | SIC section G |
| transport_storage | int | No |  | SIC section H |
| accommodation_food | int | No |  | SIC section I |
| information_communication | int | No |  | SIC section J |
| financial_insurance | int | No |  | SIC section K |
| real_estate | int | No |  | SIC section L |
| professional_scientific | int | No |  | SIC section M |
| administrative_support | int | No |  | SIC section N |
| public_administration_defence | int | No |  | SIC section O |
| education | int | No |  | SIC section P |
| health_social_work | int | No |  | SIC section Q |
| other | int | No |  | SIC sections R, S, T, U combined |
| geography_level | string | No |  | Always `ward` |

## Common queries

Largest industries of Thatcham residents:

```sql
select sum(total) as in_employment, sum(manufacturing) as manufacturing, sum(wholesale_retail) as wholesale_retail,
       sum(health_social_work) as health_social_work, sum(education) as education
from lake.nomis_census_industry
where town_name = 'Thatcham'
```

## Source ETL / code

`github.com/dantelore/gov-etl`, `nomis_census_lake/lake_topic.sql`, run by `nomis_census_lake/nomis_census_lake_load.py`: deletes each table's lake folder, rebuilds it with an Athena `INSERT`, then runs the checks (`--checks-only` to run just those). It reads the `incoming` Census tables and both ONS lookups. `lake_topic.sql` is a template shared by the five topic tables.

Quality checks, run after every build (results 2026-12-22):

| Check | Kind | Result |
|---|---|---|
| Rows, and the sum of every count column, equal incoming | Fails the build | Equal |
| One row per area, all with a local authority | Fails the build | Pass |
| Categories add up to the total | Reported | Exactly, every area |

## Freshness & update cadence

Census 2021 snapshot, built 2026-12-22. Static: rebuild only if an incoming table or the SQL changes. The next census is expected in 2031.

## Running costs (estimated)

From the S3 size on 2026-12-22. Method: [gov-etl README](../README.md#running-costs).

| Item | Basis | Est. $/month |
|---|---|---|
| S3 storage | <0.001 GB, 1 object | <$0.001 |
| **Total** | | **<$0.001** |

## Known issues & caveats

- **Counts people where they live, not where they work.**
- **By ward only, so town totals are approximate.** Thatcham's four wards also take in a little countryside: 92% of the residents of Thatcham Colthrop & Crookham live in the town, and all of the other three wards' residents do.
- ONS adjusts small counts, so totals differ slightly between tables and levels.

## Interested parties

| Consumer | Contact | Notes |
|---|---|---|
| Thatcham analysis (thatchamplan.co.uk) | Dan | Industries Thatcham residents work in |

## Status

Active.
