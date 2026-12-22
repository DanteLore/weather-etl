# lake.nomis_census_commute_flows — Census 2021 home to workplace flows

## Description

How many residents of each area work in each other area (Census 2021, ODWP01EW), one row per home area, workplace area and place-of-work category. Both ends have a name, local authority and town, and flags mark people who live and work in the same area, town or local authority. Three levels: output area, MSOA and local authority. England and Wales residents; workplaces anywhere in the UK, offshore or abroad.

**Occupation or industry of people who both live and work in an area: not in the open data.** ODWP01EW, the source of [`lake.nomis_census_commute_flows`](nomis_census_commute_flows.md), has no occupation or industry, and none of the eight open workplace flow tables does. ONS did produce them, MSOA to MSOA: ODWP05EW (by occupation) and ODWP06EW (by industry). They are **safeguarded**: available only to registered UK Data Service users under its End User Licence, so they can't be loaded here as Public data. The nearest open table is ODWP09EW, flows by approximated social grade (MSOA), which isn't loaded. Multiplying an area's occupation shares by its live-and-work count isn't a substitute: it assumes people who work locally have the same mix of jobs as those who commute. Source: ONS [origin-destination dataset specification](https://www.ons.gov.uk/census/aboutcensus/censusproducts/origindestinationflowdata), checked 2026-12-22.

## Classification

Public. Aggregated Census statistics and area codes; no personal data.

## Owner

Dan. See the gov-etl repo for the code.

## Source & references

ONS Census 2021 origin-destination data, table ODWP01EW, via Nomis: see [`incoming.nomis_census_commute_flows`](../nomis_census_commute_flows.md). Names, authorities and towns from [`lake.census_areas`](census_areas.md).

## License & usage restrictions

Open Government Licence v3.0. Attribute ONS / Nomis.

## Location

- S3: `s3://dantelore.data.lake/nomis_census_commute_flows/`
- Glue: `lake.nomis_census_commute_flows`
- Format: Parquet, partitioned by `geography_level`. 10,741,185 rows `oa`, 1,856,456 `msoa`, 74,721 `ltla`

## Field spec

| Field name | Type | Nullable | Key role | Description |
|---|---|---|---|---|
| home_code, home_name | string | No | Key | Area of residence. Output areas are named by their code |
| home_la_code, home_la_name | string | No |  | Its local authority (2022) |
| home_town_code, home_town_name | string | Yes |  | Its town (2024 built-up area). Null outside any town and at `ltla` level |
| workplace_code, workplace_name | string | No | Key | Workplace area. `-8` not in employment, `888888888` offshore, `999999999` outside the UK |
| workplace_la_code, workplace_la_name | string | Yes |  | Null outside England and Wales; at `ltla` level see `workplace_name` |
| workplace_town_code, workplace_town_name | string | Yes |  |  |
| workplace_country | string | Yes |  | `England`, `Wales`, `Scotland`, `Northern Ireland`, `Offshore`, `Outside the UK`. Null if not in employment |
| place_of_work | string | No | Key | `workplace`, `home_or_no_fixed_place`, `offshore_or_abroad`, `not_in_employment` |
| in_employment | boolean | No |  | False for `not_in_employment` |
| works_at_workplace | boolean | No |  | True for `workplace`: leaves out home workers and people with no fixed place |
| same_area | boolean | No |  | Lives and works in the same area at this level |
| same_town | boolean | Yes |  | Lives and works in the same town. Null at `ltla` level |
| same_local_authority | boolean | No |  |  |
| people | int | No |  | Usual residents aged 16+ |
| geography_level | string | No | Partition key | `oa`, `msoa` or `ltla` |

## Common queries

Who lives and works in Thatcham:

```sql
select sum(people) as in_employment,
       sum(if(same_town, people)) as live_and_work,
       sum(if(same_town and works_at_workplace, people)) as at_a_workplace
from lake.nomis_census_commute_flows
where geography_level = 'oa' and home_town_name = 'Thatcham' and in_employment
```

Of 13,702 residents in employment, 8,215 live and work in Thatcham, but only 1,550 of them at a workplace; the rest work from home or have no fixed place.

Which towns Thatcham residents travel to:

```sql
select workplace_town_name, sum(people) as people
from lake.nomis_census_commute_flows
where geography_level = 'oa' and home_town_name = 'Thatcham' and works_at_workplace
group by 1 order by 2 desc limit 10
```

Newbury 2,055, Thatcham 1,550, outside any town 832, Reading 582.

Live and work in the same local authority:

```sql
select home_name, sum(people) as people
from lake.nomis_census_commute_flows
where geography_level = 'ltla' and same_area and works_at_workplace
group by 1 order by 2 desc
```

## Source ETL / code

`github.com/dantelore/gov-etl`, `nomis_census_lake/lake_nomis_census_commute_flows.sql`, run by `nomis_census_lake/nomis_census_lake_load.py`: deletes each table's lake folder, rebuilds it with an Athena `INSERT`, then runs the checks (`--checks-only` to run just those). It reads the `incoming` Census tables and both ONS lookups.

Quality checks, run after every build (results 2026-12-22):

| Check | Kind | Result |
|---|---|---|
| Rows and people per level equal incoming | Fails the build | Equal at all three levels |
| One row per home, workplace and place of work | Fails the build | 0 duplicates |
| Every home, and every workplace in England and Wales, has a local authority; no null flags | Fails the build | Pass |
| Residents in employment per area vs [`lake.nomis_census_travel_method`](nomis_census_travel_method.md) | Reported | Largest difference 24 (output area), 46 (MSOA), 24 (local authority) |

## Freshness & update cadence

Census 2021 snapshot, built 2026-12-22. Static: rebuild only if an incoming table or the SQL changes. The next census is expected in 2031.

## Running costs (estimated)

From the S3 size on 2026-12-22. Method: [gov-etl README](../README.md#running-costs).

| Item | Basis | Est. $/month |
|---|---|---|
| S3 storage | 0.143 GB (output areas 0.130), 3 objects | $0.003 |
| **Total** | | **$0.003** |

## Known issues & caveats

- **The same-area flags include people who work at or from home or have no fixed place**, because ONS publishes them as a flow to their own area. Add `works_at_workplace` to count only people who go to a workplace.
- **Census 2021 was taken during lockdown** (21 March 2021): home working is overstated, and commuting (above all by train and bus, and to distant workplaces) understated against a normal year.
- **A town is the ONS 2024 built-up area**, not a parish or ward. At output area level it is exact as ONS assigns it. For larger areas it is where most residents live, and `town_share` says how many.
- **For towns, use `geography_level = 'oa'`.** MSOAs follow town edges only roughly: at MSOA level Thatcham has 12,091 residents in employment and 864 working at a workplace in the town, against 13,702 and 1,550 from output areas.
- Always filter on `geography_level`, or everyone is counted three times.
- ONS perturbs small counts, so a single output area flow means little; add them up. Totals differ slightly between levels for the same reason.
- No people from Scotland or Northern Ireland as residents, so inflows to border areas are understated.

## Interested parties

| Consumer | Contact | Notes |
|---|---|---|
| Thatcham analysis (thatchamplan.co.uk) | Dan | Where Thatcham residents work, and who lives and works in the town |

## Status

Active.
