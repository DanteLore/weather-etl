# ONS 2021 Output Area Lookups (LSOA, MSOA, ward, town)

## Description

Which LSOA, MSOA, ward, local authority, region and built-up area (town) each Census 2021 output area belongs to. England and Wales, one row per output area. It lets Census 2021 figures be grouped into towns such as Thatcham, which [ons_census_area_lookup_2011_2021](ons_census_area_lookup_2011_2021.md) can't do: that one has local authorities only. For most uses take [`lake.census_areas`](lake/census_areas.md), built from it.

## Classification

Public. Aggregated Census statistics and area codes; no personal data.

## Owner

Dan. See the gov-etl repo for the code.

## Source & references

ONS Open Geography Portal, three lookups joined on output area: "Output Area (2021) to LSOA to MSOA to LAD (December 2021) Exact Fit" (V3), "Output Area (2021) to WD to LAD to CTYUA to RGN to CTRY (2022) Best Fit" (V2) and "Output Area (2021) to BUA to LAD to Region (April 2024) Best Fit". https://geoportal.statistics.gov.uk/

## License & usage restrictions

Open Government Licence v3.0. Source: Office for National Statistics licensed under the OGL. Contains OS data © Crown copyright and database right.

## Location

- S3: `s3://dantelore.data.incoming/ons_output_area_lookup_2021/ons_output_area_lookup_2021.parquet`
- Glue: `incoming.ons_output_area_lookup_2021`
- Format: single Parquet file, 188,880 rows

## Field spec

| Field name | Type | Nullable | Key role | Description |
|---|---|---|---|---|
| oa21cd | string | No | Primary | Output area code |
| lsoa21cd, lsoa21nm | string | No |  | LSOA (exact) |
| msoa21cd, msoa21nm | string | No |  | MSOA (exact) |
| wd22cd, wd22nm | string | No |  | Ward, 2022 boundaries (best fit) |
| lad22cd, lad22nm | string | No |  | Local authority, 2022 |
| rgn22cd, rgn22nm | string | Yes |  | Region, 2022, as published |
| bua24cd, bua24nm | string | Yes |  | Built-up area, April 2024 (best fit). Null outside any built-up area. Joins to `ons_bua_boundaries_bua.bua24cd` |

## Common queries

Output areas, LSOAs and MSOAs in Thatcham:

```sql
select msoa21nm, count(distinct lsoa21cd) as lsoas, count(*) as output_areas
from incoming.ons_output_area_lookup_2021
where bua24nm = 'Thatcham'
group by 1 order by 1
```

## Source ETL / code

`github.com/dantelore/gov-etl`, `ons_output_area_lookup/ons_output_area_lookup_load.py`. Fails if any lookup doesn't have exactly 188,880 distinct output areas, or if the three don't cover the same ones.

## Freshness & update cadence

Static lookups, loaded 2026-12-22.

## Running costs (estimated)

From the S3 size on 2026-12-22. Method: [gov-etl README](README.md#running-costs).

| Item | Basis | Est. $/month |
|---|---|---|
| S3 storage | 0.003 GB, 1 object | <$0.001 |
| **Total** | | **<$0.001** |

## Known issues & caveats

- Wards and built-up areas are best fit: the whole output area goes to the one holding its population centre.
- 177,643 output areas are in one of 7,070 built-up areas; the other 11,237 are outside any.

## Interested parties

| Consumer | Contact | Notes |
|---|---|---|
| Thatcham analysis (thatchamplan.co.uk) | Dan | Grouping Census areas into towns |

## Status

Active.
