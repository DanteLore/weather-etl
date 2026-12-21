# lake.gias_links — Links between URNs (GIAS)

## Description

GIAS's links between establishments, from the latest snapshot: one row per link as published. A link is usually recorded twice, once on each URN (`Successor` on the old school, `Predecessor` on the new). Typed, with the side the linked URN is on (`link_direction`) and a grouping of the published link types (`link_kind`).

Built from [`incoming.gias_links`](../gias.md). [`lake.gias_school_lineage`](gias_school_lineage.md) is derived from it.

## Classification

Public.

## Owner

Dan (data platform).

## Source & references

DfE Get Information About Schools, all links data. See the [incoming entry](../gias.md).

## License & usage restrictions

Open Government Licence v3.0. Attribute DfE.

## Location

- S3: `s3://dantelore.data.lake/gias_links/`
- Glue: `lake.gias_links`
- Format: Parquet, not partitioned. 35,508 rows (snapshot 2026-12-04)

## Field spec

| Field name | Type | Nullable | Key role | Description |
|---|---|---|---|---|
| urn | string | No | Key | The URN the link is recorded on |
| link_urn | string | No | Key | The linked URN |
| link_name | string | Yes | | Name of the linked establishment |
| link_type | string | No | Key | As published |
| link_direction | string | No | | `predecessor` (link_urn came before urn), `successor` (link_urn came after), `other` |
| link_kind | string | No | | `plain` (`Predecessor`/`Successor`), `merger` (merged, amalgamated, `Result of Amalgamation`, `Merged - …`), `split` (`… - Split School`), `other` (sixth form centre links, `Expansion`, `Closure`, `Other`) |
| link_established_date | date | Yes | | Null for about a quarter of links |
| snapshot | string | No | | |

On 2026-12-04: 34,215 plain, 969 merger, 107 split and 217 other links.

## Common queries

A school's predecessors and successors:

```sql
select urn, link_urn, link_name, link_type, link_established_date
from lake.gias_links
where urn in ('147273', '109831')
order by link_established_date
```

## Source ETL / code

`github.com/dantelore/gov-etl`, `gias/lake_gias_links.sql`, run by `gias_load.py`. Check: lake rows = the latest incoming snapshot (35,508 = 35,508 on 2026-12-04).

## Freshness & update cadence

Rebuilt from the latest snapshot whenever the loader runs. Built 2026-12-04.

## Running costs (estimated)

From the S3 size on 2026-12-04. Method: [gov-etl README](../README.md#running-costs).

| Item | Basis | Est. $/month |
|---|---|---|
| S3 storage | 0.001 GB, 1 object | <$0.001 |
| **Total** | | **<$0.001** |

## Known issues & caveats

- **Both sides, not always consistent.** Most links appear once from each URN, but some only once, and 13 pairs of URNs are each recorded as the other's predecessor.
- Link types are free-ish text that has changed over time; `link_kind` groups them, `link_type` is as published.

## Interested parties

| Consumer | Contact | Notes |
|---|---|---|
| Thatcham analysis (thatchamplan.co.uk) | Dan | Following schools through conversions and mergers |

## Status

Active.
