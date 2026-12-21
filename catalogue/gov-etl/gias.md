# DfE Get Information About Schools (GIAS): Establishments and Links (incoming)

## Description

The Department for Education's register of educational establishments in England (and some in Wales and overseas): every establishment GIAS holds, open and closed, with URN, LAESTAB, name, type, phase, status, open and close dates and reasons, statutory age range, capacity, gender, religious character, admissions policy, trust and sponsor, federation, address, postcode, easting/northing, UPRN and statistical geographies. The links extract records predecessor, successor, merger and split links between URNs (academy conversion, re-brokering, amalgamation and so on).

One snapshot per load, each kept, so history builds up over loads. Stored as published (every column, strings). For analysis use [`lake.gias_establishments`](lake/gias_establishments.md), [`lake.gias_links`](lake/gias_links.md) and [`lake.gias_school_lineage`](lake/gias_school_lineage.md).

## Classification

Public. Published by DfE under the OGL. The extract names head teachers; the loader leaves the head's title, first and last name out of the tables (they remain in the raw file, as published).

## Owner

Dan. See the gov-etl repo for the code.

## Source & references

GIAS downloads page: https://get-information-schools.service.gov.uk/Downloads. Files, published daily:

- `edubasealldata<yyyymmdd>.csv`, "All establishment data" (Windows-1252)
- `links_edubasealldata<yyyymmdd>.csv`, "All links data"

from `https://ea-edubase-api-prod.azurewebsites.net/edubase/downloads/public/`. The loader takes today's files, or the most recent of the last week.

## License & usage restrictions

Open Government Licence v3.0. Attribute DfE.

## Location

| Table | S3 | Format |
|---|---|---|
| (no Glue table) | `s3://dantelore.data.incoming/gias_files/snapshot=<yyyy-mm-dd>/` | The two CSVs, byte for byte |
| `incoming.gias_establishments` | `s3://dantelore.data.incoming/gias_establishments/snapshot=<yyyy-mm-dd>/` | Parquet, partitioned by `snapshot` |
| `incoming.gias_links` | `s3://dantelore.data.incoming/gias_links/snapshot=<yyyy-mm-dd>/` | Parquet, partitioned by `snapshot` |

Snapshot 2026-12-04: 52,654 establishments (27,222 open or proposed), 35,508 links.

## Field spec

`incoming.gias_establishments`: all 135 published columns but the three head-name columns, as strings, named in snake_case from the published header (`LA (code)` → `la_code`, `TypeOfEstablishment (name)` → `type_of_establishment_name`, `OpenDate` → `open_date`, `GSSLACode (name)` → `gssla_code_name`), plus `source_row` and `snapshot`. Dates are `dd-mm-yyyy` as published.

`incoming.gias_links`:

| Field name | Type | Description |
|---|---|---|
| urn | string | The establishment the link is recorded on |
| link_urn, link_name | string | The other establishment |
| link_type | string | As published: `Predecessor`, `Successor`, `Predecessor - merged`, `Successor - amalgamated`, `Predecessor - Split School`, `Sixth Form Centre Link`, `Result of Amalgamation`, `Other` … |
| link_established_date | string | `dd-mm-yyyy`; blank for about a quarter of links |
| source_row, snapshot | int, string | |

## Common queries

How many establishments each snapshot has, by status:

```sql
select snapshot, establishment_status_name, count(*) as urns
from incoming.gias_establishments
group by 1, 2 order by 1, 2
```

## Source ETL / code

`github.com/dantelore/gov-etl`, `gias/gias_load.py`. Before uploading it fails if the extract's header differs from the expected 135 columns (so the Glue table is updated deliberately), on a malformed or repeated URN, a malformed date, a non-numeric easting, northing, capacity, pupil count or age, a ragged row, or a malformed link. Reloading a snapshot replaces it. The same script rebuilds the lake tables (and the lineage) from the latest snapshot and runs the checks.

```bash
python gias/gias_load.py
python gias/gias_load.py --lake-only
```

## Freshness & update cadence

GIAS updates daily. The loader takes one snapshot per run (run it when a fresh register is wanted; the downstream loaders join to the latest). Loaded 2026-12-04.

## Running costs (estimated)

From the S3 size on 2026-12-04. Method: [gov-etl README](README.md#running-costs).

| Item | Basis | Est. $/month |
|---|---|---|
| S3 storage | 0.076 GB per snapshot (CSVs 0.067, Parquet 0.008), 4 objects | $0.002 |
| **Total** | Grows by about $0.002 a month for each snapshot kept | **$0.002** |

## Known issues & caveats

- **Capacity is self-reported** by schools/LAs and can be years out of date; it is not the SCAP net capacity ([`dfe_school_capacity`](dfe_school_capacity.md)).
- **Pupil numbers** (`NumberOfPupils` etc.) are from the January census named in `census_date`, not the snapshot date.
- **Open dates are missing for most older schools** (31,524 of 52,654 URNs; `01-01-1900` is GIAS's placeholder for unknown).
- **A new URN on academy conversion**, re-brokering and fresh start: follow the links (or the lineage table) to keep one school's history together.
- **Links are recorded from both sides** and occasionally disagree: 13 pairs of URNs are each recorded as the other's predecessor (see the lineage entry).
- Geography columns (ward, LSOA, constituency) follow the boundaries GIAS currently uses, not those at the time of opening.

## Interested parties

| Consumer | Contact | Notes |
|---|---|---|
| Thatcham analysis (thatchamplan.co.uk) | Dan | Stable school identity across academy conversion; school locations for distances to small areas |

## Status

Active.
