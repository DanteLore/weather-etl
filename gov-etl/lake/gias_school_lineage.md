# lake.gias_school_lineage — URN to school lineage

## Description

One row per URN (every URN in GIAS, plus 185 URNs that appear only in links), giving a stable `lineage_id` that stays the same when a school gets a new URN by converting to an academy, moving to another trust, or a fresh start. Joining any school table to this on `urn` and grouping by `lineage_id` keeps one school's history together across URNs.

**The rule.** A GIAS link from a predecessor URN to a successor URN carries the lineage on only when all three hold:

1. it is a plain `Predecessor`/`Successor` link (not `- merged`, `- amalgamated` or `- Split School`);
2. it is one-to-one: the predecessor has exactly one successor and the successor exactly one predecessor (counting every predecessor/successor link of any type, from both sides, de-duplicated);
3. the predecessor has closed (or is open but proposed to close).

**Mergers and splits** end the old lineages and start a new one. A merger is a URN with more than one predecessor, or any merged/amalgamated link. A split is a URN with more than one successor, or any split link, which includes a school that stays open and spins off a new one. The lineage's first and last rows record how it started and ended (`lineage_started_from`, `lineage_ended_by`) and the URNs on the other side (`predecessor_urns_outside_lineage`, `successor_urns_outside_lineage`), so a merger can still be followed by hand. For example, Thatcham Park CofE Primary (135080) starts a lineage from a merger of Dunston Park Infant (109857) and St Mary's CE Junior (109990).

Where GIAS records two URNs as each other's predecessor (13 pairs on 2026-12-04), the pair is kept one way only, from the URN that closed (the earlier, if both closed) to the other. If neither closed (2 pairs), the link is dropped. `lineage_id` is the chain's first URN.

Built by `gias_load.py` in Python from the latest snapshot in [`incoming.gias_links`](../gias.md) and `incoming.gias_establishments`.

## Classification

Public.

## Owner

Dan (data platform).

## Source & references

DfE Get Information About Schools, links and establishments. See the [incoming entry](../gias.md).

## License & usage restrictions

Open Government Licence v3.0. Attribute DfE.

## Location

- S3: `s3://dantelore.data.lake/gias_school_lineage/`
- Glue: `lake.gias_school_lineage`
- Format: Parquet, not partitioned. 52,839 URNs in 40,294 lineages; 24,331 URNs are in lineages of 2–4 URNs

## Field spec

| Field name | Type | Nullable | Key role | Description |
|---|---|---|---|---|
| urn | string | No | Key | |
| lineage_id | string | No | Join key | The lineage's first URN |
| lineage_position | int | No | | 0 for the first URN, 1 for its successor … |
| lineage_length | int | No | | URNs in the lineage |
| lineage_first_urn, lineage_latest_urn | string | No | | Ends of the chain (the latest is the current URN if the school is open) |
| predecessor_urn, successor_urn | string | Yes | | Neighbours within the lineage |
| lineage_started_from | string | Yes | | How the first URN came about, if from a link not followed: `merger`, `split`, `predecessor_still_open`. Null: no predecessor |
| lineage_ended_by | string | Yes | | How the last URN's successor link ends the lineage: `merger`, `split`, `not_closed`. Null: no successor |
| predecessor_urns_outside_lineage | array<string> | No | | On the first row: the predecessors not followed (empty elsewhere) |
| successor_urns_outside_lineage | array<string> | No | | On the last row: the successors not followed |
| in_gias | boolean | No | | False for URNs found only in links |
| snapshot | string | No | | GIAS snapshot used |

## Common queries

First preferences for one school across its URNs (Francis Baily Primary, which became an academy in 2019):

```sql
select a.admission_year, l.lineage_id, max_by(e.establishment_name, a.admission_year) as name,
       sum(a.times_put_as_1st_preference) as first_prefs
from lake.dfe_school_applications_offers a
join lake.gias_school_lineage l on l.urn = a.school_urn
join lake.gias_establishments e on e.urn = l.lineage_latest_urn
where l.lineage_id = '109831'
group by 1, 2 order by 1
```

## Source ETL / code

`github.com/dantelore/gov-etl`, `gias/gias_load.py` (`lineage_rows`), run after the SQL lake tables (also `--lake-only`). It writes Parquet straight to the lake folder rather than through Athena, because walking chains is easier in Python. It fails if the links still form a cycle after the mutual pairs are resolved.

Quality checks (results 2026-12-04):

| Check | Kind | Result |
|---|---|---|
| One row per URN; every GIAS establishment has a row | Fails the load | Pass |
| No cycles | Fails the load | Pass (after resolving 13 mutual pairs) |
| Lineages with more than one URN open at once | Reported | 1 (lineage 111968: a school open but proposed to close, and its successor already open) |
| How lineages start and end | Reported | 32,542 lineages have no links outside them; 2,409 start from a merger, 159 from a split; 4,820 end in a merger, 134 in a split |
| West Berkshire: Thatcham schools | Reported | e.g. Francis Baily Primary 109831 → 147273 (academy, 2019), Whitelands Park 109882 → 140407 (2014), Kennet School 110055 → 136647 (2011), each one lineage |

## Freshness & update cadence

Rebuilt from the latest GIAS snapshot whenever the loader runs. Built 2026-12-04.

## Running costs (estimated)

From the S3 size on 2026-12-04. Method: [gov-etl README](../README.md#running-costs).

| Item | Basis | Est. $/month |
|---|---|---|
| S3 storage | 0.001 GB, 1 object | <$0.001 |
| **Total** | | **<$0.001** |

## Known issues & caveats

- **It's a rule, not a fact.** GIAS links are administrative. The rule follows one-for-one replacements and deliberately stops at mergers and splits. An infant and junior school merging into a primary are three lineages, linked only through the outside-lineage arrays.
- **A school absorbed by another that keeps its own URN** (a `- merged` link onto an existing school) is not joined to it.
- **Rebuilt from the latest snapshot**: a lineage id can change if GIAS adds or corrects links (e.g. a newly recorded predecessor makes an older URN the chain's first). Don't store lineage ids elsewhere; join at query time.
- URNs that appear only in links (`in_gias` false) have no establishment row.

## Interested parties

| Consumer | Contact | Notes |
|---|---|---|
| Thatcham analysis (thatchamplan.co.uk) | Dan | One series per school across academy conversion, for preferences, census and inspections |

## Status

Active.
