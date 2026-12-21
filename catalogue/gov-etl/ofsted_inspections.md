# Ofsted State-Funded School Inspections, Management Information (incoming)

## Description

Ofsted's published management information on inspections of state-funded schools in England, every file needed to cover every inspection since September 2005:

- section 5 inspections 2005/06–2014/15;
- every inspection 2015/16–2018/19;
- each monthly "all inspections, year to date" file since 2019/20 (graded, ungraded/section 8, monitoring, and the report-card inspections from November 2025);
- the latest monthly "latest inspections" file, which gives each open school's latest inspections, including those of a predecessor URN.

Each file's fields are kept as published, long (one row per inspection, or per school for the latest file, and published field). Field names and grading schemes change over the years; nothing is mapped between them here. For analysis use [`lake.ofsted_inspections`](lake/ofsted_inspections.md).

## Classification

Public. Official statistics / management information; no personal data.

## Owner

Dan. See the gov-etl repo for the code.

## Source & references

gov.uk "State-funded school inspections and outcomes: management information": https://www.gov.uk/government/statistical-data-sets/monthly-management-information-ofsteds-school-inspections-outcomes (attachments listed through the gov.uk content API).

| Source (partition) | File | Covers |
|---|---|---|
| `mi-2005-2015` | "Management information - schools - 1 September 2005 to 31 August 2015" (xlsx, sheet "2005-2015 Inspections"; published December 2015) | Section 5 inspections, Sep 2005–Aug 2015 (66,844) |
| `mi-2015-2019` | "Management information - schools - 1 September 2015 to 31 August 2019" (csv) | All inspections, 2015/16–2018/19 (23,109) |
| `ytd-<yyyy-mm-dd>` | "Management information - state-funded schools - all inspections - year to date published by <date>" (csv), every month from November 2019 to November 2026 (82 files) | Inspections published in the academic year to that date. The January to October 2026 files hold the report-card inspections from November 2025 on; the November 2026 file restarts with inspections from September 2026 |
| `latest-<yyyy-mm-dd>` | "… latest inspections as at <date>" (csv), the latest month at each load (October and November 2026 so far) | Each open school's latest full, latest graded (OEIF) and latest ungraded inspection, with the URN at the time |

The official statistics "State-funded schools inspections and outcomes as at …" are drawn from the same data. The monthly files before October 2019 aren't loaded; the 2015–2019 file covers them.

## License & usage restrictions

Open Government Licence v3.0. Source: Ofsted.

## Location

On 2026-12-21: 86 files, 20,986,791 values, 123,556 distinct inspections.

| Table | S3 | Format |
|---|---|---|
| (no Glue table) | `s3://dantelore.data.incoming/ofsted_inspections_files/source=<source>/<file>` | Source files, byte for byte |
| `incoming.ofsted_inspections_values` | `s3://dantelore.data.incoming/ofsted_inspections_values/source=<source>/` | Parquet, long, partitioned by `source` |

## Field spec

| Field name | Type | Description |
|---|---|---|
| source_kind | string | `historic`, `year_to_date`, `latest` |
| published_by | string | The file's "published by" / "as at" date (`yyyy-mm-dd`); December 2015 and January 2020 for the two historic files |
| source_file, sheet, source_row | string, string, int | Where the row came from |
| urn | string | URN of the school inspected (latest file: the current school) |
| inspection_number | string | Ofsted inspection number (latest file: the latest full inspection's, null if none) |
| field | string | The published column name, verbatim (e.g. `Overall effectiveness`, `Quality of education`, `Inclusion`, `Outcomes for ungraded and monitoring inspections`, `URN at time of previous inspection`) |
| value | string | As published, stripped. The xlsx's whole-number floats are written as integers and its dates as `yyyy-mm-dd`; blank cells are left out; `NULL` is kept as text |
| source | string | Partition key |

## Common queries

Which fields each kind of file publishes:

```sql
select source, count(distinct field) as fields, count(distinct inspection_number) as inspections
from incoming.ofsted_inspections_values
group by 1 order by 1
```

## Source ETL / code

`github.com/dantelore/gov-etl`, `ofsted_inspections/ofsted_inspections_load.py`. Before uploading it fails on a repeated column name, a missing inspection number column, a malformed URN or inspection number, an inspection repeated within a file, or a row longer than its header. Reloading a source replaces it. The same script rebuilds the lake table and runs the checks.

```bash
python ofsted_inspections/ofsted_inspections_load.py
python ofsted_inspections/ofsted_inspections_load.py --lake-only
```

## Freshness & update cadence

Monthly: Ofsted publishes each month's files early the following month or so. Rerunning the loader picks up new monthly files and the newest latest-inspections file (earlier latest-inspections partitions stay: the lake uses them all for inspections found nowhere else, and only the newest for successor URNs). Loaded 2026-12-21, files to 30 November 2026.

## Running costs (estimated)

From the S3 size on 2026-12-21. Method: [gov-etl README](README.md#running-costs).

| Item | Basis | Est. $/month |
|---|---|---|
| S3 storage | 0.279 GB (source files 0.220, Parquet 0.059), 172 objects | $0.006 |
| **Total** | | **$0.006** |

## Known issues & caveats

- **Grading schemes change** and the published fields with them:
  - 2005–2015: overall effectiveness 1–4 and many sub-judgements. "3" meant *satisfactory* until August 2012 and *requires improvement* after. Category of concern includes notice to improve (NTI) before September 2012.
  - Common Inspection Framework, September 2015.
  - Education Inspection Framework, September 2019: quality of education, behaviour and attitudes, personal development, leadership and management.
  - From September 2024, no overall effectiveness grade.
  - From November 2025, report cards: safeguarding met/not met, plus grades from *exceptional* to *urgent improvement* for inclusion, curriculum and teaching, achievement, attendance and behaviour, personal development and well-being, early years, post-16, and leadership and governance.

  Keep each scheme's fields separate.
- **Codes**: `9` = no judgement, `8` = does not apply (2005–2015), `NULL` / blank = not applicable. In the report-card files a few cells hold `09/01/1900`, which is the code 9 formatted as a date; it is kept as published here and put back to `9` in the lake.
- **The 2005–2015 file has section 5 inspections only** (no section 8 monitoring visits). It describes schools as at the inspection, but their open/closed status as at November 2015.
- **Year-to-date files are by publication date**, so an inspection in July can appear first in the next academic year's file. Monthly files repeat inspections; the lake de-duplicates.
- **Late reports can miss the year-to-date files.** The November 2026 file restarted with inspections from September 2026, so ten inspections from June and July 2026 with reports published in November are only in the latest-inspections file.
- **Autumn 2025.** 60 inspections under the old framework (10 September to 22 October 2025) are in the October–December 2025 year-to-date files. The report-card files start with inspections from 11 November 2025.
- **COVID**: routine inspection was suspended in March 2020. Inspections in 2020/21 are mostly monitoring visits; routine graded inspections show again from September 2021.

## Interested parties

| Consumer | Contact | Notes |
|---|---|---|
| Thatcham analysis (thatchamplan.co.uk) | Dan | Inspection dates and outcomes, to line up against changes in preferences |

## Status

Active.
