# lake.ofsted_inspections — Ofsted inspections of state-funded schools, one row per inspection

## Description

Every published Ofsted inspection of a state-funded school in England from September 2005 to the latest monthly file (123,556 inspections, published to November 2026), one row per inspection number. Each row has:

- the school as at the inspection;
- the inspection's type and dates;
- the grading scheme it was made under;
- overall effectiveness where Ofsted gave one (to August 2024), category of concern, and the outcome of ungraded / monitoring inspections;
- every judgement as published, in a map keyed by Ofsted's own field names;
- the previous inspection, including its URN when that was a predecessor school;
- `lineage_id`, to follow a school across URNs.

Judgements are **not** mapped onto one scale across schemes.

Built from [`incoming.ofsted_inspections_values`](../ofsted_inspections.md). An inspection in several monthly files is taken from the latest file. An inspection in none of them is taken from a "latest inspections" file, which holds each open school's latest full inspection (`source` starts `latest-`).

## Classification

Public.

## Owner

Dan (data platform).

## Source & references

Ofsted, "State-funded school inspections and outcomes: management information". See the [incoming entry](../ofsted_inspections.md).

## License & usage restrictions

Open Government Licence v3.0. Source: Ofsted.

## Location

- S3: `s3://dantelore.data.lake/ofsted_inspections/`
- Glue: `lake.ofsted_inspections`
- Format: Parquet, not partitioned. 123,556 rows

## Field spec

| Field name | Type | Nullable | Key role | Description |
|---|---|---|---|---|
| inspection_number | string | No | Key | Ofsted inspection number |
| urn | string | No | Join key | URN of the school inspected, at the time |
| laestab, school_name, ofsted_phase, type_of_education, local_authority, postcode | string | Yes | | The school as published with the inspection |
| inspection_type, inspection_type_grouping, event_type_grouping | string | Yes | | As published (e.g. `S5 Inspection`, `Section 8 (did not convert)`, `Schools - S5`). Groupings from 2015 only |
| inspection_start_date, inspection_end_date | date | Start: No | | End date not published in some years |
| publication_date | date | No | | Report published (2005–2015: first published) |
| latest_publication_date | date | Yes | | 2005–2015: latest republication |
| academic_year | string | No | | From the start date (September–August) |
| grading_scheme | string | No | | `s5_2005` (Sep 2005–Aug 2009), `s5_2009` (Sep 2009–Dec 2011), `s5_2012` (Jan 2012–Aug 2015), `cif_2015`, `eif_2019`, `eif_2024_no_overall_grade` (Sep 2024–Oct 2025), `report_card_2025` (from 11 Nov 2025). Taken from the fields the inspection was published with, and the start date |
| overall_effectiveness | int | Yes | | 1 outstanding, 2 good, 3 requires improvement (satisfactory before Sep 2012), 4 inadequate. Null when not graded (ungraded/monitoring inspections, and all inspections from Sep 2024) |
| overall_effectiveness_published | string | Yes | | As published (`9` = no judgement) |
| category_of_concern | string | Yes | | `SM` special measures, `SWK` serious weaknesses, `NTI` notice to improve (to 2012), `RSI` (report cards) |
| ungraded_outcome | string | Yes | | The published outcome of an ungraded / section 8 / monitoring inspection (`School remains Good`, `Standards maintained`, `Taking effective action …`) |
| converted_to_graded | string | Yes | | Whether an ungraded inspection converted to a graded one (`Yes`/`No`), where published |
| judgements | map<string,string> | No | | Every judgement field the inspection was published with, by Ofsted's field name: e.g. `Quality of education` (2019–2025), `Quality of teaching, learning and assessment` (2015–2019), `Inclusion`, `Achievement`, `Safeguarding standards` (report cards). Values as published: `1`–`4`, `9` no judgement, `8` does not apply, `Yes`/`No`, `Met`/`Not met`, report-card words (`Exceptional`, `Strong standard`, `Expected standard`, `Needs attention`, `Urgent improvement`, `Not reviewed`). `NULL` left out |
| school_context | map<string,string> | No | | School details published with the inspection (trust, sponsor, IDACI quintile, pupils, religious character, open date …) |
| previous_inspection_number, previous_inspection_urn | string | Yes | | The school's previous inspection, and the URN it was under (2015 on: a predecessor's URN where the previous inspection was of a predecessor) |
| previous_inspection_relates_to_current_school | string | Yes | | `Yes`/`No` as published |
| previous_judgements | map<string,string> | No | | The previous inspection's judgements as published with this one |
| predecessor_urn_published | string | Yes | | 2005–2015 file: predecessor URN of a converter academy |
| lineage_id | string | Yes | Join key | From `lake.gias_school_lineage` |
| latest_file_current_urns | array<string> | No | | From the latest "latest inspections" file: current URNs whose latest inspection this is although it was of another (predecessor) URN |
| source, source_file, published_by | string | No | | The file the row was taken from |

## Common queries

Inspections of one school across its URNs (Francis Baily Primary: 109831, academy 147273 from 2019):

```sql
select i.inspection_start_date, i.urn, i.grading_scheme, i.inspection_type_grouping, i.overall_effectiveness,
       i.ungraded_outcome, i.judgements
from lake.ofsted_inspections i
where i.lineage_id = '109831'
order by 1
```

Report-card grades for West Berkshire schools:

```sql
select school_name, inspection_start_date, judgements['Achievement'] as achievement, judgements['Inclusion'] as inclusion,
       judgements['Safeguarding standards'] as safeguarding
from lake.ofsted_inspections
where grading_scheme = 'report_card_2025' and laestab like '869%'
order by 2
```

## Source ETL / code

`github.com/dantelore/gov-etl`, `ofsted_inspections/lake_ofsted_inspections.sql`, run by `ofsted_inspections_load.py` (also `--lake-only`): deletes the lake folder and rebuilds with an Athena `INSERT`, then runs the checks. It joins `lake.gias_school_lineage`, so load GIAS first.

Quality checks (results 2026-12-21):

| Check | Kind | Result |
|---|---|---|
| URNs and inspection numbers well formed; no inspection repeated within a file | Fails the load (source files) | Pass, 86 files |
| One row per inspection number | Fails the load | 0 duplicates |
| Lake inspections = distinct inspection numbers in incoming | Fails the load | 123,556 = 123,556 |
| Inspections found only in a "latest inspections" file | Reported | 10 (June–July 2026, published November 2026) |
| Every inspection has a start date; overall grades within 1–4 | Fails the load | Pass |
| Publication date before start date | Reported | 1 (inspection 280637, 2006, as published) |
| Inspection URN in GIAS | Reported | All 123,556 found |
| Inspection start within the URN's GIAS open period | Reported | 33 before the open date, 18 after the close date (mostly academies inspected under their old URN a few months after GIAS closed it, e.g. on moving trust); 86,056 can't be checked because GIAS has no open date |
| Inspections per year and scheme | Reported | 5,000–8,300 a year 2005/06–2018/19; 3,247 in 2019/20 (to March 2020), 1,032 in 2020/21 (monitoring), 4,640–7,271 since; 2025/26: 60 under the old framework and 3,346 report cards; 2026/27: 1,148 report cards published to November 2026 |
| Inspections attributed in the latest file to a successor URN | Reported | 1,713 inspections, 1,683 current schools |
| West Berkshire (869) | Reported | 15–34 inspections a year (1 in 2020/21); Thatcham schools' recent inspections listed, e.g. Francis Baily Primary: graded 3 (Nov 2023), report card (May 2026) |

## Freshness & update cadence

Rebuilt by the loader after each monthly file. Built 2026-12-21, inspections published to 30 November 2026.

## Running costs (estimated)

From the S3 size on 2026-12-21. Method: [gov-etl README](../README.md#running-costs). Each rebuild scans about 0.06 GB.

| Item | Basis | Est. $/month |
|---|---|---|
| S3 storage | 0.014 GB, 3 objects | <$0.001 |
| **Total** | | **<$0.001** |

## Known issues & caveats

- **Grading schemes changed:**
  - **2005–2015:** grades 1–4, with "3" meaning *satisfactory* until August 2012 and *requires improvement* after.
  - **2015 Common Inspection Framework:** short (section 8) inspections of good schools were not graded.
  - **2019 Education Inspection Framework:** new judgement headings.
  - **September 2024:** overall effectiveness grades dropped; the sub-judgements stayed.
  - **November 2025 report cards:** a different set of areas and a five-point word scale, plus safeguarding met/not met.

  Compare within a `grading_scheme`, and read `judgements` by the scheme's own field names.
- **Converted academies are often "new" to Ofsted.** An academy gets a new URN and is usually not inspected for some years after conversion; its first inspection under the new URN can be years later. The predecessor's inspections stay under the old URN. Use `lineage_id`, or `previous_inspection_urn`, to see them together.
- **The 2005–2015 data has section 5 inspections only**: no monitoring visits before 2015.
- **Ungraded inspections** (section 8 short inspections of good and outstanding schools, 2015–2025) give an outcome, not a grade; `overall_effectiveness` is null for them, and the school keeps its previous grade.
- **76 inspections are missing** (March 2020 to July 2025, mostly summer terms). Their reports came out after the year-to-date files had moved on to the next year. The latest-inspections file gives them only as a school's latest graded or ungraded inspection, under different field names (`Latest OEIF …`), which the lake doesn't map. They can be read in `incoming.ofsted_inspections_values`.
- **COVID**: routine inspection stopped in March 2020; 2020/21 is almost all monitoring visits.
- A few report-card cells were published as `09/01/1900` (the code 9 formatted as a date); the lake puts these back to `9`.
- School details (name, LA, phase) are as published with the inspection, not as now; use GIAS for current details.

## Interested parties

| Consumer | Contact | Notes |
|---|---|---|
| Thatcham analysis (thatchamplan.co.uk) | Dan | Inspection dates and outcomes lined up against changes in preferences |

## Status

Active.
