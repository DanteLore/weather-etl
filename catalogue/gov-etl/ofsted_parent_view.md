# Ofsted Parent View Management Information (incoming)

## Description

Ofsted's published management information from Parent View, its online questionnaire for parents. Each file covers the submissions received in a window: national, regional and phase summaries, and from January 2018 a school-level table. For each school with at least 10 submissions, the table gives the number of submissions, an estimated response rate, and the percentage of submissions giving each answer to each question.

Every file published is kept byte for byte, 2014/15 to September 2026 (54 files, 29 periods). The school-level table of each period is stored long: one row per school, period and published answer column, values as published. That is 24 periods, January 2018 to September 2026. For analysis use [`lake.parent_view_responses`](lake/parent_view_responses.md) and [`lake.parent_view_schools`](lake/parent_view_schools.md).

## Classification

Public. Management information; no personal data. Schools with fewer than 10 submissions are not published.

## Owner

Dan. See the gov-etl repo for the code.

## Source & references

gov.uk "Ofsted Parent View: management information": https://www.gov.uk/government/statistical-data-sets/ofsted-parent-view-management-information (attachments listed through the gov.uk content API).

| Period (partition) | Files | School-level data | Window (from each file's cover sheet) |
|---|---|---|---|
| `2014-15`, `2015-16` | One workbook each (xlsm, xlsx) | No: national / region / phase summaries | The academic year (1 September to 31 August) |
| `2017-01-02`, `2017-04-03`, `2017-09-04` | xlsx | No: summaries | Rolling 365 days to the date |
| `2018-01-01` … `2019-09-02` (6) | xlsx; September 2018 on also as CSVs (summary + school level) | Yes, sheet "School Level Data" (read from the xlsx) | Rolling 365 days |
| `2020-01-06`, `2020-04-06` | xlsx + CSVs | Yes | **From 2 September 2019** (new questions) to the date |
| (none) | | | September 2020, January 2021 and April 2021 were not published (COVID) |
| `2021-09-06` … `2025-09-01` (13) | xlsx + "accessible" ODS copy | Yes (read from the xlsx) | Rolling 365 days |
| `2026-01-05`, `2026-04-06`, `2026-09-07` | ODS only | Yes, sheet "Table_3" | **From 10 November 2025** (new questions) to the date |

Every window is a fixed period of submission dates. None is "since the last inspection".

## License & usage restrictions

Open Government Licence v3.0. Source: Ofsted.

## Location

On 2026-12-04: 54 files; 8,395,376 values; 24,420 distinct URNs.

| Table | S3 | Format |
|---|---|---|
| (no Glue table) | `s3://dantelore.data.incoming/ofsted_parent_view_files/period=<period>/<file>` | Every attachment, byte for byte |
| `incoming.ofsted_parent_view_values` | `s3://dantelore.data.incoming/ofsted_parent_view_values/period=<period>/` | Parquet, long, partitioned by `period` (the file's "as at" date) |

## Field spec

| Field name | Type | Description |
|---|---|---|
| period_start, period_end | date | The submission window, from the cover sheet |
| published_on | date | Publication date, from the cover sheet |
| question_set | string | `pv2014` (files to September 2019), `pv2019` (January 2020 to September 2025), `pv2025` (2026) |
| source_file, sheet, source_row | string, string, int | Where the value came from |
| urn | string | As published |
| school_name, local_authority, ofsted_region, ofsted_phase | string | As published ("Ofsted Phase or Type of Education": the phase for state schools, the type of education for independent schools) |
| submissions | string | Submissions in the window |
| response_rate | string | As published: a fraction (2018–2025 xlsx) or a percentage (2026) of the school's pupils |
| published_column | string | The answer column's header, verbatim (`Q1 Strongly Agree`, `Q4b. When the bullying took place …: Agree %`) |
| question_number | string | `Q1` … `Q16`, `Q4a`, `Q7b` … |
| question_text | string | From the title row above the header (xlsx) or from the header (ODS), whitespace tidied |
| answer_option | string | The answer, case and "Dont" tidied (`Strongly agree`, `Neither agree nor disagree`, `Not applicable`, `I have not raised any concerns`, `Yes`, `Positive` …) |
| answer_order | int | Position of the option within the question, as published |
| value | string | As published: a fraction (xlsx) or a percentage (ODS), or `[w]` (no responses to the question from the school) |
| value_scale | string | `fraction` or `percent`, for the whole file |
| period | string | Partition key |

## Common queries

Questions in each set:

```sql
select question_set, question_number, max(question_text) as question_text, array_agg(distinct answer_option) as options
from incoming.ofsted_parent_view_values
group by 1, 2 order by 1, 2
```

## Source ETL / code

`github.com/dantelore/gov-etl`, `ofsted_parent_view/ofsted_parent_view_load.py`. It reads the period window and publication date from each file's cover sheet. Before uploading, the loader fails if:

- the school columns are not the seven expected;
- a column name is repeated;
- a question column can't be read;
- a URN is malformed or repeated;
- the submissions value is not a whole number;
- a row is longer than its header;
- a value is neither a number nor a known code.

Reloading a period replaces it. The same script rebuilds both lake tables and runs the checks.

```bash
python ofsted_parent_view/ofsted_parent_view_load.py
python ofsted_parent_view/ofsted_parent_view_load.py --lake-only
```

## Freshness & update cadence

Three times a year: periods ending early January, early April and early September, published about two months later. Rerunning the loader picks up new attachments. Loaded 2026-12-04, latest period to 7 September 2026 (published 30 October 2026).

## Running costs (estimated)

From the S3 size on 2026-12-04. Method: [gov-etl README](README.md#running-costs).

| Item | Basis | Est. $/month |
|---|---|---|
| S3 storage | 0.142 GB (source files 0.117, Parquet 0.025), 78 objects | $0.003 |
| **Total** | | **$0.003** |

## Known issues & caveats

- **No school-level data before January 2018.** The 2014/15–September 2017 files are summaries only and are kept as files.
- **The questions changed twice:**
  - September 2019: 12 questions became 14, with "Not applicable" options; Q7a/Q7b on SEND appear from September 2021.
  - November 2025: 16 questions, with "Neither agree nor disagree", bullying and SEND as yes/no plus follow-up, an overall view, and boarding questions.

  Each set's questions are kept as published; nothing is mapped between sets.
- **Windows differ.** Most are rolling 365 days, so consecutive files overlap by about eight months. The January and April 2020 files and the three 2026 files run only from the question change, so they have fewer submissions and fewer schools over the threshold.
- **The 2018–2025 xlsx show no responses as zeros.** A question with no responses from the school, or SEND questions suppressed below 10 responses, is published as 0 for every option. The 2026 files use `[w]` instead. The lake flags both.
- **Header errors as published.** In the 2026 files, the Q15 "Don't know" column is labelled with Q16's text. One September 2026 cell (URN 115469, Q14) is `1[w][w]`.
- **The response rate is an estimate.** Ofsted divides submissions by the number of pupils, not parents. Independent schools inspected by other inspectorates are not covered.

## Interested parties

| Consumer | Contact | Notes |
|---|---|---|
| Thatcham analysis (thatchamplan.co.uk) | Dan | How parents see each school, alongside preferences and intake |

## Status

Active.
