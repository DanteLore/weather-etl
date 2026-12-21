# lake.parent_view_responses — Ofsted Parent View answers by school, period, question and option

## Description

One row per school, Parent View period, question and answer option, January 2018 to September 2026. That is 24 periods, 24,420 schools and 8.4 million rows. `pct` is the percentage of the school's submissions in the period giving that answer, on a 0–100 scale for every year (the 2018–2025 files publish fractions). Each row carries the period's window and basis, the question set, a `question_id`, the school's submissions and response rate, `laestab` from GIAS, and `lineage_id`.

Questions are kept as published within three question sets (`pv2014`, `pv2019`, `pv2025`). `question_id` = `<question_set>_<question number>` (e.g. `pv2019_q14`). Questions are **not** mapped between sets.

Built from [`incoming.ofsted_parent_view_values`](../ofsted_parent_view.md). For one row per school and period with the headline percentages, use [`lake.parent_view_schools`](parent_view_schools.md).

## Classification

Public.

## Owner

Dan (data platform).

## Source & references

Ofsted, "Ofsted Parent View: management information". See the [incoming entry](../ofsted_parent_view.md).

## License & usage restrictions

Open Government Licence v3.0. Source: Ofsted.

## Location

- S3: `s3://dantelore.data.lake/parent_view_responses/`
- Glue: `lake.parent_view_responses`
- Format: Parquet, not partitioned. 8,395,376 rows

## Field spec

| Field name | Type | Nullable | Key role | Description |
|---|---|---|---|---|
| period | string | No | Key | The file's "as at" date, `yyyy-mm-dd` |
| period_start, period_end | date | No | | The submission window |
| period_days | bigint | No | | Days in the window |
| period_basis | string | No | | `rolling_365_days`, or `since_question_change` (January and April 2020, from 2 September 2019; 2026, from 10 November 2025) |
| published_on | date | No | | |
| question_set | string | No | | `pv2014`, `pv2019`, `pv2025` |
| question_id | string | No | Key | `<question_set>_<question number, lower case>` |
| question_number, question_text | string | No | | As published. The text is taken from the question's first answer column |
| answer_option | string | No | Key | E.g. `Strongly agree`, `Agree`, `Neither agree nor disagree` (pv2025), `Disagree`, `Strongly disagree`, `Don't know`, `Not applicable` (pv2019 Q4, Q6), `I have not raised any concerns` (pv2025 Q7), `Yes`/`No`, `Positive`/`Neutral`/`Negative` |
| answer_order | int | No | | Option position as published |
| pct | double | Yes | | % of the school's submissions giving this answer (0–100). Null when `value_flag` is set |
| value_published | string | No | | The value as published |
| value_flag | string | Yes | | `no_responses` (published `[w]`), `all_zero` (every option published as 0: no responses, or a suppressed SEND question, 2018–2025), `malformed` (1 cell) |
| urn | string | No | Join key | |
| laestab | string | Yes | Join key | From `lake.gias_establishments` |
| lineage_id | string | Yes | Join key | From `lake.gias_school_lineage` |
| school_name, local_authority, ofsted_region, ofsted_phase | string | Yes | | As published in that file |
| submissions | int | No | | Submissions in the window |
| response_rate_pct | double | Yes | | Submissions as % of pupils (Ofsted's estimate) |
| below_response_threshold | boolean | No | | Submissions under 10, Ofsted's publication threshold. Always false: schools under it are not published |
| source_file | string | No | | |

## Common queries

How one school's parents answered every question in the latest period:

```sql
select question_id, question_text, answer_option, round(pct, 1) as pct, value_flag
from lake.parent_view_responses
where urn = '147273' and period = (select max(period) from lake.parent_view_responses)
order by question_id, answer_order
```

## Source ETL / code

`github.com/dantelore/gov-etl`, `ofsted_parent_view/lake_parent_view_responses.sql`, run by `ofsted_parent_view_load.py` (also `--lake-only`): deletes the lake folder and rebuilds with an Athena `INSERT`, then builds `lake.parent_view_schools` and runs the checks. It joins `lake.gias_establishments` and `lake.gias_school_lineage`, so load GIAS first.

Quality checks (results 2026-12-04):

| Check | Kind | Result |
|---|---|---|
| Schools per period = incoming | Fails the load | Equal, all 24 periods |
| One row per period, URN, question and option | Fails the load | 0 duplicates |
| A flagged value has a number | Fails the load | None |
| Q1 and Q2 answers sum to 98–102 per school | Fails the load (if under 99% of schools) | All schools, every period |
| Answer sums per school and question, every question | Reported | Every question's answers sum to 98.5–100 for every school, follow-up questions included (pv2019 Q7b, pv2025 Q4b and Q5b are percentages of those answering them) |
| Flagged values | Reported | pv2019: 72,410 school-questions `all_zero` (mostly Q7a/Q7b, SEND). pv2025: 31,696 `no_responses` (mostly the boarding questions), 1 `malformed` |
| Schools under the 10-submission threshold | Reported | 0 published (minimum 10 in every period) |
| URNs in GIAS | Reported | All 24,420 found |
| West Berkshire (869) | Reported | 3 schools (September 2021) to 31 per period; e.g. Francis Baily Primary: 115 submissions, 87% would recommend (to September 2026) |

## Freshness & update cadence

Rebuilt by the loader after each release (three a year). Built 2026-12-04, latest period to 7 September 2026.

## Running costs (estimated)

From the S3 size on 2026-12-04. Method: [gov-etl README](../README.md#running-costs). Each rebuild scans about 0.03 GB.

| Item | Basis | Est. $/month |
|---|---|---|
| S3 storage | 0.055 GB, 1 object | $0.001 |
| **Total** | | **$0.001** |

## Known issues & caveats

- **Parents choose to respond.** Response rates are low (median about 16–18% of pupils), and the parents who respond are self-selected. Small schools sit near the 10-submission threshold, so one parent can move a percentage by several points.
- **Responses cluster around inspections.** Ofsted asks parents to fill in Parent View when a school is inspected. A rolling window that includes an inspection holds many more, and different, responses than one that doesn't; submissions also dropped sharply while inspections were paused in 2020–21 (1,386 schools in September 2021).
- **Windows overlap.** Consecutive rolling 365-day files share about eight months of submissions, so they are not independent observations.
- **Don't compare across question sets.** Question wording, numbering and the answer scale differ (pv2025 adds "Neither agree nor disagree"). `question_id` is only stable within a set.
- **Zeros in 2018–2025 can mean "no responses".** Where every option of a question was published as 0, the lake sets `pct` null with `value_flag = 'all_zero'`. A genuine 0% for one option, with other options above zero, stays 0.
- School names, LA and phase are as published in each file; use GIAS (`laestab`, `lineage_id`) for current details.

## Interested parties

| Consumer | Contact | Notes |
|---|---|---|
| Thatcham analysis (thatchamplan.co.uk) | Dan | Parent views by school, alongside preferences and intake |

## Status

Active.
