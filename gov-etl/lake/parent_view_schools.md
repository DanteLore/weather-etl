# lake.parent_view_schools — Ofsted Parent View headline results by school and period

## Description

One row per school and Parent View period, January 2018 to September 2026 (124,510 rows, 24 periods). Each row has the school's submissions and response rate, and three headline percentages:

- **% recommend:** "Yes" to the recommend question (pv2014 Q12, pv2019 Q14, pv2025 Q10);
- **% happy:** Strongly agree + Agree to "My child is happy at this school" (Q1);
- **% safe:** Strongly agree + Agree to "My child feels safe at this school" (Q2).

Each headline question is found by its text within the period's question set, and its `question_id` is recorded. Also carries `laestab`, `lineage_id`, the period window and basis.

Built from [`lake.parent_view_responses`](parent_view_responses.md).

## Classification

Public.

## Owner

Dan (data platform).

## Source & references

Ofsted, "Ofsted Parent View: management information". See the [incoming entry](../ofsted_parent_view.md).

## License & usage restrictions

Open Government Licence v3.0. Source: Ofsted.

## Location

- S3: `s3://dantelore.data.lake/parent_view_schools/`
- Glue: `lake.parent_view_schools`
- Format: Parquet, not partitioned. 124,510 rows

## Field spec

| Field name | Type | Nullable | Key role | Description |
|---|---|---|---|---|
| period | string | No | Key | The file's "as at" date |
| period_start, period_end, period_basis, published_on, question_set | | No | | As in `parent_view_responses` |
| urn | string | No | Key | |
| laestab, lineage_id | string | Yes | Join key | From GIAS |
| school_name, local_authority, ofsted_region, ofsted_phase | string | Yes | | As published |
| submissions | int | No | | |
| response_rate_pct | double | Yes | | Submissions as % of pupils |
| below_response_threshold | boolean | No | | Under 10 submissions; always false (not published) |
| pct_recommend | double | Yes | | % answering Yes. Null if the question's answers are flagged |
| pct_happy, pct_safe | double | Yes | | % Strongly agree + Agree. Null if flagged |
| recommend_question_id, happy_question_id, safe_question_id | string | Yes | | Which question each came from |
| flagged_answer_values | bigint | No | | Answer values flagged in `parent_view_responses` for this school and period, all questions |
| source_file | string | No | | |

## Common queries

One school's parents over time, across academy conversion:

```sql
select s.period, s.period_basis, s.question_set, s.urn, s.submissions,
       round(s.pct_recommend, 1) as recommend, round(s.pct_happy, 1) as happy, round(s.pct_safe, 1) as safe
from lake.parent_view_schools s
where s.lineage_id = '109831'
order by 1
```

% recommend for West Berkshire primary schools, every period:

```sql
select s.period, s.school_name, s.submissions, round(s.pct_recommend, 1) as recommend
from lake.parent_view_schools s
where s.laestab like '869%' and s.ofsted_phase = 'Primary'
order by 2, 1
```

## Source ETL / code

`github.com/dantelore/gov-etl`, `ofsted_parent_view/lake_parent_view_schools.sql`, run by `ofsted_parent_view_load.py` after `lake_parent_view_responses.sql`. The checks are listed in [`parent_view_responses`](parent_view_responses.md). Results on 2026-12-04:

| Check | Kind | Result |
|---|---|---|
| Schools per period = incoming | Fails the load | Equal |
| One row per period and URN | Fails the load | 0 duplicates |
| Average % recommend per period | Reported | 85–89% in every period |
| West Berkshire and Thatcham | Reported | To September 2026: Francis Baily 87% recommend (115 submissions), Parsons Down Junior 64% (45), St Finian's 71% (66), Whitelands Park 61% (70) |

## Freshness & update cadence

Rebuilt with `parent_view_responses`. Built 2026-12-04.

## Running costs (estimated)

From the S3 size on 2026-12-04. Method: [gov-etl README](../README.md#running-costs).

| Item | Basis | Est. $/month |
|---|---|---|
| S3 storage | 0.003 GB, 1 object | <$0.001 |
| **Total** | | **<$0.001** |

## Known issues & caveats

- **Self-selected, few responses, clustered around inspections.** See [`parent_view_responses`](parent_view_responses.md). Small schools publish only when 10 or more parents respond, so a school can drop in and out of the series.
- **Headline percentages are not like-for-like across question sets.** pv2025 adds "Neither agree nor disagree", which takes share from "Agree". The pv2019 recommend question is a statement ("I would recommend …"); pv2014 and pv2025 ask "Would you recommend …?".
- **Overlapping windows.** Each rolling period shares about eight months with the one before; the 2020 and 2026 periods are shorter (`period_basis = 'since_question_change'`).
- No periods September 2020 to April 2021.

## Interested parties

| Consumer | Contact | Notes |
|---|---|---|
| Thatcham analysis (thatchamplan.co.uk) | Dan | Whether falling intake follows how parents see a school |

## Status

Active.
