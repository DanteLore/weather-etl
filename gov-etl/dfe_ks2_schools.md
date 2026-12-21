# DfE Key Stage 2 Attainment by School (incoming)

## Description

The Department for Education's school-level key stage 2 results, the data behind the primary school performance tables, as published on Explore Education Statistics (EES). The school-level data comes as two data sets per release:

- **Performance:** one row per school, year, breakdown (all pupils, disadvantaged / not, sex, prior attainment, first language, mobility, 3-year average, progress coverage) and subject (RWM combined, reading, writing, maths, GPS, science). Each row has % meeting the expected and higher standards, average scaled score, progress score and confidence interval, and absence %.
- **School information:** one row per school, with eligible pupils, disadvantaged pupils, SEN, EAL, KS1 prior-attainment groups, school type and converter academy details.

Stored long, values as published: one row per value, with `z` (not applicable) left out. For analysis use [`lake.dfe_ks2_schools`](lake/dfe_ks2_schools.md).

## Classification

Public. Official statistics; small groups suppressed at source.

## Owner

Dan. See the gov-etl repo for the code.

## Source & references

EES "Key stage 2 attainment": https://explore-education-statistics.service.gov.uk/find-statistics/key-stage-2-attainment, read through the EES content API (data sets downloaded as ZIPs).

| Release (partition) | Data sets | Years in the performance file |
|---|---|---|
| `2023-24` | "Key stage 2 institution level 2024 final data - Schools (performance)" / "(School information)" | 2024 (16,482 schools), 2023 for comparison (15,437) |
| `2024-25-revised` | "Key stage 2 institution level - Schools (performance)" / "(School information)" | 2025 (16,408), 2023 and 2024 for comparison (16,408 each, current schools) |
| `2025-26-revised` | "Key stage 2 institution level - Schools (performance)" / "(information)" | 2026 (16,159), 2024 (15,872) and 2025 (16,052) for comparison, now with subject, sex, EAL and mobility breakdowns |

**What isn't available:**

- **2016–2019, and 2010–2015:** school-level results were published only through the "Compare school and college performance" download service. That service has been retired: its download page redirects to gov.uk "Find and compare schools", and it refuses automated requests. They are not on EES, and the web archives hold only some unrelated files. These years can't be loaded.
- **2020 and 2021:** no KS2 assessments (COVID).
- **2022:** school-level results were not published.

## License & usage restrictions

Open Government Licence v3.0. Attribute DfE.

## Location

On 2026-12-21: 10,636,161 values (2023-24: 2,016,474; 2024-25-revised: 2,278,365; 2025-26-revised: 6,341,322).

| Table | S3 | Format |
|---|---|---|
| (no Glue table) | `s3://dantelore.data.incoming/dfe_ks2_schools_files/release=<release>/<kind>_<fileId>.zip` | The EES data set ZIPs (CSV and data guidance), byte for byte |
| `incoming.dfe_ks2_schools_values` | `s3://dantelore.data.incoming/dfe_ks2_schools_values/release=<release>/` | Parquet, long, partitioned by `release` |

## Field spec

| Field name | Type | Description |
|---|---|---|
| source_file, source_row | string, int | CSV in the ZIP, and row |
| time_period | string | As published, e.g. `202425` (= tests in summer 2025) |
| urn, laestab, school_name | string | As published |
| breakdown_topic | string | `All pupils`, `Disadvantaged status`, `Difference in disadvantaged status`, `Sex`, `Prior attainment group`, `First language`, `Mobility status`, `Average (2023 to 2025)` / `Average (2024 to 2026)`, `Progress measures`; `School information` for the school information file |
| breakdown | string | E.g. `Total`, `Disadvantaged`, `Not known to be disadvantaged` (2025) / `Disadvantaged all other` (2024), `3 year average`. Empty for school information |
| subject | string | `Reading, writing and maths`, `Reading`, `Writing`, `Maths`, `Grammar, punctuation and spelling`, `Science`. Empty for school information |
| field | string | The published column: `expected_standard_pupil_percent`, `higher_standard_pupil_percent`, `average_scaled_score`, `progress_measure_score` … or a school information column (`telig`, `tfsm6cla1a`, `ptfsm6cla1a`, `urn_ac` … to 2025; `published_eligible_pupil_number`, `count_key_stage_2_disadvantaged_pupils` … in 2026; see the data guidance in each ZIP) |
| value | string | As published, including codes: `c` suppressed, `u` low reliability, `x`, `SUPP` |
| release | string | Partition key |

## Common queries

What one school has, by year:

```sql
select time_period, breakdown_topic, breakdown, subject, field, value
from incoming.dfe_ks2_schools_values
where urn = '147273' and release = '2024-25-revised' and subject = 'Reading, writing and maths'
order by 1, 2, 3, 5
```

## Source ETL / code

`github.com/dantelore/gov-etl`, `dfe_ks2_schools/dfe_ks2_schools_load.py`. It finds each release's school performance and school information data sets by title. Before uploading it fails on:

- a release without exactly one of each data set;
- a repeated column;
- a missing key column;
- a ragged row;
- a malformed URN, LAESTAB or time period;
- a repeated school, year, breakdown and subject.

Reloading a release replaces it. The same script rebuilds the lake table and runs the checks.

```bash
python dfe_ks2_schools/dfe_ks2_schools_load.py
python dfe_ks2_schools/dfe_ks2_schools_load.py --lake-only
```

## Freshness & update cadence

Annual: school-level data comes with a revised release (December for 2026 results). Data set titles and columns have changed between releases, so check the loader's output after each one. Loaded 2026-12-21 (2024, 2025 and 2026 results).

## Running costs (estimated)

From the S3 size on 2026-12-21. Method: [gov-etl README](README.md#running-costs).

| Item | Basis | Est. $/month |
|---|---|---|
| S3 storage | 0.123 GB (ZIPs 0.053, Parquet 0.070), 9 objects | $0.003 |
| **Total** | | **$0.003** |

## Known issues & caveats

- **Only 2023–2026.** See "What isn't available" above. The 2023 rows come from later releases' comparison columns: schools in the 2024 or 2025 tables, with RWM, subject and progress results but no school information.
- **The 2024 performance CSV has exactly 1,048,575 data rows**, Excel's sheet limit, and ends partway through the 2023 comparison rows. Every 2024 school is in it; some 2023 comparison rows are cut off, and the 2025 release covers most of them.
- **Breakdown labels change between releases** (`Disadvantaged all other` / `Not known to be disadvantaged`, `High prior attainment` / `High attainment at key stage 2`). They are kept as published.
- **Converter academies** can be listed under the predecessor URN in one release (with the academy URN in `urn_ac`) and under the academy URN in the next release's comparison rows.
- `z` (not applicable) values are not stored. A school with only `z` for a year (no KS2 cohort) has no rows that year.
- The school information percentages carry a `%` sign in 2024 and not in 2025.
- **The school information columns were renamed in the 2025-26 release** (e.g. `telig` → `published_eligible_pupil_number`). They are kept as published here; the lake reads both names. That release's performance file also repeats the LA code and name columns, which are not stored as values.

## Interested parties

| Consumer | Contact | Notes |
|---|---|---|
| Thatcham analysis (thatchamplan.co.uk) | Dan | KS2 results by school alongside preferences and Parent View |

## Status

Active.
