# lake.dfe_ks2_schools — Key stage 2 results by school and year

## Description

One row per state-funded primary school (URN) and KS2 year, 2023 to 2026: 64,496 rows, 17,317 schools. Each row has:

- eligible pupils, disadvantaged pupils and % disadvantaged (2024 on);
- % meeting the expected standard and the higher standard in reading, writing and maths (RWM) combined;
- expected and higher % by subject, and average scaled scores;
- reading, writing and maths progress scores with confidence intervals (2023 and 2026);
- RWM expected and higher % for disadvantaged and other pupils;
- the 3-year RWM average (2025 and 2026);
- every published value in a map;
- `laestab` and `lineage_id`.

Values published as codes are null, never zero, with the code kept in `suppression_codes`.

Built from [`incoming.dfe_ks2_schools_values`](../dfe_ks2_schools.md).

## Classification

Public. Official statistics; small groups suppressed at source.

## Owner

Dan (data platform).

## Source & references

DfE "Key stage 2 attainment", school-level data sets on EES. See the [incoming entry](../dfe_ks2_schools.md), including why 2016–2019 aren't here.

## License & usage restrictions

Open Government Licence v3.0. Attribute DfE.

## Location

- S3: `s3://dantelore.data.lake/dfe_ks2_schools/`
- Glue: `lake.dfe_ks2_schools`
- Format: Parquet, not partitioned. 64,496 rows

## Field spec

| Field name | Type | Nullable | Key role | Description |
|---|---|---|---|---|
| ks2_year | int | No | Key | Summer of the tests (2025 = academic year 2024/25) |
| academic_year | string | No | | `2024/25` |
| urn | string | No | Key | |
| laestab | string | No | Join key | As published |
| school_name | string | Yes | | As published |
| la_name, new_la_code, school_type | string | Yes | | From the school information file (own-year rows only). School type e.g. `AC` academy converter, `CY` community, `VA` |
| converter_predecessor_urn | string | Yes | | `urn_ac` as published: the other URN of a converter academy |
| data_basis | string | No | | `own_year_release` (2024 on), or `later_release_comparison` (2023: from the 2025 release, or the 2024 release for schools not in 2025) |
| eligible_pupils | int | Yes | | Pupils at the end of KS2 in the year (`telig`). Null for 2023 |
| disadvantaged_pupils, pct_disadvantaged | int, double | Yes | | KS2 pupils known to be disadvantaged (`tfsm6cla1a`, `ptfsm6cla1a`) |
| pct_sen, pupils_on_roll | double, int | Yes | | `psenelek`, `totpups` |
| rwm_expected_pct, rwm_higher_pct | double | Yes | | % meeting the expected / higher standard in reading, writing and maths combined, all pupils |
| reading_, writing_, maths_ expected_pct / higher_pct; gps_expected_pct, science_expected_pct | double | Yes | | By subject. 2023 rows: RWM only |
| reading_, maths_, gps_ avg_scaled_score | double | Yes | | Average scaled score |
| reading_, writing_, maths_ progress, progress_lower_ci, progress_upper_ci | double | Yes | | KS1–KS2 progress score and 95% confidence interval. **2023 and 2026 only**: none for 2024 and 2025 (no KS1 baseline for those cohorts) |
| disadvantaged_rwm_expected_pct, disadvantaged_rwm_higher_pct | double | Yes | | Disadvantaged pupils |
| not_disadvantaged_rwm_expected_pct, not_disadvantaged_rwm_higher_pct | double | Yes | | Other pupils ("not known to be disadvantaged" / "disadvantaged all other") |
| rwm_expected_pct_3yr_avg, rwm_higher_pct_3yr_avg | double | Yes | | 3-year average: 2023–2025 on 2025 rows, 2024–2026 on 2026 rows |
| suppression_codes | map<string,string> | No | | For each named field published as a code: the code (`c` suppressed, `u` low reliability, `x`, `SUPP`). The field is null |
| performance_measures | map<string,string> | No | | Every published performance value for the school-year, key `<breakdown topic> \| <breakdown> \| <subject> \| <field>` |
| school_information | map<string,string> | No | | Every published school information value (own-year rows) |
| lineage_id | string | Yes | Join key | From `lake.gias_school_lineage` |
| release, source_file | string | No | | Where the row came from |

## Common queries

RWM results for Thatcham primaries over time, following each school across URNs:

```sql
select k.ks2_year, l.lineage_id, max(k.school_name) as school, sum(k.eligible_pupils) as pupils,
       max(k.rwm_expected_pct) as rwm_expected, max(k.rwm_higher_pct) as rwm_higher
from lake.dfe_ks2_schools k
join lake.gias_school_lineage l on l.urn = k.urn
join lake.gias_establishments e on e.urn = l.lineage_latest_urn
where e.la_code = '869' and e.town = 'Thatcham'
group by 1, 2 order by 2, 1
```

## Source ETL / code

`github.com/dantelore/gov-etl`, `dfe_ks2_schools/lake_dfe_ks2_schools.sql`, run by `dfe_ks2_schools_load.py` (also `--lake-only`): deletes the lake folder and rebuilds with an Athena `INSERT`, then runs the checks.

**How each school-year is picked:**

1. Take the school-year from its own year's release.
2. If there isn't one, take it from the newest later release that has it as a comparison year.
3. Drop a comparison row when the same school-year is already present under the converter academy's other URN (from `urn_ac`) from a preferred source, so a school isn't counted twice in a year.

Quality checks (results 2026-12-21):

| Check | Kind | Result |
|---|---|---|
| One row per KS2 year and URN | Fails the load | 0 duplicates |
| RWM % within 0–100, higher ≤ expected | Fails the load | Pass |
| A suppressed value has a number | Fails the load | None |
| Own-year rows have eligible pupils | Fails the load | Pass (catches renamed information columns) |
| Schools per year | Reported | 2023: 16,043 (comparison rows); 2024: 16,142; 2025: 16,152; 2026: 16,159. Eligible pupils 656,979 (2024), 647,300 (2025), 646,309 (2026) |
| Comparison rows dropped as the same school under its other URN | Reported | 2023: 395; 2024: 852; 2025: 430 |
| Lineages with more than one URN in a year | Reported | None |
| Same school-year in two releases, RWM expected % | Reported | Identical in every pair of releases (14,463–15,622 schools each) |
| Codes in named fields | Reported | RWM `c` for about 400 schools a year (small cohorts); disadvantaged RWM `c` for about 5,000 a year; reading progress 2023: `c` 462, `u` 9; 2026: `c` 491, `x` 71, `u` 8 |
| URNs in GIAS | Reported | All found |
| Average RWM expected % | Reported | 58.0 (2023), 58.8 (2024), 60.3 (2025), 61.3 (2026); higher standard 7.3–8.1 |
| West Berkshire (869) | Reported | 60–61 schools; average RWM expected 54.0 → 54.6 → 55.8 → 57.6%; 1,927, 1,889 and 1,805 eligible pupils (2024–2026) |

## Freshness & update cadence

Rebuilt by the loader after each revised release (December). Built 2026-12-21, 2023–2026.

## Running costs (estimated)

From the S3 size on 2026-12-21. Method: [gov-etl README](../README.md#running-costs).

| Item | Basis | Est. $/month |
|---|---|---|
| S3 storage | 0.021 GB, 2 objects | <$0.001 |
| **Total** | | **<$0.001** |

## Known issues & caveats

- **KS2 is for leavers, not entrants.** It measures the Year 6 cohort leaving the school, not the children starting in Reception, and it reflects teaching over the previous seven years.
- **Small cohorts are noisy.** A one-form-entry primary has about 30 pupils at KS2 (10–90 across Thatcham's schools), so one pupil is about 3 percentage points. Year-to-year swings of 10–20 points are common: Whitelands Park RWM 47% → 33% → 57% → 67%. The 3-year average helps.
- **Years missing:** 2016–2019 can't be obtained (retired service), 2020–2021 had no assessments, and 2022 school data wasn't published. There are no progress scores for 2024 and 2025. 2023 has no eligible-pupil counts and covers only schools still in the 2024/2025 tables. Progress in 2023 and 2026 is measured from different KS1 baselines (2019 and 2022), either side of the gap.
- **Suppression:** small groups are `c` (null here). Averaging percentages over schools without weighting by eligible pupils overstates small schools.
- Junior schools' progress is measured from an infant school's KS1, and their attainment isn't comparable with all-through primaries.

## Interested parties

| Consumer | Contact | Notes |
|---|---|---|
| Thatcham analysis (thatchamplan.co.uk) | Dan | KS2 results by school alongside preferences, intake and Parent View |

## Status

Active.
