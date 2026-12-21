# lake.dfe_school_census_year_groups — Pupils by school, year and NC year group

## Description

Headcount of pupils in each national curriculum year group at every school in England, from each January census, 2012 to 2026: one row per school (LAESTAB), census and year group (Early years, Nursery, Reception, Years 1–14 and "NC not followed"), with full-/part-time and girls/boys splits. Each row carries `cohort_reception_entry_year`, the September that year group started Reception, so a cohort can be followed up the school from one census to the next and lined up with `admission_year` in [`lake.dfe_school_applications_offers`](dfe_school_applications_offers.md).

Built from [`incoming.dfe_school_census_values`](../dfe_school_census.md). School details and totals are in [`lake.dfe_school_census`](dfe_school_census.md).

## Classification

Public. Official statistics; no personal data.

## Owner

Dan (data platform).

## Source & references

DfE "Schools, pupils and their characteristics", school-level underlying data (NC year group by sex and full-/part-time). See the [incoming entry](../dfe_school_census.md).

## License & usage restrictions

Open Government Licence v3.0. Attribute DfE.

## Location

- S3: `s3://dantelore.data.lake/dfe_school_census_year_groups/`
- Glue: `lake.dfe_school_census_year_groups`
- Format: Parquet, not partitioned. 7,062,436 rows

## Field spec

| Field name | Type | Nullable | Key role | Description |
|---|---|---|---|---|
| academic_year | string | No | | E.g. `2025/26` for January 2026 |
| census_january_year | int | No | Key | January of the census |
| reception_entry_year | int | No | | September the census's Reception cohort started (`census_january_year - 1`) |
| urn | string | No | Join key | URN at the census |
| laestab | string | No | Key | LA code + establishment number |
| year_group | string | No | Key | `E1`, `E2` (early years, 2017 on), `N1`, `N2` (nursery), `R`, `1`–`14`, `X` (national curriculum not followed) |
| year_group_order | int | No | | For sorting: E1 −4 … N2 −1, R 0, Years 1–14, X 99 |
| cohort_reception_entry_year | int | Yes | | The September this cohort started Reception: `reception_entry_year - year`; null for E, N and X. E.g. Year 3 in January 2026 started Reception in September 2022 |
| headcount | int | Yes | | Full-time + part-time pupils. Null if any of its four published cells is a code |
| full_time_headcount, part_time_headcount | int | Yes | | |
| female_headcount, male_headcount | int | Yes | | |
| headcount_min, headcount_max | int | Yes | | Bounds on the headcount when every code is `x` (1 or 2 pupils, 2012–2014): known cells + 1 or + 2 per suppressed cell. Equal to `headcount` when nothing is suppressed |
| cells_suppressed | int | No | | Published cells (of 4) holding a code |
| suppression_codes | map<string,string> | No | | Code by published column, e.g. `{full_time_female_reception=x}`. Empty when none |

## Common queries

One cohort followed up a school: the class that started Reception in September 2019, January by January:

```sql
select census_january_year, year_group, headcount
from lake.dfe_school_census_year_groups
where laestab = '8692090' and cohort_reception_entry_year = 2019
order by census_january_year
```

Reception headcount each January at West Berkshire state-funded primary schools:

```sql
select y.census_january_year, y.laestab, c.school_name, y.headcount
from lake.dfe_school_census_year_groups y
join lake.dfe_school_census c using (census_january_year, urn, laestab)
where c.old_la_code = '869' and c.phase_type_grouping = 'State-funded primary' and y.year_group = 'R'
order by 3, 1
```

Census Reception (January) next to offers (national offer day, April) for the same entry year:

```sql
select a.admission_year, a.school_name, a.total_number_places_offered, y.headcount as reception_in_january
from lake.dfe_school_applications_offers a
join lake.dfe_school_census_year_groups y
  on y.urn = a.school_urn and y.reception_entry_year = a.admission_year and y.year_group = 'R'
where a.old_la_code = '869' and a.school_phase = 'Primary'
```

## Source ETL / code

`github.com/dantelore/gov-etl`, `dfe_school_census/lake_dfe_school_census_year_groups.sql`, run by `dfe_school_census_load.py`. Quality checks are listed in the [lake.dfe_school_census entry](dfe_school_census.md#source-etl--code); the West Berkshire check (school-level year groups summed vs DfE's LA-level year-group data set) matches exactly for every year group, both phases, 2016–2026.

Suppressed year-group cells at state-funded schools, Reception to Year 11: 9,200–9,700 of about 262,000 a year in 2012–2014 (nearly all bounded by `headcount_min`/`headcount_max`); 0–540 a year from 2015.

## Freshness & update cadence

Rebuilt by the loader after each annual release (June). Built 2026-12-04, January 2012 to January 2026.

## Running costs (estimated)

From the S3 size on 2026-12-04. Method: [gov-etl README](../README.md#running-costs).

| Item | Basis | Est. $/month |
|---|---|---|
| S3 storage | 0.067 GB, 1 object | $0.002 |
| **Total** | | **$0.002** |

## Known issues & caveats

- **January census.** Reception headcount is about four months after September entry; Year 7 likewise. Compare with offers (April before entry) knowing pupils can join or leave in between.
- **Cohorts move by URN or LAESTAB.** A school's URN changes on academy conversion, so follow a cohort by LAESTAB, or bridge URNs with the GIAS links.
- **Pupils outside year groups.** `X` (national curriculum not followed) is small and at special schools (48 pupils in January 2026); Early years groups appear from 2017 only, so the year-group total for schools with early-years pupils isn't comparable before and after.
- **Suppression 2012–2014** (cells of 1 or 2 pupils as `x`) leaves some headcounts null; use `headcount_min`/`headcount_max`. Independent schools have no year groups in most years.
- **Dual registration.** Pupils are counted at their main school.
- Rows exist for every year group the school's file has columns for, so most schools have rows with a zero headcount for year groups they don't teach.

## Interested parties

| Consumer | Contact | Notes |
|---|---|---|
| Thatcham analysis (thatchamplan.co.uk) | Dan | Reception intake and cohort sizes at Thatcham primary schools |

## Status

Active.
