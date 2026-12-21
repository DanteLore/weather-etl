# DfE School Census, School Level (incoming)

## Description

The Department for Education's January school census, school level, as published in "Schools, pupils and their characteristics": every school in England (state-funded, independent and non-maintained special), January 2012 to January 2026. Each school's pupils by national curriculum year group (by sex and full-/part-time), and by age; headcount and FTE; free school meal eligibility; first language; ethnicity; boarders, and from 2023 young carers and dual (subsidiary) registrations. Also the latest release's LA-level "pupils by national curriculum year group and sex" data set, used to check the school-level figures.

Stored as published. The modelled tables are [`lake.dfe_school_census`](lake/dfe_school_census.md) (one row per school and census) and [`lake.dfe_school_census_year_groups`](lake/dfe_school_census_year_groups.md) (one row per school, census and year group).

## Classification

Public. Official statistics; no personal data (DfE suppresses small counts in the older years).

## Owner

Dan. See the gov-etl repo for the code.

## Source & references

| Census (January) | Where | Files |
|---|---|---|
| 2012–2018 | gov.uk "Schools, pupils and their characteristics: January <year>", underlying data ZIP (SFR10/2012 … 2018) | A school-level pupils file and a school-level NC year file |
| 2019 | gov.uk, January 2019 underlying data ZIP | One school-level pupil characteristics file (it also carries national, regional and LA total rows; those aren't loaded) |
| 2020–2026 | Explore Education Statistics (EES), "Schools, pupils and their characteristics", releases 2019/20 to 2025/26: https://explore-education-statistics.service.gov.uk/find-statistics/school-pupils-and-their-characteristics | Each release's supporting file "School level underlying data" (`spc_school_level_underlying_data*.csv`), one census per release |
| LA check | Latest EES release, data set "Pupil characteristics - number of pupils by national curriculum year group and sex" (`spc_pupils_yeargroup_and_sex.csv`), 2015/16–2025/26 | |

The EES school-level file is a supporting file, not in the EES public API; the loader finds it through the EES content API. The large long-format `spc_school_level_api.csv` (2.8 GB) in each EES release wasn't used: it has the same figures, and its URNs are mangled (`1e+05`).

January 2010 and 2011 aren't loaded: their school-level files have headcount by age only, no year group.

## License & usage restrictions

Open Government Licence v3.0. Attribute DfE.

## Location

| Table | S3 | Format |
|---|---|---|
| (no Glue table) | `s3://dantelore.data.incoming/dfe_school_census_files/census_year=<yyyy>/<file>.csv` | The source CSVs, byte for byte (22 files) |
| `incoming.dfe_school_census_values` | `s3://dantelore.data.incoming/dfe_school_census_values/census_year=<yyyy>/` | Parquet, partitioned by `census_year` (the January year) |
| `incoming.dfe_school_census_la_year_groups` | `s3://dantelore.data.incoming/dfe_school_census_la_year_groups/release=<slug>/` | CSV as published, all strings, partitioned by `release` |

`dfe_school_census_values` is long because the published layout changes almost every year (97 to 277 columns a file, renamed fields, two files a year before 2019): one row per school and published column, 101.4M rows, 6.1M–7.5M a year.

## Field spec

`incoming.dfe_school_census_values`:

| Field name | Type | Description |
|---|---|---|
| source | string | E.g. `gov.uk SFR20_2016_Underlying_Data.zip`, `EES 2025-26` |
| source_file | string | The CSV it came from |
| source_row | int | Row number in that file (1 = first data row) |
| urn | string | School URN |
| laestab | string | LA code + establishment number, 7 digits. Built from `old_la_code` + `estab` for the 2012 and 2013 pupils files, which have no LAESTAB column |
| source_column | string | The column name as published, e.g. `Full time girls Reception` |
| column_key | string | The name normalised so fields line up across years: lower case, non-alphanumerics to `_`, `girls`/`boys` to `female`/`male`, `(rounded)`/`(unrounded)` dropped, e.g. `full_time_female_reception` |
| value | string | As published, including codes |
| census_year | string | Partition: January of the census, e.g. `2026` |

`incoming.dfe_school_census_la_year_groups`: DfE's columns (`time_period`, geography, `phase_type_grouping`, `sex`, `ncyear`, `full_time`, `part_time`, `headcount`, `fte`), all strings, plus `release`.

## Common queries

Every published field for one school in one census:

```sql
select source_column, value
from incoming.dfe_school_census_values
where census_year = '2026' and laestab = '8692090'
order by source_file, source_column
```

## Source ETL / code

`github.com/dantelore/gov-etl`, `dfe_school_census/dfe_school_census_load.py`. Before uploading, it fails on ragged rows, a school row with no URN or a malformed LAESTAB, columns that collide once normalised, or a numeric column holding an unknown code. Reloading a census year replaces it. The same script rebuilds both lake tables and runs the quality checks.

```bash
python dfe_school_census/dfe_school_census_load.py               # every census year
python dfe_school_census/dfe_school_census_load.py --years 2027  # one year, after a new release
```

## Freshness & update cadence

Annual: DfE publishes each June (January census). Loaded 2026-12-04, January 2012 to January 2026. Rerun the loader after each release; it picks up new EES releases by itself.

## Running costs (estimated)

From the S3 size on 2026-12-04. Method: [gov-etl README](README.md#running-costs).

| Item | Basis | Est. $/month |
|---|---|---|
| S3 storage | 0.61 GB (raw files 0.38, values 0.14, LA file 0.10), 38 objects | $0.014 |
| **Total** | | **$0.014** |

## Known issues & caveats

- **Codes in numeric columns.** `..` not collected for this school type (e.g. year groups at independent schools, 2012–2018), `x` 1 or 2 pupils and `>` upper suppression (2012–2014 only; DfE stopped suppressing in 2015), `z` not applicable (2023 on), blanks (2019).
- **Rounding.** In 2012 and 2013, school headcount and sex totals are rounded to the nearest 5; year-group cells aren't.
- **Year groups.** Reception to Year 14 and "not followed" every year; Nursery 1–2 every year; Early years 1–2 from 2017.
- **Ethnicity** fields are renamed in 2019 only (`black african`, `black caribbean`); `arab` appears in 2021 only.
- **FSM in 2019** is "known to be eligible for and claiming" free school meals; other years "known to be eligible".
- **SEN isn't here.** SEN support and EHC plans are published separately in "Special educational needs in England"; not loaded.
- Pupil numbers include sole and dual main registrations; dual subsidiary registrations are counted separately (2023 on). See the lake entries for the other caveats.

## Interested parties

| Consumer | Contact | Notes |
|---|---|---|
| Thatcham analysis (thatchamplan.co.uk) | Dan | Falling rolls at Thatcham primary schools |

## Status

Active.
