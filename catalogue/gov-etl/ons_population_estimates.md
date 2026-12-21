# ONS Population Estimates by Single Year of Age, Small Areas and LAs (incoming)

## Description

The Office for National Statistics' mid-year (30 June) population estimates by single year of age (0 to 89, and 90 and over) and sex, England and Wales, mid-2011 to mid-2025, for every Lower layer Super Output Area (LSOA), Middle layer Super Output Area (MSOA) and local authority. The LSOA and MSOA figures are all on **2021 boundaries**, including the back series to mid-2011, so no 2011-boundary series is needed. The LA figures are the published mid-year estimates that the small-area figures are constrained to.

Stored as published: one row per area and mid-year with the total and the 182 sex-by-age counts. For analysis use [`lake.ons_population_estimates_syoa`](lake/ons_population_estimates_syoa.md).

## Classification

Public. Official statistics; no personal data.

## Owner

Dan. See the gov-etl repo for the code.

## Source & references

| Geography | Dataset | Editions loaded | Published | Boundaries |
|---|---|---|---|---|
| LSOA | ONS "Lower layer Super Output Area population estimates (supporting information)", single year of age workbooks (`sapelsoasyoa*.xlsx`): https://www.ons.gov.uk/peoplepopulationandcommunity/populationandmigration/populationestimates/datasets/lowersuperoutputareamidyearpopulationestimates | `mid2011tomid2014`, `mid2015tomid2018`, `mid2019tomid2022` (back series) | 25 Nov 2024 | LSOA 2021 (35,672); LAD 2021 codes |
| | | `mid2025includingrevisedmid2022tomid2024dec2026` (SAPE2025: mid-2025, and mid-2022 to mid-2024 revised to match the LA estimates revised in July 2026) | 1 Dec 2026 | LSOA 2021; LAD 2025 and 2023 codes |
| MSOA | ONS "Middle layer Super Output Area population estimates (supporting information)" (`sapemsoasyoa*.xlsx`): https://www.ons.gov.uk/peoplepopulationandcommunity/populationandmigration/populationestimates/datasets/middlesuperoutputareamidyearpopulationestimates | `mid2011tomid2022` | 25 Nov 2024 | MSOA 2021 (7,264) |
| | | `mid2025includingrevisedmid2022tomid2024dec2026` | 1 Dec 2026 | MSOA 2021 |
| LA | Nomis NM_2002_1 "Population estimates - local authority based by single year of age" (ONS mid-year estimates), geography type TYPE424, mid-2011 to mid-2025: https://www.nomisweb.co.uk/datasets/pestsyoala | `lad-nomis-to-mid2025` | downloaded 4 Dec 2026 | LADs as of April 2023 (UK: 361) |

Not loaded: the older LSOA/MSOA editions on 2011 boundaries (mid-2001 to mid-2020, superseded by the 2021-boundary back series); the interim editions `mid2021andmid2022` and `mid2022revisednov2025tomid2024` (superseded by the editions above); the Accredited Official Statistics editions by broad age (LSOA) and five-year age (MSOA), which are the same estimates aggregated. Bulletin: "Population estimates by output areas, electoral, health and other geographies, England and Wales" (ONS, release SAPE2025). The LSOA/MSOA single-year-of-age tables are "supporting information", not Accredited Official Statistics.

## License & usage restrictions

Open Government Licence v3.0. Source: Office for National Statistics. ONS asks that figures quoted in publications are rounded to the nearest 100.

## Location

| Table | S3 | Format |
|---|---|---|
| (no Glue table) | `s3://dantelore.data.incoming/ons_population_estimates_files/edition=<edition>/<file>` | The source workbooks and the Nomis CSV, byte for byte |
| `incoming.ons_population_estimates_syoa` | `s3://dantelore.data.incoming/ons_population_estimates_syoa/edition=<edition>/` | Parquet, partitioned by `edition` (`lsoa-<ONS edition>`, `msoa-<ONS edition>`, `lad-nomis-to-mid<yyyy>`) |

On 2026-12-04: 6 ONS editions (LSOA mid-2011 to mid-2025, 35,672 LSOAs a year; MSOA, 7,264 a year; mid-2022 is in two editions each) and the Nomis LA file (361 UK LADs × 15 years); 692,391 rows in all.

## Field spec

| Field name | Type | Description |
|---|---|---|
| source | string | E.g. `ONS lowersuperoutputareamidyearpopulationestimates mid2011tomid2014`, `Nomis NM_2002_1` |
| source_file, sheet, source_row | string, string, int | Where the row came from (row 1 = first data row of the sheet) |
| published | string | Publication date of the edition (`yyyy-mm-dd`; download date for Nomis) |
| mid_year | int | The estimate is for 30 June of this year |
| area_type | string | `lsoa`, `msoa`, `lad` |
| area_code, area_name | string | GSS code and name (LSOA/MSOA 2021, or LAD April 2023) |
| lad_code, lad_name | string | The LA the area is in, as published: LAD 2021 codes in the back series, LAD 2025 in the latest edition |
| lad_vintage | string | `2021`, `2025` or `2023` (the vintage of `lad_code`) |
| lad_2023_code | string | LAD April 2023 code: in the latest edition and the Nomis rows; null in the back series |
| total | int | All ages, both sexes, as published |
| f0 … f90, m0 … m90 | int | Females / males aged 0 … 89, and 90 and over |
| edition | string | Partition key |

## Common queries

West Berkshire's published LA estimate of 4-year-olds:

```sql
select mid_year, f4 + m4 as aged_4
from incoming.ons_population_estimates_syoa
where edition like 'lad-%' and area_code = 'E06000037'
order by mid_year
```

## Source ETL / code

`github.com/dantelore/gov-etl`, `ons_population_estimates/ons_population_estimates_load.py`. It finds the latest edition of each ONS dataset from the dataset page and loads it with the back series. Before uploading it fails on a missing or renamed column, a ragged row, a malformed area code, a duplicate area, any count that isn't a non-negative whole number (there are no suppression codes or blanks in these files), or a row whose 182 sex-by-age counts don't sum to its published total. Reloading an edition replaces it. The same script rebuilds the lake table and runs the quality checks.

```bash
python ons_population_estimates/ons_population_estimates_load.py
python ons_population_estimates/ons_population_estimates_load.py --lake-only
```

## Freshness & update cadence

Annual. ONS publishes the LA mid-year estimates in the summer and the small-area estimates later in the year (mid-2025: LA July 2026, LSOA/MSOA 1 December 2026). Loaded 2026-12-04. Rerun the loader after each release: a new latest edition is picked up by itself, and if ONS issues a new back series, add its editions to `BACK_SERIES`.

## Running costs (estimated)

From the S3 size on 2026-12-04. Method: [gov-etl README](README.md#running-costs).

| Item | Basis | Est. $/month |
|---|---|---|
| S3 storage | 0.69 GB (source workbooks 0.57, Parquet 0.11), 14 objects | $0.016 |
| **Total** | | **$0.016** |

## Known issues & caveats

- **Modelled estimates, not counts.** Small-area estimates roll the Census 2021 base forward using the change in GP-registered population (the NHS Personal Demographics Service), constrained to the LA estimates. ONS says single-year-of-age figures for LSOAs and MSOAs "cannot be guaranteed to be accurate at this level of detail" and publishes them as building blocks for aggregation; only LSOA broad ages and MSOA five-year ages are Accredited Official Statistics.
- **Revisions.** Each edition can revise earlier years: mid-2022 to mid-2024 were revised in December 2026. The back series (mid-2011 to mid-2021) is rebased to Census 2021.
- **LA codes differ between editions**: the back series uses 2021 LADs (Cumbria, North Yorkshire and Somerset districts before their 2023 reorganisation), the latest edition 2025 LADs (Barnsley `E08000038` and Sheffield `E08000039` were recoded from `E08000016`, `E08000019`), Nomis April 2023 LADs.
- **Nomis LA rows** cover the whole UK; the LSOA and MSOA rows are England and Wales only.

## Interested parties

| Consumer | Contact | Notes |
|---|---|---|
| Thatcham analysis (thatchamplan.co.uk) | Dan | Child cohorts near Thatcham primary schools, against falling rolls |

## Status

Active.
