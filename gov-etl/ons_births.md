# ONS Live Births by Mother's Area of Residence, Small Areas (incoming)

## Description

Live births in England and Wales by the mother's usual area of residence, at the smallest geographies ONS publishes openly: Lower and Middle layer Super Output Areas (LSOA, MSOA), plus local authorities. Two period bases, kept apart:

- **Mid-year** (1 July to 30 June), from ONS user-requested ("ad hoc") data: LSOA every year from 2000/01 to 2024/25 (on 2011 LSOAs to 2022/23 and 2021 LSOAs from 2021/22, so two years are published on both), by sex and three bands of mother's age; MSOA (2021 boundaries) 2001/02 to 2020/21 and LA 1992/93 to 2020/21, by mother's age.
- **Calendar year** (January to December), from Nomis NM_206_1: LSOA and MSOA 2013 to 2025 (2011 boundaries to 2022, 2021 boundaries from 2023) and LA (April 2023) 2013 to 2025, all births.

Stored as published, long. For analysis use [`lake.ons_births`](lake/ons_births.md).

## Classification

Public. Official statistics; no personal data. (Small counts are published unsuppressed.)

## Owner

Dan. See the gov-etl repo for the code.

## Source & references

| Source (partition) | What | Period | Geography (boundaries) | Published |
|---|---|---|---|---|
| `ons-adhoc-15357` | "Births by LSOA, England and Wales: mid-year periods (1 July to 30 June) 2000 to 2021" (`birthsbylsoamidyear01to21.xlsx`) | mid-year 2000/01–2020/21 | LSOA 2011 | 19 Dec 2022 |
| `ons-adhoc-2006` | "Births by LSOA in England and Wales, mid-year 2021 to 2022" (`birthsbylsoamidyear22.xlsx`) | 2021/22 | LSOA 2011 and LSOA 2021 | 30 Apr 2024 |
| `ons-adhoc-2454` | Same, mid-year 2022 to 2023 (`birthsbylsoamidyear23.xlsx`) | 2022/23 | LSOA 2011 and LSOA 2021 | 1 Nov 2024 |
| `ons-adhoc-3095` | Same, mid-year 2023 to 2024 (`birthsbylsoamidyear24.xlsx`; Table 3 corrected 3 Dec 2025) | 2023/24 | LSOA 2021 | 30 Oct 2025 |
| `ons-adhoc-3760` | "Live births by LSOAs, England and Wales: mid-year 2024 to 2025" (`birthsbylsoamidyear25.xlsx`) | 2024/25 | LSOA 2021 | 30 Nov 2026 |
| `ons-adhoc-1391` | "Numbers of live births by local authority and MSOA, England and Wales: mid-year 1992 to mid-year 2021" (`livebirthsfinal.xlsx`) | LA 1992/93–2020/21, MSOA 2001/02–2020/21 | LAD 2021, MSOA 2021 | 7 Aug 2023 |
| `nomis-nm_206_1` | Nomis NM_206_1 "Live births in England and Wales for small geographic areas": https://www.nomisweb.co.uk/datasets/lebirthssa | calendar 2013–2025 | LSOA/MSOA 2011 (2013–2022), LSOA/MSOA 2021 (2023–2025), LAD April 2023 | downloaded 4 Dec 2026 |

Ad hoc pages: https://www.ons.gov.uk/peoplepopulationandcommunity/birthsdeathsandmarriages/livebirths/datalist?filter=user_requested_data. Not loaded: ad hoc 12627 (LSOA, mid-year 2001–2019; superseded by 15357) and other one-off extracts for single areas. ONS's regular "Births in England and Wales" tables are by LA and calendar year only; Nomis NM_205_1 has the LA calendar-year figures by mother's age (the totals are the same as NM_206_1's LA rows).

**What's smallest and consistent:** LSOA is the smallest geography published every year, but the boundaries change: on 2021 LSOAs, mid-year births go back only to 2021/22 and calendar-year births to 2023. MSOA 2021 has mid-year births 2001/02–2020/21 (and calendar 2023 on). The lake bridges 2011-LSOA figures onto 2021 LSOAs where that is exact.

## License & usage restrictions

Open Government Licence v3.0. Source: Office for National Statistics.

## Location

| Table | S3 | Format |
|---|---|---|
| (no Glue table) | `s3://dantelore.data.incoming/ons_births_files/source=<source>/<file>` | The source workbooks and Nomis CSVs, byte for byte |
| `incoming.ons_births` | `s3://dantelore.data.incoming/ons_births/source=<source>/` | Parquet, partitioned by `source` |

On 2026-12-04: 10,306,574 rows (one per area, period, sex and mother's age group as published).

## Field spec

| Field name | Type | Description |
|---|---|---|
| source_file, sheet, source_row | string, string, int | Where the count came from |
| published | string | Publication date (`yyyy-mm-dd`); null for Nomis |
| period_type | string | `mid_year` (1 July to 30 June) or `calendar_year` |
| period_label | string | As published: `2021` (= July 2020 to June 2021) in the LSOA files, `2020-2021` in 1391, `2021` (calendar) on Nomis |
| period_end_year | int | The year the period ends in |
| area_type | string | `lsoa`, `msoa`, `lad` |
| boundary_vintage | string | `2011` or `2021` for LSOAs/MSOAs; LA rows: `2021` (1391), `2023` (Nomis) |
| area_code, area_name | string | As published (no names for 1391's MSOAs) |
| la_code, la_name | string | LA as published in the ad hoc files (LSOA files: the LAD codes current at publication; two 2011 LSOAs that straddle an LA boundary appear once per LA). Null for MSOAs and Nomis small areas |
| sex | string | `all`, `male`, `female` (the ad hoc LSOA files); `all` elsewhere |
| mother_age | string | Mother's age group as published (`24 and under`, `25 to 34`, `35 and over` in the LSOA files; single years and bands in 1391), `all` for Nomis |
| births | int | Live births |
| obs_status | string | Nomis observation status (`Normal Value`); null for ONS files |
| source | string | Partition key |

## Common queries

West Berkshire LSOAs' births, mid-year 2024/25, by mother's age:

```sql
select mother_age, sum(births) as births
from incoming.ons_births
where source = 'ons-adhoc-3760' and la_code = 'E06000037' and sex = 'all'
group by 1
```

## Source ETL / code

`github.com/dantelore/gov-etl`, `ons_births/ons_births_load.py`. It fails before uploading on a count that isn't a non-negative whole number, a malformed area code, a ragged row, a period it can't read, an LSOA file whose boundary vintage it can't tell, or a Nomis value with a status other than normal in the years loaded (Nomis marks the other boundary vintage's years "missing"; those years aren't requested). Reloading a source replaces it. The same script rebuilds the lake table and runs the quality checks.

```bash
python ons_births/ons_births_load.py
python ons_births/ons_births_load.py --sources ons-adhoc-3760 nomis-nm_206_1
```

## Freshness & update cadence

Mid-year LSOA files have appeared once a year (around November) as user-requested data, so they have to be added to `AD_HOC` in the loader by hand. Nomis NM_206_1 is updated annually with the births release (calendar year, around August–September); rerunning the loader picks up new years. Loaded 2026-12-04.

## Running costs (estimated)

From the S3 size on 2026-12-04. Method: [gov-etl README](README.md#running-costs).

| Item | Basis | Est. $/month |
|---|---|---|
| S3 storage | 0.23 GB (source files 0.16, Parquet 0.07), 18 objects | $0.005 |
| **Total** | | **$0.005** |

## Known issues & caveats

- **Mid-year files exclude births where the mother's age wasn't recorded** (a handful a year), so their totals can be slightly below the Nomis/official counts.
- **Period bases differ.** Mid-year (July–June) and calendar-year figures don't add to each other; neither matches the school-year cohort (September–August births), see the lake entry.
- **Boundary changes**: 2011 vs 2021 LSOAs/MSOAs; the LA codes in the LSOA files follow the LA boundaries current at publication (2021, 2023 or 2025 LADs).
- **Allocation to small areas** is by the mother's postcode at registration, via the National Statistics Postcode Lookup current when the figures were produced; births are counted where the mother lives, not where the baby is born.
- Mid-year 2021/22 2011-LSOA table 2 is titled "Number of live births" but holds male births (per the Contents sheet); the loader reads sex from the Contents sheet.

## Interested parties

| Consumer | Contact | Notes |
|---|---|---|
| Thatcham analysis (thatchamplan.co.uk) | Dan | Births near Thatcham primary schools, four years ahead of Reception |

## Status

Active.
