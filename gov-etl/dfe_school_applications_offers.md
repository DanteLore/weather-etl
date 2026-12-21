# DfE School Applications and Offers (incoming)

## Description

The Department for Education's "Primary and secondary school applications and offers" statistics, as published, for every state-funded school in England: how many times each school was named as 1st, 2nd, 3rd or any preference on applications for Reception (primary) and Year 7 (secondary) places, and how many offers it made, by preference rank. Every admission year from 2014/15 to 2026/27. Also the local-authority-level file from the same release (applications, admission places and offer rates by LA of residence, with regional and national totals).

Raw files, byte for byte, one partition per release. For analysis use the modelled [`lake.dfe_school_applications_offers`](lake/dfe_school_applications_offers.md).

## Classification

Public. Official statistics; no personal data.

## Owner

Dan. See the gov-etl repo for the code.

## Source & references

Explore Education Statistics (EES), "Primary and secondary school applications and offers": https://explore-education-statistics.service.gov.uk/find-statistics/primary-and-secondary-school-applications-and-offers. Methodology: https://explore-education-statistics.service.gov.uk/methodology/secondary-and-primary-school-applications-and-offers-methodology. Collection guide: https://www.gov.uk/government/publications/school-preference-data-collections-guide.

The school-level file is a release "supporting file", so it isn't in the EES public API. The loader uses the EES content API (`/api/publications/<slug>/releases`, then `/releases/<slug>/data-content`) to find the latest release and downloads the release ZIP.

## License & usage restrictions

Open Government Licence v3.0. Attribute DfE.

## Location

| Table | S3 | Source file (2026/27 release) | Rows |
|---|---|---|---|
| `incoming.dfe_school_applications_offers` | `s3://dantelore.data.incoming/dfe_school_applications_offers/release=<slug>/` | `AppsandOffers_2026_SchoolLevel29062026.csv` | 248,108 |
| `incoming.dfe_applications_offers_la` | `s3://dantelore.data.incoming/dfe_applications_offers_la/release=<slug>/` | `AppsandOffers2026_LA_19052026.csv` | 4,214 |

Format: CSV as published (UTF-8 with BOM, CRLF, quoted where needed), read with OpenCSVSerde, header skipped. Every column is a string. Partitioned by `release`, the EES release slug, e.g. `2026-27`.

## Field spec

Column names are DfE's, lower-cased. All `string`.

`incoming.dfe_school_applications_offers` (one row per school, phase and admission year):

| Field name | Description |
|---|---|
| time_period | Admission year, e.g. `202627` (September 2026 entry) |
| time_identifier, geographic_level, country_code, country_name | Always `Academic year`, `School`, England (four rows carry odd country codes `E92000002`–`5`) |
| region_code, region_name, old_la_code, new_la_code, la_name | The school's region and local authority; `old_la_code` is the 3-digit code (`869` = West Berkshire) |
| school_phase | `Primary` or `Secondary` |
| school_laestab | LA code + establishment number, e.g. `8692090`. Unique per year and phase |
| school_urn | Unique Reference Number (GIAS). `n/a` on 394 rows |
| school_name | As collected that year |
| entry_year | `R` (Reception), `7`, or `9` (a few upper schools) |
| no_of_preferences, no_of_preferences_99 | Preferences the LA allowed, and the number covering 99% of preferences (LA-level values; mostly `z`) |
| total_number_places_offered | Offers made by the school (not its capacity) |
| number_preferred_offers | Offers to applicants who named the school as any preference |
| number_1st/2nd/3rd_preference_offers | Offers by preference rank |
| times_put_as_any_preferred_school | Times the school was named at any rank |
| times_put_as_1st/2nd/3rd_preference | Times named at each rank |
| proportion_1stprefs_v_1stprefoffers, proportion_1stprefs_v_totaloffers | 1st preferences ÷ 1st preference offers, ÷ all offers (DfE's demand ratios) |
| all_applications_from_another_la, offers_to_applicants_from_another_la | Applications and offers for applicants living in another LA |
| establishment_type, denomination, fsm_eligible_percent, admissions_policy, urban_rural, allthrough_school | Context from GIAS and the school census, as of that year |
| parliamentaryconstituency_code, parliamentaryconstituency_name | Constituency as published (some names are truncated) |
| release | Partition key: EES release slug |

`incoming.dfe_applications_offers_la` (one row per area, phase and year): `time_period`, the geography columns (`geographic_level` = `National`, `Regional` or `Local authority`), `school_phase`, `nc_year_admission`, `admission_numbers` (admission places available), `applications_received`, `online_applications`, `first/second/third_preference_offers`, `one_of_the_three_preference_offers`, `preferred_school_offer`, `non_preferred_offer`, `no_offer`, `schools_in_la_offer`, `schools_in_another_la_offer`, `offers_to_nonapplicants`, each count with a `_percent` rate, and `release`. Counts are for applicants **living** in the LA, wherever the school is. Full descriptions are in the release's data guidance.

## Common queries

The LA file's figures for West Berkshire primary, latest release:

```sql
select time_period, admission_numbers, applications_received, first_preference_offers_percent
from incoming.dfe_applications_offers_la
where release = (select max(release) from incoming.dfe_applications_offers_la)
  and old_la_code = '869' and school_phase = 'Primary'
order by 1
```

## Source ETL / code

`github.com/dantelore/gov-etl`, `dfe_school_applications_offers/dfe_school_applications_offers_load.py`. Fails before uploading if the column layout changes or a numeric column holds an unknown code. Reloading a release replaces that release's partition. The same script rebuilds the lake table and runs the quality checks.

```bash
python dfe_school_applications_offers/dfe_school_applications_offers_load.py               # latest release
python dfe_school_applications_offers/dfe_school_applications_offers_load.py --release 2025-26
```

## Freshness & update cadence

Annual: DfE publishes each June (next: June 2027), sometimes with an amendment soon after (the 2026/27 release was updated 29 June 2026). Loaded 2026-12-04 from the 2026/27 release. Rerun the loader after each release.

## Running costs (estimated)

From the S3 size on 2026-12-04. Method: [gov-etl README](README.md#running-costs).

| Item | Basis | Est. $/month |
|---|---|---|
| S3 storage | 0.072 GB, 2 objects | $0.002 |
| **Total** | | **$0.002** |

## Known issues & caveats

- **Markers in numeric columns.** DfE's conventions are `c` (suppressed, 2014 only), `z` (not applicable) and `x` (not available). The school-level file also uses `n/a`, `null` and `NULL`. In 2026/27 no school-level count is suppressed; `c` appears only in the LA file, for 2014.
- **Two kinds of LA.** The school-level file is by the school's LA; the LA file is by the applicant's home LA. An LA's school offers = `schools_in_la_offer` + offers by its schools to applicants from other LAs (reconciles exactly for West Berkshire, every year).
- The school file has no PAN. `admission_numbers` in the LA file is the nearest thing.
- See the lake entry for the caveats on preferences and URNs.

## Interested parties

| Consumer | Contact | Notes |
|---|---|---|
| Thatcham analysis (thatchamplan.co.uk) | Dan | Falling rolls at Thatcham primary schools |

## Status

Active.
