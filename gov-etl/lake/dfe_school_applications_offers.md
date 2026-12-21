# lake.dfe_school_applications_offers — School applications and offers, by school and year

## Description

Parental preference for every state-funded primary and secondary school in England, by admission year from 2014 to 2026: how many times each school was named as 1st, 2nd, 3rd or any preference, and how many offers it made, by preference rank, plus offers to applicants who didn't name it. One row per school (LAESTAB), phase and admission year. Typed, with DfE's codes turned into nulls and kept in a `suppression_codes` map. Taken from the latest release only, because each release carries the full back series and may revise earlier years.

Built from [`incoming.dfe_school_applications_offers`](../dfe_school_applications_offers.md).

## Classification

Public. Official statistics; no personal data.

## Owner

Dan (data platform).

## Source & references

DfE "Primary and secondary school applications and offers", school-level supporting file. See the [incoming entry](../dfe_school_applications_offers.md).

## License & usage restrictions

Open Government Licence v3.0. Attribute DfE.

## Location

- S3: `s3://dantelore.data.lake/dfe_school_applications_offers/`
- Glue: `lake.dfe_school_applications_offers`
- Format: Parquet, not partitioned. 248,108 rows (2026/27 release)

## Field spec

| Field name | Type | Nullable | Key role | Description |
|---|---|---|---|---|
| release | string | No | | EES release the row came from, e.g. `2026-27` (always the latest) |
| academic_year | string | No | | E.g. `2026/27` |
| admission_year | int | No | Key | Year of September entry, e.g. `2026` |
| time_period | int | No | | DfE's form, e.g. `202627` |
| school_phase | string | No | Key | `Primary` or `Secondary` |
| entry_year | string | Yes | | `R` (Reception), `7`, or `9` (a few upper schools) |
| school_urn | string | Yes | Join key | URN: joins to GIAS and the school census. Changes when a school converts to an academy. Null on 327 rows (plus the pseudo-school rows) |
| school_laestab | string | No | Key | LA code + establishment number, e.g. `8692090`. Unique per year and phase |
| school_name | string | No | | As collected that year |
| is_pseudo_school | boolean | No | | True for LA `999` rows: Welsh, special and middle schools, and a Scottish school, named as preferences (67 rows) |
| old_la_code | string | Yes | | 3-digit LA code of the school, e.g. `869` (West Berkshire) |
| new_la_code | string | Yes | | 9-character LA code, e.g. `E06000037` |
| la_name | string | Yes | | E.g. `West Berkshire` |
| region_code, region_name | string | Yes | | Region |
| country_code | string | No | | `E92000001` (four rows have `E92000002`–`5` as published) |
| parliamentary_constituency_code, parliamentary_constituency_name | string | Yes | | Constituency as published that year (some names are truncated) |
| establishment_type | string | Yes | | E.g. `Community school`, `Academy converter` |
| denomination | string | Yes | | `Faith` or `No religious character` |
| admissions_policy | string | Yes | | `Selective` or `Non-selective` (secondary only) |
| urban_rural | string | Yes | | ONS urban/rural class |
| is_allthrough_school | boolean | Yes | | |
| fsm_eligible_percent | double | Yes | | % of pupils eligible for free school meals |
| times_put_as_any_preferred_school | int | No | | Times named at any rank |
| times_put_as_1st_preference | int | No | | Times named 1st |
| times_put_as_2nd_preference | int | No | | Times named 2nd |
| times_put_as_3rd_preference | int | No | | Times named 3rd |
| total_number_places_offered | int | No | | Offers made by the school (not its capacity) |
| number_preferred_offers | int | No | | Offers to applicants who named the school at any rank |
| number_1st_preference_offers | int | No | | Offers to 1st preference applicants |
| number_2nd_preference_offers | int | No | | Offers to 2nd preference applicants |
| number_3rd_preference_offers | int | No | | Offers to 3rd preference applicants |
| number_non_preferred_offers | int | No | | Derived: `total_number_places_offered - number_preferred_offers`, offers to applicants who didn't name the school (allocated places) |
| all_applications_from_another_la | int | No | | Applications naming the school from applicants living in another LA |
| offers_to_applicants_from_another_la | int | Yes | | Offers to applicants living in another LA |
| proportion_1stprefs_v_1stprefoffers | double | Yes | | 1st preferences ÷ 1st preference offers (DfE's ratio) |
| proportion_1stprefs_v_totaloffers | double | Yes | | 1st preferences ÷ all offers (DfE's ratio) |
| no_of_preferences | int | Yes | | Preferences the LA allowed (mostly `z`) |
| no_of_preferences_99 | int | Yes | | Preferences covering 99% of the LA's applications (mostly `z`) |
| suppression_codes | map<string,string> | No | | For each numeric column whose value was a code rather than a number, the code: `c` suppressed, `x` not available, `z` not applicable, or the file's `n/a` / `null` / `NULL`. Empty when none. The value is null, never zero |

## Common queries

Preferences and offers for one school over time, by LAESTAB (stable across academy conversion where the URN isn't):

```sql
select admission_year, school_urn, school_name,
       times_put_as_1st_preference, times_put_as_any_preferred_school,
       total_number_places_offered, number_1st_preference_offers, number_non_preferred_offers
from lake.dfe_school_applications_offers
where school_laestab = '8692090' and school_phase = 'Primary'
order by admission_year
```

Every West Berkshire primary school in one year:

```sql
select school_laestab, school_urn, school_name, times_put_as_1st_preference, total_number_places_offered
from lake.dfe_school_applications_offers
where old_la_code = '869' and school_phase = 'Primary' and admission_year = 2026
order by school_name
```

Rows with codes in place of numbers:

```sql
select k as column_name, v as code, count(*) as rows
from lake.dfe_school_applications_offers cross join unnest(suppression_codes) as t(k, v)
group by 1, 2 order by 1, 2
```

## Source ETL / code

`github.com/dantelore/gov-etl`, `dfe_school_applications_offers/lake_dfe_school_applications_offers.sql`, run by `dfe_school_applications_offers_load.py` (also with `--lake-only`): deletes the lake folder and rebuilds it with an Athena `INSERT`, then runs the quality checks.

Quality checks, run after every build:

| Check | Kind | 2026/27 release |
|---|---|---|
| Rows per admission year and phase match the incoming release | Fails the load | Match: 15,725–15,950 primary and 3,069–3,262 secondary a year |
| One row per LAESTAB, phase and year | Fails the load | 0 duplicates |
| Unknown codes in numeric columns | Fails the load (checked on the source file) | None |
| Preferred offers > total offers; 1st+2nd+3rd offers > preferred offers; 1st preference offers > times named 1st | Reported | 0 rows each |
| Times named 1st+2nd+3rd > times named at any rank | Reported | 1 row |
| An LA's school offers > that LA's `admission_numbers` (LA file) | Reported (PAN isn't in the school file) | 3 of 1,964 primary LA-years, 93 of 1,951 secondary |
| School offers by LA = LA file `schools_in_la_offer` + offers to other LAs' applicants | Reported; West Berkshire printed in full | West Berkshire: exact, both phases, every year. All LAs: 147 primary and 278 secondary LA-years differ |

## Freshness & update cadence

Rebuilt by the loader after each annual release (June). Built 2026-12-04 from the 2026/27 release.

## Running costs (estimated)

From the S3 size on 2026-12-04. Method: [gov-etl README](../README.md#running-costs). Each rebuild scans about 0.14 GB plus the checks (under $0.001), once a year.

| Item | Basis | Est. $/month |
|---|---|---|
| S3 storage | 0.0066 GB, 1 object | <$0.001 |
| **Total** | | **<$0.001** |

## Known issues & caveats

- **Preferences count on-time, main-round applications only.** Late applications, in-year admissions and offers after national offer day aren't in the counts; "offers" are those made on national offer day.
- **URNs change when a school converts to an academy** (or re-brokers to a new trust), so a URN series can stop and restart; e.g. Francis Baily Primary is URN 109831 to 2019 and 147273 from 2020. LAESTAB often survives conversion within this file (5,069 LAESTAB × phase series carry more than one URN), but not always (895 URNs appear under more than one LAESTAB, some of them split sites). The GIAS links (predecessor/successor) are the reliable bridge.
- **School names, types and context are as of each year**, not current.
- **No PAN.** `total_number_places_offered` is offers made, not capacity. The LA file's `admission_numbers` is the nearest capacity figure (by LA).
- **Split sites** have their own LAESTAB (often `xxx99xx`) and share the main school's URN, so URN isn't unique per year and phase (855 rows); LAESTAB is.
- **Pseudo-school rows** (LA `999`) record preferences for Welsh, special, middle and Scottish schools; filter on `is_pseudo_school`.
- **Cross-border applicants** are counted at the school; the LA-level file counts by home LA, so the two only reconcile with the other-LA columns.
- Only the latest release is modelled; older releases loaded into incoming are kept but not used.

## Interested parties

| Consumer | Contact | Notes |
|---|---|---|
| Thatcham analysis (thatchamplan.co.uk) | Dan | Falling rolls at Thatcham primary schools; joins to school census and GIAS by URN |

## Status

Active.
