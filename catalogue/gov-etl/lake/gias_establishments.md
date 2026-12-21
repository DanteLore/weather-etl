# lake.gias_establishments — Establishments (GIAS), one row per URN

## Description

Every establishment in DfE's Get Information About Schools register, open and closed, one row per URN, from the latest snapshot: identity (URN, LAESTAB, UKPRN, UPRN), type and type group, status, open and close dates and reasons, phase and statutory age range, capacity, pupil numbers at the last census, gender, religious character, admissions policy, trust, sponsor and federation, SEN provision, address, postcode, easting/northing and the statistical geographies (LSOA, MSOA, ward, district, constituency). Typed; blanks and "Not applicable" become nulls.

Built from [`incoming.gias_establishments`](../gias.md). The key all the school tables join on: `urn` (and `laestab`). Use [`lake.gias_school_lineage`](gias_school_lineage.md) to follow a school across URNs.

## Classification

Public. Head teacher names are not included.

## Owner

Dan (data platform).

## Source & references

DfE Get Information About Schools, all establishment data. See the [incoming entry](../gias.md).

## License & usage restrictions

Open Government Licence v3.0. Attribute DfE.

## Location

- S3: `s3://dantelore.data.lake/gias_establishments/`
- Glue: `lake.gias_establishments`
- Format: Parquet, not partitioned. 52,654 rows (snapshot 2026-12-04)

## Field spec

| Field name | Type | Nullable | Key role | Description |
|---|---|---|---|---|
| urn | string | No | Key | Unique reference number |
| laestab | string | Yes | Join key | LA code + establishment number (null where there's no establishment number) |
| la_code, la_name, la_gss_code | string | Yes | | LA (3-digit, name, GSS code) |
| establishment_number | string | Yes | | |
| establishment_name | string | No | | |
| type_of_establishment, establishment_type_group | string | No | | E.g. `Academy converter` / `Academies`, `Community school` / `Local authority maintained schools` |
| establishment_status | string | No | | `Open`, `Closed`, `Open, but proposed to close`, `Proposed to open` |
| reason_opened, open_date | string, date | Yes | | `Academy Converter`, `New Provision`, `Fresh Start` …; open date null where unknown (including GIAS's `01-01-1900`) |
| reason_closed, close_date | string, date | Yes | | `Academy Converter`, `Result of Amalgamation/Merger`, `Closure` … |
| phase_of_education | string | Yes | | `Primary`, `Secondary`, `All-through`, `Middle deemed …`, `16 plus`, `Nursery`, `Not applicable` |
| statutory_low_age, statutory_high_age | int | Yes | | |
| nursery_provision, official_sixth_form, gender, religious_character, religious_ethos, diocese, admissions_policy | string | Yes | | As published |
| school_capacity | int | Yes | | Capacity as recorded in GIAS (self-reported) |
| census_date, number_of_pupils, number_of_boys, number_of_girls, percentage_fsm | date, int, int, int, double | Yes | | From the census on `census_date` |
| trust_school_flag, trust_code, trust_name | string | Yes | | Academy trust (or foundation trust) |
| school_sponsor_flag, school_sponsors | string | Yes | | |
| federation_flag, federation_code, federation_name | string | Yes | | |
| ukprn, uprn | string | Yes | | UK provider reference number; unique property reference number |
| street, locality, address3, town, county, postcode | string | Yes | | Address |
| easting, northing | int | Yes | | British National Grid (EPSG:27700), metres |
| lsoa_code, lsoa_name, msoa_code, msoa_name | string | Yes | | Statistical geographies of the school's location |
| district_code, district_name, ward_code, ward_name | string | Yes | | |
| parliamentary_constituency_code, parliamentary_constituency_name, region, urban_rural | string | Yes | | |
| type_of_resourced_provision, resourced_provision_on_roll, resourced_provision_capacity, sen_unit_on_roll, sen_unit_capacity | string, int | Yes | | SEN resourced provision and units |
| previous_la_code, previous_establishment_number | string | Yes | | Where the school's LAESTAB changed |
| school_website | string | Yes | | |
| last_changed_date | date | Yes | | Last change to the GIAS record |
| snapshot | string | No | | Snapshot the row came from |

## Common queries

Open state-funded primary schools within 5 km of a point (here central Thatcham, about E 452000, N 167000):

```sql
select urn, establishment_name, establishment_status, open_date,
       round(sqrt(power(easting - 452000, 2) + power(northing - 167000, 2)) / 1000, 2) as km
from lake.gias_establishments
where phase_of_education = 'Primary' and establishment_status like 'Open%'
  and establishment_type_group not in ('Independent schools', 'Other types')
  and sqrt(power(easting - 452000, 2) + power(northing - 167000, 2)) <= 5000
order by km
```

## Source ETL / code

`github.com/dantelore/gov-etl`, `gias/lake_gias_establishments.sql`, run by `gias_load.py` (also `--lake-only`): deletes the lake folder and rebuilds with an Athena `INSERT` from the latest snapshot, then runs the checks.

Quality checks (results 2026-12-04):

| Check | Kind | Result |
|---|---|---|
| Header as expected; URNs well formed and unique; dates, coordinates and counts well formed | Fails the load (source file) | Pass |
| Lake rows = latest incoming snapshot; one row per URN | Fails the load | 52,654 = 52,654, unique |
| Every establishment has a lineage row | Fails the load | Pass |
| URNs in `lake.dfe_school_applications_offers`, `lake.dfe_school_census`, `lake.dfe_school_capacity` found in GIAS | Reported | Applications: 2 of 26,307 missing (135276, 145942). Census: 1 of 36,602 (139233). Capacity: all 31,649 found |
| Coordinates | Reported | Easting/northing for all 11,922 academies, 27,560 of 28,375 LA maintained schools (open and closed), none of the 17 online providers |
| West Berkshire (869) | Reported | 150 establishments: 99 open (61 LA maintained, 19 academies, 10 special, 7 independent, 1 free school, 1 college) |

## Freshness & update cadence

Rebuilt from the latest snapshot whenever the loader runs. Built 2026-12-04.

## Running costs (estimated)

From the S3 size on 2026-12-04. Method: [gov-etl README](../README.md#running-costs).

| Item | Basis | Est. $/month |
|---|---|---|
| S3 storage | 0.006 GB, 1 object | <$0.001 |
| **Total** | | **<$0.001** |

## Known issues & caveats

- **GIAS capacity is self-reported and can be stale**; use [`lake.dfe_school_capacity`](dfe_school_capacity.md) (SCAP net capacity) for capacity analysis.
- **Latest snapshot only.** Attributes are as GIAS holds them now (current name, trust, LA, geographies), not as they were; earlier snapshots stay in incoming.
- **Open dates are unknown for most schools that opened before the register**, so a null open date doesn't mean recent.
- **URNs change** on academy conversion, re-brokering and fresh start; see [`lake.gias_school_lineage`](gias_school_lineage.md).
- Includes independent schools, colleges, universities, Welsh schools and some overseas establishments; filter on `establishment_type_group` for state-funded schools.

## Interested parties

| Consumer | Contact | Notes |
|---|---|---|
| Thatcham analysis (thatchamplan.co.uk) | Dan | School identity, type, trust and location for every school in the analysis |

## Status

Active.
