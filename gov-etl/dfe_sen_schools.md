# DfE Special Educational Needs in England, School Level (incoming)

## Description

The Department for Education's "Special educational needs in England" school-level data, one file per January school census from 2011 to 2026, for every school in England: state-funded schools, non-maintained special schools, PRUs and independent schools. Each file gives the school's pupils and its pupils with SEN, as SEN support (School Action and School Action Plus before 2015) and with a statement or Education, Health and Care (EHC) plan. Most years also have counts by primary type of need and the SEN provision types and units the school has.

Stored as published, long (one row per school, census and published column), with the field each published column maps to. For analysis use [`lake.dfe_sen_schools`](lake/dfe_sen_schools.md).

## Classification

Public. Official statistics; small counts are suppressed at source.

## Owner

Dan. See the gov-etl repo for the code.

## Source & references

| Release (partition) | Source | Census |
|---|---|---|
| `govuk-2011` … `govuk-2019` | gov.uk "Special educational needs in England: January <year>", underlying data ZIP (SFR school-level CSV), e.g. `SFR14_2011_UD.csv`, `SEN_2019_UD.csv` | January 2011–2019 |
| `ees-2019-20` … `ees-2025-26` | Explore Education Statistics, "Special educational needs in England": https://explore-education-statistics.service.gov.uk/find-statistics/special-educational-needs-in-england. Each release's school-level underlying data CSV (a supporting file), via the EES content API | January 2020–2026 |

There's no school-level file for January 2010. The 2025-26 release also publishes a new long "2026 format" school file in its data ZIP. The loader uses the supporting file instead, which keeps the earlier wide format. (The long file shows some URNs in Excel exponent form, e.g. `1.00E+05`.)

## License & usage restrictions

Open Government Licence v3.0. Attribute DfE.

## Location

| Table | S3 | Format |
|---|---|---|
| (no Glue table) | `s3://dantelore.data.incoming/dfe_sen_schools_files/release=<release>/<file>` | The ZIPs (gov.uk) and CSVs (EES), byte for byte |
| `incoming.dfe_sen_schools_values` | `s3://dantelore.data.incoming/dfe_sen_schools_values/release=<release>/` | Parquet, long, partitioned by `release` |

On 2026-12-04: 16 censuses, 24,214–24,507 schools each; 22,870,154 values.

## Field spec

| Field name | Type | Description |
|---|---|---|
| census_year | int | January of the census |
| source_file, source_row | string, int | Where the value came from |
| urn | string | URN as published |
| laestab | string | As published; built from the LA code and establishment number where a year has no LAESTAB column |
| published_field | string | The column name as published (`Total pupils`, `School_Action_Plus`, `Statement / EHC plan`, `EHC_Primary_need_asd`, `Prov_SEMH` …) |
| field | string | The field it maps to: `total_pupils`, `sen_support`, `school_action`, `school_action_plus`, `sen_without_statement`, `statement_or_ehc_plan`, `primary_need_<x>`, `ehc_primary_need_<x>`, `sen_support_primary_need_<x>`, `provision_<x>`, `sen_unit`, `resourced_provision`, `*_pupils`, or a school detail (`school_name`, `old_la_code`, `phase_type_grouping`, `type_of_establishment` …). Two unnamed trailing columns in the 2026 file are kept as `unnamed_80`, `unnamed_81` |
| value | string | As published, including codes (`x`, `.`, `..`, `NULL`) and the 2012 file's thousands separators |
| release | string | Partition key |

Need codes `<x>`, as published: `spld` specific learning difficulty, `mld` moderate, `sld` severe, `pmld` profound and multiple, `semh` social, emotional and mental health (from 2015; `besd` behaviour, emotional and social difficulties before), `slcn` speech, language and communication needs, `hi` hearing, `vi` vision, `msi` multi-sensory impairment, `pd` physical disability, `asd` autistic spectrum disorder, `oth` other, `nsa` SEN support but no specialist assessment of type of need (from 2015), `ds` Down syndrome (2026), `miss` missing (2012).

## Common queries

What each year published for one school:

```sql
select census_year, field, published_field, value
from incoming.dfe_sen_schools_values
where urn = '135080'
order by census_year, field
```

## Source ETL / code

`github.com/dantelore/gov-etl`, `dfe_sen_schools/dfe_sen_schools_load.py`. Each published column name is mapped to a field. Before uploading, the loader fails on a column it doesn't know, two columns mapping to one field, a malformed or repeated URN or LAESTAB, a ragged row, or a count that is neither a number nor a known code. Reloading a release replaces it. The same script rebuilds the lake table and runs the checks.

```bash
python dfe_sen_schools/dfe_sen_schools_load.py
python dfe_sen_schools/dfe_sen_schools_load.py --lake-only
```

## Freshness & update cadence

Annual: January census, published in June. Rerun the loader after a new release; a new EES release is picked up by itself. Loaded 2026-12-04.

## Running costs (estimated)

From the S3 size on 2026-12-04. Method: [gov-etl README](README.md#running-costs).

| Item | Basis | Est. $/month |
|---|---|---|
| S3 storage | 0.136 GB (source files 0.090, Parquet 0.047), 32 objects | $0.003 |
| **Total** | | **$0.003** |

## Known issues & caveats

- **The SEN framework changed in 2014–2015.** Before January 2015 there was School Action and School Action Plus, and statements. From 2015 they were replaced by SEN support and EHC plans, which phased in alongside statements until 2018. The counts are not continuous across the change.
- **Primary need covers different pupils over time.** To 2019 it covers pupils with a statement or EHC plan plus School Action Plus or SEN support (School Action pupils had no recorded need). From 2020 it is split into EHC plan and SEN support counts. Categories were renamed (BESD → SEMH in 2015) and added (`nsa` 2015, `ds` 2026). They are kept as published, not mapped onto each other.
- **Suppression and rounding**: counts of 1 or 2 (and secondary suppressions) are `x`. The 2011–2017 files round counts to the nearest 5: total pupils in all those years, and the SEN counts mostly from 2013. From 2018 the counts are unrounded.
- **January census**: counts are at the January census, so they differ from the May SCAP figures.
- Independent schools report SEN at school level, without the detail state schools give.

## Interested parties

| Consumer | Contact | Notes |
|---|---|---|
| Thatcham analysis (thatchamplan.co.uk) | Dan | SEN mix by school alongside rolls and preferences |

## Status

Active.
