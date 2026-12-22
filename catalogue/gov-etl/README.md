# gov-etl

Datasets produced by the [gov-etl](https://github.com/dantelore/gov-etl) pipeline. Open government data from UK public bodies — ONS, OS, HM Land Registry, Environment Agency, DfT, VOA, and others. All datasets are public and licensed under the Open Government Licence unless noted otherwise in the individual entry.

All datasets land in S3 under `s3://dantelore.data.incoming/` and are queryable via Athena (`incoming` database). Modelled tables (`dfe_school_applications_offers`, `dfe_school_census`, `dfe_school_census_year_groups`, `ons_population_estimates_syoa`, `ons_births`, `dfe_school_capacity`, `dfe_school_capacity_forecasts`, `dfe_school_planning_areas`, `gias_establishments`, `gias_links`, `gias_school_lineage`, `ofsted_inspections`, `dfe_sen_schools`, `parent_view_responses`, `parent_view_schools`, `dfe_ks2_schools`, `census_areas`, `nomis_census_commute_flows`, `nomis_census_occupation`, `nomis_census_industry`, `nomis_census_travel_method`, `nomis_census_travel_distance`, `nomis_census_car_availability`) are under `s3://dantelore.data.lake/` (`lake` database), documented in `lake/`; their loader rebuilds them.

## Load cadence

All datasets in this folder are loaded **manually and on an ad-hoc basis**. There are no
scheduled jobs or automatic refreshes. To reload a dataset, run its loader script directly
— see the individual entry for the exact command. Check the source agency's release page
before re-running if you need the latest data.

## Spatial partitioning convention

Point and raster datasets use a shared two-key partition scheme based on 100km OSGB36 grid squares:

| Partition key | Derivation | Range |
|---|---|---|
| `grid_e` | `floor(x_coordinate / 100000)` | 0–6 |
| `grid_n` | `floor(y_coordinate / 100000)` | 0–12 |

Coordinate columns are `x_coordinate` (easting) and `y_coordinate` (northing) in OSGB36 metres (EPSG:27700). Always filter on both partition keys to get pruning. Postcode-anchored datasets use `postcode_area` (e.g. `rg`) instead.

## Datasets

| Dataset | Table | Description |
|---|---|---|
| [house_prices](house_prices.md) | `incoming.house_prices_ppd` | Every residential property sale in England & Wales since 1995 |
| [voa_rating_list](voa_rating_list.md) | `incoming.voa_rating_list_entries` | 2.14M non-domestic properties from the VOA 2026 rating list |
| [ons_postcode_lookup](ons_postcode_lookup.md) | `incoming.ons_postcode_lookup_lookup` | ~2.35M postcodes mapped to MSOA, LAD, region and country |
| [os_code_point_open](os_code_point_open.md) | `incoming.os_code_point_open_codepo` | OSGB coordinates for ~1.8M GB postcodes |
| [os_open_uprn](os_open_uprn.md) | `incoming.os_open_uprn_uprn` | Coordinates for ~42M address points (UPRNs) across GB |
| [ons_bua_boundaries](ons_bua_boundaries.md) | `incoming.ons_bua_boundaries_bua` | Polygon boundaries for 7,775 Built-up Areas in England & Wales |
| [ons_ctyua_boundaries](ons_ctyua_boundaries.md) | `incoming.ons_ctyua_boundaries_ctyua` | Polygon boundaries for 205 Counties and Unitary Authorities (GB) |
| [ons_msoa_boundaries](ons_msoa_boundaries.md) | `incoming.ons_msoa_boundaries_msoa` | Polygon boundaries for 7,264 MSOAs in England & Wales |
| [ons_msoa_income](ons_msoa_income.md) | `incoming.ons_msoa_income_income` | Modelled household income estimates by MSOA (FYE 2023) |
| [ons_inflation](ons_inflation.md) | `incoming.ons_inflation_inflation` | Monthly CPI, CPIH and RPI series from Jun 1948 to present |
| [traffic_census](traffic_census.md) | `incoming.traffic_census_aadf` | Annual average daily vehicle flows, 2000–present, all GB roads |
| [nomis_census_industry](nomis_census_industry.md) | `incoming.nomis_census_industry` | Census 2021 employment by industry sector, all wards in England & Wales |
| [nomis_census_occupation](nomis_census_occupation.md) | `incoming.nomis_census_occupation` | Census 2021 employment by occupation group, all wards in England & Wales |
| [os_terrain_50](os_terrain_50.md) | `incoming.os_terrain_50_terrain50` | 50m DTM elevation for all of GB (~114M points) |
| [ea_lidar_1m](ea_lidar_1m.md) | `incoming.ea_lidar_1m_dtm` | 1m DTM elevation for England (selected areas — currently West Berkshire) |
| [exchange_rates](exchange_rates.md) | `incoming.exchange_rates_frankfurter` | Daily ECB reference rates for 46 currencies vs EUR, 1999–present |
| [world_bank_gdp](world_bank_gdp.md) | `incoming.world_bank_gdp` | World Bank GDP indicators for all countries, 1960 onwards |
| [nomis_census_travel_method](nomis_census_travel_method.md) | `incoming.nomis_census_travel_method` | Census 2021 method of travel to work, by OA, LSOA, MSOA, local authority and ward |
| [nomis_census_travel_distance](nomis_census_travel_distance.md) | `incoming.nomis_census_travel_distance` | Census 2021 distance travelled to work, same geographies |
| [nomis_census_car_availability](nomis_census_car_availability.md) | `incoming.nomis_census_car_availability` | Census 2021 cars or vans per household, same geographies |
| [nomis_census_commute_flows](nomis_census_commute_flows.md) | `incoming.nomis_census_commute_flows` | Census 2021 home-to-workplace flows between output areas, MSOAs and local authorities |
| [stats19](stats19.md) | `incoming.stats19_collisions`, `_vehicles`, `_casualties` | Every reported injury road collision in GB since 1979, with vehicles and casualties |
| [traffic_census_raw_counts](traffic_census_raw_counts.md) | `incoming.traffic_census_raw_counts` | Hourly manual traffic counts by vehicle type on count days, 2000–present |
| [naptan_stops](naptan_stops.md) | `incoming.naptan_stops` | Every public transport stop in GB (436k, incl. inactive) with location |
| [dft_journey_times_lsoa](dft_journey_times_lsoa.md) | `incoming.dft_journey_times_lsoa` | Modelled travel times from each LSOA in England to key services (2019 edition, the latest) |
| [dft_bus_statistics_la](dft_bus_statistics_la.md) | `incoming.dft_bus_statistics_la` | Local bus journeys, vehicle miles and punctuality by local authority, annual |
| [webtris](webtris.md) | `incoming.webtris_counts`, `_daily_flows`, `_hourly_profiles`, `_sites` | Daily flows and hourly profiles at every WebTRIS site in England, plus 15-minute counts and speeds on the M4 (J12–J14) and A34 near Newbury, 2017 onwards |
| [street_manager_permit_events](street_manager_permit_events.md) | `incoming.street_manager_permit_events` | Roadworks permit and works events for every highway authority in England, July 2020 onwards |
| [dft_walking_cycling_la](dft_walking_cycling_la.md) | `incoming.dft_walking_cycling_la` | Share of adults walking and cycling by purpose and frequency, every local authority in England, 2016 onwards |
| [nomis_census_2011_travel](nomis_census_2011_travel.md) | `incoming.nomis_census_2011_travel_method`, `_commute_flows` | Census 2011 method of travel to work (OA to local authority) and home-to-work flows by method (MSOA, local authority) |
| [ons_census_area_lookup_2011_2021](ons_census_area_lookup_2011_2021.md) | `incoming.ons_census_area_lookup_2011_2021` | How 2011 output areas, LSOAs and MSOAs map to 2021 ones |
| [dft_national_travel_survey](dft_national_travel_survey.md) | `incoming.dft_nts_tables`, `incoming.dft_ntas_responses` | Every National Travel Survey table, and National Travel Attitudes Study waves 7–10 |
| [dfe_school_applications_offers](dfe_school_applications_offers.md) | `incoming.dfe_school_applications_offers`, `incoming.dfe_applications_offers_la` | DfE school applications and offers as published: every state school in England (and by LA), 2014 onwards |
| [lake.dfe_school_applications_offers](lake/dfe_school_applications_offers.md) | `lake.dfe_school_applications_offers` | Times each school was named 1st/2nd/3rd/any preference and offers by rank, one row per school, phase and admission year, 2014 onwards |
| [dfe_school_census](dfe_school_census.md) | `incoming.dfe_school_census_values`, `incoming.dfe_school_census_la_year_groups` | DfE January school census as published: every school in England, every published value, January 2012 onwards |
| [lake.dfe_school_census](lake/dfe_school_census.md) | `lake.dfe_school_census` | Headcount, FTE, FSM, EAL and ethnicity, one row per school and January census, 2012 onwards |
| [lake.dfe_school_census_year_groups](lake/dfe_school_census_year_groups.md) | `lake.dfe_school_census_year_groups` | Headcount by NC year group, one row per school, census and year group, with the cohort's Reception entry year, 2012 onwards |
| [ons_population_estimates](ons_population_estimates.md) | `incoming.ons_population_estimates_syoa` | ONS mid-year population estimates by single year of age and sex as published: LSOA and MSOA (2021 boundaries) and LA, mid-2011 onwards |
| [lake.ons_population_estimates_syoa](lake/ons_population_estimates_syoa.md) | `lake.ons_population_estimates_syoa` | Population per LSOA, MSOA and LA, mid-year, sex and single year of age, with the Reception entry year, mid-2011 onwards |
| [ons_births](ons_births.md) | `incoming.ons_births` | ONS live births by mother's area of residence as published: LSOA, MSOA and LA, mid-year (July-June) 1992/93 onwards and calendar year 2013 onwards |
| [lake.ons_births](lake/ons_births.md) | `lake.ons_births` | Live births per LSOA, MSOA and LA and period, with 2011 LSOAs bridged onto 2021 LSOAs where exact and the Reception entry year |
| [dfe_school_capacity](dfe_school_capacity.md) | `incoming.dfe_school_capacity_school`, `_la`, `_forecasts` | DfE school capacity (SCAP, May survey) as published: every school's net capacity and pupils on roll from 2009/10, and LA pupil forecasts by planning area, every vintage from 2013 |
| [lake.dfe_school_capacity](lake/dfe_school_capacity.md) | `lake.dfe_school_capacity` | Net capacity, pupils on roll and unfilled places, one row per school and SCAP year, 2009/10 onwards |
| [lake.dfe_school_capacity_forecasts](lake/dfe_school_capacity_forecasts.md) | `lake.dfe_school_capacity_forecasts` | LA pupil forecasts by planning area/LA, phase, NC year group, vintage and year forecast, with the outturn alongside, vintages 2013 onwards |
| [lake.dfe_school_planning_areas](lake/dfe_school_planning_areas.md) | `lake.dfe_school_planning_areas` | Each school's primary and secondary planning area (code and name), per SCAP year, 2009/10 onwards |
| [gias](gias.md) | `incoming.gias_establishments`, `incoming.gias_links` | DfE Get Information About Schools as published: every establishment (open and closed) and the links between URNs, one snapshot per load |
| [lake.gias_establishments](lake/gias_establishments.md) | `lake.gias_establishments` | One row per URN, latest snapshot: type, status, open/close dates, phase, capacity, trust, postcode, coordinates |
| [lake.gias_links](lake/gias_links.md) | `lake.gias_links` | Predecessor/successor/merger links between URNs, latest snapshot |
| [lake.gias_school_lineage](lake/gias_school_lineage.md) | `lake.gias_school_lineage` | URN to a stable school lineage id across academy conversion and re-brokering |
| [ofsted_inspections](ofsted_inspections.md) | `incoming.ofsted_inspections_values` | Ofsted state-funded school inspections management information as published, long, every file since 2005 |
| [lake.ofsted_inspections](lake/ofsted_inspections.md) | `lake.ofsted_inspections` | One row per inspection since September 2005, each grading scheme's judgements as published |
| [dfe_sen_schools](dfe_sen_schools.md) | `incoming.dfe_sen_schools_values` | DfE special educational needs in England, school-level files as published, January 2011 onwards |
| [lake.dfe_sen_schools](lake/dfe_sen_schools.md) | `lake.dfe_sen_schools` | SEN support and statements/EHC plans by school and January census, with primary need, 2011 onwards |
| [ofsted_parent_view](ofsted_parent_view.md) | `incoming.ofsted_parent_view_values` | Ofsted Parent View management information, every file since 2014/15; school-level answers as published from January 2018 |
| [lake.parent_view_responses](lake/parent_view_responses.md) | `lake.parent_view_responses` | Parent View: % of submissions per answer, by school, period, question and option, 2018 onwards |
| [lake.parent_view_schools](lake/parent_view_schools.md) | `lake.parent_view_schools` | Parent View by school and period: submissions, % recommend, % happy, % safe |
| [dfe_ks2_schools](dfe_ks2_schools.md) | `incoming.dfe_ks2_schools_values` | DfE key stage 2 attainment by school (EES performance and school information data sets) as published |
| [lake.dfe_ks2_schools](lake/dfe_ks2_schools.md) | `lake.dfe_ks2_schools` | KS2 results by school and year, 2023-2026: RWM expected/higher, progress (2023, 2026), disadvantaged pupils |
| [ons_output_area_lookup_2021](ons_output_area_lookup_2021.md) | `incoming.ons_output_area_lookup_2021` | Which LSOA, MSOA, ward, local authority and town (built-up area) each 2021 output area is in |
| [lake.census_areas](lake/census_areas.md) | `lake.census_areas` | One row per Census 2021 area (OA to local authority) with its town, local authority and region |
| [lake.nomis_census_commute_flows](lake/nomis_census_commute_flows.md) | `lake.nomis_census_commute_flows` | Census 2021 home-to-workplace flows with names and towns at both ends, and live-and-work-in-the-same-area flags |
| [lake.nomis_census_occupation](lake/nomis_census_occupation.md) | `lake.nomis_census_occupation` | Census 2021 occupation of residents by ward, with town and local authority |
| [lake.nomis_census_industry](lake/nomis_census_industry.md) | `lake.nomis_census_industry` | Census 2021 industry of residents by ward, with town and local authority |
| [lake.nomis_census_travel_method](lake/nomis_census_travel_method.md) | `lake.nomis_census_travel_method` | Census 2021 method of travel to work by area, with town and local authority |
| [lake.nomis_census_travel_distance](lake/nomis_census_travel_distance.md) | `lake.nomis_census_travel_distance` | Census 2021 distance travelled to work by area, with town and local authority |
| [lake.nomis_census_car_availability](lake/nomis_census_car_availability.md) | `lake.nomis_census_car_availability` | Census 2021 cars or vans per household by area, with town and local authority |
| [pct](pct.md) | `incoming.pct_commute_zones`, `_commute_od`, `_school_zones`, `_schools`, `_route_network` | Propensity to Cycle Tool: cycling now (2011) and under scenarios, by area, home-work pair, school and road segment |
| [osm](osm.md) | `incoming.osm_paths`, `incoming.osm_points` | OpenStreetMap roads and paths (6.6M ways) with cycling tags and node IDs, plus crossings, barriers and cycle parking, England |
| [osm_path_gradients](osm_path_gradients.md) | `incoming.osm_path_gradients` | Climb and steepest 50 m of every road and path where the 1m lidar is loaded |

## Running costs

Estimated from measurements taken 2026-11-05, at AWS eu-west-1 list prices in USD, excluding tax and the free tier:

| Component | Basis | Price |
|---|---|---|
| S3 storage | Size of each table's S3 location | $0.023 per GB-month |
| S3 writes / reads | New files and Athena result files; objects read by nightly rebuilds | $0.005 per 1,000 PUTs; $0.0004 per 1,000 GETs |
| Lambda | Invocations × average duration × memory (CloudWatch, last 30 days) | $0.0000166667 per GB-second + $0.20 per million requests |
| Athena | Bytes scanned by each pipeline query (Athena query history, last 30 days); 10 MB minimum per query; DDL such as `ADD PARTITION` is free | $5 per TB scanned |
| CloudWatch Logs | Log ingestion per Lambda (CloudWatch, last 30 days) | $0.57 per GB |

Lambdas that load several tables are split evenly between them; a model Lambda is split by bytes scanned per table. The free tier currently covers all Lambda usage, so Lambda is billed at about $0 in practice. Each entry's **Running costs (estimated)** section has the per-table breakdown.

| Dataset | Layer | Est. $/month |
|---|---|---|
| [ea_lidar_1m](ea_lidar_1m.md) | incoming | $0.091 |
| [house_prices](house_prices.md) | incoming | $0.037 |
| [os_open_uprn](os_open_uprn.md) | incoming | $0.025 |
| [ons_bua_boundaries](ons_bua_boundaries.md) | incoming | $0.005 |
| [os_terrain_50](os_terrain_50.md) | incoming | $0.004 |
| [voa_rating_list](voa_rating_list.md) | incoming | $0.003 |
| [traffic_census](traffic_census.md) | incoming | $0.001 |
| [os_code_point_open](os_code_point_open.md) | incoming | $0.001 |
| [ons_postcode_lookup](ons_postcode_lookup.md) | incoming | <$0.001 |
| [ons_msoa_boundaries](ons_msoa_boundaries.md) | incoming | <$0.001 |
| [exchange_rates](exchange_rates.md) | incoming | <$0.001 |
| [ons_ctyua_boundaries](ons_ctyua_boundaries.md) | incoming | <$0.001 |
| [ons_msoa_income](ons_msoa_income.md) | incoming | <$0.001 |
| [world_bank_gdp](world_bank_gdp.md) | incoming | <$0.001 |
| [nomis_census_industry](nomis_census_industry.md) | incoming | <$0.001 |
| [nomis_census_occupation](nomis_census_occupation.md) | incoming | <$0.001 |
| [ons_inflation](ons_inflation.md) | incoming | <$0.001 |
| [stats19](stats19.md) | incoming | $0.038 |
| [webtris](webtris.md) | incoming | $0.010 |
| [traffic_census_raw_counts](traffic_census_raw_counts.md) | incoming | $0.002 |
| [street_manager_permit_events](street_manager_permit_events.md) | incoming | $0.177 |
| [naptan_stops](naptan_stops.md) | incoming | $0.001 |
| [dft_journey_times_lsoa](dft_journey_times_lsoa.md) | incoming | $0.001 |
| [nomis_census_travel_method](nomis_census_travel_method.md) | incoming | <$0.001 |
| [nomis_census_travel_distance](nomis_census_travel_distance.md) | incoming | <$0.001 |
| [nomis_census_car_availability](nomis_census_car_availability.md) | incoming | <$0.001 |
| [nomis_census_commute_flows](nomis_census_commute_flows.md) | incoming | $0.002 |
| [dft_bus_statistics_la](dft_bus_statistics_la.md) | incoming | <$0.001 |
| [dft_walking_cycling_la](dft_walking_cycling_la.md) | incoming | <$0.001 |
| [nomis_census_2011_travel](nomis_census_2011_travel.md) | incoming | <$0.001 |
| [ons_census_area_lookup_2011_2021](ons_census_area_lookup_2011_2021.md) | incoming | <$0.001 |
| [dft_national_travel_survey](dft_national_travel_survey.md) | incoming | <$0.001 |
| [pct](pct.md) | incoming | $0.006 |
| [osm](osm.md) | incoming | $0.029 |
| [osm_path_gradients](osm_path_gradients.md) | incoming | <$0.001 |
| [dfe_school_applications_offers](dfe_school_applications_offers.md) | incoming | $0.002 |
| [dfe_school_applications_offers](lake/dfe_school_applications_offers.md) | lake | <$0.001 |
| [dfe_school_census](dfe_school_census.md) | incoming | $0.014 |
| [dfe_school_census](lake/dfe_school_census.md) | lake | <$0.001 |
| [dfe_school_census_year_groups](lake/dfe_school_census_year_groups.md) | lake | $0.002 |
| [ons_population_estimates](ons_population_estimates.md) | incoming | $0.016 |
| [ons_population_estimates_syoa](lake/ons_population_estimates_syoa.md) | lake | $0.004 |
| [ons_births](ons_births.md) | incoming | $0.005 |
| [ons_births](lake/ons_births.md) | lake | <$0.001 |
| [dfe_school_capacity](dfe_school_capacity.md) | incoming | $0.013 |
| [dfe_school_capacity](lake/dfe_school_capacity.md) | lake | <$0.001 |
| [dfe_school_capacity_forecasts](lake/dfe_school_capacity_forecasts.md) | lake | <$0.001 |
| [dfe_school_planning_areas](lake/dfe_school_planning_areas.md) | lake | <$0.001 |
| [gias](gias.md) | incoming | $0.002 |
| [gias_establishments](lake/gias_establishments.md) | lake | <$0.001 |
| [gias_links](lake/gias_links.md) | lake | <$0.001 |
| [gias_school_lineage](lake/gias_school_lineage.md) | lake | <$0.001 |
| [ofsted_inspections](ofsted_inspections.md) | incoming | $0.006 |
| [ofsted_inspections](lake/ofsted_inspections.md) | lake | <$0.001 |
| [dfe_sen_schools](dfe_sen_schools.md) | incoming | $0.003 |
| [dfe_sen_schools](lake/dfe_sen_schools.md) | lake | <$0.001 |
| [ofsted_parent_view](ofsted_parent_view.md) | incoming | $0.003 |
| [parent_view_responses](lake/parent_view_responses.md) | lake | $0.001 |
| [parent_view_schools](lake/parent_view_schools.md) | lake | <$0.001 |
| [dfe_ks2_schools](dfe_ks2_schools.md) | incoming | $0.003 |
| [dfe_ks2_schools](lake/dfe_ks2_schools.md) | lake | <$0.001 |
| [ons_output_area_lookup_2021](ons_output_area_lookup_2021.md) | incoming | <$0.001 |
| [census_areas](lake/census_areas.md) | lake | <$0.001 |
| [nomis_census_commute_flows](lake/nomis_census_commute_flows.md) | lake | $0.003 |
| [nomis_census_occupation](lake/nomis_census_occupation.md) | lake | <$0.001 |
| [nomis_census_industry](lake/nomis_census_industry.md) | lake | <$0.001 |
| [nomis_census_travel_method](lake/nomis_census_travel_method.md) | lake | <$0.001 |
| [nomis_census_travel_distance](lake/nomis_census_travel_distance.md) | lake | <$0.001 |
| [nomis_census_car_availability](lake/nomis_census_car_availability.md) | lake | <$0.001 |
| **Total** | | **$0.51** |

The datasets added on 2026-11-12 and 2026-11-13 (from `stats19` down) were measured on those days; `dfe_school_applications_offers`, `dfe_school_census`, `ons_population_estimates`, `ons_births`, `dfe_school_capacity`, `gias`, `dfe_sen_schools` and `ofsted_parent_view` on 2026-12-04; `ofsted_inspections` and `dfe_ks2_schools` on 2026-12-21; `ons_output_area_lookup_2021` and the Census 2021 lake tables on 2026-12-22.
