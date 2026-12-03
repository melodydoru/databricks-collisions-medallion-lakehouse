# Transport Canada Road Safety Data Lakehouse

An end-to-end data pipeline and dashboard built in Databricks using the
Bronze → Silver → Gold (medallion) architecture on Canada's National
Collision Database (NCDB), 2019 and 2020, combined with Statistics Canada
population estimates.

## Business problem
Transport Canada has limited campaign and policy money and needs to aim it at
the times, conditions and groups where serious collisions are most likely.
But the collision records are coded values spread across separate yearly
files, so the patterns are hard to see.

This project builds a lakehouse that cleans and decodes the records and
summarizes collisions by month, weekday, hour, weather and road conditions,
and by age group and sex, so Transport Canada can decide where and when its
road safety work should focus.

**Intended users**
- Campaign teams: age group, sex and timing results for targeted safety campaigns
- Policy analysts: condition and trend results to focus road safety policy
- Enforcement and road operations partners: timing and weather results

## Data sources
| Dataset | Source | Use |
|---|---|---|
| NCDB collisions 2019 and 2020 (CSV) | Transport Canada, open.canada.ca | Primary data. Each row is one person in one collision (471,046 rows) |
| Population estimates by age and sex | Statistics Canada | Converts counts into rates per 100,000 people |
| Code lookup table | Built from the NCDB data dictionary | Turns codes like `1` or `QQ` into readable descriptions |
| Monthly weather (24 rows) | **AI-generated** | Illustrative context only |

> **Disclosure:** The weather data is AI-generated, not observed. I used
> generative AI to create national monthly average temperature, rain and
> snowfall for 2019 and 2020 from typical monthly climate values with some
> random variation. I did this because the Environment Canada download only
> returned stations from a couple of provinces for 2019, and the NCDB has no
> location column to match stations to collisions. Each row is labelled as
> illustrative, including on the dashboard. No conclusions in this project
> depend on it.

## Architecture
| Layer | What happens | Tables |
|---|---|---|
| **Bronze** (`capstone_bronze`) | Raw CSVs loaded as received, with `ingestion_timestamp` and `source_file` added to every table | `bronze_collisions_2019`, `bronze_collisions_2020`, `bronze_population`, `bronze_lookup`, `bronze_weather` |
| **Silver** (`capstone_silver`) | Cleaned and standardized | `silver_collisions` (471,046 rows), `silver_population` (80), `silver_lookup` (228), `silver_weather` (24) |
| **Gold** (`capstone_gold`) | Business-ready summary tables | `gold_collisions_monthly_weather`, `gold_collision_rates_by_age_sex`, `gold_collisions_by_conditions`, `gold_collisions_by_hour_weekday` |

Implemented as three notebooks (one per layer) in PySpark and SQL, stored as
Delta tables in Unity Catalog.

## Silver cleaning steps
1. **Unknown and not-applicable codes become null** (`UU`, `U`, `NN`, `N`). Users can't read or average them. `QQ` ("other") is kept because it is a real answer.
2. **Codes padded to two characters** (`1` becomes `01`) because the two years wrote some codes differently and the lookup and weather joins would not match otherwise.
3. **Text columns converted to numbers** (age, vehicle year, number of vehicles) so they can be counted and grouped. Non-numeric values become null.
4. **Dummy records flagged.** The data dictionary uses `NN` for placeholder person and vehicle rows (for example, a parked car has no person), so gold can leave them out of people counts.
5. **Population reshaped** to one row per year, sex and 5-year age group, with total rows removed to avoid double-counting, and ages grouped the same way in both datasets.

## Gold tables and business questions
| Gold table | Business question | Visual |
|---|---|---|
| `gold_collisions_monthly_weather` | When during the year do collisions and fatal collisions peak? | Line and bar charts, counters |
| `gold_collision_rates_by_age_sex` | Which age groups and sex are at the highest risk per 100,000 people? | Grouped bar chart |
| `gold_collisions_by_conditions` | Under which weather and road conditions do collisions happen? | Bar chart |
| `gold_collisions_by_hour_weekday` | At what time of day and day of week do collisions peak? | Heatmap |

## Dashboard
![Dashboard](screenshots/dashboard.png)

**Key findings**
- **185,770 collisions** over 2019 and 2020, **3,223 fatal** (a 1.73% fatality rate).
- Collisions fell sharply in spring 2020, consistent with pandemic restrictions.
- Fatal collisions peak in the summer months in both years.
- Rates per 100,000 are lowest for children, jump at ages 15 to 19 and are highest in the oldest groups. Males are higher than females in most groups.
- Most collisions happen in clear, sunny weather, followed by rain and overcast.
- Collisions peak on weekday afternoons from 3 pm to 5 pm, with Friday at 4 pm the highest.

## Big Data assessment (5 V's)
For this data, no. Volume is small (471,046 rows), velocity is low (published
once a year), variety is low (structured CSV) and veracity is mixed (about
33,000 rows have an unknown age, and the weather data is AI-generated). It
would move toward Big Data with high-volume sources such as traffic sensor
or GPS feeds.

A lakehouse still fits: it keeps the raw files, gives clean Delta tables for
SQL and dashboards, and can hold location, weather and traffic data in
different formats later.

## Ingest and scheduling
This pipeline is **batch**. Notebooks read complete files and can be
scheduled with Databricks Jobs.

| Dataset | Frequency | Update logic |
|---|---|---|
| NCDB collisions | Yearly | Load each new year as its own file, skip files already loaded (via `source_file`), rerun silver, rebuild gold |
| Population estimates | Yearly | Replace the year's values, since earlier estimates get revised |
| Code lookup | Rarely | Reload the whole table |
| Weather | Monthly with real data | Append each new month, join on year and month |

For streaming sources (for example live traffic sensors) I would use
Structured Streaming with Auto Loader and checkpoints, writing into the same
Delta tables.

## Ideas for next steps
- Collision location data, real Environment Canada weather, traffic volume, vehicle registration and gasoline prices
- All NCDB years back to 1999
- Schedule the pipeline with Databricks Jobs

## Tools
Databricks, Apache Spark / PySpark, SQL, Delta Lake, Unity Catalog,
Databricks AI/BI Dashboards

## Context
Capstone project for COMP 3841, Intro to Data Warehouses with Big Data, BCIT.
