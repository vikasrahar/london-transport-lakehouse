# London Transport Lakehouse

**How do weather and bank holidays change the way Londoners use hire bikes?**

A learning portfolio project built on Databricks Free Edition. It takes six open data
feeds, cleans them in layers and turns them into tables that are easy to report on.

**Built with:** Databricks, PySpark, Delta Lake, Unity Catalog, matplotlib and GitHub

## Results
<!-- RESULTS START -->
### Key numbers

| KPI | Value |
|---|---|
| Period | 2025-05-01 to 2025-05-31 (31 days) |
| Total hires | 852,169 |
| Average hires per day | 27,489 |
| Median hire length | 14 minutes |
| E-bike share | 18% |
| Busiest docking station | Hyde Park Corner, Hyde Park |
| Busiest rail station | Kings Cross St Pancras |

### Findings

- Rainy weekdays averaged **9% fewer** hires than dry weekdays (27,786 vs 30,600; 6 vs 14 days).
- Weekend days averaged **17% fewer** hires than weekdays (24,562 vs 29,756; 9 vs 20 days).
- Bank holidays averaged **40% fewer** hires than weekdays (17,992 vs 29,756; 2 vs 20 days).
- **52%** of weekday hires started in peak hours.

These are patterns in a short period, not proof of cause.

### Charts

![daily journeys](docs/images/daily_journeys.png)

![hourly pattern](docs/images/hourly_pattern.png)

![top docks](docs/images/top_docks.png)

![top rail](docs/images/top_rail.png)

<!-- RESULTS END -->

## What the numbers suggest
- Weekdays look commuter-driven: 52% of weekday hires start in just six peak hours.
- Bank holidays and weekends were quieter than working weekdays.
- Rainy weekdays saw somewhat fewer hires, but there were only 6 of them.

## Data quality
- 859,585 journeys passed cleaning and 1 was quarantined.
- 7,415 hires shorter than 1 minute or longer than 24 hours were left out of reporting.
- Star schema keys are checked for duplicates, and journey start stations for missing matches.

## A problem I solved
TfL file names abbreviate months inconsistently (for example `07Fe16`), which broke my
first downloader. It now reads these safely and reports any name it cannot read.

## How the data flows

```mermaid
flowchart LR
  S[6 open data feeds] --> L[Landing files]
  L --> B[Bronze: as received]
  B --> V[Silver: cleaned]
  V --> G[Gold: star schema]
  G --> R[KPIs and charts]
```

## Data sources
| Source | Used for |
|---|---|
| TfL cycle hire journeys | Every bike hire |
| TfL station footfall | Rail station entries and exits |
| TfL BikePoint API | Docking station location and size |
| TfL line status API | Tube disruption snapshots |
| Open-Meteo | Daily weather |
| GOV.UK bank holidays | Holiday calendar |

## Star schema

```mermaid
erDiagram
  dim_date ||--o{ fact_journey : date_key
  dim_station ||--o{ fact_journey : "start and end station"
  dim_weather ||--o{ fact_journey : date_key
  dim_date ||--o{ fact_station_footfall : date_key
  dim_rail_station ||--o{ fact_station_footfall : rail_station_key
  dim_date ||--o{ fact_line_status : date_key
  dim_line ||--o{ fact_line_status : line_key
```

The rules behind the numbers are in [docs/business_rules.md](docs/business_rules.md).

## Run order
| Notebook | What it does |
|---|---|
| `00_setup` | Creates schemas and folders |
| `01_ingest_reference` | Downloads the open data, including cycle files for the chosen dates |
| `02_bronze` | Stores it as received |
| `03_silver` | Cleans, types and removes duplicates |
| `04_gold` | Applies business rules and builds the star schema |
| `05_report` | Draws charts and updates this page |

## Limitations
- Line status is only available from the day collection starts, so it cannot be compared with older journeys.
- Docking station details describe the network today, not at the time of each journey.
- Weather is measured at one central London point.
- Results cover one month (May 2025), so they say nothing about seasons.
- The bank holiday comparison rests on only 2 days.
- Tube line status is collected and modelled but not yet analysed.

## Progress
- [x] Bronze, silver and gold layers run on Databricks
- [x] Star schema with written business rules
- [x] KPIs and charts from May 2025 data
- [ ] Scheduled job
- [ ] Tests for the cleaning rules
- [ ] CI/CD with Declarative Automation Bundles and GitHub Actions
- [ ] Power BI report

## Attribution
- Powered by TfL Open Data
- [Weather data by Open-Meteo.com](https://open-meteo.com/)
- Bank holidays from GOV.UK
