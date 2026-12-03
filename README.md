# London Transport Lakehouse

**How do weather and bank holidays change the way Londoners use hire bikes?**

A learning portfolio project built on Databricks Free Edition. It takes six open data
feeds, cleans them in layers and turns them into tables that are easy to report on.

## Results
<!-- RESULTS START -->
*Not generated yet. Run `notebooks/05_report` to fill in KPIs, findings and charts.*
<!-- RESULTS END -->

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
| `01_ingest_reference` | Downloads the open data |
| `02_bronze` | Stores it as received |
| `03_silver` | Cleans, types and removes duplicates |
| `04_gold` | Applies business rules and builds the star schema |
| `05_report` | Draws charts and updates this page |

## Limitations
- Line status is only available from the day collection starts, so it cannot be compared with older journeys.
- Docking station details describe the network today, not at the time of each journey.
- Weather is measured at one central London point.

## Next steps
- [ ] Scheduled job
- [ ] CI/CD with Declarative Automation Bundles and GitHub Actions
- [ ] Power BI report

## Attribution
- Powered by TfL Open Data
- [Weather data by Open-Meteo.com](https://open-meteo.com/)
- Bank holidays from GOV.UK
