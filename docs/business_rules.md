# Business rules

These are choices made for this project, not official TfL definitions.

| Rule | Definition | Why |
|---|---|---|
| Genuine hire | Lasts between 1 minute and 24 hours | Removes false starts and docking faults |
| Day type | Bank holiday first, then weekend, otherwise weekday | A holiday Monday does not behave like a Monday |
| Peak hire | Weekday, starting 07:00-09:59 or 16:00-18:59 | Separates commuting hours |
| Round trip | Starts and ends at the same station | Often leisure use |
| Rain band | Dry under 1 mm, light under 5 mm, otherwise heavy | Ignores drizzle |
| Temperature band | Daily maximum: cold under 10 C, mild under 20 C, otherwise warm | Simple grouping |
| Complete day | At least 10% of the median day's hires | Stops part-days lowering averages |
| Weather comparison | Weekdays only | Keeps weekends from distorting it |
| Disrupted line | Status is not Good Service or No Issues | One yes or no flag |
| Footfall period | Only days that also have cycle data | Like-for-like reporting |

## What each fact row means
- `fact_journey`: one bike hire
- `fact_station_footfall`: one rail station on one day
- `fact_line_status`: one status message for one line at one snapshot
