# 🎲 BoardGame 45M Review & Rating Pipeline

> **Memory-Aware R Data Engineering & BI Workflow:** Aggregating **45,142,227** raw review and rating records into **405,144** unified user summaries on **4GB RAM** at **$0 cloud cost**.

![R Version](https://img.shields.io/badge/R-4.6.1-276DC3?style=flat&logo=r&logoColor=white)
![Tidyverse](https://img.shields.io/badge/Tidyverse-ETL-1A162D?style=flat&logo=rstudio&logoColor=white)
![RAM Footprint](https://img.shields.io/badge/Peak_RAM-1.67_GiB-success?style=flat)
![Cloud OpEx](https://img.shields.io/badge/Cloud_Cost-$0-blue?style=flat)

---

## 👨‍💻 1. Developer Profile

**Niaz Mohammad Shoyab**  
*Data Analyst & Pipeline Architect*

> *"Processing 20M–57M+ rows on ~2GB workable RAM with $0 cloud OpEx—turning hardware constraints into memory-aware data engineering."*

* **LinkedIn:** [linkedin.com/in/niaz-shoyab-495061b8](https://www.linkedin.com/in/niaz-shoyab-495061b8)
* **GitHub:** [github.com/talkmridul-bit](https://github.com/talkmridul-bit)
* **Email:** [talkmridul@gmail.com](mailto:talkmridul@gmail.com)

---

## 💻 2. Machine Spec & Hardware Constraints

This pipeline was engineered and benchmarked on an entry-level local workstation without cloud clusters, distributed Spark nodes, or paid database instances:

| Component | Specification | Engineering Impact |
| :--- | :--- | :--- |
| **Processor** | Intel Core i3 @ 1.2GHz | Entry-level local CPU requiring vectorized single-pass operations |
| **Total Physical RAM** | 4.0 GB | Strict physical ceiling; high risk of out-of-memory (OOM) crashes |
| **Workable Headroom** | ~2.0 GB Free | Remaining available RAM after Windows OS overhead |
| **Cloud Infrastructure** | Zero Cloud ($0 OpEx) | 100% offline local disk CSV ingestion, processing, and export |

---

## 🏗️ 3. System Architecture

To prevent memory spikes when joining tens of millions of rows on a 4GB machine, the architecture follows a **Pre-Aggregate-Before-Join** pattern—reducing raw data volume by **99.10%** prior to relational merging:

```text
┌──────────────────────────────┐     ┌──────────────────────────────┐
│   1. DUAL CSV INGESTION      │     │   2. CLEAN & PRE-AGGREGATE   │
│ • Reviews: 26,200,012 rows   │ ──▶ │ • Reviews → 411,375 users    │
│ • Ratings: 18,942,215 rows   │     │ • Ratings → 555,482 users    │
└──────────────────────────────┘     └──────────────┬───────────────┘
                                                    │
┌──────────────────────────────┐     ┌──────────────▼───────────────┐
│   4. BI-READY CSV EXPORT     │     │   3. RELATIONAL INNER JOIN   │
│ • 405,144 rows × 5 columns   │ ◀── │ • Join on user == Username   │
│ • 99.10% total row reduction │     │ • Zero RAM spike execution   │
└──────────────────────────────┘     └──────────────────────────────┘
```

### Key Architectural Highlights
* **Input Volume:** `45,142,227` total raw rows (`26.20M` reviews + `18.94M` ratings).
* **Compression Ratio:** `99.10%` row reduction (`45.14M` raw rows compressed down to `405,144` active user profiles).
* **Output Artifact:** `boardgame_45M_final_data_pipeline.csv` (compact 5-column BI-ready table).

---

## ⚙️ 4. R Data Pipeline (`Boardgame_45M_data_pipeline_script.R`)

### Part 1: Dual Raw Ingestion & Schema Audit
Loads both raw datasets into RStudio and verifies data types immediately via `glimpse()`.

```r
library(tidyverse)
library(readr)

# Load 26.20M reviews & 18.94M ratings
data_raw_review <- read_csv(file.choose())
glimpse(data_raw_review)

data_raw_rating <- read_csv(file.choose())
glimpse(data_raw_rating)
```

### Part 2: 26.20M Reviews Cleaning & Rollup
Filters out missing user/game keys, deduplicates records, and aggregates unique games reviewed and total review volume per user (`411,375` unique reviewers).

```r
cleaned_boardgame_26M_review_data <- data_raw_review %>%
  filter(!is.na(user), !is.na(ID)) %>%
  distinct() %>%
  group_by(user) %>%
  summarise(
    Unique_games_26M_Review = n_distinct(ID),
    Total_Review_26M_Review = n(),
    .groups = 'drop'
  )
```

### Part 3: 18.94M Ratings Cleaning & Rollup
Drops zero/invalid ratings and null usernames, deduplicates entries, and calculates mean rating score and total rating count per user (`555,482` rated users).

```r
cleaned_boardgame_18M_rating_data <- data_raw_rating %>%
  filter(Rating > 0, !is.na(Username)) %>%
  distinct() %>%
  group_by(Username) %>%
  summarise(
    Avg_Rating_18M = mean(Rating),
    Total_Rating_18M = n(),
    .groups = 'drop'
  )
```

### Part 4: Relational Inner Join & Final CSV Export
Merges the two pre-aggregated user tables on user keys (`405,144` matched users) and writes the final BI-ready dataset to disk.

```r
join_report <- cleaned_boardgame_26M_review_data %>%
  inner_join(cleaned_boardgame_18M_rating_data, by = c("user" = "Username"))

write.csv(
  join_report,
  'boardgame_45M_final_data_pipeline.csv',
  row.names = FALSE
)

getwd()
```

---

## 📊 5. Live RStudio Console Telemetry & Global Environment

Captured directly from the live RStudio (`R 4.6.1`) session running in `D:/R files`:

### Resource & Environment Telemetry
* **Active RStudio Memory Footprint:** `1.67 GiB` (completed with **0 crashes** under a 4GB system limit)
* **`data_raw_review`:** `26,200,012 obs. of 6 variables`
* **`data_raw_rating`:** `18,942,215 obs. of 3 variables`
* **`cleaned_boardgame_26M_review_data`:** `411,375 obs. of 3 variables`
* **`cleaned_boardgame_18M_rating_data`:** `555,482 obs. of 4 variables`
* **`join_report` (Final Output):** `405,144 obs. of 5 variables`

### Console Output Preview (`join_report`)
```text
# A tibble: 405,144 × 5
   user          Unique_games_26M_Review Total_Review_26M_Review Avg_Rating_18M Total_Rating_18M
   <chr>                           <int>                   <int>          <dbl>            <int>
 8 -Mal-                               5                       5           2                   2
 9 -Morphling-                       125                     125           7.50              125
10 -PEDROPABLO-                        5                       5          10                   5
# ℹ 405,134 more rows
# ℹ Use `print(n = ...)` to see more rows

> write.csv(join_report, 'boardgame_45M_final_data_pipeline.csv', row.names = FALSE)
> getwd()
[1] "D:/R files"
```

---

## 💡 6. Actionable Insights & Business Takeaways

* **Power Reviewer Cohorts:** Identify and segment super-contributors (such as `-Morphling-` with `125` unique games reviewed and rated) for early-access beta testing and community ambassador programs.
* **Rating vs. Review Depth:** Pairing `Avg_Rating_18M` with `Total_Review_26M_Review` filters out one-off extreme ratings (`2.0` or `10.0` from low-volume accounts) to establish higher-trust weighted game rankings.
* **Instant Local BI Scale:** Compressing `45.14M` raw records into a clean `405,144 × 5` CSV enables sub-second dashboard loading in Power BI, Tableau, or Excel without recurring warehouse compute bills.
* **Business Takeaway:** Reward high-volume, multi-game reviewers to boost long-tail catalog discovery and user retention.
* **Engineering Takeaway:** Pre-aggregating relational streams before joining allows multi-million-row ETL pipelines to run reliably on constrained hardware (`1.67 GiB` RAM) at **$0 cloud OpEx**.