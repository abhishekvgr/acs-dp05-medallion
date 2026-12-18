# Data model

Same model in all three stacks. Names below are the Postgres ones (`silver.fact_dp05_estimate`).
Databricks uses `acs_dp05.silver.fact_dp05_estimate`, and Fabric uses `lh_dp05_silver.fact_dp05_estimate`.

## Source quirks that shaped the design

| Quirk | Consequence |
|---|---|
| The `data.census.gov` Excel export encodes the row hierarchy **only** as cell indentation (0–4) | The parser reads `alignment.indent` with openpyxl. `pandas.read_excel` and Spark can't see it. |
| Labels repeat ("Male" ×4, "One race" ×2) | Measures are keyed on the **label path** (`SEX AND AGE > Total population > 65 years and over > Male`), mapped to a readable `measure_code` in `source/reference/dp05_measure_catalog.csv`. |
| Values are display strings: `341,784,859`, `±41,340`, `49.1%`, `*****`, `(X)` | Bronze keeps them as text. Silver parses them: `*****` means a controlled estimate with MOE 0, and `(X)` becomes NULL. |
| Universe rows carry a count, not a %, in the Percent column | `percent` is only parsed when the cell ends in `%`. |
| 2024 added detailed White/Black groups (99 → 113 rows) | `dim_measure.first_available_year`. Growth for those groups starts in 2025. |

## Layers

```mermaid
flowchart LR
  subgraph Bronze["Bronze · one table per vintage (text)"]
    b23[dp05_acs1y_2023]
    b24[dp05_acs1y_2024]
    b25[dp05_acs1y_2025]
  end
  subgraph Silver["Silver · star schema"]
    stg[stg_dp05__rows] --> lp[int_dp05__label_paths]
    lp --> f[fact_dp05_estimate]
    cat[(dp05_measure_catalog)] --> dm[dim_measure]
    geo[(geography_codes)] --> dg[dim_geography]
    stg --> dy[dim_survey_year]
  end
  subgraph Gold["Gold · analytics"]
    k[gold_kpi_scorecard ★]
    ph[gold_population_housing_trend]
    age[gold_age_structure_trend]
    race[gold_race_ethnicity_trend]
    div[gold_diversity_index_trend]
    orig[gold_detailed_origin_growth]
    sex[gold_sex_ratio_trend]
    cvap[gold_voting_age_citizen_trend]
  end
  b23 & b24 & b25 --> stg
  f --> k & ph & age & race & div & orig & sex & cvap
  dm --> f
  dg --> f
```

```mermaid
erDiagram
  dim_survey_year ||--o{ fact_dp05_estimate : survey_year
  dim_geography   ||--o{ fact_dp05_estimate : geo_id
  dim_measure     ||--o{ fact_dp05_estimate : measure_code
  dim_measure     ||--o{ dim_measure : parent_measure_code

  fact_dp05_estimate {
    smallint survey_year PK
    text geo_id PK
    text measure_code PK
    numeric estimate
    numeric moe "90% margin of error"
    numeric percent
    numeric percent_moe
    boolean is_moe_controlled
    numeric lower_bound_90
    numeric upper_bound_90
    numeric cv_pct
  }
  dim_measure {
    text measure_code PK
    text label_path
    text display_label
    text parent_measure_code
    text measure_type "count | ratio | median"
    text analytic_group "age_band, ethnicity_exclusive, ..."
    smallint first_available_year
  }
  dim_survey_year {
    smallint survey_year PK
    text dataset_id
    text file_sha256
    boolean has_detailed_white_black_groups
  }
  dim_geography {
    text geo_id PK
    text geography_name
    text summary_level
  }
```

## Metric definitions (Gold)

**North Star: persons per housing unit** = total population ÷ total housing units.
It is the one DP05 number that ties the demographic half of the table to its housing half. A rising value means population is outgrowing the housing stock (crowding and affordability pressure). A falling value means supply is catching up.

| Metric | Definition | Table |
|---|---|---|
| Housing gap (pp) | population YoY % − housing units YoY % | `gold_population_housing_trend` |
| Growth index | value ÷ base-year value × 100 | `gold_population_housing_trend` |
| CAGR % | (value / base)^(1/years) − 1 | several |
| Youth / old-age / total dependency ratio | (<18), (65+), (<18 + 65+) per 100 people aged 18–64 (DP05's working-age cut; the UN uses 15–64) | `gold_kpi_scorecard` |
| Aging index | 65+ per 100 under-18 | `gold_kpi_scorecard` |
| Diversity index (Simpson) | 1 − Σ pᵢ² over the 8 mutually exclusive Hispanic-origin × race groups | `gold_diversity_index_trend` |
| Effective number of groups | 1 / Σ pᵢ² | `gold_diversity_index_trend` |
| Significant change (90%) | z = Δ / (√(MOE₁² + MOE₂²) / 1.645); significant when \|z\| > 1.645 (Census "Comparing ACS Data" method) | `gold_detailed_origin_growth` |
| CV % | (MOE / 1.645) / estimate × 100 | `fact_dp05_estimate` |
| CVAP share of adults | citizen voting-age population ÷ population 18+ | `gold_kpi_scorecard` |

## Numeric contract

`contracts/gold_contract.yml` fixes the gold column names and types (`decimal(18,4)` / `bigint` / ...) and each table's grain.
- **How values are computed:** every ratio is computed in double precision and rounded half-up to 4 decimals at the end. Postgres `numeric` and Spark `decimal` propagate scale differently, but they agree on IEEE doubles. That is what makes the three stacks' gold outputs match.
- **How parity is checked:** `scripts/compare_gold_outputs.py` checks the outputs with a tolerance of 0.0001. In practice there were no differences at all.
