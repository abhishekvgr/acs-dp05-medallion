# Medallion pipeline compared: Airflow + dbt vs Databricks vs Microsoft Fabric

One medallion pipeline built three ways, on **Airflow + dbt (Postgres)**, **Databricks** and **Microsoft Fabric**. Each one turns the U.S. Census demographic and housing estimates (DP05) into bronze → silver → gold layers.
- All three Gold layers are **identical**, verified row by row.
- Every stack was deployed and run for real, with build, deploy and run times measured.
- A Power BI report (Direct Lake on Fabric) presents the analysis and the benchmarks.

| | |
|---|---|
| Data | ACS 1-year DP05, United States, 2023 / 2024 / 2025 (`source/raw/`) |
| North Star | **Persons per housing unit**: 2.3045 → 2.3178 → 2.3058 |
| Gold parity | 8/8 tables match across all three stacks (0 differences) |
| Report | [`docs/ACS_DP05_Insights.pdf`](docs/ACS_DP05_Insights.pdf) (6 pages), source in [`powerbi/`](powerbi/) |
| Comparison | [`docs/tool_comparison.md`](docs/tool_comparison.md) |

## Headline results

| | Airflow + dbt | Databricks | Fabric (F2) |
|---|---:|---:|---:|
| End-to-end run, median of 3 | **8.4 s** | 120.8 s | 544.8 s |
| Cold run | 8.4 s | 163.2 s | 544.8 s |
| Time to first green build | 8.8 min | **7.8 min** | 32.2 min |
| Deploy / setup | 68 s | **4.8 s** | 96 s |
| Scorecard (13 attributes, 1–5) | **53** | 52 | 41 |

![Benchmarks page of the Power BI report](docs/benchmarks_page.png)

At 325 source rows, these timings measure platform overhead (scheduler, serverless start-up, Spark sessions), not engine throughput. See the [comparison](docs/tool_comparison.md) for how this changes at county/tract scale, and for which tool fits which situation.

## What the data says (2023 → 2025)

- **Housing vs people.** Population outgrew housing in 2024 (+1.55% vs +0.97%). In 2025, housing grew faster (+1.01% vs +0.49%), so the North Star dipped back to 2.3058.
- **Ageing.** The aging index rose from 81.6 to 90.4 people aged 65+ per 100 under-18, and the old-age dependency ratio from 29.2 to 31.5.
- **Diversity.** The Simpson index rose from 0.616 to 0.635, and the Hispanic share reached 20.5%.
- **Detailed groups.** The largest statistically significant 2025 gains in absolute numbers were Mexican (+799k), Other Hispanic (+567k) and Puerto Rican (+462k), using an MOE-based z-test at 90%.

## Architecture

```mermaid
flowchart LR
  X[(DP05 .xlsx<br/>source/raw)] --> P[openpyxl parser<br/>keeps cell indent]
  P --> B[Bronze<br/>1 table / year, text]
  B --> S[Silver<br/>dim_survey_year · dim_geography<br/>dim_measure · fact_dp05_estimate]
  C[(measure catalog<br/>source/reference)] --> S
  S --> G[Gold<br/>8 trend & KPI marts]
  G --> E[CSV export] --> V{{compare_gold_outputs.py}}
  G --> PBI[Power BI · Direct Lake]
```

| Stack | Bronze | Silver / Gold | Orchestration | Deploy |
|---|---|---|---|---|
| [`airflow_dbt/`](airflow_dbt/) | Python COPY into Postgres | dbt models + tests | Airflow 3 DAG | `docker compose up` |
| [`databricks/`](databricks/) | notebook → Delta (UC) | Spark SQL notebooks + assertions | Jobs | `databricks bundle deploy` |
| [`fabric/`](fabric/) | notebook → Delta (Lakehouse) | Spark SQL notebooks + assertions | Data pipeline | `deploy/deploy_fabric.py` |

What all three share, and why the outputs come out identical:
- [`source/reference/dp05_measure_catalog.csv`](source/reference/): DP05 rows have no IDs in the Excel export, and labels repeat. Each row is therefore keyed by its *label path*, rebuilt from cell indentation, and mapped to a stable `measure_code`.
- [`contracts/gold_contract.yml`](contracts/gold_contract.yml): gold column names, types, grain and rounding. Ratios are computed as doubles and rounded half-up to 4 decimal places.
- [`docs/data_model.md`](docs/data_model.md): ERD, metric definitions and source quirks.

## Quickstart

```bash
python3.12 -m venv .venv && .venv/bin/pip install openpyxl pandas pyyaml pytest psycopg2-binary dbt-postgres ms-fabric-cli
.venv/bin/pytest -q tests
```

**Airflow + dbt** (Docker):
```bash
cd airflow_dbt && docker compose up -d --build      # UI: http://localhost:8080 (admin/admin)
python ../benchmarks/collectors/airflow_collector.py --runs 1
```

**Databricks** (CLI profile with Unity Catalog + serverless):
```bash
cd databricks && databricks bundle deploy && databricks bundle run dp05_medallion
```

**Fabric** (`fab auth login`, capacity running):
```bash
python fabric/deploy/deploy_fabric.py --capacity <capacity-name>
python benchmarks/collectors/fabric_collector.py --runs 1
python powerbi/deploy_powerbi.py          # benchmarks + Direct Lake model + report
python powerbi/export_pdf.py
```

**Check parity** for any stack:
```bash
python scripts/compare_gold_outputs.py tests/expected_gold <stack>/output/gold
```

## Repo map

```
source/          raw workbooks + shared reference data
contracts/       gold contract (shared spec)
airflow_dbt/     docker compose, DAG, ingestion, dbt project
databricks/      asset bundle, notebooks
fabric/          lakehouses, notebooks, pipeline (Fabric Git format), deploy script
powerbi/         report-as-code generator (TMDL + PBIR), deploy + PDF export
benchmarks/      build/deploy/run logs, collectors, summary, tool scorecard
scripts/         catalog builder, gold parity checker
tests/           parser tests + reference gold output
docs/            data model, tool comparison, report PDF
```

## Notes

- **Dataset choice:** the Census stopped publishing 3-year ACS estimates after 2013, so this uses the 1-year DP05 data profiles.
- **Comparing years:** ACS figures are survey estimates with published 90% margins of error. The Gold layer carries MOE, CV and significance tests so that trends aren't over-read.
- **Live report:** the Power BI report is deployed in the `ws_acs_dp05` Fabric workspace. The capacity is paused when not in use, so resume it to view the report live.
