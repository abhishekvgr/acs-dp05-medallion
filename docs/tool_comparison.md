# Airflow + dbt vs Databricks vs Microsoft Fabric

All three stacks were built in the same session and run against the same three DP05 workbooks:
- **Source:** ACS 1-year 2023–2025, 325 source rows.
- **Output:** the same eight Gold tables.
- **Parity:** every stack's Gold export matches the dbt/Postgres reference on **8/8 tables with zero differences** (`scripts/compare_gold_outputs.py`, tolerance 0.0001).

Because the outputs match, the comparison below is only about how each stack gets there.

Every number in this document comes from `benchmarks/*.csv`. The Pipeline Benchmarks page of the Power BI report (`docs/ACS_DP05_Insights.pdf`, page 6) shows the same data.

## Environment

| | Airflow + dbt | Databricks | Fabric |
|---|---|---|---|
| Compute | Docker Desktop on a laptop (Airflow 3.4.1, Postgres 16, dbt-core 1.12 / dbt-postgres 1.11) | Serverless jobs compute, Unity Catalog | F2 capacity (smallest SKU), starter Spark pool |
| Orchestration | Airflow DAG (TaskFlow, dynamic task mapping) | Jobs, deployed with an Asset Bundle | Data pipeline, one notebook activity per layer |
| Transform | dbt models + dbt tests | PySpark / Spark SQL notebooks + assertions | PySpark / Spark SQL notebooks + assertions |
| Storage | Postgres schemas `bronze/silver/gold` | Delta tables in `acs_dp05.{bronze,silver,gold}` | Delta tables in three Lakehouses |

## 1. Run time (3 runs each: run 1 cold, runs 2–3 warm)

End-to-end, from platform run APIs:

| Stack | Cold (run 1) | Warm median | Median of 3 | First-ever run |
|---|---:|---:|---:|---:|
| Airflow + dbt | 8.4 s | 8.3 s | **8.4 s** | n/a |
| Databricks | 163.2 s | 117.7 s | **120.8 s** | 165.1 s |
| Fabric | 544.8 s | 515.4 s | **544.8 s** | 190.8 s (failed in silver) |

Median per layer:

| Layer | Airflow + dbt | Databricks | Fabric |
|---|---:|---:|---:|
| setup (catalog/schemas) | n/a | 12.5 s | n/a |
| bronze | 0.2 s | 27.6 s | 64.4 s |
| silver | 3.8 s | 33.6 s | 185.1 s |
| gold | 1.8 s | 33.6 s | 186.0 s |
| export | 0.2 s | 12.9 s | 95.4 s |

**How to read this.** With 325 rows, none of these numbers measure data processing. They measure **platform overhead**:
- **Airflow + dbt:** about 2 s per dbt invocation and well under 1 s of SQL. The rest is scheduler latency between tasks.
- **Databricks:** each task pays serverless start-up (about 11–22 s of "setup") plus environment and Spark session start. The Databricks API reports this separately (`setup_s` in the run log notes). The cold run costs about 45 s extra.
- **Fabric:** each pipeline notebook activity acquires its **own Spark session** on a small F2 capacity. That is roughly 45–150 s per activity before any code runs, and it varies a lot between runs (silver ranged 124–217 s). Cold vs warm makes little difference because every activity starts cold anyway.

**What would change the Fabric number (not measured):**
- High-concurrency mode for pipelines (session sharing via `sessionTag`).
- A single orchestrator notebook using `notebookutils.notebook.runMultiple`.

Either should remove most of the per-activity session cost. A larger capacity would also start sessions faster.

## 2. Creation time (time to first green run)

| Stack | Build time | Fixes needed before first green |
|---|---:|---|
| Shared (parser, catalog, contract) | 3.8 min | n/a |
| Airflow + dbt | **8.8 min** | 1: Airflow 3's Postgres provider hands out psycopg 3 connections, so the COPY API had to support both drivers |
| Databricks | **7.8 min** | 1: with `sync.paths` outside the bundle, the files root becomes the repo root |
| Fabric | **32.2 min** | 4: `fab import` needs `--format .py`; `fab api` drops the `Location` header; OneLake paths can't mix GUIDs and names; OSS Delta can't `SET NOT NULL` (used `CHECK` instead) |
| Power BI (report as code) | 20.1 min | 3: PBIR `byConnection` needs the full service object; `report.json` requires `layoutOptimization`; an API-created Direct Lake model needs `TakeOver` before it can read Delta |

**Caveats.**
- These are wall-clock times for one engineer working with an AI coding agent, not a team estimate.
- The stacks were built in order, so later stacks benefited from earlier work. Databricks reused the dbt SQL nearly verbatim, and Fabric reused the Databricks notebooks.
- Two things in the numbers are reliable regardless of order:
  - **The cost of each fix.** A fix takes about a second to check locally with dbt, about 3 minutes with a Databricks job, and 3–9 minutes with a Fabric pipeline on F2.
  - **The number of platform quirks** hit along the way.

## 3. Deploy / setup time

Measured cold, first successful run of each step:

| Stack | Total | Steps |
|---|---:|---|
| Airflow + dbt | 68 s | image build 44 s, `compose up` until healthy 24 s |
| Databricks | **4.8 s** | `bundle deploy` (one command; serverless means nothing to provision) |
| Fabric | 96 s | workspace 17 s, three lakehouses 23 s, file uploads 22 s, notebook import 25 s, pipeline import 10 s |
| Power BI (on Fabric) | 205 s | benchmark publish 152 s (runs a notebook), model import 23 s, report import 5 s, refresh + DAX checks 25 s |

Failed attempts and idempotent re-runs are kept in `deploy_log.csv` with `status=failed` or `run_type=redeploy`. They are excluded from these totals.

## 4. Scorecard (1–5, higher is better)

The full rationale for each score is in `benchmarks/tool_scorecard.csv`.

| Attribute | Airflow + dbt | Databricks | Fabric |
|---|:-:|:-:|:-:|
| Creation time | 4 | **5** | 3 |
| Deploy / setup time | 4 | **5** | 3 |
| Run time at this scale | **5** | 3 | 2 |
| Scalability (100×–10,000× data) | 2 | **5** | 4 |
| Cost model | **5** | 4 | 3 |
| Local dev & testability | **5** | 3 | 2 |
| Data quality & testing | **5** | 4 | 3 |
| Orchestration | **5** | 4 | 3 |
| Governance & lineage | 3 | **5** | 4 |
| CI/CD & Git | **5** | 4 | 3 |
| BI integration | 2 | 3 | **5** |
| Portability / lock-in | **5** | 3 | 2 |
| Skills required | 3 | **4** | **4** |
| **Total (unweighted)** | **53** | **52** | **41** |

The totals are close between Airflow + dbt and Databricks. They win on different attributes, so the right choice depends on which attributes matter to you. That's why the next section is more useful than the total.

## 5. Scalability

DP05 is also published for every state, county and census tract, in 1-year and 5-year versions.

**Estimate, not measured:** tract level × 5-year × 10 vintages is about 85k tracts × ~100 measures × 10 years, roughly 85M fact rows.
- **Postgres + dbt** still handles that on one well-sized node, with indexes on the fact grain and incremental models. Past roughly 10⁸–10⁹ rows, or with many concurrent BI users, it becomes the bottleneck. dbt itself carries over to a bigger target unchanged: the SQL here is portable enough to run on Snowflake, BigQuery or Databricks with only adapter macro changes.
- **Databricks** is built for this range. The same notebooks scale out on serverless/Photon, and per-task overhead stops mattering once tasks run for minutes rather than seconds.
- **Fabric** scales as well, but throughput is capped by the capacity SKU (CUs), with smoothing and throttling rules. At that size you'd move off F2, and the per-session overhead seen here becomes a small share of runtime.

## 6. Which tool when

- **Airflow + dbt** fits SQL-first teams, moderate data volumes, multi-vendor targets and strong testing/CI culture.
  - Fastest feedback loop by far: the whole pipeline runs in 8 s on a laptop.
  - The best testing story: declarative dbt tests inside each layer's build.
  - No lock-in.
  - The cost is that you run the infrastructure (Airflow, the warehouse, upgrades) yourself.
- **Databricks** fits large or growing data, mixed SQL/Python/ML work and central governance.
  - The easiest deploy measured here (one bundle command, nothing to provision).
  - Unity Catalog governance comes built in.
  - The best scale-out path.
  - For tiny jobs, expect about 2 minutes of mostly start-up time.
- **Microsoft Fabric** fits Power BI-centric organizations that want one SaaS surface from lakehouse to report.
  - Direct Lake made the BI side the simplest of the three: Gold Delta tables feed the report with no import or refresh pipeline.
  - On the smallest capacity, though, pipeline runs were the slowest and most variable.
  - The CLI and API path had the most rough edges, and the feedback loop is minutes long.
  - Budget for capacity sizing, and for session reuse in pipelines.

## Reproducing the numbers

```bash
python benchmarks/collectors/airflow_collector.py --runs 3
python benchmarks/collectors/databricks_collector.py --runs 3
python benchmarks/collectors/fabric_collector.py --runs 3
python benchmarks/summarize.py
python scripts/compare_gold_outputs.py tests/expected_gold <stack>/output/gold
```
