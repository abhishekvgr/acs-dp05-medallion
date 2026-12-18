"""
Generate the ACS_DP05_Insights Power BI project (PBIP) from code.

    python powerbi/build_pbip.py

Writes:
    ACS_DP05_Insights.pbip
    ACS_DP05_Insights.SemanticModel/   TMDL, Direct Lake over lh_dp05_gold
    ACS_DP05_Insights.Report/          PBIR, six pages

Why generate instead of hand-building in Desktop?
  * The model is a straight projection of contracts/gold_contract.yml, so new
    gold columns show up without clicking through the UI.
  * The "Analysis" page narrative is written from the actual gold numbers
    (tests/expected_gold), so the text can't drift from the data.
  * Everything diffs cleanly in git and deploys with deploy_powerbi.py.

Open the .pbip in Power BI Desktop to tweak visuals. If you hand-edit, stop
regenerating, or port the change back here.

The SQL endpoint is a {{PLACEHOLDER}} that deploy_powerbi.py fills in, because
it only exists once the Fabric lakehouse does.
"""

from __future__ import annotations

import csv
import json
import shutil
import uuid
from pathlib import Path

import yaml

HERE = Path(__file__).resolve().parent
REPO = HERE.parent
NAME = "ACS_DP05_Insights"
MODEL_DIR = HERE / f"{NAME}.SemanticModel"
REPORT_DIR = HERE / f"{NAME}.Report"
SCHEMA = "https://developer.microsoft.com/json-schemas/fabric"

# Deterministic GUIDs so regenerating doesn't churn every lineageTag in git.
NS = uuid.UUID("6f1c2b1e-4d6a-4c2e-9a51-0c3f6a9b2d11")


def tag(*parts: str) -> str:
    return str(uuid.uuid5(NS, "/".join(parts)))


# ---------------------------------------------------------------------------
# Semantic model
# ---------------------------------------------------------------------------

TMDL_TYPE = {
    "smallint": "int64", "int": "int64", "bigint": "int64",
    "decimal(18,4)": "decimal", "string": "string", "boolean": "boolean",
    "double": "double", "timestamp": "dateTime",
}

# Operational tables loaded by nb_05_load_benchmarks.
_LOG_COLS = [
    ("stack", "string"), ("phase", "string"), ("step", "string"), ("run_number", "int"),
    ("run_type", "string"), ("started_at", "timestamp"), ("ended_at", "timestamp"),
    ("duration_sec", "double"), ("rows_processed", "string"), ("source", "string"),
    ("status", "string"), ("notes", "string"),
]
OPS_TABLES = {
    "ops_benchmark_runs": _LOG_COLS,
    "ops_benchmark_build": _LOG_COLS,
    "ops_benchmark_deploy": _LOG_COLS,
    "ops_benchmark_summary": [
        ("stack", "string"), ("phase", "string"), ("step", "string"), ("n", "int"),
        ("min_sec", "double"), ("median_sec", "double"), ("max_sec", "double"),
        ("cold_sec", "double"), ("warm_median_sec", "double"), ("cold_overhead_sec", "double"),
        ("first_deploy_sec", "double"), ("notes", "string"),
    ],
    "ops_tool_scorecard": [
        ("attribute", "string"), ("stack", "string"), ("score", "int"),
        ("weight", "double"), ("rationale", "string"),
    ],
}


def latest(col: str) -> str:
    """Value for the latest year in filter context (latest selected year on a card,
    the row's own year on a by-year visual)."""
    return (f"VAR y = MAX ( gold_kpi_scorecard[survey_year] ) "
            f"RETURN CALCULATE ( SUM ( gold_kpi_scorecard[{col}] ), gold_kpi_scorecard[survey_year] = y )")


MEASURES = {
    "gold_kpi_scorecard": [
        ("Persons per Housing Unit", latest("persons_per_housing_unit"), "0.0000"),
        ("PPHU YoY Change", latest("persons_per_housing_unit_yoy_change"), "+0.0000;-0.0000;0"),
        ("Total Population", latest("total_population"), "#,0"),
        ("Population YoY %", latest("population_yoy_pct") + " / 100", "+0.00%;-0.00%;0.00%"),
        ("Total Housing Units", latest("total_housing_units"), "#,0"),
        ("Housing Units YoY %", latest("housing_units_yoy_pct") + " / 100", "+0.00%;-0.00%;0.00%"),
        ("Median Age", latest("median_age"), "0.0"),
        ("Diversity Index", latest("diversity_index"), "0.0000"),
        ("Aging Index", latest("aging_index"), "0.0"),
        ("Old-Age Dependency Ratio", latest("old_age_dependency_ratio"), "0.0"),
        ("CVAP Share of Adults", latest("cvap_share_of_adults_pct") + " / 100", "0.00%"),
        ("Hispanic Share", latest("hispanic_share_pct") + " / 100", "0.00%"),
        ("Latest Year", "MAX ( gold_kpi_scorecard[survey_year] )", "0"),
    ],
    "ops_benchmark_runs": [
        ("Median Duration (s)", "MEDIAN ( ops_benchmark_runs[duration_sec] )", "0.0"),
        ("Runs", "DISTINCTCOUNT ( ops_benchmark_runs[run_number] )", "0"),
    ],
    "ops_benchmark_build": [
        ("Build Minutes", "SUM ( ops_benchmark_build[duration_sec] ) / 60", "0.0"),
    ],
    "ops_benchmark_deploy": [
        ("Deploy Seconds", "SUM ( ops_benchmark_deploy[duration_sec] )", "0.0"),
    ],
}

# Every gold table hangs off the scorecard's year (one row per year), so a single
# year slicer drives the whole report.
RELATED_BY_YEAR = [
    "gold_population_housing_trend", "gold_age_structure_trend", "gold_race_ethnicity_trend",
    "gold_diversity_index_trend", "gold_detailed_origin_growth", "gold_sex_ratio_trend",
    "gold_voting_age_citizen_trend",
]


SORT_BY = {("gold_age_structure_trend", "age_band"): "sort_order",
           ("gold_race_ethnicity_trend", "group_label"): "sort_order"}


def table_tmdl(name: str, columns: list[tuple[str, str]]) -> str:
    lines = [f"table {name}", f"\tlineageTag: {tag(name)}", ""]
    for mname, expr, fmt in MEASURES.get(name, []):
        lines += [f"\tmeasure '{mname}' = {expr}", f"\t\tformatString: {fmt}",
                  f"\t\tlineageTag: {tag(name, 'm', mname)}", ""]
    for col, ctype in columns:
        dtype = TMDL_TYPE[ctype]
        numeric = dtype in ("int64", "decimal", "double")
        is_key = col in ("survey_year", "run_number", "segment_sort", "sort_order", "growth_rank", "age_min", "age_max", "base_year", "group_count")
        lines += [f"\tcolumn {col}", f"\t\tdataType: {dtype}"]
        if (name, col) in SORT_BY:
            # Without this, age bands sort as text ("5-9" after "55-59").
            lines.append(f"\t\tsortByColumn: {SORT_BY[(name, col)]}")
        if dtype == "int64":
            lines.append("\t\tformatString: 0" if is_key else "\t\tformatString: #,0")
        elif dtype == "decimal":
            lines.append("\t\tformatString: #,0.0000")
        lines += [f"\t\tlineageTag: {tag(name, col)}",
                  f"\t\tsummarizeBy: {'sum' if numeric and not is_key else 'none'}",
                  f"\t\tsourceColumn: {col}", ""]
    lines += [f"\tpartition {name} = entity", "\t\tmode: directLake", "\t\tsource",
              f"\t\t\tentityName: {name}", "\t\t\tschemaName: dbo", "\t\t\texpressionSource: DatabaseQuery", ""]
    return "\n".join(lines)


def build_model(contract: dict) -> list[str]:
    if MODEL_DIR.exists():
        shutil.rmtree(MODEL_DIR)
    (MODEL_DIR / "definition" / "tables").mkdir(parents=True)
    tables = {t: [(c["name"], c["type"]) for c in spec["columns"]] for t, spec in contract["tables"].items()}
    tables.update(OPS_TABLES)

    for t, cols in tables.items():
        (MODEL_DIR / "definition" / "tables" / f"{t}.tmdl").write_text(table_tmdl(t, cols))

    (MODEL_DIR / "definition" / "database.tmdl").write_text("database\n\tcompatibilityLevel: 1604\n")
    (MODEL_DIR / "definition" / "model.tmdl").write_text(
        "model Model\n\tculture: en-US\n\tdefaultPowerBIDataSourceVersion: powerBI_V3\n"
        "\tsourceQueryCulture: en-US\n\tdataAccessOptions\n\t\tlegacyRedirects\n\t\treturnErrorValuesAsNull\n\n"
        + "".join(f"ref table {t}\n" for t in tables)
    )
    (MODEL_DIR / "definition" / "expressions.tmdl").write_text(
        "/// Direct Lake binding to the lh_dp05_gold SQL analytics endpoint.\n"
        "/// Placeholders are resolved by deploy_powerbi.py.\n"
        "expression DatabaseQuery =\n"
        "\t\tlet\n"
        '\t\t    database = Sql.Database("{{GOLD_SQL_ENDPOINT}}", "{{GOLD_SQL_ENDPOINT_ID}}")\n'
        "\t\tin\n"
        "\t\t    database\n"
        f"\tlineageTag: {tag('expr', 'DatabaseQuery')}\n"
    )
    rels = []
    for t in RELATED_BY_YEAR:
        rels += [f"relationship {tag('rel', t)}", f"\tfromColumn: {t}.survey_year",
                 "\ttoColumn: gold_kpi_scorecard.survey_year", ""]
    (MODEL_DIR / "definition" / "relationships.tmdl").write_text("\n".join(rels))
    (MODEL_DIR / "definition.pbism").write_text(json.dumps({"version": "4.0", "settings": {}}, indent=2) + "\n")
    platform(MODEL_DIR, "SemanticModel", NAME)
    return list(tables)


# ---------------------------------------------------------------------------
# Report helpers (PBIR)
# ---------------------------------------------------------------------------

def lit(value) -> dict:
    if isinstance(value, bool):
        return {"expr": {"Literal": {"Value": "true" if value else "false"}}}
    if isinstance(value, (int, float)):
        return {"expr": {"Literal": {"Value": f"{value}D"}}}
    return {"expr": {"Literal": {"Value": f"'{value}'"}}}


def col(entity: str, prop: str, agg: int | None = None) -> dict:
    field = {"Column": {"Expression": {"SourceRef": {"Entity": entity}}, "Property": prop}}
    if agg is None:
        return {"field": field, "queryRef": f"{entity}.{prop}", "nativeQueryRef": prop}
    fn = {0: "Sum", 1: "Avg", 4: "Max", 3: "Min"}[agg]
    return {"field": {"Aggregation": {"Expression": field, "Function": agg}},
            "queryRef": f"{fn}({entity}.{prop})", "nativeQueryRef": f"{fn} of {prop}"}


def measure(entity: str, prop: str) -> dict:
    return {"field": {"Measure": {"Expression": {"SourceRef": {"Entity": entity}}, "Property": prop}},
            "queryRef": f"{entity}.{prop}", "nativeQueryRef": prop}


def where_in(entity: str, prop: str, values: list, alias: str = "t") -> dict:
    return {"Condition": {"In": {
        "Expressions": [{"Column": {"Expression": {"SourceRef": {"Source": alias}}, "Property": prop}}],
        "Values": [[{"Literal": {"Value": ("true" if v else "false") if isinstance(v, bool)
                                  else f"{v}L" if isinstance(v, int) else f"'{v}'"}}] for v in values],
    }}}


def where_cmp(prop: str, kind: int, value: int, alias: str = "t") -> dict:
    # ComparisonKind: 0 =, 1 >, 2 >=, 3 <, 4 <=
    return {"Condition": {"Comparison": {
        "ComparisonKind": kind,
        "Left": {"Column": {"Expression": {"SourceRef": {"Source": alias}}, "Property": prop}},
        "Right": {"Literal": {"Value": f"{value}L"}},
    }}}


def not_blank(prop: str, alias: str = "t") -> dict:
    return {"Condition": {"Not": {"Expression": {"Comparison": {
        "ComparisonKind": 0,
        "Left": {"Column": {"Expression": {"SourceRef": {"Source": alias}}, "Property": prop}},
        "Right": {"Literal": {"Value": "null"}},
    }}}}}


def filter_on(entity: str, prop: str, condition: dict, kind: str = "Categorical", name: str = "") -> dict:
    return {
        "name": name or tag("f", entity, prop, json.dumps(condition))[:20].replace("-", ""),
        "field": {"Column": {"Expression": {"SourceRef": {"Entity": entity}}, "Property": prop}},
        "type": kind,
        "filter": {"Version": 2, "From": [{"Name": "t", "Entity": entity, "Type": 0}], "Where": [condition]},
    }


class Page:
    def __init__(self, name: str, display: str):
        self.name, self.display, self.visuals = name, display, []

    def add(self, vtype: str, x, y, w, h, title: str | None = None, roles: dict | None = None,
            filters: list | None = None, objects: dict | None = None, sort: tuple | None = None):
        vname = f"{self.name}_{len(self.visuals):02d}"
        visual: dict = {"visualType": vtype}
        if roles:
            visual["query"] = {"queryState": {role: {"projections": projs} for role, projs in roles.items()}}
            if sort:
                field, direction = sort
                visual["query"]["sortDefinition"] = {"sort": [{"field": field["field"], "direction": direction}]}
        if objects:
            visual["objects"] = objects
        container = {}
        if title is not None:
            container["title"] = [{"properties": {"show": lit(True), "text": lit(title)}}]
        if container:
            visual["visualContainerObjects"] = container
        body = {
            "$schema": f"{SCHEMA}/item/report/definition/visualContainer/2.0.0/schema.json",
            "name": vname,
            "position": {"x": x, "y": y, "z": len(self.visuals) * 1000, "height": h, "width": w,
                         "tabOrder": len(self.visuals) * 1000},
            "visual": visual,
        }
        if filters:
            body["filterConfig"] = {"filters": filters}
        self.visuals.append(body)
        return self

    def text(self, x, y, w, h, paragraphs: list[list[tuple[str, dict]]]):
        paras = [{"textRuns": [{"value": v, **({"textStyle": s} if s else {})} for v, s in p]} for p in paragraphs]
        return self.add("textbox", x, y, w, h, objects={"general": [{"properties": {"paragraphs": paras}}]})


H1 = {"fontSize": "20pt", "fontWeight": "bold"}
H2 = {"fontSize": "12pt", "fontWeight": "bold"}
BODY = {"fontSize": "10pt"}
NOTE = {"fontSize": "9pt", "fontStyle": "italic", "color": "#605E5C"}


def header(page: Page, title: str, subtitle: str) -> None:
    page.text(20, 10, 1240, 60, [[(title, H1)], [(subtitle, NOTE)]])


# ---------------------------------------------------------------------------
# Narrative from the reference gold output
# ---------------------------------------------------------------------------

def read_gold(table: str) -> list[dict]:
    return list(csv.DictReader(open(REPO / "tests" / "expected_gold" / f"{table}.csv")))


def findings() -> list[list[tuple[str, dict]]]:
    kpi = {int(r["survey_year"]): r for r in read_gold("gold_kpi_scorecard")}
    ph = {int(r["survey_year"]): r for r in read_gold("gold_population_housing_trend")}
    div = {int(r["survey_year"]): r for r in read_gold("gold_diversity_index_trend")}
    growth = [r for r in read_gold("gold_detailed_origin_growth") if r["survey_year"] == "2025" and r["growth_rank"]]
    sig_up = sorted((r for r in growth if r["is_significant_90"] in ("t", "true") and float(r["yoy_pct"]) > 0),
                    key=lambda r: -int(r["population"]) * float(r["yoy_pct"]))[:3]
    first, last = min(kpi), max(kpi)
    f = lambda v, d=1: f"{float(v):,.{d}f}"
    return [
        [("Key findings", H2)],
        [(f"1. North Star: persons per housing unit went {f(kpi[first]['persons_per_housing_unit'], 4)} ({first}) → "
          f"{f(kpi[first + 1]['persons_per_housing_unit'], 4)} ({first + 1}) → {f(kpi[last]['persons_per_housing_unit'], 4)} ({last}). "
          f"Population outgrew housing in {first + 1} (gap {f(ph[first + 1]['housing_gap_pp'], 2)} pp) but housing caught up in "
          f"{last} (gap {f(ph[last]['housing_gap_pp'], 2)} pp) as population growth slowed to {f(ph[last]['population_yoy_pct'], 2)}%.", BODY)],
        [(f"2. The country is ageing quickly: the aging index (65+ per 100 under-18) rose from {f(kpi[first]['aging_index'])} to "
          f"{f(kpi[last]['aging_index'])}, and the old-age dependency ratio from {f(kpi[first]['old_age_dependency_ratio'])} to "
          f"{f(kpi[last]['old_age_dependency_ratio'])}. Median age is {f(kpi[last]['median_age'])}.", BODY)],
        [(f"3. Diversity keeps rising: the Simpson index went {f(div[first]['diversity_index'], 4)} → {f(div[last]['diversity_index'], 4)} "
          f"(≈{f(div[last]['effective_number_of_groups'], 2)} equally sized groups). Hispanic share reached {f(kpi[last]['hispanic_share_pct'], 2)}%.", BODY)],
        [(f"4. Largest statistically significant gains in {last}: "
          + "; ".join(f"{r['group_label']} +{f(r['yoy_pct'], 1)}% (z={f(r['z_score'], 1)})" for r in sig_up)
          + ". Small groups can post big % moves inside their margin of error. Check the significance flag before quoting them.", BODY)],
        [(f"5. Citizen voting-age population is {f(kpi[last]['cvap_share_of_adults_pct'], 2)}% of adults in {last}.", BODY)],
        [("Caveats: ACS 1-year estimates are survey-based (90% MOE published). Detailed White/Black groups begin in 2024, "
          "so their first YoY change is 2025. Dependency ratios use DP05's 18–64 working-age cut.", NOTE)],
    ]


# ---------------------------------------------------------------------------
# Pages
# ---------------------------------------------------------------------------

def build_pages() -> list[Page]:
    K, PH, AGE, RACE, DIV, ORIG, SEX, CVAP = ("gold_kpi_scorecard", "gold_population_housing_trend",
        "gold_age_structure_trend", "gold_race_ethnicity_trend", "gold_diversity_index_trend",
        "gold_detailed_origin_growth", "gold_sex_ratio_trend", "gold_voting_age_citizen_trend")
    year = lambda e: col(e, "survey_year")
    pages = []

    # 1 — North Star
    p = Page("north_star", "North Star & KPIs")
    header(p, "ACS DP05 · North Star: Persons per Housing Unit",
           "U.S., ACS 1-year estimates 2023–2025. Cards show the latest year in the slicer selection.")
    p.add("slicer", 1080, 10, 180, 60, roles={"Values": [year(K)]},
          filters=[filter_on(K, "survey_year", not_blank("survey_year"), "Advanced")])
    p.add("card", 20, 80, 400, 170, "North Star · persons per housing unit (latest year)",
          roles={"Values": [measure(K, "Persons per Housing Unit")]})
    p.add("card", 20, 260, 195, 110, "YoY change", roles={"Values": [measure(K, "PPHU YoY Change")]})
    p.add("card", 225, 260, 195, 110, "Latest year", roles={"Values": [measure(K, "Latest Year")]})
    p.add("lineChart", 440, 80, 820, 290, "Persons per housing unit by year",
          roles={"Category": [year(K)], "Y": [col(K, "persons_per_housing_unit", 0)]})
    for i, (m, t) in enumerate([("Total Population", "Population"), ("Total Housing Units", "Housing units"),
                                ("Median Age", "Median age"), ("Diversity Index", "Diversity index"),
                                ("CVAP Share of Adults", "CVAP share of adults"), ("Hispanic Share", "Hispanic share")]):
        p.add("card", 20 + i * 208, 385, 200, 100, t, roles={"Values": [measure(K, m)]})
    p.add("tableEx", 20, 500, 1240, 200, "Scorecard by year", roles={"Values": [
        year(K), col(K, "persons_per_housing_unit"), col(K, "total_population"), col(K, "population_yoy_pct"),
        col(K, "total_housing_units"), col(K, "housing_units_yoy_pct"), col(K, "median_age"),
        col(K, "old_age_dependency_ratio"), col(K, "aging_index"), col(K, "diversity_index"),
        col(K, "cvap_share_of_adults_pct")]})
    pages.append(p)

    # 2 — Population & housing
    p = Page("pop_housing", "Population & Housing")
    header(p, "Population vs housing stock", "Both series indexed to 2023 = 100. Housing gap = population YoY % − housing YoY %.")
    p.add("lineChart", 20, 80, 760, 330, "Growth index (2023 = 100)",
          roles={"Category": [year(PH)], "Y": [col(PH, "population_index", 0), col(PH, "housing_units_index", 0)]})
    p.add("clusteredColumnChart", 800, 80, 460, 330, "Housing gap (pp): positive = housing falling behind",
          roles={"Category": [year(PH)], "Y": [col(PH, "housing_gap_pp", 0)]})
    p.add("clusteredColumnChart", 20, 425, 620, 275, "Year-over-year growth %",
          roles={"Category": [year(PH)], "Y": [col(PH, "population_yoy_pct", 0), col(PH, "housing_units_yoy_pct", 0)]})
    p.add("tableEx", 660, 425, 600, 275, "Detail", roles={"Values": [
        year(PH), col(PH, "total_population"), col(PH, "population_yoy_change"), col(PH, "population_cagr_pct"),
        col(PH, "total_housing_units"), col(PH, "housing_units_yoy_change"), col(PH, "housing_units_cagr_pct")]})
    pages.append(p)

    # 3 — Age structure
    p = Page("age", "Age Structure")
    header(p, "Age structure & dependency", "DP05 age bands. Dependency ratios per 100 people aged 18–64.")
    p.add("clusteredBarChart", 20, 80, 620, 620, "Population by age band and year",
          roles={"Category": [col(AGE, "age_band")], "Y": [col(AGE, "population", 0)], "Series": [year(AGE)]},
          sort=(col(AGE, "sort_order"), "Ascending"))
    p.add("lineChart", 660, 80, 600, 300, "Dependency ratios",
          roles={"Category": [year(K)], "Y": [col(K, "youth_dependency_ratio", 0), col(K, "old_age_dependency_ratio", 0),
                                              col(K, "total_dependency_ratio", 0)]})
    p.add("card", 660, 395, 290, 110, "Aging index (65+ per 100 under 18)", roles={"Values": [measure(K, "Aging Index")]})
    p.add("card", 970, 395, 290, 110, "Old-age dependency ratio", roles={"Values": [measure(K, "Old-Age Dependency Ratio")]})
    p.add("clusteredColumnChart", 660, 520, 600, 180, "Share change by age band, 2025 vs 2024 (pp)",
          roles={"Category": [col(AGE, "age_band")], "Y": [col(AGE, "share_pp_change_yoy", 0)]},
          filters=[filter_on(AGE, "survey_year", where_in(AGE, "survey_year", [2025]))],
          sort=(col(AGE, "sort_order"), "Ascending"))
    pages.append(p)

    # 4 — Race & ethnicity
    p = Page("race", "Race & Ethnicity")
    header(p, "Race & ethnicity", "Mutually exclusive Hispanic-origin × race groups (shares sum to 100%).")
    p.add("hundredPercentStackedColumnChart", 20, 80, 620, 330, "Composition by year",
          roles={"Category": [year(RACE)], "Y": [col(RACE, "population", 0)], "Series": [col(RACE, "group_label")]})
    p.add("lineChart", 660, 80, 600, 160, "Diversity index (Simpson)",
          roles={"Category": [year(DIV)], "Y": [col(DIV, "diversity_index", 0)]})
    p.add("clusteredColumnChart", 660, 250, 600, 160, "Share change vs prior year (pp)",
          roles={"Category": [col(RACE, "group_label")], "Y": [col(RACE, "share_pp_change_yoy", 0)], "Series": [year(RACE)]})
    p.add("clusteredBarChart", 20, 425, 620, 275, "Fastest-growing detailed groups, 2025 (significant at 90%, top 10 by YoY %)",
          roles={"Category": [col(ORIG, "group_label")], "Y": [col(ORIG, "yoy_pct", 0)]},
          filters=[filter_on(ORIG, "survey_year", where_in(ORIG, "survey_year", [2025])),
                   filter_on(ORIG, "is_significant_90", where_in(ORIG, "is_significant_90", [True])),
                   filter_on(ORIG, "growth_rank", where_cmp("growth_rank", 4, 15), "Advanced")],
          sort=(col(ORIG, "yoy_pct", 0), "Descending"))
    p.add("tableEx", 660, 425, 600, 275, "Detailed groups with MOE significance test (90%)", roles={"Values": [
        year(ORIG), col(ORIG, "group_label"), col(ORIG, "parent_group"), col(ORIG, "population"),
        col(ORIG, "yoy_pct"), col(ORIG, "z_score"), col(ORIG, "is_significant_90")]},
          sort=(year(ORIG), "Descending"))
    pages.append(p)

    # 5 — Analysis
    p = Page("analysis", "Analysis")
    header(p, "What the data says", "Narrative generated from the gold tables; charts give supporting detail.")
    p.text(20, 80, 760, 620, findings())
    p.add("lineChart", 800, 80, 460, 300, "Sex ratio (males per 100 females)",
          roles={"Category": [year(SEX)], "Y": [col(SEX, "sex_ratio_published", 0)], "Series": [col(SEX, "population_segment")]})
    p.add("clusteredColumnChart", 800, 395, 460, 305, "Citizen voting-age population vs adults",
          roles={"Category": [year(CVAP)], "Y": [col(CVAP, "adult_population_18_plus", 0), col(CVAP, "cvap_total", 0)]})
    pages.append(p)

    # 6 — Pipeline benchmarks
    S, R, B, D, T = ("ops_benchmark_summary", "ops_benchmark_runs", "ops_benchmark_build",
                     "ops_benchmark_deploy", "ops_tool_scorecard")
    layer_steps = ["setup", "validate", "bronze", "silver", "gold", "export"]
    p = Page("benchmarks", "Pipeline Benchmarks")
    header(p, "Same data, three stacks: build, deploy & run benchmarks",
           "Median of 3 runs (run 1 cold, runs 2–3 warm). Source: benchmarks/*.csv. Gold parity verified against the dbt reference.")
    p.add("clusteredColumnChart", 20, 80, 620, 290, "Median run time per layer (s)",
          roles={"Category": [col(S, "step")], "Y": [col(S, "median_sec", 0)], "Series": [col(S, "stack")]},
          filters=[filter_on(S, "phase", where_in(S, "phase", ["run"])),
                   filter_on(S, "step", where_in(S, "step", layer_steps))])
    p.add("clusteredColumnChart", 660, 80, 600, 290, "End-to-end run time: cold vs warm median (s)",
          roles={"Category": [col(S, "stack")], "Y": [col(S, "cold_sec", 0), col(S, "warm_median_sec", 0)]},
          filters=[filter_on(S, "step", where_in(S, "step", ["end_to_end"]))])
    p.add("clusteredBarChart", 20, 385, 300, 150, "Build time (minutes)",
          roles={"Category": [col(B, "stack")], "Y": [measure(B, "Build Minutes")]})
    p.add("clusteredBarChart", 330, 385, 310, 150, "Deploy / setup time (s)",
          roles={"Category": [col(D, "stack")], "Y": [measure(D, "Deploy Seconds")]},
          filters=[filter_on(D, "status", where_in(D, "status", ["success"])),
                   filter_on(D, "run_type", where_in(D, "run_type", ["cold"]))])
    p.add("pivotTable", 660, 385, 600, 315, "Tool scorecard (1–5)",
          roles={"Rows": [col(T, "attribute")], "Columns": [col(T, "stack")], "Values": [col(T, "score", 0)]})
    p.add("tableEx", 20, 545, 620, 155, "All runs", roles={"Values": [
        col(R, "stack"), col(R, "run_number"), col(R, "run_type"), col(R, "step"), col(R, "duration_sec"), col(R, "status")]},
          filters=[filter_on(R, "step", where_in(R, "step", ["end_to_end", "gold_parity"]))])
    pages.append(p)
    return pages


def platform(folder: Path, item_type: str, name: str) -> None:
    (folder / ".platform").write_text(json.dumps({
        "$schema": f"{SCHEMA}/gitIntegration/platformProperties/2.0.0/schema.json",
        "metadata": {"type": item_type, "displayName": name},
        "config": {"version": "2.0", "logicalId": "00000000-0000-0000-0000-000000000000"},
    }, indent=2) + "\n")


def write_json(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n")


THEME = {
    "name": "acs_dp05_theme",
    "dataColors": ["#2F5D8A", "#E07B39", "#3C9D74", "#8C5DA8", "#C9A227", "#D1495B", "#5AA9C8", "#7A7A7A"],
    "background": "#FFFFFF", "foreground": "#252423", "tableAccent": "#2F5D8A",
}


def build_report(pages: list[Page]) -> None:
    if REPORT_DIR.exists():
        shutil.rmtree(REPORT_DIR)
    d = REPORT_DIR / "definition"
    write_json(REPORT_DIR / "definition.pbir", {
        "version": "4.0", "datasetReference": {"byPath": {"path": f"../{NAME}.SemanticModel"}}})
    write_json(d / "version.json", {"$schema": f"{SCHEMA}/item/report/definition/versionMetadata/1.0.0/schema.json",
                                    "version": "2.0.0"})
    write_json(d / "report.json", {
        "$schema": f"{SCHEMA}/item/report/definition/report/1.2.0/schema.json",
        "layoutOptimization": "None",
        "themeCollection": {"customTheme": {"name": "acs_dp05_theme.json", "reportVersionAtImport": "5.59",
                                            "type": "RegisteredResources"}},
        "resourcePackages": [{"name": "RegisteredResources", "type": "RegisteredResources",
                              "items": [{"name": "acs_dp05_theme.json", "path": "acs_dp05_theme.json",
                                         "type": "CustomTheme"}]}],
        "settings": {"useStylableVisualContainerHeader": True, "defaultDrillFilterOtherVisuals": True},
    })
    write_json(REPORT_DIR / "StaticResources" / "RegisteredResources" / "acs_dp05_theme.json", THEME)
    write_json(d / "pages" / "pages.json", {
        "$schema": f"{SCHEMA}/item/report/definition/pagesMetadata/1.0.0/schema.json",
        "pageOrder": [p.name for p in pages], "activePageName": pages[0].name})
    for p in pages:
        write_json(d / "pages" / p.name / "page.json", {
            "$schema": f"{SCHEMA}/item/report/definition/page/2.0.0/schema.json",
            "name": p.name, "displayName": p.display, "displayOption": "FitToPage", "height": 720, "width": 1280})
        for v in p.visuals:
            write_json(d / "pages" / p.name / "visuals" / v["name"] / "visual.json", v)
    platform(REPORT_DIR, "Report", NAME)


def main() -> None:
    contract = yaml.safe_load((REPO / "contracts" / "gold_contract.yml").read_text())
    tables = build_model(contract)
    pages = build_pages()
    build_report(pages)
    (HERE / f"{NAME}.pbip").write_text(json.dumps({
        "version": "1.0", "artifacts": [{"report": {"path": f"{NAME}.Report"}}],
        "settings": {"enableAutoRecovery": True}}, indent=2) + "\n")
    print(f"model: {len(tables)} tables; report: {len(pages)} pages, "
          f"{sum(len(p.visuals) for p in pages)} visuals")


if __name__ == "__main__":
    main()
