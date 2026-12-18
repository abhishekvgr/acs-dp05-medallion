"""
Builds source/reference/dp05_measure_catalog.csv, the shared measure dictionary.

Why a catalog at all?
    DP05 rows have no stable identifier in the Excel export (the API has
    DP05_0001E etc., the UI download does not). Labels repeat ("Male" x4), so we
    key every measure on its *label path*: the chain of ancestor labels derived
    from cell indentation. The catalog maps that path to a short, readable
    measure_code plus the analytic tags the Gold layer filters on.

    All three stacks (dbt, Fabric, Databricks) load this same CSV, which is the
    main reason their Gold outputs can be identical.

Run:  python scripts/build_measure_catalog.py
The script also cross-checks the catalog against the raw workbooks so a new
vintage with an unmapped row fails loudly here instead of silently in Gold.
"""

from __future__ import annotations

import csv
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "airflow_dbt" / "include" / "ingestion"))
from dp05_excel_parser import parse_dp05_workbook  # noqa: E402

OUT = REPO / "source" / "reference" / "dp05_measure_catalog.csv"
SEP = " > "

SA = "SEX AND AGE > Total population"
RC = "RACE > Total population"
RAC = "Race alone or in combination with one or more other races > Total population"
HL = "HISPANIC OR LATINO AND RACE > Total population"
CV = "CITIZEN, VOTING AGE POPULATION > Citizen, 18 and over population"

# (label_path, measure_code, measure_type, unit, analytic_group, age_min, age_max)
# measure_type: count | ratio | median.  age_max is exclusive-free (inclusive upper year).
MEASURES = [
    # --- Sex and age ---------------------------------------------------------
    (SA, "POP_TOTAL", "count", "persons", "population_total", None, None),
    (f"{SA} > Male", "POP_MALE", "count", "persons", "sex", None, None),
    (f"{SA} > Female", "POP_FEMALE", "count", "persons", "sex", None, None),
    (f"{SA} > Sex ratio (males per 100 females)", "SEX_RATIO_TOTAL", "ratio", "males_per_100_females", "sex_ratio", None, None),
    (f"{SA} > Under 5 years", "AGE_00_04", "count", "persons", "age_band", 0, 4),
    (f"{SA} > 5 to 9 years", "AGE_05_09", "count", "persons", "age_band", 5, 9),
    (f"{SA} > 10 to 14 years", "AGE_10_14", "count", "persons", "age_band", 10, 14),
    (f"{SA} > 15 to 19 years", "AGE_15_19", "count", "persons", "age_band", 15, 19),
    (f"{SA} > 20 to 24 years", "AGE_20_24", "count", "persons", "age_band", 20, 24),
    (f"{SA} > 25 to 34 years", "AGE_25_34", "count", "persons", "age_band", 25, 34),
    (f"{SA} > 35 to 44 years", "AGE_35_44", "count", "persons", "age_band", 35, 44),
    (f"{SA} > 45 to 54 years", "AGE_45_54", "count", "persons", "age_band", 45, 54),
    (f"{SA} > 55 to 59 years", "AGE_55_59", "count", "persons", "age_band", 55, 59),
    (f"{SA} > 60 to 64 years", "AGE_60_64", "count", "persons", "age_band", 60, 64),
    (f"{SA} > 65 to 74 years", "AGE_65_74", "count", "persons", "age_band", 65, 74),
    (f"{SA} > 75 to 84 years", "AGE_75_84", "count", "persons", "age_band", 75, 84),
    (f"{SA} > 85 years and over", "AGE_85_PLUS", "count", "persons", "age_band", 85, None),
    (f"{SA} > Median age (years)", "MEDIAN_AGE", "median", "years", "median_age", None, None),
    (f"{SA} > Under 18 years", "AGE_UNDER_18", "count", "persons", "age_threshold", 0, 17),
    (f"{SA} > 16 years and over", "AGE_16_PLUS", "count", "persons", "age_threshold", 16, None),
    (f"{SA} > 18 years and over", "AGE_18_PLUS", "count", "persons", "age_threshold", 18, None),
    (f"{SA} > 21 years and over", "AGE_21_PLUS", "count", "persons", "age_threshold", 21, None),
    (f"{SA} > 62 years and over", "AGE_62_PLUS", "count", "persons", "age_threshold", 62, None),
    (f"{SA} > 65 years and over", "AGE_65_PLUS", "count", "persons", "age_threshold", 65, None),
    (f"{SA} > 18 years and over > Male", "AGE_18_PLUS_MALE", "count", "persons", "sex_by_age", 18, None),
    (f"{SA} > 18 years and over > Female", "AGE_18_PLUS_FEMALE", "count", "persons", "sex_by_age", 18, None),
    (f"{SA} > 18 years and over > Sex ratio (males per 100 females)", "SEX_RATIO_18_PLUS", "ratio", "males_per_100_females", "sex_ratio", 18, None),
    (f"{SA} > 65 years and over > Male", "AGE_65_PLUS_MALE", "count", "persons", "sex_by_age", 65, None),
    (f"{SA} > 65 years and over > Female", "AGE_65_PLUS_FEMALE", "count", "persons", "sex_by_age", 65, None),
    (f"{SA} > 65 years and over > Sex ratio (males per 100 females)", "SEX_RATIO_65_PLUS", "ratio", "males_per_100_females", "sex_ratio", 65, None),
    # --- Race (alone) ----------------------------------------------------------
    (RC, "RACE_UNIVERSE", "count", "persons", "race_universe", None, None),
    (f"{RC} > One race", "RACE_ONE", "count", "persons", "race_count", None, None),
    (f"{RC} > Two or More Races", "RACE_TWO_PLUS", "count", "persons", "race_count", None, None),
    (f"{RC} > One race > White", "RACE_WHITE", "count", "persons", "race_alone", None, None),
    (f"{RC} > One race > Black or African American", "RACE_BLACK", "count", "persons", "race_alone", None, None),
    (f"{RC} > One race > American Indian and Alaska Native", "RACE_AIAN", "count", "persons", "race_alone", None, None),
    (f"{RC} > One race > Asian", "RACE_ASIAN", "count", "persons", "race_alone", None, None),
    (f"{RC} > One race > Native Hawaiian and Other Pacific Islander", "RACE_NHPI", "count", "persons", "race_alone", None, None),
    (f"{RC} > One race > Some Other Race", "RACE_SOR", "count", "persons", "race_alone", None, None),
    # Detailed groups. White/Black detail only exists from the 2024 vintage on.
    (f"{RC} > One race > White > Egyptian", "WHITE_EGYPTIAN", "count", "persons", "detailed_origin", None, None),
    (f"{RC} > One race > White > English", "WHITE_ENGLISH", "count", "persons", "detailed_origin", None, None),
    (f"{RC} > One race > White > German", "WHITE_GERMAN", "count", "persons", "detailed_origin", None, None),
    (f"{RC} > One race > White > Irish", "WHITE_IRISH", "count", "persons", "detailed_origin", None, None),
    (f"{RC} > One race > White > Italian", "WHITE_ITALIAN", "count", "persons", "detailed_origin", None, None),
    (f"{RC} > One race > White > Lebanese", "WHITE_LEBANESE", "count", "persons", "detailed_origin", None, None),
    (f"{RC} > One race > White > Other White", "WHITE_OTHER", "count", "persons", "detailed_origin", None, None),
    (f"{RC} > One race > Black or African American > African American", "BLACK_AFRICAN_AMERICAN", "count", "persons", "detailed_origin", None, None),
    (f"{RC} > One race > Black or African American > Ethiopian", "BLACK_ETHIOPIAN", "count", "persons", "detailed_origin", None, None),
    (f"{RC} > One race > Black or African American > Haitian", "BLACK_HAITIAN", "count", "persons", "detailed_origin", None, None),
    (f"{RC} > One race > Black or African American > Jamaican", "BLACK_JAMAICAN", "count", "persons", "detailed_origin", None, None),
    (f"{RC} > One race > Black or African American > Nigerian", "BLACK_NIGERIAN", "count", "persons", "detailed_origin", None, None),
    (f"{RC} > One race > Black or African American > Somali", "BLACK_SOMALI", "count", "persons", "detailed_origin", None, None),
    (f"{RC} > One race > Black or African American > Other Black or African American", "BLACK_OTHER", "count", "persons", "detailed_origin", None, None),
    (f"{RC} > One race > American Indian and Alaska Native > Aztec", "AIAN_AZTEC", "count", "persons", "detailed_origin", None, None),
    (f"{RC} > One race > American Indian and Alaska Native > Blackfeet Tribe of the Blackfeet Indian Reservation of Montana", "AIAN_BLACKFEET", "count", "persons", "detailed_origin", None, None),
    (f"{RC} > One race > American Indian and Alaska Native > Maya", "AIAN_MAYA", "count", "persons", "detailed_origin", None, None),
    (f"{RC} > One race > American Indian and Alaska Native > Native Village of Barrow Inupiat Traditional Government", "AIAN_BARROW_INUPIAT", "count", "persons", "detailed_origin", None, None),
    (f"{RC} > One race > American Indian and Alaska Native > Navajo Nation", "AIAN_NAVAJO", "count", "persons", "detailed_origin", None, None),
    (f"{RC} > One race > American Indian and Alaska Native > Nome Eskimo Community", "AIAN_NOME_ESKIMO", "count", "persons", "detailed_origin", None, None),
    (f"{RC} > One race > American Indian and Alaska Native > Other American Indian and Alaska Native", "AIAN_OTHER", "count", "persons", "detailed_origin", None, None),
    (f"{RC} > One race > Asian > Asian Indian", "ASIAN_INDIAN", "count", "persons", "detailed_origin", None, None),
    (f"{RC} > One race > Asian > Chinese", "ASIAN_CHINESE", "count", "persons", "detailed_origin", None, None),
    (f"{RC} > One race > Asian > Filipino", "ASIAN_FILIPINO", "count", "persons", "detailed_origin", None, None),
    (f"{RC} > One race > Asian > Japanese", "ASIAN_JAPANESE", "count", "persons", "detailed_origin", None, None),
    (f"{RC} > One race > Asian > Korean", "ASIAN_KOREAN", "count", "persons", "detailed_origin", None, None),
    (f"{RC} > One race > Asian > Vietnamese", "ASIAN_VIETNAMESE", "count", "persons", "detailed_origin", None, None),
    (f"{RC} > One race > Asian > Other Asian", "ASIAN_OTHER", "count", "persons", "detailed_origin", None, None),
    (f"{RC} > One race > Native Hawaiian and Other Pacific Islander > Chamorro", "NHPI_CHAMORRO", "count", "persons", "detailed_origin", None, None),
    (f"{RC} > One race > Native Hawaiian and Other Pacific Islander > Native Hawaiian", "NHPI_NATIVE_HAWAIIAN", "count", "persons", "detailed_origin", None, None),
    (f"{RC} > One race > Native Hawaiian and Other Pacific Islander > Samoan", "NHPI_SAMOAN", "count", "persons", "detailed_origin", None, None),
    (f"{RC} > One race > Native Hawaiian and Other Pacific Islander > Other Native Hawaiian and Other Pacific Islander", "NHPI_OTHER", "count", "persons", "detailed_origin", None, None),
    (f"{RC} > Two or More Races > White and Black or African American", "MULTI_WHITE_BLACK", "count", "persons", "race_multi_combo", None, None),
    (f"{RC} > Two or More Races > White and American Indian and Alaska Native", "MULTI_WHITE_AIAN", "count", "persons", "race_multi_combo", None, None),
    (f"{RC} > Two or More Races > White and Asian", "MULTI_WHITE_ASIAN", "count", "persons", "race_multi_combo", None, None),
    (f"{RC} > Two or More Races > White and Some Other Race", "MULTI_WHITE_SOR", "count", "persons", "race_multi_combo", None, None),
    (f"{RC} > Two or More Races > Black or African American and American Indian and Alaska Native", "MULTI_BLACK_AIAN", "count", "persons", "race_multi_combo", None, None),
    (f"{RC} > Two or More Races > Black or African American and Some Other Race", "MULTI_BLACK_SOR", "count", "persons", "race_multi_combo", None, None),
    # --- Race alone or in combination (overlapping, sums > 100%) --------------
    (RAC, "RACE_AOIC_UNIVERSE", "count", "persons", "race_aoic_universe", None, None),
    (f"{RAC} > White", "RACE_AOIC_WHITE", "count", "persons", "race_alone_or_combo", None, None),
    (f"{RAC} > Black or African American", "RACE_AOIC_BLACK", "count", "persons", "race_alone_or_combo", None, None),
    (f"{RAC} > American Indian and Alaska Native", "RACE_AOIC_AIAN", "count", "persons", "race_alone_or_combo", None, None),
    (f"{RAC} > Asian", "RACE_AOIC_ASIAN", "count", "persons", "race_alone_or_combo", None, None),
    (f"{RAC} > Native Hawaiian and Other Pacific Islander", "RACE_AOIC_NHPI", "count", "persons", "race_alone_or_combo", None, None),
    (f"{RAC} > Some Other Race", "RACE_AOIC_SOR", "count", "persons", "race_alone_or_combo", None, None),
    # --- Hispanic origin x race (mutually exclusive set used for diversity) ---
    (HL, "HISP_UNIVERSE", "count", "persons", "hispanic_universe", None, None),
    (f"{HL} > Hispanic or Latino (of any race)", "HISPANIC_ANY_RACE", "count", "persons", "ethnicity_exclusive", None, None),
    (f"{HL} > Hispanic or Latino (of any race) > Mexican", "HISP_MEXICAN", "count", "persons", "detailed_origin", None, None),
    (f"{HL} > Hispanic or Latino (of any race) > Puerto Rican", "HISP_PUERTO_RICAN", "count", "persons", "detailed_origin", None, None),
    (f"{HL} > Hispanic or Latino (of any race) > Cuban", "HISP_CUBAN", "count", "persons", "detailed_origin", None, None),
    (f"{HL} > Hispanic or Latino (of any race) > Other Hispanic or Latino", "HISP_OTHER", "count", "persons", "detailed_origin", None, None),
    (f"{HL} > Not Hispanic or Latino", "NOT_HISPANIC", "count", "persons", "hispanic_split", None, None),
    (f"{HL} > Not Hispanic or Latino > White alone", "NH_WHITE", "count", "persons", "ethnicity_exclusive", None, None),
    (f"{HL} > Not Hispanic or Latino > Black or African American alone", "NH_BLACK", "count", "persons", "ethnicity_exclusive", None, None),
    (f"{HL} > Not Hispanic or Latino > American Indian and Alaska Native alone", "NH_AIAN", "count", "persons", "ethnicity_exclusive", None, None),
    (f"{HL} > Not Hispanic or Latino > Asian alone", "NH_ASIAN", "count", "persons", "ethnicity_exclusive", None, None),
    (f"{HL} > Not Hispanic or Latino > Native Hawaiian and Other Pacific Islander alone", "NH_NHPI", "count", "persons", "ethnicity_exclusive", None, None),
    (f"{HL} > Not Hispanic or Latino > Some Other Race alone", "NH_SOR", "count", "persons", "ethnicity_exclusive", None, None),
    (f"{HL} > Not Hispanic or Latino > Two or More Races", "NH_TWO_PLUS", "count", "persons", "ethnicity_exclusive", None, None),
    (f"{HL} > Not Hispanic or Latino > Two or More Races > Two races including Some Other Race", "NH_TWO_PLUS_INCL_SOR", "count", "persons", "race_multi_detail", None, None),
    (f"{HL} > Not Hispanic or Latino > Two or More Races > Two races excluding Some Other Race, and three or more races", "NH_TWO_PLUS_EXCL_SOR", "count", "persons", "race_multi_detail", None, None),
    # --- Housing and CVAP ---------------------------------------------------
    ("Total housing units", "HOUSING_UNITS_TOTAL", "count", "housing_units", "housing", None, None),
    (CV, "CVAP_TOTAL", "count", "persons", "cvap", 18, None),
    (f"{CV} > Male", "CVAP_MALE", "count", "persons", "cvap", 18, None),
    (f"{CV} > Female", "CVAP_FEMALE", "count", "persons", "cvap", 18, None),
]

# Friendlier names for charts. Census labels like "White alone" under
# "Not Hispanic or Latino" are ambiguous once you lose the hierarchy.
DISPLAY_LABELS = {
    "HISPANIC_ANY_RACE": "Hispanic or Latino (any race)",
    "NH_WHITE": "White, not Hispanic",
    "NH_BLACK": "Black, not Hispanic",
    "NH_AIAN": "American Indian & Alaska Native, not Hispanic",
    "NH_ASIAN": "Asian, not Hispanic",
    "NH_NHPI": "Native Hawaiian & Pacific Islander, not Hispanic",
    "NH_SOR": "Some other race, not Hispanic",
    "NH_TWO_PLUS": "Two or more races, not Hispanic",
    "AGE_00_04": "0-4", "AGE_05_09": "5-9", "AGE_10_14": "10-14", "AGE_15_19": "15-19",
    "AGE_20_24": "20-24", "AGE_25_34": "25-34", "AGE_35_44": "35-44", "AGE_45_54": "45-54",
    "AGE_55_59": "55-59", "AGE_60_64": "60-64", "AGE_65_74": "65-74", "AGE_75_84": "75-84",
    "AGE_85_PLUS": "85+",
}

COLUMNS = [
    "measure_code", "label_path", "measure_label", "display_label", "section", "parent_measure_code",
    "hierarchy_level", "measure_type", "unit", "analytic_group",
    "age_min", "age_max", "sort_order", "first_available_year",
]


def observed_paths() -> dict[str, int]:
    """label_path -> first year it appears, for every row that carries a value."""
    first_seen: dict[str, int] = {}
    for wb in sorted((REPO / "source" / "raw").glob("ACSDP1Y*.DP05.xlsx")):
        stack: list[tuple[int, str]] = []
        for row in parse_dp05_workbook(wb):
            while stack and stack[-1][0] >= row.indent_level:
                stack.pop()
            path = SEP.join([lbl for _, lbl in stack] + [row.label_raw])
            stack.append((row.indent_level, row.label_raw))
            if row.estimate_raw is not None:  # section headers carry no value
                first_seen[path] = min(first_seen.get(path, 9999), row.survey_year)
    return first_seen


def main() -> None:
    seen = observed_paths()
    path_to_code = {m[0]: m[1] for m in MEASURES}

    unmapped = sorted(set(seen) - set(path_to_code))
    missing = sorted(set(path_to_code) - set(seen))
    if unmapped or missing:
        raise SystemExit(f"Catalog drift.\n unmapped in source: {unmapped}\n not in source: {missing}")
    if len(set(path_to_code.values())) != len(MEASURES):
        raise SystemExit("Duplicate measure_code in MEASURES")

    with open(OUT, "w", newline="") as fh:
        writer = csv.writer(fh)
        writer.writerow(COLUMNS)
        for order, (path, code, mtype, unit, group, amin, amax) in enumerate(MEASURES, start=1):
            parts = path.split(SEP)
            parent_code = path_to_code.get(SEP.join(parts[:-1]), "")
            writer.writerow([
                code, path, parts[-1], DISPLAY_LABELS.get(code, parts[-1]), parts[0], parent_code, len(parts) - 1,
                mtype, unit, group,
                "" if amin is None else amin, "" if amax is None else amax,
                order * 10, seen[path],
            ])
    print(f"wrote {len(MEASURES)} measures -> {OUT.relative_to(REPO)}")


if __name__ == "__main__":
    main()
