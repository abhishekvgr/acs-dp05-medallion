"""Guards the one genuinely fragile part of every stack: reading the Excel export."""

import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "airflow_dbt" / "include" / "ingestion"))
from dp05_excel_parser import parse_dp05_workbook  # noqa: E402

RAW = REPO / "source" / "raw"


@pytest.mark.parametrize("year, expected_rows", [(2023, 99), (2024, 113), (2025, 113)])
def test_row_counts_per_vintage(year, expected_rows):
    rows = parse_dp05_workbook(RAW / f"ACSDP1Y{year}.DP05.xlsx")
    assert len(rows) == expected_rows
    assert {r.survey_year for r in rows} == {year}
    assert {r.dataset_id for r in rows} == {f"ACSDP1Y{year}"}


def test_indentation_is_captured():
    rows = parse_dp05_workbook(RAW / "ACSDP1Y2025.DP05.xlsx")
    by_label = {}
    for r in rows:
        by_label.setdefault(r.label_raw, []).append(r.indent_level)
    assert by_label["SEX AND AGE"] == [0]
    assert by_label["Total housing units"] == [0]
    # "Male" appears under total pop (2), 18+ (3), 65+ (3) and CVAP (2).
    assert by_label["Male"] == [2, 3, 3, 2]
    assert max(r.indent_level for r in rows) == 4


def test_values_are_left_raw():
    rows = parse_dp05_workbook(RAW / "ACSDP1Y2025.DP05.xlsx")
    total = next(r for r in rows if r.label_raw == "Total population")
    assert total.estimate_raw == "341,784,859"
    assert total.moe_raw == "*****"
    assert total.percent_moe_raw == "(X)"


def test_section_headers_have_no_values():
    rows = parse_dp05_workbook(RAW / "ACSDP1Y2023.DP05.xlsx")
    header = next(r for r in rows if r.label_raw == "RACE")
    assert header.estimate_raw is None and header.indent_level == 0
