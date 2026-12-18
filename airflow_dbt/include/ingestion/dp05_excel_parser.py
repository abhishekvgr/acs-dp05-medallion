"""
Parser for the data.census.gov DP05 Excel export.

Why a custom parser instead of pandas.read_excel?
    The export encodes the row hierarchy *only* through Excel cell indentation
    (alignment.indent = 0..4). "Male" appears four times in the sheet and the only
    way to tell "Male, total population" from "Male, 65 years and over" is the
    indent of the row and its ancestors. pandas drops styling, so we read the
    workbook with openpyxl and keep `indent_level` as a first-class column.

What this module deliberately does NOT do:
    It does not cast "341,784,859" to a number or interpret "(X)" / "*****".
    Bronze is a faithful copy of the source; interpretation belongs in Silver
    where it can be tested and changed without re-ingesting.

This file is vendored byte-for-byte into databricks/src/common/ and the Fabric
bronze notebook so each sub-project stays self-contained. CI fails if the
copies drift, so change all of them together.
"""

from __future__ import annotations

import hashlib
import re
import warnings
from dataclasses import dataclass, asdict
from pathlib import Path
from typing import Dict, List, Optional

from openpyxl import load_workbook

DATA_SHEET = "Data"
INFO_SHEET = "Information"

# Row 1 of the Data sheet holds the geography name, row 2 the column headers.
# Everything from row 3 down is a labelled estimate row (or a section header).
FIRST_DATA_ROW = 3

# The export embeds a Census logo drawing that openpyxl can't round-trip. Harmless
# for reading cell values, so keep the warning out of task logs.
warnings.filterwarnings("ignore", message="DrawingML support is incomplete")

BRONZE_COLUMNS = [
    "source_row_number",
    "label_raw",
    "indent_level",
    "estimate_raw",
    "moe_raw",
    "percent_raw",
    "percent_moe_raw",
    "geography_name",
    "survey_year",
    "dataset_id",
    "source_file",
    "file_sha256",
]


@dataclass
class Dp05Row:
    source_row_number: int
    label_raw: str
    indent_level: int
    estimate_raw: Optional[str]
    moe_raw: Optional[str]
    percent_raw: Optional[str]
    percent_moe_raw: Optional[str]
    geography_name: str
    survey_year: int
    dataset_id: str
    source_file: str
    file_sha256: str


def sha256_of(path: Path) -> str:
    """Content hash so we can tell a re-download apart from a genuinely new file."""
    digest = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 16), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _clean(value) -> Optional[str]:
    """Normalise whitespace but keep the text exactly as Census wrote it otherwise."""
    if value is None:
        return None
    text = re.sub(r"\s+", " ", str(value)).strip()
    return text or None


def read_metadata(workbook) -> Dict[str, str]:
    """Pull the key/value pairs (VINTAGE, DATASET, PRODUCT, ...) off the Information sheet."""
    meta: Dict[str, str] = {}
    for key, value, *_ in workbook[INFO_SHEET].iter_rows(values_only=True):
        if key and value:
            # First occurrence wins: the sheet has a "DATASET:" key in DATA NOTES
            # (ACSDP1Y2025) and a later "Dataset" key in TABLE NOTES holding the
            # product name. We want the former.
            meta.setdefault(str(key).strip().rstrip(":").upper(), str(value).strip())
    return meta


def parse_dp05_workbook(path: str | Path) -> List[Dp05Row]:
    """Return one Dp05Row per labelled row of the Data sheet, in sheet order."""
    path = Path(path)
    # read_only=False on purpose: read-only mode does not expose cell alignment.
    workbook = load_workbook(path, read_only=False, data_only=True)
    meta = read_metadata(workbook)

    survey_year = int(meta["VINTAGE"])
    dataset_id = meta["DATASET"]  # e.g. ACSDP1Y2025
    sheet = workbook[DATA_SHEET]
    geography_name = _clean(sheet.cell(row=1, column=2).value) or "Unknown"
    file_hash = sha256_of(path)

    rows: List[Dp05Row] = []
    for excel_row in sheet.iter_rows(min_row=FIRST_DATA_ROW):
        label_cell = excel_row[0]
        label = _clean(label_cell.value)
        if label is None:
            continue

        # Pad short rows: section headers ("SEX AND AGE") only populate column A.
        values = [_clean(c.value) for c in excel_row[1:5]] + [None] * 4
        indent = int(label_cell.alignment.indent or 0)

        rows.append(
            Dp05Row(
                source_row_number=label_cell.row,
                label_raw=label,
                indent_level=indent,
                estimate_raw=values[0],
                moe_raw=values[1],
                percent_raw=values[2],
                percent_moe_raw=values[3],
                geography_name=geography_name,
                survey_year=survey_year,
                dataset_id=dataset_id,
                source_file=path.name,
                file_sha256=file_hash,
            )
        )

    if not rows:
        raise ValueError(f"{path.name}: no data rows found on sheet '{DATA_SHEET}'")
    return rows


def rows_as_dicts(rows: List[Dp05Row]) -> List[dict]:
    return [asdict(r) for r in rows]
