"""
Export the deployed ACS_DP05_Insights report to PDF (docs/ACS_DP05_Insights.pdf).

    python powerbi/export_pdf.py

Uses the Power BI "export to file" API, which needs the workspace on a Fabric /
Premium capacity. `fab api` only handles JSON bodies, so the PDF itself is
downloaded with a token from the Fabric CLI's own (already logged-in) MSAL cache.
"""

from __future__ import annotations

import json
import time
from pathlib import Path

import requests
from fabric_cli.core.fab_auth import FabAuth

REPO = Path(__file__).resolve().parents[1]
IDS = json.loads((REPO / "fabric" / "output" / "build" / "deployed_ids.json").read_text())
OUT = REPO / "docs" / "ACS_DP05_Insights.pdf"
BASE = f"https://api.powerbi.com/v1.0/myorg/groups/{IDS['WORKSPACE_ID']}/reports/{IDS['REPORT_ID']}"


def main() -> None:
    token = FabAuth().get_access_token(["https://analysis.windows.net/powerbi/api/.default"], interactive_renew=False)
    s = requests.Session()
    s.headers["Authorization"] = f"Bearer {token}"

    export = s.post(f"{BASE}/ExportTo", json={"format": "PDF"}, timeout=60)
    export.raise_for_status()
    export_id = export.json()["id"]
    for _ in range(120):
        status = s.get(f"{BASE}/exports/{export_id}", timeout=60).json()
        if status["status"] in ("Succeeded", "Failed"):
            break
        time.sleep(5)
    if status["status"] != "Succeeded":
        raise SystemExit(f"export failed: {status}")

    pdf = s.get(f"{BASE}/exports/{export_id}/file", timeout=300)
    pdf.raise_for_status()
    OUT.write_bytes(pdf.content)
    print(f"wrote {OUT.relative_to(REPO)} ({len(pdf.content) / 1024:.0f} KB)")


if __name__ == "__main__":
    main()
