#!/usr/bin/env python3
"""Regenerate the landing-page simulator data from REAL `diffwarden.py` runs on this fixture.

    python3 examples/jaffle_shop_bq/build_docs_demo.py          # rewrite docs/index.html demo block
    python3 examples/jaffle_shop_bq/build_docs_demo.py --check  # exit 1 if docs/index.html is stale

Every PR comment shown in docs/index.html is the byte-exact stdout of the CLI command shown beside it.
"""
from __future__ import annotations

import json
import shlex
import subprocess
import sys
import tempfile
from itertools import product
from pathlib import Path
from typing import Any, Dict, List

PKG_ROOT = Path(__file__).resolve().parents[2]
EX = "examples/jaffle_shop_bq"
INDEX_HTML = PKG_ROOT / "docs" / "index.html"
BEGIN, END = "<!-- DW_SIM_DATA:BEGIN -->", "<!-- DW_SIM_DATA:END -->"

sys.path.insert(0, str(PKG_ROOT))
from diffwarden import format_bytes  # noqa: E402  (stdlib-only module in the package root)

BASE_ARGS = [
    "--prod-manifest", f"{EX}/before_manifest.json",
    "--pr-manifest", f"{EX}/after_manifest.json",
    "--dryrun-fixture", f"{EX}/dryrun_fixture.json",
]
PRICING_ARGS = {
    "on_demand": ["--max-monthly-delta-usd", "500"],
    "editions": ["--pricing-model", "editions", "--max-per-run-delta-gb", "100"],
}
CADENCE_ARGS = {"daily": [], "hourly": ["--schedules", f"{EX}/schedules_hourly.json"]}
MODE_ARGS = {"warn": [], "block": ["--fail-on-breach"]}


def scenario_args(pricing: str, cadence: str, mode: str) -> List[str]:
    return BASE_ARGS + PRICING_ARGS[pricing] + CADENCE_ARGS[cadence] + MODE_ARGS[mode]


def run_scenario(pricing: str, cadence: str, mode: str) -> Dict[str, Any]:
    """Run the CLI exactly as a user would; `--out-json` is captured separately and never shown in `cmd`."""
    args = scenario_args(pricing, cadence, mode)
    with tempfile.TemporaryDirectory() as tmp:
        report_path = Path(tmp) / "report.json"
        proc = subprocess.run(
            [sys.executable, "diffwarden.py", *args, "--out-json", str(report_path)],
            cwd=PKG_ROOT, capture_output=True, text=True, check=False,
        )
        if proc.returncode not in (0, 2):
            raise RuntimeError(f"diffwarden.py failed ({proc.returncode}): {proc.stderr}")
        report = json.loads(report_path.read_text(encoding="utf-8"))
    return {
        "cmd": "python3 diffwarden.py " + " ".join(shlex.quote(a) for a in args),
        "exit_code": proc.returncode,
        "markdown": proc.stdout.rstrip("\n"),
        "summary": {
            "gate_passed": report["gate_passed"],
            "block_reasons": len(report["block_reasons"]),
            "total_delta_bytes": report["total_delta_bytes"],
            "total_delta_human": format_bytes(report["total_delta_bytes"]),
            "total_per_run_delta_usd": report["total_per_run_delta_usd"],
            "total_monthly_delta_usd": report["total_monthly_delta_usd"],
        },
    }


def build_all() -> Dict[str, Dict[str, Any]]:
    return {
        f"{p}|{c}|{m}": run_scenario(p, c, m)
        for p, c, m in product(PRICING_ARGS, CADENCE_ARGS, MODE_ARGS)
    }


def render_block(data: Dict[str, Any]) -> str:
    payload = json.dumps(data, indent=1, ensure_ascii=False).replace("</", "<\\/")
    return f'{BEGIN}\n<script type="application/json" id="dw-sim-data">\n{payload}\n</script>\n{END}'


def extract_embedded(html: str) -> Dict[str, Any]:
    start, stop = html.index(BEGIN), html.index(END)
    block = html[start:stop]
    body = block[block.index(">", block.index("<script")) + 1: block.index("</script>")]
    return json.loads(body)


def main(argv: List[str]) -> int:
    html = INDEX_HTML.read_text(encoding="utf-8")
    data = build_all()
    if "--check" in argv:
        stale = extract_embedded(html) != data
        print("docs/index.html simulator data is STALE" if stale else "docs/index.html simulator data is up to date")
        return 1 if stale else 0
    start, stop = html.index(BEGIN), html.index(END) + len(END)
    INDEX_HTML.write_text(html[:start] + render_block(data) + html[stop:], encoding="utf-8")
    print(f"Wrote {len(data)} scenarios into {INDEX_HTML.relative_to(PKG_ROOT)}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
