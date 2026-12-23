#!/usr/bin/env python3
"""Unit tests for DiffWarden for dbt Tier 0 prototype (including concurrence #6 accuracy fixes)."""
from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any, Dict, Tuple

sys.path.insert(0, str(Path(__file__).resolve().parent))
import diffwarden  # noqa: E402


GB = 1024 ** 3


def sample_manifests():
    prod = {
        "nodes": {
            "model.shop.fct_orders": {
                "unique_id": "model.shop.fct_orders",
                "name": "fct_orders",
                "resource_type": "model",
                "config": {"materialized": "incremental", "meta": {"diffwarden": {"cadence": "hourly"}}},
                "compiled_code": "SELECT order_id, net_usd FROM raw.orders WHERE dt >= CURRENT_DATE() - 1",
                "columns": {"order_id": {}, "net_usd": {}, "channel": {}},
                "depends_on": {"nodes": []},
            },
            "model.shop.mart_rev": {
                "unique_id": "model.shop.mart_rev",
                "name": "mart_rev",
                "resource_type": "model",
                "config": {"materialized": "table"},
                "compiled_code": "SELECT channel, SUM(net_usd) FROM fct_orders GROUP BY 1",
                "columns": {"channel": {}, "rev": {}},
                "depends_on": {"nodes": ["model.shop.fct_orders"]},
            },
        },
        "exposures": {
            "exposure.shop.exec_revenue_looker": {
                "name": "Executive Revenue Dashboard",
                "type": "dashboard",
                "owner": {"name": "Finance Ops"},
                "depends_on": {"nodes": ["model.shop.mart_rev"]},
            }
        },
    }
    pr = {
        "nodes": {
            "model.shop.fct_orders": {
                "unique_id": "model.shop.fct_orders",
                "name": "fct_orders",
                "resource_type": "model",
                "config": {"materialized": "table", "meta": {"diffwarden": {"cadence": "hourly"}}},
                "compiled_code": "SELECT order_id, net_usd FROM raw.orders",
                "columns": {"order_id": {}, "net_usd": {}},
                "depends_on": {"nodes": []},
            },
            "model.shop.mart_rev": prod["nodes"]["model.shop.mart_rev"],
        },
        "exposures": prod["exposures"],
    }
    return prod, pr


class DiffWardenTests(unittest.TestCase):
    def test_on_demand_hourly_regression_and_warn_vs_block_render(self) -> None:
        prod, pr = sample_manifests()
        bytes_map = {("model.shop.fct_orders", "prod"): 4 * GB, ("model.shop.fct_orders", "pr"): 380 * GB}
        report = diffwarden.analyze_pr(
            pr_manifest=pr, prod_manifest=prod,
            dry_run_bytes=lambda uid, node, env: bytes_map.get((uid, env), 0),
            pricing_model="on_demand", max_monthly_delta_usd=500.0,
        )
        self.assertFalse(report["gate_passed"])
        self.assertGreater(report["total_monthly_delta_usd"], 1500.0)
        self.assertIn("WARN (threshold exceeded)", diffwarden.render_pr_comment(report, fail_on_breach=False))
        self.assertIn("BLOCKED", diffwarden.render_pr_comment(report, fail_on_breach=True))

    def test_editions_mode_omits_fabricated_usd_and_unset_cadence_stays_per_run(self) -> None:
        prod, pr = sample_manifests()
        pr["nodes"]["model.shop.fct_orders"]["config"]["meta"] = {}  # unset cadence
        editions = diffwarden.analyze_pr(
            pr_manifest=pr, prod_manifest=prod,
            dry_run_bytes=lambda uid, node, env: (4 * GB if env == "prod" else 200 * GB),
            pricing_model="editions", max_per_run_delta_gb=100.0,
        )
        self.assertIsNone(editions["total_monthly_delta_usd"])
        self.assertIsNone(editions["total_per_run_delta_usd"])
        self.assertFalse(editions["gate_passed"])
        self.assertIn("USD omitted", diffwarden.render_pr_comment(editions))

        on_dem_no_cad = diffwarden.analyze_pr(
            pr_manifest=pr, prod_manifest=prod,
            dry_run_bytes=lambda uid, node, env: (4 * GB if env == "prod" else 200 * GB),
            pricing_model="on_demand",
        )
        self.assertIsNone(on_dem_no_cad["total_monthly_delta_usd"])
        self.assertIsNotNone(on_dem_no_cad["total_per_run_delta_usd"])

    def test_unbuilt_upstream_table_degrades_gracefully_without_crashing(self) -> None:
        prod, pr = sample_manifests()
        def raiser(uid, node, env):
            raise diffwarden.UnbuiltUpstreamError("Table dev.new_model not found")
        report = diffwarden.analyze_pr(pr_manifest=pr, prod_manifest=prod, dry_run_bytes=raiser)
        self.assertEqual(report["models"][0]["dry_run_status"], "unbuilt_upstream")
        self.assertIn("UNBUILT_UPSTREAM", diffwarden.render_pr_comment(report))

    def test_static_sql_checks_ignore_count_star_and_retained_partition_filters(self) -> None:
        self.assertEqual(diffwarden._count_select_star("select count(*) from t -- select * in a comment"), 0)
        self.assertEqual(diffwarden._count_select_star("select * except(x) from a join (select b.* from b) using (id)"), 2)
        fields = {"order_date"}
        self.assertEqual(diffwarden._filtered_partition_fields("select order_date from t where order_date >= '2024-01-01'", fields), {"order_date"})
        self.assertEqual(diffwarden._filtered_partition_fields("select order_date, status from t", fields), set())
        self.assertEqual(diffwarden._filtered_partition_fields("where date(_PARTITIONTIME) = current_date()", {"_partitiontime"}), {"_partitiontime"})


# ---------------------------------------------------------------------------
# End-to-end regression fixture: examples/jaffle_shop_bq (real CLI, real exit codes)
# ---------------------------------------------------------------------------
PKG_ROOT = Path(__file__).resolve().parent
JAFFLE = PKG_ROOT / "examples" / "jaffle_shop_bq"
sys.path.insert(0, str(JAFFLE))
import build_docs_demo  # noqa: E402


def run_cli(*extra: str, before_as_pr: bool = False) -> Tuple[int, str, Dict[str, Any]]:
    """Execute `diffwarden.py` as a subprocess against the jaffle_shop_bq fixture; return (exit, markdown, json)."""
    pr_manifest = "before_manifest.json" if before_as_pr else "after_manifest.json"
    with tempfile.TemporaryDirectory() as tmp:
        out_json = Path(tmp) / "report.json"
        proc = subprocess.run(
            [
                sys.executable, str(PKG_ROOT / "diffwarden.py"),
                "--prod-manifest", str(JAFFLE / "before_manifest.json"),
                "--pr-manifest", str(JAFFLE / pr_manifest),
                "--dryrun-fixture", str(JAFFLE / "dryrun_fixture.json"),
                "--out-json", str(out_json),
                *extra,
            ],
            capture_output=True, text=True, check=False,
            env={**os.environ, "PYTHONDONTWRITEBYTECODE": "1"},
        )
        report = json.loads(out_json.read_text(encoding="utf-8")) if out_json.exists() else {}
    if proc.returncode not in (0, 2):
        raise AssertionError(f"diffwarden.py crashed (exit {proc.returncode}):\n{proc.stderr}")
    return proc.returncode, proc.stdout, report


ON_DEMAND = ("--max-monthly-delta-usd", "500")
HOURLY = ("--schedules", str(JAFFLE / "schedules_hourly.json"))
EDITIONS = ("--pricing-model", "editions", "--max-per-run-delta-gb", "100")


class JaffleShopBigQueryFixtureTests(unittest.TestCase):
    def assert_all_regressions_flagged(self, md: str, report: Dict[str, Any]) -> None:
        self.assertEqual(report["models_changed"], 1)
        fct = report["models"][0]
        self.assertEqual(fct["name"], "fct_orders")
        self.assertEqual(fct["dry_run_status"], "ok")
        self.assertEqual(fct["removed_columns"], ["net_revenue_usd"])
        prefixes = [r.split(":")[0].split(" (")[0] for r in fct["regressions"]]
        self.assertEqual(
            sorted(prefixes),
            sorted(["SCAN SPIKE", "PARTITION FILTER REMOVED", "SELECT * INTRODUCED", "BREAKING COLUMN DROP"]),
        )
        self.assertNotIn("MATERIALIZATION REGRESSION", md)  # table -> table: no false positive
        # (a) removed partition filter on the 1.80 TiB table
        self.assertIn("PARTITION FILTER REMOVED: prod SQL prunes on `order_date`", md)
        self.assertIn("SCAN SPIKE: 110.5x bytes scanned vs prod", md)
        self.assertIn("| 16.70 GB | 1.80 TB |", md)
        # (b) SELECT * on wide staging table
        self.assertIn("SELECT * INTRODUCED: 2 new wildcard projection(s)", md)
        # (c) column rename breaking the Looker exposure
        self.assertIn("BREAKING COLUMN DROP (net_revenue_usd) impacting 1 BI exposure(s)", md)
        self.assertEqual([e["name"] for e in report["impacted_exposures"]], ["exec_revenue_dashboard"])
        self.assertIn("| **exec_revenue_dashboard** | `dashboard` | Finance Analytics |", md)
        self.assertIn("Model `fct_orders` drops columns ['net_revenue_usd'] upstream of 1 BI exposure(s)", report["block_reasons"])

    def test_default_warn_only_exits_zero_and_flags_everything(self) -> None:
        code, md, report = run_cli(*ON_DEMAND)
        self.assertEqual(code, 0)
        self.assertIn("Pre-Merge Guardrail: **WARN (threshold exceeded)**", md)
        self.assertIn("`+$334.83/mo`", md)  # explicit meta.diffwarden.cadence = daily
        self.assertEqual(report["total_monthly_delta_usd"], 334.83)
        self.assertFalse(report["gate_passed"])
        self.assertEqual(len(report["block_reasons"]), 1)  # daily stays under $500; exposure break still alerts
        self.assert_all_regressions_flagged(md, report)

    def test_fail_on_breach_exits_non_zero_hourly_on_demand(self) -> None:
        code, md, report = run_cli(*ON_DEMAND, *HOURLY, "--fail-on-breach")
        self.assertEqual(code, 2)
        self.assertIn("Pre-Merge Guardrail: **BLOCKED**", md)
        self.assertIn("Projected monthly cost delta (+$8,035.85/mo) exceeds threshold ($500.00/mo)", md)
        self.assertEqual(report["models"][0]["schedule"], "hourly")
        self.assertEqual(len(report["block_reasons"]), 2)
        self.assert_all_regressions_flagged(md, report)

    def test_fail_on_breach_exits_non_zero_daily_on_exposure_break_alone(self) -> None:
        code, md, _ = run_cli(*ON_DEMAND, "--fail-on-breach")
        self.assertEqual(code, 2)
        self.assertIn("**BLOCKED**", md)

    def test_editions_reports_bytes_only_and_still_gates(self) -> None:
        code, md, report = run_cli(*EDITIONS, "--fail-on-breach")
        self.assertEqual(code, 2)
        self.assertIn("USD omitted", md)
        self.assertNotIn("$", md)  # zero fabricated USD anywhere in the comment
        self.assertIsNone(report["total_monthly_delta_usd"])
        self.assertIsNone(report["total_per_run_delta_usd"])
        self.assertIn("Per-run scan delta (+1.79 TB) exceeds threshold (100 GB)", md)
        self.assert_all_regressions_flagged(md, report)

        warn_code, _, _ = run_cli(*EDITIONS)
        self.assertEqual(warn_code, 0)

    def test_unchanged_pr_is_clean_pass_even_with_fail_on_breach(self) -> None:
        code, md, report = run_cli(*ON_DEMAND, "--fail-on-breach", before_as_pr=True)
        self.assertEqual(code, 0)
        self.assertTrue(report["gate_passed"])
        self.assertEqual(report["models_changed"], 0)
        self.assertIn("**PASS**", md)


class LandingPageDemoTests(unittest.TestCase):
    """The simulator and social card must never drift from the real CLI output."""

    INDEX = (PKG_ROOT / "docs" / "index.html").read_text(encoding="utf-8")
    CARD = (PKG_ROOT / "docs" / "pr-card.html").read_text(encoding="utf-8")

    def test_simulator_embeds_byte_exact_cli_output_for_all_8_scenarios(self) -> None:
        embedded = build_docs_demo.extract_embedded(self.INDEX)
        self.assertEqual(len(embedded), 8)
        self.assertEqual(
            embedded, build_docs_demo.build_all(),
            "docs/index.html is stale: run `python3 examples/jaffle_shop_bq/build_docs_demo.py`",
        )

    def test_landing_page_keeps_checkout_repo_links_and_billing_honesty(self) -> None:
        for needle in (
            "https://buy.stripe.com/5kQaEX3n57NjfVX8uu8k800",
            "https://github.com/funkydrummer/diffwarden-dbt",
            "Running BigQuery Editions / slot pricing? Switch <code>pricing-model: editions</code> to report exact GB/TB scan deltas with zero fabricated USD.",
            "On-Demand monthly delta &amp; Editions scan delta",
        ):
            self.assertIn(needle, self.INDEX)
        self.assertEqual(self.INDEX.count("https://buy.stripe.com/5kQaEX3n57NjfVX8uu8k800"), 2)

    def test_pr_card_numbers_match_real_hourly_blocked_run(self) -> None:
        _, md, _ = run_cli(*ON_DEMAND, *HOURLY, "--fail-on-breach")
        for value in ("+$8,035.85/mo", "1.79 TB", "16.70 GB", "1.80 TB", "110.5x", "($500.00/mo)",
                      "exec_revenue_dashboard", "Finance Analytics", "['net_revenue_usd']"):
            self.assertIn(value, md)
            self.assertIn(value, self.CARD)
        self.assertIn("width:1200px;height:675px", self.CARD)


if __name__ == "__main__":
    unittest.main(verbosity=2)
