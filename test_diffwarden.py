#!/usr/bin/env python3
"""Unit tests for DiffWarden for dbt Tier 0 prototype (including concurrence #6 accuracy fixes)."""
from __future__ import annotations

import sys
import unittest
from pathlib import Path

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


if __name__ == "__main__":
    unittest.main(verbosity=2)
