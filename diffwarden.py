#!/usr/bin/env python3
"""DiffWarden for dbt — BigQuery-First PR Cost-Regression & Exposure Blast-Radius Guardrail.

Zero third-party dependencies. Runs 100% inside the customer's CI runner.
Fixes incorporated from pre-launch cross-model concurrence (#6):
  - Explicit `--pricing-model {on_demand,editions}`: never fabricates USD on slot/Editions billing.
  - Explicit cadence only (`meta.diffwarden.cadence` or `--schedules`): reports per-run delta when unset.
  - Graceful handling of unbuilt PR-only upstream relations (`UNBUILT_UPSTREAM` warning, no CI crash).
  - Explicit caveat flag when dry-running `incremental` models.
  - Warn-only (`exit 0`) by default; `--fail-on-breach` opts into `exit 2` merge gating.
"""
from __future__ import annotations

import argparse
import json
import re
import sys
import urllib.error
import urllib.request
from collections import defaultdict, deque
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Set, Tuple

TIB_BYTES = 1024 ** 4
DEFAULT_BQ_RATE_PER_TIB_USD = 6.25

SCHEDULE_RUNS_PER_MONTH: Dict[str, float] = {
    "every_15m": 2880.0,
    "every_30m": 1440.0,
    "hourly": 720.0,
    "every_2h": 360.0,
    "every_4h": 180.0,
    "every_6h": 120.0,
    "every_12h": 60.0,
    "daily": 30.0,
    "weekdays": 22.0,
    "weekly": 4.33,
    "monthly": 1.0,
    "manual": 1.0,
}


class UnbuiltUpstreamError(RuntimeError):
    """Raised when BigQuery dryRun encounters an unbuilt PR-only upstream table."""


@dataclass
class ModelCostImpact:
    unique_id: str
    name: str
    materialized_prod: str
    materialized_pr: str
    schedule: Optional[str]
    runs_per_month: Optional[float]
    prod_bytes: int
    pr_bytes: int
    delta_bytes: int
    per_run_delta_usd: Optional[float]
    monthly_delta_usd: Optional[float]
    dry_run_status: str = "ok"
    removed_columns: List[str] = field(default_factory=list)
    regressions: List[str] = field(default_factory=list)
    caveats: List[str] = field(default_factory=list)
    impacted_exposures: List[Dict[str, str]] = field(default_factory=list)


def bytes_to_usd(num_bytes: int, rate_per_tib: float = DEFAULT_BQ_RATE_PER_TIB_USD) -> float:
    return (num_bytes / TIB_BYTES) * rate_per_tib


def format_bytes(num_bytes: int) -> str:
    sign = "-" if num_bytes < 0 else ""
    val = abs(float(num_bytes))
    for unit in ("B", "KB", "MB", "GB", "TB", "PB"):
        if val < 1024.0 or unit == "PB":
            return f"{sign}{val:.2f} {unit}" if unit != "B" else f"{sign}{int(val)} B"
        val /= 1024.0
    return f"{sign}{val:.2f} PB"


def live_bigquery_dry_run(sql: str, project_id: str, access_token: str, location: str = "US") -> int:
    """Execute a free BigQuery REST dryRun query and return totalBytesProcessed."""
    url = f"https://bigquery.googleapis.com/bigquery/v2/projects/{project_id}/jobs"
    payload = json.dumps({
        "configuration": {
            "query": {"query": sql, "useLegacySql": False},
            "dryRun": True,
        },
        "jobReference": {"location": location},
    }).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=payload,
        headers={
            "Authorization": f"Bearer {access_token}",
            "Content-Type": "application/json",
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        return int(data.get("statistics", {}).get("totalBytesProcessed", 0))
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="ignore")
        if exc.code == 404 or "Not found: Table" in body:
            raise UnbuiltUpstreamError("Upstream relation not built yet (use --defer --state prod_manifest)") from exc
        raise


def _resolve_explicit_schedule(node: Dict[str, Any], schedule_overrides: Dict[str, str]) -> Tuple[Optional[str], Optional[float]]:
    """Return (cadence_name, runs_per_month) ONLY when explicitly configured — never silently invent cadence."""
    name = node.get("name", "")
    uid = node.get("unique_id", "")
    meta = (node.get("config") or {}).get("meta") or node.get("meta") or {}
    dw_meta = meta.get("diffwarden") if isinstance(meta.get("diffwarden"), dict) else {}
    sched = (
        schedule_overrides.get(uid)
        or schedule_overrides.get(name)
        or dw_meta.get("cadence")
        or meta.get("schedule")
        or meta.get("cadence")
    )
    if not sched:
        return None, None
    sched_key = str(sched).strip().lower()
    if sched_key in SCHEDULE_RUNS_PER_MONTH:
        return sched_key, SCHEDULE_RUNS_PER_MONTH[sched_key]
    try:
        return f"{float(sched_key):g}/mo", float(sched_key)
    except ValueError:
        return None, None


_SQL_COMMENT_RE = re.compile(r"--[^\n]*|/\*.*?\*/", re.DOTALL)
_SELECT_STAR_RE = re.compile(r"\bselect\s+(?:distinct\s+)?(?:[\w`\"]+\.)?\*", re.IGNORECASE)
_ALWAYS_PARTITION_PSEUDO_COLUMNS = ("_partitiontime", "_partitiondate")


def _strip_sql_comments(sql: str) -> str:
    return _SQL_COMMENT_RE.sub(" ", sql or "")


def _count_select_star(sql: str) -> int:
    """Count wildcard projections (`SELECT *`, `SELECT t.*`, `SELECT * EXCEPT(...)`); ignores COUNT(*)."""
    return len(_SELECT_STAR_RE.findall(_strip_sql_comments(sql)))


def _partition_fields(node: Optional[Dict[str, Any]], nodes: Dict[str, Dict[str, Any]]) -> Set[str]:
    """BigQuery partition columns declared on the model itself or its direct dbt parents (`config.partition_by.field`)."""
    fields: Set[str] = set(_ALWAYS_PARTITION_PSEUDO_COLUMNS)
    if not node:
        return fields
    candidates = [node] + [nodes.get(d) or {} for d in ((node.get("depends_on") or {}).get("nodes") or [])]
    for cand in candidates:
        pb = (cand.get("config") or {}).get("partition_by")
        if isinstance(pb, dict) and pb.get("field"):
            fields.add(str(pb["field"]).lower())
    return fields


def _filtered_partition_fields(sql: str, fields: Set[str]) -> Set[str]:
    """Return partition fields that appear in a comparison predicate (>=, <, =, BETWEEN, IN) in `sql`."""
    clean = _strip_sql_comments(sql)
    hits: Set[str] = set()
    for f in fields:
        pattern = rf"\b{re.escape(f)}`?\)?\s*(?:>=|<=|<>|!=|=(?!=)|>|<|\bbetween\b|\bin\b)"
        if re.search(pattern, clean, re.IGNORECASE):
            hits.add(f)
    return hits


def _static_sql_regressions(
    pr_node: Dict[str, Any],
    prod_node: Optional[Dict[str, Any]],
    pr_sql: str,
    prod_sql: str,
    pr_nodes: Dict[str, Dict[str, Any]],
    prod_nodes: Dict[str, Dict[str, Any]],
) -> List[str]:
    """Stdlib-only SQL lint that explains *why* bytes spiked (complements, never replaces, the dryRun bytes)."""
    found: List[str] = []
    if prod_node:
        fields = _partition_fields(pr_node, pr_nodes) | _partition_fields(prod_node, prod_nodes)
        dropped = sorted(_filtered_partition_fields(prod_sql, fields) - _filtered_partition_fields(pr_sql, fields))
        if dropped:
            found.append(
                f"PARTITION FILTER REMOVED: prod SQL prunes on `{'`, `'.join(dropped)}` but PR SQL does not (full-partition scan)"
            )
    new_stars = _count_select_star(pr_sql) - _count_select_star(prod_sql)
    if new_stars > 0:
        found.append(f"SELECT * INTRODUCED: {new_stars} new wildcard projection(s) (BigQuery bills every column read)")
    return found


def _build_downstream_graph(manifest: Dict[str, Any]) -> Tuple[Dict[str, Set[str]], Dict[str, Dict[str, Any]]]:
    children: Dict[str, Set[str]] = defaultdict(set)
    exposures = manifest.get("exposures") or {}
    for uid, node in (manifest.get("nodes") or {}).items():
        for dep in (node.get("depends_on") or {}).get("nodes") or []:
            children[dep].add(uid)
    for exp_id, exp in exposures.items():
        for dep in (exp.get("depends_on") or {}).get("nodes") or []:
            children[dep].add(exp_id)
    return children, exposures


def _downstream_exposures(start_uid: str, children: Dict[str, Set[str]], exposures: Dict[str, Dict[str, Any]]) -> List[Dict[str, str]]:
    seen: Set[str] = {start_uid}
    q: deque[str] = deque([start_uid])
    hits: List[Dict[str, str]] = []
    while q:
        cur = q.popleft()
        for nxt in sorted(children.get(cur, set())):
            if nxt in seen:
                continue
            seen.add(nxt)
            if nxt in exposures:
                exp = exposures[nxt]
                hits.append({
                    "name": exp.get("name", nxt),
                    "type": exp.get("type", "dashboard"),
                    "owner": ((exp.get("owner") or {}).get("name") or (exp.get("owner") or {}).get("email") or "unassigned"),
                    "url": exp.get("url") or "",
                })
            else:
                q.append(nxt)
    return hits


def analyze_pr(
    pr_manifest: Dict[str, Any],
    prod_manifest: Optional[Dict[str, Any]],
    dry_run_bytes: Callable[[str, Dict[str, Any], str], int],
    schedule_overrides: Optional[Dict[str, str]] = None,
    pricing_model: str = "on_demand",
    rate_per_tib: float = DEFAULT_BQ_RATE_PER_TIB_USD,
    max_monthly_delta_usd: Optional[float] = None,
    max_per_run_delta_gb: Optional[float] = None,
    block_on_exposure_column_drop: bool = True,
) -> Dict[str, Any]:
    """Compare PR manifest against prod manifest and compute cost + exposure blast radius."""
    if pricing_model not in ("on_demand", "editions"):
        raise ValueError("pricing_model must be 'on_demand' or 'editions'")
    schedule_overrides = schedule_overrides or {}
    prod_nodes = (prod_manifest or {}).get("nodes") or {}
    pr_nodes = pr_manifest.get("nodes") or {}
    children, exposures = _build_downstream_graph(pr_manifest)

    impacts: List[ModelCostImpact] = []
    for uid, pr_node in sorted(pr_nodes.items()):
        if pr_node.get("resource_type") != "model":
            continue
        prod_node = prod_nodes.get(uid)
        pr_sql = (pr_node.get("compiled_code") or pr_node.get("raw_code") or "").strip()
        prod_sql = ((prod_node or {}).get("compiled_code") or (prod_node or {}).get("raw_code") or "").strip()
        pr_mat = str((pr_node.get("config") or {}).get("materialized") or "view")
        prod_mat = str(((prod_node or {}).get("config") or {}).get("materialized") or ("new" if not prod_node else "view"))

        pr_cols = set((pr_node.get("columns") or {}).keys())
        prod_cols = set(((prod_node or {}).get("columns") or {}).keys())
        removed_cols = sorted(prod_cols - pr_cols) if prod_node else []

        if prod_node and pr_sql == prod_sql and pr_mat == prod_mat and not removed_cols:
            continue

        sched_name, runs_mo = _resolve_explicit_schedule(pr_node, schedule_overrides)
        caveats: List[str] = []
        dry_status = "ok"
        try:
            pr_b = int(dry_run_bytes(uid, pr_node, "pr"))
            prod_b = int(dry_run_bytes(uid, prod_node, "prod")) if prod_node else 0
        except UnbuiltUpstreamError as err:
            pr_b, prod_b = 0, 0
            dry_status = "unbuilt_upstream"
            caveats.append(f"UNBUILT_UPSTREAM: {err}")

        delta_b = pr_b - prod_b
        per_run_delta: Optional[float] = None
        monthly_delta: Optional[float] = None
        if pricing_model == "on_demand" and dry_status == "ok":
            per_run_delta = round(bytes_to_usd(delta_b, rate_per_tib), 4)
            if runs_mo is not None:
                monthly_delta = round(per_run_delta * runs_mo, 2)
            else:
                caveats.append("Cadence unset (`meta.diffwarden.cadence`): showing per-run delta only")
        elif pricing_model == "editions":
            caveats.append("Editions/slot pricing: reporting bytes delta only (no fabricated on-demand USD)")

        if "incremental" in (prod_mat, pr_mat):
            caveats.append("Incremental dry-run reflects compiled branch SQL (`is_incremental()` state may vary from prod)")

        regressions: List[str] = []
        if prod_mat == "incremental" and pr_mat == "table":
            regressions.append("MATERIALIZATION REGRESSION: incremental -> table (full-table scan every run)")
        if dry_status == "ok" and prod_b > 0 and pr_b >= prod_b * 2 and (pr_b - prod_b) >= 10 * (1024 ** 3):
            regressions.append(f"SCAN SPIKE: {pr_b / prod_b:.1f}x bytes scanned vs prod")
        regressions.extend(_static_sql_regressions(pr_node, prod_node, pr_sql, prod_sql, pr_nodes, prod_nodes))
        exp_hits = _downstream_exposures(uid, children, exposures)
        if removed_cols and exp_hits:
            regressions.append(f"BREAKING COLUMN DROP ({', '.join(removed_cols)}) impacting {len(exp_hits)} BI exposure(s)")

        impacts.append(ModelCostImpact(
            unique_id=uid,
            name=pr_node.get("name", uid),
            materialized_prod=prod_mat,
            materialized_pr=pr_mat,
            schedule=sched_name,
            runs_per_month=runs_mo,
            prod_bytes=prod_b,
            pr_bytes=pr_b,
            delta_bytes=delta_b,
            per_run_delta_usd=per_run_delta,
            monthly_delta_usd=monthly_delta,
            dry_run_status=dry_status,
            removed_columns=removed_cols,
            regressions=regressions,
            caveats=caveats,
            impacted_exposures=exp_hits,
        ))

    total_delta_bytes = sum(i.delta_bytes for i in impacts)
    monthly_vals = [i.monthly_delta_usd for i in impacts if i.monthly_delta_usd is not None]
    per_run_vals = [i.per_run_delta_usd for i in impacts if i.per_run_delta_usd is not None]
    total_monthly_delta = round(sum(monthly_vals), 2) if monthly_vals else None
    total_per_run_delta = round(sum(per_run_vals), 4) if per_run_vals else None
    unique_exposures = {e["name"]: e for i in impacts for e in i.impacted_exposures}

    block_reasons: List[str] = []
    if (
        pricing_model == "on_demand"
        and max_monthly_delta_usd is not None
        and total_monthly_delta is not None
        and total_monthly_delta > max_monthly_delta_usd
    ):
        block_reasons.append(
            f"Projected monthly cost delta (+${total_monthly_delta:,.2f}/mo) exceeds threshold (${max_monthly_delta_usd:,.2f}/mo)"
        )
    if max_per_run_delta_gb is not None and (total_delta_bytes / (1024 ** 3)) > max_per_run_delta_gb:
        block_reasons.append(
            f"Per-run scan delta (+{format_bytes(total_delta_bytes)}) exceeds threshold ({max_per_run_delta_gb:g} GB)"
        )
    if block_on_exposure_column_drop:
        for i in impacts:
            if i.removed_columns and i.impacted_exposures:
                block_reasons.append(
                    f"Model `{i.name}` drops columns {i.removed_columns} upstream of {len(i.impacted_exposures)} BI exposure(s)"
                )

    return {
        "gate_passed": len(block_reasons) == 0,
        "block_reasons": block_reasons,
        "pricing_model": pricing_model,
        "rate_per_tib_usd": rate_per_tib if pricing_model == "on_demand" else None,
        "models_changed": len(impacts),
        "total_delta_bytes": total_delta_bytes,
        "total_per_run_delta_usd": total_per_run_delta,
        "total_monthly_delta_usd": total_monthly_delta,
        "impacted_exposure_count": len(unique_exposures),
        "impacted_exposures": list(unique_exposures.values()),
        "models": [i.__dict__ for i in impacts],
    }


def render_pr_comment(report: Dict[str, Any], fail_on_breach: bool = False) -> str:
    """Render a transparent, scannable GitHub Pull Request comment in Markdown."""
    if report["gate_passed"]:
        status_badge = "PASS"
    else:
        status_badge = "BLOCKED" if fail_on_breach else "WARN (threshold exceeded)"

    if report["pricing_model"] == "editions":
        headline = f"**Per-Run Scan Delta (BigQuery Editions):** `{format_bytes(report['total_delta_bytes'])}` *(slot/Editions mode — USD omitted)*"
    elif report["total_monthly_delta_usd"] is not None:
        sign = "+" if report["total_monthly_delta_usd"] >= 0 else ""
        headline = (
            f"**Projected Monthly Delta (On-Demand):** `{sign}${report['total_monthly_delta_usd']:,.2f}/mo` "
            f"(`{format_bytes(report['total_delta_bytes'])}`/run @ `${report['rate_per_tib_usd']:.2f}/TiB`)"
        )
    else:
        pr_usd = report["total_per_run_delta_usd"] or 0.0
        sign = "+" if pr_usd >= 0 else ""
        headline = (
            f"**Per-Run Cost Delta (On-Demand, cadence unset):** `{sign}${pr_usd:,.4f}/run` "
            f"(`{format_bytes(report['total_delta_bytes'])}` @ `${report['rate_per_tib_usd']:.2f}/TiB`)"
        )

    lines = [
        f"## DiffWarden for dbt — Pre-Merge Guardrail: **{status_badge}**",
        "",
        f"{headline} | **Changed Models:** `{report['models_changed']}` | **Impacted BI Exposures:** `{report['impacted_exposure_count']}`",
        "",
    ]
    if report["block_reasons"]:
        lines.append("### Guardrail Findings")
        for r in report["block_reasons"]:
            lines.append(f"- **ALERT:** {r}")
        lines.append("")

    if report["models"]:
        lines += [
            "### Modified Model Scan & Schema Impact",
            "| Model | Materialization | Cadence | Prod Scan | PR Scan | Delta | Flags |",
            "|---|---|---|---:|---:|---:|---|",
        ]
        for m in report["models"]:
            mat = m["materialized_pr"] if m["materialized_prod"] == m["materialized_pr"] else f"{m['materialized_prod']} -> **{m['materialized_pr']}**"
            cad = f"`{m['schedule']}` ({m['runs_per_month']:g}/mo)" if m["schedule"] else "_unset (per-run)_"
            if m["dry_run_status"] != "ok":
                delta_col = "`UNBUILT_UPSTREAM`"
            elif m["monthly_delta_usd"] is not None:
                msign = "+" if m["monthly_delta_usd"] >= 0 else ""
                delta_col = f"**{msign}${m['monthly_delta_usd']:,.2f}/mo**"
            elif m["per_run_delta_usd"] is not None:
                msign = "+" if m["per_run_delta_usd"] >= 0 else ""
                delta_col = f"{msign}${m['per_run_delta_usd']:,.4f}/run"
            else:
                delta_col = f"**{format_bytes(m['delta_bytes'])}/run**"
            flags = "; ".join(m["regressions"] + m["caveats"]) if (m["regressions"] or m["caveats"]) else "OK"
            lines.append(
                f"| `{m['name']}` | {mat} | {cad} | {format_bytes(m['prod_bytes'])} | {format_bytes(m['pr_bytes'])} | {delta_col} | {flags} |"
            )
        lines.append("")

    if report["impacted_exposures"]:
        lines += [
            "### Downstream BI Exposures in Blast Radius",
            "| Exposure | Type | Owner |",
            "|---|---|---|",
        ]
        for e in report["impacted_exposures"]:
            lines.append(f"| **{e['name']}** | `{e['type']}` | {e['owner']} |")
        lines.append("")

    mode_str = "merge-blocking (`--fail-on-breach`)" if fail_on_breach else "warn-only default (exit 0)"
    lines.append(
        f"_Assumptions: pricing=`{report['pricing_model']}`, mode={mode_str}, explicit `meta.diffwarden.cadence` required for monthly projections. "
        "Runs locally inside your CI runner (zero warehouse data uploaded)._"
    )
    return "\n".join(lines)


def main(argv: Optional[List[str]] = None) -> int:
    p = argparse.ArgumentParser(description="DiffWarden for dbt — BigQuery PR Cost-Regression & Exposure Guardrail")
    p.add_argument("--pr-manifest", type=Path, required=True)
    p.add_argument("--prod-manifest", type=Path, default=None)
    p.add_argument("--dryrun-fixture", type=Path, default=None)
    p.add_argument("--bq-project", default=None)
    p.add_argument("--bq-token", default=None)
    p.add_argument("--bq-location", default="US")
    p.add_argument("--schedules", type=Path, default=None)
    p.add_argument("--pricing-model", choices=["on_demand", "editions"], default="on_demand")
    p.add_argument("--rate-per-tib", type=float, default=DEFAULT_BQ_RATE_PER_TIB_USD)
    p.add_argument("--max-monthly-delta-usd", type=float, default=None)
    p.add_argument("--max-per-run-delta-gb", type=float, default=None)
    p.add_argument("--fail-on-breach", action="store_true", help="Exit 2 on guardrail breach (default: warn-only exit 0)")
    p.add_argument("--out-markdown", type=Path, default=None)
    p.add_argument("--out-json", type=Path, default=None)
    args = p.parse_args(argv)

    pr_manifest = json.loads(args.pr_manifest.read_text(encoding="utf-8"))
    prod_manifest = json.loads(args.prod_manifest.read_text(encoding="utf-8")) if args.prod_manifest else None
    schedules = json.loads(args.schedules.read_text(encoding="utf-8")) if args.schedules else {}

    if args.dryrun_fixture:
        fixture = json.loads(args.dryrun_fixture.read_text(encoding="utf-8"))
        def provider(uid: str, node: Optional[Dict[str, Any]], env: str) -> int:
            entry = fixture.get(uid) or fixture.get((node or {}).get("name", "")) or {}
            if entry.get(f"{env}_unbuilt"):
                raise UnbuiltUpstreamError("Fixture unbuilt upstream table")
            return int(entry.get(f"{env}_bytes", 0))
    elif args.bq_project and args.bq_token:
        def provider(uid: str, node: Optional[Dict[str, Any]], env: str) -> int:
            sql = ((node or {}).get("compiled_code") or (node or {}).get("raw_code") or "").strip()
            if not sql:
                return 0
            return live_bigquery_dry_run(sql, args.bq_project, args.bq_token, args.bq_location)
    else:
        raise SystemExit("Provide either --dryrun-fixture or --bq-project + --bq-token.")

    report = analyze_pr(
        pr_manifest=pr_manifest,
        prod_manifest=prod_manifest,
        dry_run_bytes=provider,
        schedule_overrides=schedules,
        pricing_model=args.pricing_model,
        rate_per_tib=args.rate_per_tib,
        max_monthly_delta_usd=args.max_monthly_delta_usd,
        max_per_run_delta_gb=args.max_per_run_delta_gb,
    )
    md = render_pr_comment(report, fail_on_breach=args.fail_on_breach)
    if args.out_markdown:
        args.out_markdown.write_text(md, encoding="utf-8")
    if args.out_json:
        args.out_json.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(md)
    if args.fail_on_breach and not report["gate_passed"]:
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
