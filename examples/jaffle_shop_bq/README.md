# `jaffle_shop_bq` — a real-world dbt + BigQuery regression, reproduced in one command

**The PR (#482, "let analysts self-serve order attributes")** touches one model, `fct_orders`, and looks harmless in review:

| # | Change in `fct_orders.sql` | Why it hurts |
|---|---|---|
| a | Drops `where order_date >= date_sub(current_date(), interval 90 day)` | `stg_orders` is a **1.80 TiB** table partitioned by `order_date`. No partition pruning means every run scans ~3 years of partitions instead of 90 days. |
| b | Replaces a 5-column projection with `select *` / `orders.*` | `stg_orders` is a wide staging table (23 cols, including `line_items`, `raw_payload`, and address JSON blobs). BigQuery bills every column you read. |
| c | Renames `net_revenue_usd` → `revenue_usd` | The Looker exposure **`exec_revenue_dashboard`** (Owner: Finance Analytics) reads `fct_orders.net_revenue_usd`, both directly and through `mart_exec_revenue_daily`. Its "Net Revenue" tile breaks on the next run. |

## Run it (no GCP account needed)

From the repo root:

```bash
python3 diffwarden.py --prod-manifest examples/jaffle_shop_bq/before_manifest.json --pr-manifest examples/jaffle_shop_bq/after_manifest.json --dryrun-fixture examples/jaffle_shop_bq/dryrun_fixture.json --max-monthly-delta-usd 500
```

Expected result: **WARN**, exit `0`. The output shows **+$334.83/mo** at the model's declared `daily` cadence (`1.79 TB`/run at `$6.25/TiB`), a **110.5x** scan spike, and four flags on `fct_orders`: `SCAN SPIKE`, `PARTITION FILTER REMOVED`, `SELECT * INTRODUCED`, and `BREAKING COLUMN DROP`. `exec_revenue_dashboard` is listed in the blast radius.

### Variations

| Scenario | Append | Result |
|---|---|---|
| Model actually runs **hourly** | `--schedules examples/jaffle_shop_bq/schedules_hourly.json` | **+$8,035.85/mo**, 2 alerts |
| Block the merge | `--fail-on-breach` | `BLOCKED`, exit `2` |
| **BigQuery Editions** (slot billing) | replace `--max-monthly-delta-usd 500` with `--pricing-model editions --max-per-run-delta-gb 100` | `1.79 TB`/run scan delta, **no fabricated USD** |

## What's in this folder

| File | What it is |
|---|---|
| `before_manifest.json` | `target/manifest.json` compiled from `main` (prod baseline; dbt 1.8, manifest v12, `adapter_type: bigquery`) |
| `after_manifest.json` | `target/manifest.json` compiled from the PR branch |
| `dryrun_fixture.json` | Recorded BigQuery `dryRun` `totalBytesProcessed` for `fct_orders` on each side: **16.70 GB** (prod) vs **1.80 TB** (PR) |
| `schedules_hourly.json` | Optional `--schedules` cadence override (`fct_orders: hourly`) |

DiffWarden reads only `manifest.json` and dry-run bytes. It does **not** need `catalog.json`. Schema changes come from each model's documented `columns`, and the blast radius comes from `exposures` plus `depends_on`.

To dry-run against your own warehouse instead of the fixture, swap `--dryrun-fixture …` for `--bq-project <id> --bq-token "$(gcloud auth print-access-token)"`.
