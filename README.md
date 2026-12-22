# DiffWarden for dbt (BigQuery-First)

**Catch monthly BigQuery scan/cost regressions, `incremental -> table` mistakes, and broken downstream BI `exposures` on every dbt Core pull request — 100% inside your own CI runner.**

- **Zero dependencies:** Pure Python 3.9+ stdlib (`diffwarden.py`).
- **Zero hosted warehouse data:** Runs locally inside GitHub Actions using `$0` BigQuery `dryRun` jobs; credentials and data never leave your CI.
- **Warn-only by default (`exit 0`):** Posts a clear PR comment without breaking existing workflows. Opt into merge-blocking (`exit 2`) with `fail-on-breach: "true"`.
- **Honest about BigQuery billing models:**
  - `pricing-model: on_demand` — computes USD deltas (`$6.25/TiB` default, configurable) and projects monthly cost **only** when a model declares an explicit cadence (`meta.diffwarden.cadence`). When cadence is unset, reports per-run delta only (never fabricates a monthly multiplier).
  - `pricing-model: editions` — reports exact **GB/TB scan deltas** with **zero fabricated slot dollars**.

---

## Try It Locally in 5 Seconds (No GCP Account Required)

```bash
git clone https://github.com/funkydrummer/diffwarden-dbt.git
cd diffwarden-dbt
python3 diffwarden.py \
  --pr-manifest examples/pr_manifest.json \
  --prod-manifest examples/prod_manifest.json \
  --dryrun-fixture examples/dryrun_fixture.json \
  --max-monthly-delta-usd 500
```

Try BigQuery Editions mode (bytes only, no USD):

```bash
python3 diffwarden.py \
  --pr-manifest examples/pr_manifest.json \
  --prod-manifest examples/prod_manifest.json \
  --dryrun-fixture examples/dryrun_fixture.json \
  --pricing-model editions \
  --max-per-run-delta-gb 100
```

Run the unit tests:

```bash
python3 test_diffwarden.py
```

---

## Install in GitHub Actions (2 Minutes)

### 1. Minimal GCP IAM Roles
Grant your CI service account **only**:
- `roles/bigquery.jobUser` (to execute `$0` dry-run jobs)
- `roles/bigquery.metadataViewer` (to read table schemas/partitions)

### 2. Optional Explicit Cadence in dbt Model Config
Add `meta.diffwarden.cadence` (`every_15m`, `hourly`, `every_6h`, `daily`, `weekly`, `monthly`, or a numeric runs/month value) on high-frequency models:

```sql
{{ config(
    materialized='incremental',
    meta={'diffwarden': {'cadence': 'hourly'}}
) }}
```

### 3. Add the Workflow (`.github/workflows/diffwarden.yml`)

```yaml
name: DiffWarden BigQuery Guardrail
on:
  pull_request:
    paths:
      - "models/**"

jobs:
  diffwarden:
    runs-on: ubuntu-latest
    permissions:
      contents: read
      pull-requests: write
    steps:
      - uses: actions/checkout@v4

      # Compile PR manifest (pass --defer --state prod_target so PR-only models resolve cleanly)
      - name: Compile dbt PR manifest
        run: dbt compile --defer --state prod_target

      - uses: google-github-actions/auth@v2
        with:
          credentials_json: ${{ secrets.GCP_SA_KEY }}

      - name: Run DiffWarden (warn-only default)
        uses: funkydrummer/diffwarden-dbt@main
        with:
          pr-manifest: target/manifest.json
          prod-manifest: prod_target/manifest.json
          bq-project: ${{ secrets.GCP_PROJECT_ID }}
          pricing-model: on_demand   # or 'editions' for slot pricing
          max-monthly-delta-usd: "500"
          fail-on-breach: "false"    # set 'true' to block merges on breach
```

---

## Known Caveats (Read Before Enabling Blocking Gates)
- **Incremental models:** `dbt compile` renders either `is_incremental()` or full-refresh SQL depending on target table state, so dry-run bytes on incremental models are an approximation — DiffWarden explicitly prints this caveat in every PR comment.
- **Unbuilt PR-only upstream tables:** If a PR introduces a brand-new upstream model without `--defer --state`, BigQuery dry-run returns `Not found: Table`. DiffWarden catches this cleanly and marks the model `UNBUILT_UPSTREAM` instead of crashing CI.

---

## Free MIT vs. Founding Pro Tier
- **Open Source (MIT — Free Forever):** Single-repo BigQuery dry-run scan/cost delta, materialization regression flags, downstream `exposures` blast-radius table, warn-only or threshold exit codes.
- **Pro (\$99/mo list · \$49/mo Founding Lock for 12 mo):** Merge-blocking policy-as-code thresholds per folder, Slim CI row-count & schema value diffs, `INFORMATION_SCHEMA.JOBS` historical calibration, and weekly Slack cost-regression digests. *(100% refundable anytime, target ship within 30 days, cancel anytime.)*

- **Landing page:** https://funkydrummer.github.io/diffwarden-dbt/
- **Reserve a Founding Pro slot (\$49 refundable deposit, locks \$49/mo × 12 mo):** https://buy.stripe.com/5kQaEX3n57NjfVX8uu8k800
