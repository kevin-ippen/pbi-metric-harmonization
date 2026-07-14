# PBI Metric Harmonization

Automates promotion of Power BI semantic model metrics to **Unity Catalog metric views** using a scheduled CDC pipeline.

On each run the pipeline:
1. Polls configured Power BI workspaces for datasets modified since the last run
2. Translates DAX measures to SQL via a 14-pass engine (no PBI Premium required — uses DAX INFO())
3. Applies a configurable confidence quality gate before deploying
4. Deploys views as `CREATE OR REPLACE VIEW ... WITH METRICS` to Unity Catalog
5. Tags each deployed view with PBI lineage metadata (source dataset ID, run ID, confidence)
6. Writes an immutable audit log to Delta tables for governance review

---

## Prerequisites

| Requirement | Notes |
|---|---|
| Databricks CLI >= 0.230 | `brew install databricks` or [docs](https://docs.databricks.com/dev-tools/cli/install.html) |
| Azure AD Service Principal | Needs Power BI API `Dataset.ReadAll` + `Workspace.Read.All` permissions |
| Databricks secret scope | `pbi-migration` scope with `client_secret` key (see below) |
| SQL Warehouse | Any running warehouse; `warehouse_id` from the URL |
| `pbi-metrics-migration-tool` backend | Must be deployed into `src/backend/` (see Setup) |

### Create the secret scope

```bash
databricks secrets create-scope pbi-migration
databricks secrets put-secret pbi-migration client_secret --string-value "<your-azure-client-secret>"
```

### Azure AD Service Principal permissions

In Azure Portal, grant the app registration:
- Power BI API → `Dataset.ReadAll`, `Workspace.Read.All` (admin-consented)
- Add as a member to each Power BI workspace you want to harvest

---

## Setup

### 1. Clone this repo

```bash
git clone https://github.com/kevin-ippen/pbi-metric-harmonization.git
cd pbi-metric-harmonization
```

### 2. Vendor the backend

This bundle depends on the translation backend from
[suryasai87/pbi-metrics-migration-tool](https://github.com/suryasai87/pbi-metrics-migration-tool).
Run the included vendor script to pull it in:

```bash
chmod +x scripts/vendor.sh
./scripts/vendor.sh                  # latest main
./scripts/vendor.sh --ref v2.1.0     # pin to a tag
./scripts/vendor.sh --clean          # wipe and re-vendor
```

This populates `src/backend/` and writes a `.vendor-info` file recording the
exact upstream commit. `src/backend/` is gitignored — re-run the script after
fresh clones or to pick up upstream changes.

### 3. Configure variables

Set the four required variables. The safest approach for sensitive IDs is
environment variables (never committed):

```bash
export BUNDLE_VAR_target_catalog=my_catalog
export BUNDLE_VAR_warehouse_id=abc123def456
export BUNDLE_VAR_pbi_tenant_id=<azure-tenant-guid>      # keep out of git
export BUNDLE_VAR_pbi_client_id=<azure-app-client-id>    # keep out of git
```

Non-sensitive values (`target_catalog`, `warehouse_id`) can also be set directly
in `conf/dev.yml` — that file is a template committed to the repo.

### 4. Deploy

```bash
databricks bundle validate --target dev
databricks bundle deploy --target dev
```

### 5. First run: preflight

Before enabling the schedule, run the pre-flight quality gate to preview
translations without deploying anything:

```bash
databricks bundle run pbi_mv_init --target dev         # create state tables
databricks bundle run pbi_mv_cdc --target dev           # dry_run=true by default in dev
```

Or run `src/notebooks/00_preflight.py` interactively in the Databricks UI.
The notebook outputs per-dataset confidence scores and a ready-to-paste
`overrides.yml` skeleton for measures that need manual correction.

### 6. Enable schedule

Once you're happy with the preflight results, set `dry_run=false` in `conf/dev.yml`
and un-pause the trigger via the Jobs UI or:

```bash
databricks jobs update 1234567890 --json '{"trigger": {"periodic": {"interval": 4, "unit": "HOURS"}, "pause_status": "UNPAUSED"}}'
```

---

## Handling complex DAX (overrides)

Measures with low confidence are flagged but not deployed. To hand-correct them:

1. Run `00_preflight.py` — it prints an `overrides.yml` skeleton at the bottom
2. Fill in the `sql:` field for each flagged measure
3. Upload the file to a UC Volume:
   ```bash
   databricks fs cp overrides.yml /Volumes/my_catalog/my_schema/my_vol/overrides.yml
   ```
4. Set `overrides_volume_path` in `databricks.yml` variables

See `overrides.example.yml` for the full schema.

---

## Variables reference

| Variable | Required | Default | Description |
|---|---|---|---|
| `pbi_tenant_id` | Yes | — | Azure AD tenant GUID |
| `pbi_client_id` | Yes | — | Azure AD app registration client_id |
| `pbi_secret_scope` | No | `pbi-migration` | Databricks secret scope name |
| `pbi_secret_key` | No | `client_secret` | Key within the secret scope |
| `pbi_workspace_ids` | No | `""` (auto-discover) | Comma-separated PBI workspace GUIDs |
| `target_catalog` | Yes | — | UC catalog for state tables + metric views |
| `target_schema` | No | `pbi_migration` | UC schema |
| `warehouse_id` | Yes | — | SQL warehouse for metric view deployment |
| `min_confidence` | No | `0.70` | Quality gate threshold (0–1) |
| `dry_run` | No | `false` (`true` in dev) | Translate but don't deploy |
| `overrides_volume_path` | No | `""` | UC Volume path to overrides.yml |

---

## Repository layout

```
pbi-metric-harmonization/
├── databricks.yml                    # bundle root + variable definitions
├── VENDOR_REF.py                     # pinned upstream backend ref
├── resources/
│   ├── init_job.yml                  # one-time state table setup
│   └── cdc_job.yml                   # scheduled CDC pipeline (4h, paused)
├── conf/
│   ├── dev.yml                       # dev variable templates
│   └── prod.yml                      # prod variable templates
├── scripts/
│   └── vendor.sh                     # pull backend from upstream repo
├── src/
│   ├── backend/                      # vendored translation engine (gitignored)
│   └── notebooks/
│       ├── 00_preflight.py           # dry-run scan + confidence report
│       ├── 01_init.py                # create state tables (idempotent)
│       ├── 02_cdc_runner.py          # main CDC loop (parallel, incremental)
│       ├── 03_explore.py             # governance query panel (6 views)
│       └── 04_repair.py              # single-dataset force-reprocess
├── overrides.example.yml             # override schema reference
└── .github/workflows/ci.yml         # bundle validate + vendor on push/PR
```

---

## Governance audit tables

| Table | Purpose |
|---|---|
| `{catalog}.{schema}.cdc_state` | Current state per dataset (upsert target) |
| `{catalog}.{schema}.run_log` | Immutable append-only audit log |

Deployed metric views are tagged with UC governed tags:
`source_system`, `source_dataset_id`, `source_workspace_id`,
`pbi_migration_run`, `translation_confidence`, `auto_generated`.
