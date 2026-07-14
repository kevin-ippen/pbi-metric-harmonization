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

> **Vendor dependency note**: The translation engine is vendored from
> [`suryasai87/pbi-metrics-migration-tool`](https://github.com/suryasai87/pbi-metrics-migration-tool).
> `VENDOR_REF.py` pins the upstream ref; the last-vendored copy works indefinitely
> without network access. For long-term production use, fork the upstream repo and
> update `VENDOR_REF.py` to point at your fork.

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

Once you're happy with the preflight results, override `dry_run` to `false` and
un-pause the trigger via the Jobs UI or:

```bash
export BUNDLE_VAR_dry_run=false   # or set in conf/dev.yml for a permanent change

# Find job ID:
databricks bundle summary --target dev

databricks jobs update <job-id> --json '{"trigger": {"periodic": {"interval": 4, "unit": "HOURS"}, "pause_status": "UNPAUSED"}}'
```

---

## Partial failure and recovery

The CDC runner writes state **per-dataset, inside the loop** — each `MERGE INTO cdc_state`
commits before the next dataset starts. If a run crashes mid-loop:

- Completed datasets are already durably recorded; they will be **skipped** on the next run
  (no `pbi_modified_time` change since last success).
- Failed datasets (`last_run_status = 'failed'`) are **always retried** regardless of
  `pbi_modified_time`.
- The `run_log` table is append-only, so every attempt (including failed ones) is auditable.

To force a full re-run of a specific dataset without waiting for a PBI change,
use `src/notebooks/04_repair.py`.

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

## Confidence scores and DAX coverage

The confidence score (0–1) is produced by `evaluator.py` in the translation engine.
It is computed per-measure as the fraction of the DAX expression that could be
converted to standard SQL without approximation or fallback. The dataset score is
the measure-weighted average.

**How to read the threshold**:

| Range | Interpretation |
|---|---|
| 0.90–1.00 | High confidence — SQL equivalent is structurally identical to DAX |
| 0.70–0.89 | Medium — most measures translate cleanly; a few use approximations |
| 0.50–0.69 | Low — material DAX patterns unsupported; review before production use |
| < 0.50 | Needs work — likely heavy use of unsupported constructs |

The default threshold of **0.70** was chosen to pass the majority of well-structured
semantic models while catching ones that rely heavily on unsupported patterns.
Raise it to **0.80** for production deployments where SQL correctness is safety-critical.

**Known DAX constructs with zero or degraded confidence:**

| Construct | Status |
|---|---|
| Time intelligence (`DATESINPERIOD`, `SAMEPERIODLASTYEAR`, `PARALLELPERIOD`, etc.) | ❌ Not supported — no direct SQL equivalent |
| Calculation groups | ❌ Not supported |
| Row-Level Security (RLS) expressions | ❌ Ignored — deploy views assume caller has full access |
| `USERELATIONSHIP` | ⚠️ Partial — translated as explicit JOIN; may produce different cardinality |
| Bidirectional filter relationships | ⚠️ Partial — treated as single-direction |
| `CALCULATE` with complex filter arguments (`KEEPFILTERS`, `REMOVEFILTERS`) | ⚠️ Approximated |
| `VAR`/`RETURN` in nested contexts | ⚠️ Supported in simple cases; confidence drops in deep nesting |
| Direct query models (non-import) | ⚠️ May produce inaccurate results if source schema differs |

**Practical guidance**: Run `00_preflight.py` first. It outputs a per-measure
breakdown with confidence scores and flags which constructs triggered the penalty.
Use the auto-generated `overrides.yml` skeleton to hand-correct the measures that matter.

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

---

## Known limitations and testing

There is currently **no translation test corpus** in this repo. For production use, we
recommend building a fixture set of DAX measures with known-correct SQL equivalents and
running them through the translator as a regression gate before updating `VENDOR_REF.py`.
A minimal fixture looks like:

```yaml
# tests/fixtures/measures.yml
- name: simple_sum
  dax: "Total Revenue = SUM(Sales[Revenue])"
  expected_sql: "SUM(revenue)"
  min_confidence: 0.95

- name: time_intelligence_ytd  # known-unsupported
  dax: "YTD Revenue = TOTALYTD(SUM(Sales[Revenue]), Dates[Date])"
  expected_sql: null           # signals override required
  max_confidence: 0.50
```

Until a test corpus exists, `00_preflight.py` on a real PBI workspace is the primary
quality gate. The CI workflow validates bundle structure only, not translation correctness.
