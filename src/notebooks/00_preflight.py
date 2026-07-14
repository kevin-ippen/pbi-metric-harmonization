# Databricks notebook source
# DBTITLE 1,PBI Metric Harmonization — Pre-flight Quality Gate
# MAGIC %md
# MAGIC # Pre-flight Quality Gate
# MAGIC
# MAGIC **Run this before enabling the CDC job schedule.**
# MAGIC
# MAGIC Connects to Power BI, translates all datasets in dry-run mode, and produces:
# MAGIC - Per-dataset confidence scores and measure translation breakdown
# MAGIC - A deploy-readiness assessment against the configured `min_confidence` threshold
# MAGIC - A list of measures that need manual overrides (complex DAX, low confidence)
# MAGIC - A count of how many metric views *would* be deployed on first live run
# MAGIC
# MAGIC **Nothing is deployed.** Safe to run multiple times.

# COMMAND ----------
# DBTITLE 1,Parameters (same as cdc_runner — set as job params or fill in interactively)
def _get(key, default=""):
    try:
        v = dbutils.widgets.get(key)
        return v if v else default
    except Exception:
        return default

pbi_tenant_id     = _get("pbi_tenant_id")
pbi_client_id     = _get("pbi_client_id")
pbi_secret_scope  = _get("pbi_secret_scope", "pbi-migration")
pbi_secret_key    = _get("pbi_secret_key",   "client_secret")
pbi_workspace_ids = _get("pbi_workspace_ids", "")
target_catalog    = _get("target_catalog")
target_schema     = _get("target_schema",    "pbi_migration")
warehouse_id      = _get("warehouse_id")
min_confidence    = float(_get("min_confidence", "0.70"))

# COMMAND ----------
# DBTITLE 1,Install dependencies + resolve bundle root
import subprocess, sys, os

subprocess.run(
    [sys.executable, "-m", "pip", "install", "msal>=1.31", "pyyaml>=6.0", "requests>=2.32", "-q"],
    check=True, capture_output=True,
)

_nb_path     = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
_bundle_root = os.path.dirname(os.path.dirname(os.path.dirname(_nb_path)))
_backend_path = f"/Workspace{_bundle_root}/src/backend"

if not os.path.isdir(_backend_path):
    raise FileNotFoundError(f"Backend not found at {_backend_path}. Run `databricks bundle deploy` first.")
if _bundle_root not in sys.path:
    sys.path.insert(0, f"/Workspace{_bundle_root}")

import logging, json
from datetime import timezone, datetime
from src.backend.pbi_client import PowerBIClient
from src.backend.pipeline import MigrationPipeline, MigrationConfig
from src.backend.dbx_client import DatabricksClient

logging.basicConfig(level=logging.WARNING)  # quiet in preflight — we surface results as tables
print(f"Bundle root: {_bundle_root}")

# COMMAND ----------
# DBTITLE 1,CDCPowerBIClient (same as cdc_runner)
class CDCPowerBIClient(PowerBIClient):
    def list_datasets_with_modified_time(self, workspace_id):
        data = self._get(f"/groups/{workspace_id}/datasets")
        return [{"id": ds["id"], "name": ds.get("name", ""), "workspace_id": workspace_id,
                 "modified_time": ds.get("modifiedTime"), "configured_by": ds.get("configuredBy", "")} for ds in data.get("value", [])]
    def discover_workspace_ids(self):
        return [ws.id for ws in self.list_workspaces()]

# COMMAND ----------
# DBTITLE 1,Authenticate
pbi_secret = dbutils.secrets.get(scope=pbi_secret_scope, key=pbi_secret_key)
client = CDCPowerBIClient(tenant_id=pbi_tenant_id, client_id=pbi_client_id, client_secret=pbi_secret)
client.authenticate_service_principal()

_host  = spark.conf.get("spark.databricks.workspaceUrl", "").replace("https://", "")
_token = dbutils.notebook.entry_point.getDbutils().notebook().getContext().apiToken().get()
dbx_client = DatabricksClient(host=_host, token=_token)
print("Authenticated.")

# COMMAND ----------
# DBTITLE 1,Discover + translate all datasets (dry run)
ws_ids   = [w.strip() for w in pbi_workspace_ids.split(",") if w.strip()] or client.discover_workspace_ids()
all_ds   = []
for ws in ws_ids:
    all_ds.extend(client.list_datasets_with_modified_time(ws))

print(f"Translating {len(all_ds)} dataset(s) across {len(ws_ids)} workspace(s)...")
print("This may take several minutes for large tenants.")
print()

config = MigrationConfig(
    catalog=target_catalog, schema=target_schema,
    warehouse_id=warehouse_id, deploy=False, dry_run=True,
)

results = []
for i, ds in enumerate(all_ds, 1):
    print(f"  [{i}/{len(all_ds)}] {ds['name']}...", end="", flush=True)
    try:
        model_dict = client.extract_semantic_model(ds["workspace_id"], ds["id"]).to_dict()
        result     = MigrationPipeline().run(model_dict, config, dbx_client=None)
        summary    = result.pipeline_summary or {}
        conf       = float(summary.get("avg_confidence", 0.0))
        m_total    = int(summary.get("measures_total",       0))
        m_trans    = int(summary.get("measures_translated",  0))
        m_failed   = int(summary.get("measures_failed",      0))
        m_overrides = int(summary.get("measures_overridden", 0))

        # Per-measure detail for low-confidence items
        untranslated = [
            {"measure": m["name"], "table": m["table"], "confidence": m["confidence"],
             "dax": m["original_dax"][:120] + ("..." if len(m.get("original_dax", "")) > 120 else ""),
             "reason": m.get("translation_note", "")}
            for m in summary.get("measure_details", [])
            if m.get("confidence", 1.0) < min_confidence
        ]

        results.append({
            "dataset_id":       ds["id"],
            "workspace_id":     ds["workspace_id"],
            "dataset_name":     ds["name"],
            "configured_by":    ds.get("configured_by", ""),
            "measures_total":   m_total,
            "measures_translated": m_trans,
            "measures_failed":  m_failed,
            "measures_need_override": len(untranslated),
            "avg_confidence":   conf,
            "would_deploy":     conf >= min_confidence,
            "status":           result.status,
            "untranslated":     untranslated,
            "errors":           result.errors,
        })
        status_icon = "✓" if conf >= min_confidence else ("⚠" if conf > 0 else "✗")
        print(f" {status_icon} conf={conf:.2f}  {m_trans}/{m_total} measures")
    except Exception as e:
        print(f" ✗ ERROR: {e}")
        results.append({"dataset_id": ds["id"], "workspace_id": ds["workspace_id"],
                        "dataset_name": ds["name"], "avg_confidence": 0.0,
                        "would_deploy": False, "status": "error", "errors": [str(e)],
                        "measures_total": 0, "measures_translated": 0, "untranslated": []})

# COMMAND ----------
# DBTITLE 1,Quality Gate Summary
would_deploy = [r for r in results if r.get("would_deploy")]
below_gate   = [r for r in results if not r.get("would_deploy") and r.get("avg_confidence", 0) > 0]
failed       = [r for r in results if r.get("status") == "error"]
total_views  = sum(r.get("measures_translated", 0) for r in would_deploy)

print(f"\n{'='*70}")
print(f"PREFLIGHT QUALITY GATE — min_confidence={min_confidence}")
print(f"{'='*70}")
print(f"  Datasets scanned       : {len(results)}")
print(f"  ✓ Would deploy         : {len(would_deploy)}  ({total_views} metric views)")
print(f"  ⚠ Below threshold      : {len(below_gate)}  (need overrides or lower threshold)")
print(f"  ✗ Translation error    : {len(failed)}")
print(f"{'='*70}")

if below_gate:
    print(f"\nDatasets below threshold (need attention):")
    for r in sorted(below_gate, key=lambda x: x["avg_confidence"]):
        print(f"  {r['dataset_name']:<40} conf={r['avg_confidence']:.2f}  "
              f"{r['measures_translated']}/{r['measures_total']} measures  "
              f"{len(r.get('untranslated',[]))} need override")

# COMMAND ----------
# DBTITLE 1,Dataset confidence summary (display table)
from pyspark.sql import Row

summary_rows = [Row(
    dataset_name=r["dataset_name"],
    avg_confidence=round(r["avg_confidence"], 3),
    measures_total=r.get("measures_total", 0),
    measures_translated=r.get("measures_translated", 0),
    measures_need_override=len(r.get("untranslated", [])),
    would_deploy=r.get("would_deploy", False),
    configured_by=r.get("configured_by", ""),
) for r in results]

display(
    spark.createDataFrame(summary_rows)
         .orderBy("avg_confidence")
)

# COMMAND ----------
# DBTITLE 1,Measures needing manual overrides
override_rows = [
    Row(
        dataset_name=r["dataset_name"],
        table=m["table"],
        measure=m["measure"],
        confidence=round(m["confidence"], 3),
        dax_snippet=m["dax"],
        translation_note=m.get("reason", ""),
    )
    for r in results
    for m in r.get("untranslated", [])
]

if override_rows:
    print(f"\n{len(override_rows)} measure(s) need manual overrides:")
    print("Copy the snippets below into overrides.yml (see overrides.example.yml)")
    display(spark.createDataFrame(override_rows).orderBy("confidence"))
else:
    print("✓ All measures translate above threshold — no overrides needed.")

# COMMAND ----------
# DBTITLE 1,Auto-generate overrides.yml skeleton
if override_rows:
    lines = ["# Auto-generated override skeleton from preflight — fill in sql: for each measure",
             f"# Generated: {datetime.now(timezone.utc).isoformat()}",
             "# Upload to a UC Volume and set overrides_volume_path in databricks.yml", "",
             "measure_overrides:"]
    for r in results:
        for m in r.get("untranslated", []):
            lines += [
                f"  - dataset_id: \"{r['dataset_id']}\"",
                f"    table: \"{m['table']}\"",
                f"    measure: \"{m['measure']}\"",
                f"    # confidence was {m['confidence']:.2f} | DAX: {m['dax'][:80]}",
                f"    sql: \"\"   # TODO: hand-author SQL equivalent",
                f"    confidence_override: 1.0",
                "",
            ]
    skeleton = "\n".join(lines)
    print(skeleton)
    print("\nSave the above as overrides.yml, upload to a UC Volume, and set overrides_volume_path.")
