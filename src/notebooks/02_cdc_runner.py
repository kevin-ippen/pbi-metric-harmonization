# Databricks notebook source
# DBTITLE 1,PBI Metric Harmonization — CDC Runner
# MAGIC %md
# MAGIC # PBI Metric Harmonization — CDC Runner
# MAGIC
# MAGIC Scheduled CDC pipeline. On each run:
# MAGIC 1. Polls all configured Power BI workspaces for datasets modified since last run
# MAGIC 2. Runs DAX → SQL translation + quality gate (confidence threshold)
# MAGIC 3. Deploys passing metric views to Unity Catalog via `CREATE OR REPLACE VIEW ... WITH METRICS`
# MAGIC 4. Tags deployed views with PBI lineage metadata (source dataset, run ID, confidence)
# MAGIC 5. Writes audit state to `cdc_state` (upsert) and `run_log` (append-only)
# MAGIC
# MAGIC **Run via Job** — configure parameters in `databricks.yml` or the job UI.
# MAGIC Set `dry_run=true` on first use to preview translations without deploying.

# COMMAND ----------

# DBTITLE 1,Parameters
def _get(key, default=""):
    try:
        v = dbutils.widgets.get(key)
        return v if v else default
    except Exception:
        return default

pbi_tenant_id         = _get("pbi_tenant_id")
pbi_client_id         = _get("pbi_client_id")
pbi_secret_scope      = _get("pbi_secret_scope",      "pbi-migration")
pbi_secret_key        = _get("pbi_secret_key",        "client_secret")
pbi_workspace_ids     = _get("pbi_workspace_ids",     "")   # blank = discover all
target_catalog        = _get("target_catalog")
target_schema         = _get("target_schema",         "pbi_migration")
warehouse_id          = _get("warehouse_id")
min_confidence        = float(_get("min_confidence",  "0.70"))
dry_run               = _get("dry_run",               "false").lower() == "true"
force_refresh         = _get("force_refresh",         "false").lower() == "true"
overrides_volume_path = _get("overrides_volume_path", "")
max_workers           = int(_get("max_workers",        "4"))   # parallel dataset threads

state_table   = f"{target_catalog}.{target_schema}.cdc_state"
run_log_table = f"{target_catalog}.{target_schema}.run_log"

print(f"Target     : {target_catalog}.{target_schema}")
print(f"Warehouse  : {warehouse_id}")
print(f"Dry run    : {dry_run}")
print(f"Min confidence : {min_confidence}")
print(f"Max workers    : {max_workers}")
print(f"Force refresh  : {force_refresh}")

# COMMAND ----------

# DBTITLE 1,Install dependencies + resolve repo path
import subprocess, sys, os

subprocess.run(
    [sys.executable, "-m", "pip", "install", "msal>=1.31", "pyyaml>=6.0", "requests>=2.32", "-q"],
    check=True, capture_output=True,
)

# Derive the bundle deploy root from this notebook's own workspace path.
# Works in both Job and interactive contexts; no hard-coded user paths.
_nb_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
# _nb_path = /Users/.../pbi-metric-harmonization/src/notebooks/02_cdc_runner
_bundle_root = os.path.dirname(os.path.dirname(os.path.dirname(_nb_path)))  # strip /src/notebooks/02_...
_backend_path = f"/Workspace{_bundle_root}/src/backend"

if not os.path.isdir(_backend_path):
    raise FileNotFoundError(
        f"Backend not found at {_backend_path}. "
        "Run `databricks bundle deploy` before executing this notebook."
    )

if _bundle_root not in sys.path:
    sys.path.insert(0, f"/Workspace{_bundle_root}")

print(f"Bundle root : {_bundle_root}")
print(f"Backend     : {_backend_path}")

# COMMAND ----------

# DBTITLE 1,Imports
import logging, uuid, threading
from datetime import datetime, timezone
from typing import Optional
from concurrent.futures import ThreadPoolExecutor, as_completed

from src.backend.pbi_client import PowerBIClient
from src.backend.pipeline import MigrationPipeline, MigrationConfig
from src.backend.dbx_client import DatabricksClient
from src.backend.overrides import Overrides, OverridesManager
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, ArrayType, DoubleType, IntegerType
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s — %(message)s", datefmt="%H:%M:%S")
logger = logging.getLogger("pbi_cdc")
print("Imports OK.")

# COMMAND ----------

# DBTITLE 1,CDCPowerBIClient — modifiedTime + workspace discovery
class CDCPowerBIClient(PowerBIClient):
    """Extends PowerBIClient to expose modifiedTime for CDC diffing and
    optionally auto-discover workspaces when no explicit list is provided."""

    def list_datasets_with_modified_time(self, workspace_id: str) -> list[dict]:
        """Return raw dataset dicts including modifiedTime (dropped by the base class)."""
        data = self._get(f"/groups/{workspace_id}/datasets")
        return [
            {
                "id":             ds["id"],
                "name":           ds.get("name", ""),
                "workspace_id":   workspace_id,
                "modified_time":  ds.get("modifiedTime"),
                "configured_by": ds.get("configuredBy", ""),
                "is_refreshable": ds.get("isRefreshable", False),
            }
            for ds in data.get("value", [])
        ]

    def discover_workspaces(self) -> list[dict]:
        """Return [{id, name}] for all workspaces the SP can access."""
        workspaces = self.list_workspaces()
        result = [{"id": ws.id, "name": getattr(ws, "name", "")} for ws in workspaces]
        logger.info(f"Discovered {len(result)} workspace(s)")
        return result

# COMMAND ----------

# DBTITLE 1,CDC diff helpers
def _to_utc(ts) -> Optional[datetime]:
    if ts is None:
        return None
    if isinstance(ts, str):
        return datetime.fromisoformat(ts.replace("Z", "+00:00"))
    if hasattr(ts, "tzinfo"):
        return ts if ts.tzinfo else ts.replace(tzinfo=timezone.utc)
    return None

def load_cdc_state(spark, state_table: str) -> dict:
    try:
        rows = spark.sql(f"SELECT dataset_id, workspace_id, pbi_modified_time, last_processed_time FROM {state_table}").collect()
        return {(r.workspace_id, r.dataset_id): {"pbi_modified_time": r.pbi_modified_time, "last_processed_time": r.last_processed_time} for r in rows}
    except Exception as e:
        logger.warning(f"Could not load CDC state (first run?): {e}")
        return {}

def needs_processing(ds: dict, state: dict, force: bool) -> bool:
    if force:
        return True
    key = (ds["workspace_id"], ds["id"])
    if key not in state:
        return True
    prev      = state[key]
    pbi_ts    = _to_utc(ds["modified_time"])
    last_proc = _to_utc(prev.get("last_processed_time"))
    if pbi_ts is None or last_proc is None:
        return True
    return pbi_ts > last_proc

# COMMAND ----------

# DBTITLE 1,Load overrides (optional)
_overrides = Overrides()  # empty default
if overrides_volume_path:
    try:
        import yaml
        with open(overrides_volume_path, "r") as f:
            raw = yaml.safe_load(f)
        _overrides_mgr = OverridesManager()
        _overrides = _overrides_mgr.load_from_dict(raw)
        logger.info(f"Loaded overrides from {overrides_volume_path}")
    except Exception as e:
        logger.warning(f"Could not load overrides from {overrides_volume_path}: {e}")

# COMMAND ----------

# DBTITLE 1,Run pipeline for one dataset
def run_dataset(client, dbx_client, ds: dict, config: MigrationConfig, run_id: str) -> dict:
    """Translate + optionally deploy one PBI dataset. Returns a state-update dict."""
    ds_id, ws_id, name = ds["id"], ds["workspace_id"], ds["name"]
    now = datetime.now(timezone.utc).isoformat()
    try:
        model_dict = client.extract_semantic_model(ws_id, ds_id).to_dict()
        result     = MigrationPipeline().run(model_dict, config, dbx_client=dbx_client)
        summary    = result.pipeline_summary or {}
        conf_avg   = float(summary.get("avg_confidence", 0.0))
        m_total    = int(summary.get("measures_total",      0))
        m_trans    = int(summary.get("measures_translated", 0))

        # Quality gate: views below threshold are staged but not deployed
        deployed_fqns = []
        if not dry_run and conf_avg >= min_confidence:
            deployed_fqns = [f"{config.catalog}.{config.schema}.{n}" for n in result.generated_sql]
            status = result.status
        elif dry_run:
            status = "dry_run"
        else:
            status = "below_threshold"
            logger.info(f"  SKIP DEPLOY: confidence {conf_avg:.2f} < threshold {min_confidence}")

        return dict(run_id=run_id, dataset_id=ds_id, workspace_id=ws_id, dataset_name=name,
                    pbi_modified_time=ds.get("modified_time"), last_processed_time=now,
                    last_run_status=status, metric_view_fqns=deployed_fqns,
                    confidence_avg=conf_avg, measures_total=m_total, measures_translated=m_trans,
                    error_msg=";".join(result.errors) if result.errors else None,
                    translation_report=result.pipeline_summary, updated_at=now)
    except Exception as exc:
        logger.error(f"  FAILED: {exc}")
        return dict(run_id=run_id, dataset_id=ds_id, workspace_id=ws_id, dataset_name=name,
                    pbi_modified_time=ds.get("modified_time"), last_processed_time=now,
                    last_run_status="failed", metric_view_fqns=[], confidence_avg=0.0,
                    measures_total=0, measures_translated=0, error_msg=str(exc),
                    translation_report=None, updated_at=now)

# COMMAND ----------

# DBTITLE 1,State MERGE (thread-safe — unique temp view per thread)
_STATE_SCHEMA = StructType([
    StructField("dataset_id",          StringType()),  StructField("workspace_id",        StringType()),
    StructField("dataset_name",        StringType()),  StructField("workspace_name",      StringType()),
    StructField("pbi_modified_time",   StringType()),  StructField("last_processed_time", StringType()),
    StructField("last_run_status",     StringType()),  StructField("metric_view_fqns",    ArrayType(StringType())),
    StructField("confidence_avg",      DoubleType()),  StructField("measures_total",      IntegerType()),
    StructField("measures_translated", IntegerType()), StructField("error_msg",           StringType()),
    StructField("updated_at",          StringType()),
])

def _merge_one(spark, state_table: str, u: dict, ws_name_map: dict):
    """MERGE a single dataset result into cdc_state. Thread-safe via unique view names."""
    view = f"_cdc_merge_{threading.get_ident()}"  # unique per thread
    row = [(u["dataset_id"], u["workspace_id"],
            u.get("dataset_name"), ws_name_map.get(u.get("workspace_id", ""), ""),
            u.get("pbi_modified_time"), u["last_processed_time"], u["last_run_status"],
            u.get("metric_view_fqns", []), float(u.get("confidence_avg", 0.0)),
            int(u.get("measures_total", 0)), int(u.get("measures_translated", 0)),
            u.get("error_msg"), u["updated_at"])]
    df = (spark.createDataFrame(row, schema=_STATE_SCHEMA)
               .withColumn("pbi_modified_time",   F.to_timestamp("pbi_modified_time"))
               .withColumn("last_processed_time", F.to_timestamp("last_processed_time"))
               .withColumn("updated_at",          F.to_timestamp("updated_at")))
    df.createOrReplaceTempView(view)
    spark.sql(f"""
        MERGE INTO {state_table} AS t USING {view} AS s
        ON t.dataset_id = s.dataset_id AND t.workspace_id = s.workspace_id
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)
    spark.catalog.dropTempView(view)

# COMMAND ----------

# DBTITLE 1,UC lineage tagging + COMMENT ON VIEW
def _tag_and_comment_view(spark, fqn, dataset_name, dataset_id,
                           workspace_id, workspace_name, run_id, confidence):
    """Tags queryable via system.information_schema; comment visible in UC + Genie."""
    try:
        spark.sql(f"""
            ALTER VIEW {fqn} SET TAGS (
                'source_system'='power_bi','source_dataset_id'='{dataset_id}',
                'source_workspace_id'='{workspace_id}','pbi_migration_run'='{run_id}',
                'translation_confidence'='{confidence:.2f}','auto_generated'='true'
            )
        """)
    except Exception as e:
        logger.warning(f"  Tags failed {fqn}: {e}")
    try:
        ws_label = f"{workspace_name} ({workspace_id})" if workspace_name else workspace_id
        safe = (
            f"Translated from PBI dataset '{dataset_name}' [{dataset_id}] "
            f"workspace {ws_label}. Run {run_id[:8]}, confidence {confidence:.0%}. "
            f"Managed by pbi-metric-harmonization."
        ).replace("'", "''")
        spark.sql(f"COMMENT ON VIEW {fqn} IS '{safe}'")
    except Exception as e:
        logger.warning(f"  Comment failed {fqn}: {e}")
    logger.info(f"  Tagged+commented {fqn}")

# COMMAND ----------

# DBTITLE 1,Authenticate clients
pbi_client_secret = dbutils.secrets.get(scope=pbi_secret_scope, key=pbi_secret_key)

client = CDCPowerBIClient(tenant_id=pbi_tenant_id, client_id=pbi_client_id, client_secret=pbi_client_secret)
client.authenticate_service_principal()
logger.info("PBI authenticated")

# Workspace token (valid for duration of job run)
_dbx_host  = spark.conf.get("spark.databricks.workspaceUrl", "").replace("https://", "")
_dbx_token = dbutils.notebook.entry_point.getDbutils().notebook().getContext().apiToken().get()
dbx_client = DatabricksClient(host=_dbx_host, token=_dbx_token)
logger.info(f"Databricks client: {_dbx_host}")

# COMMAND ----------

# DBTITLE 1,Discover workspaces + datasets + compute diff
run_id         = str(uuid.uuid4())
run_started_at = datetime.now(timezone.utc).isoformat()

state = load_cdc_state(spark, state_table)
logger.info(f"{len(state)} known dataset(s) in state table")

# Build workspace name map {id: name} for state + comments
explicit_ids = [w.strip() for w in pbi_workspace_ids.split(",") if w.strip()]
if explicit_ids:
    ws_name_map = {ws_id: "" for ws_id in explicit_ids}
else:
    discovered = client.discover_workspaces()  # [{id, name}]
    ws_name_map = {w["id"]: w["name"] for w in discovered}
    logger.info(f"Auto-discovered {len(ws_name_map)} workspace(s)")

all_datasets = []
for ws_id, ws_name in ws_name_map.items():
    datasets = client.list_datasets_with_modified_time(ws_id)
    logger.info(f"  [{ws_name or ws_id}] {len(datasets)} dataset(s)")
    all_datasets.extend(datasets)

to_process = [ds for ds in all_datasets if needs_processing(ds, state, force_refresh)]
to_skip    = [ds for ds in all_datasets if not needs_processing(ds, state, force_refresh)]

print(f"{'='*60}")
print(f"Run  : {run_id[:8]}  |  {'DRY RUN' if dry_run else 'LIVE'}  |  "
      f"min_confidence={min_confidence}  |  max_workers={max_workers}")
print(f"Total: {len(all_datasets)} datasets  |  Process: {len(to_process)}  |  Skip: {len(to_skip)}")
print(f"{'='*60}")

# COMMAND ----------

# DBTITLE 1,Main CDC loop — parallel, incremental state write
config = MigrationConfig(
    catalog=target_catalog,
    schema=target_schema,
    warehouse_id=warehouse_id,
    deploy=(not dry_run),
    dry_run=dry_run,
    overrides=_overrides,
    generate_dashboard=False,
)

def _process_one(ds):
    result = run_dataset(client, dbx_client, ds, config, run_id)
    _merge_one(spark, state_table, result, ws_name_map)  # incremental — recoverable on partial run
    if result["last_run_status"] not in ("failed", "dry_run", "below_threshold"):
        ws_nm = ws_name_map.get(ds["workspace_id"], "")
        for fqn in result["metric_view_fqns"]:
            _tag_and_comment_view(spark, fqn, ds["name"], ds["id"], ds["workspace_id"], ws_nm, run_id, result["confidence_avg"])
    return result

all_results = []
if max_workers > 1 and len(to_process) > 1:
    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        futures = {pool.submit(_process_one, ds): ds for ds in to_process}
        for i, fut in enumerate(as_completed(futures), 1):
            ds = futures[fut]
            result = fut.result()
            all_results.append(result)
            icon = {"success": "✓", "partial": "⚠", "failed": "✗", "dry_run": "▶", "below_threshold": "□"}.get(result["last_run_status"], "?")
            print(f"[{i}/{len(to_process)}] {icon} {ds['name']}  conf={result['confidence_avg']:.2f}  "
                  f"{result['measures_translated']}/{result['measures_total']} measures")
else:
    for i, ds in enumerate(to_process, 1):
        print(f"[{i}/{len(to_process)}] {ds['name']}")
        result = _process_one(ds)
        all_results.append(result)
        icon = {"success": "✓", "partial": "⚠", "failed": "✗", "dry_run": "▶", "below_threshold": "□"}.get(result["last_run_status"], "?")
        print(f"  {icon} {result['last_run_status']}  conf={result['confidence_avg']:.2f}  "
              f"{result['measures_translated']}/{result['measures_total']} measures  "
              f"{len(result['metric_view_fqns'])} view(s)")
        if result["error_msg"]:
            print(f"  ERR: {result['error_msg'][:200]}")

# COMMAND ----------

# DBTITLE 1,Orphan detection — flag deleted PBI datasets
# Detect datasets removed from PBI since the last run.
# Marks them as 'orphaned' in cdc_state for manual review — does NOT auto-drop views.
live_ds_ids = {ds["id"] for ds in all_datasets}
try:
    all_state = spark.sql(f"""
        SELECT dataset_id, workspace_id, dataset_name, metric_view_fqns
        FROM {state_table}
        WHERE last_run_status NOT IN ('orphaned', 'failed')
    """).collect()
    orphans = [r for r in all_state if r.dataset_id not in live_ds_ids]
    if orphans:
        logger.warning(f"Found {len(orphans)} orphaned dataset(s) — no longer in PBI")
        for row in orphans:
            ds_id = row.dataset_id.replace("'", "")
            ws_id = row.workspace_id.replace("'", "")
            spark.sql(f"""
                UPDATE {state_table}
                SET last_run_status = 'orphaned', updated_at = CURRENT_TIMESTAMP()
                WHERE dataset_id = '{ds_id}' AND workspace_id = '{ws_id}'
            """)
            fqns = ", ".join(row.metric_view_fqns or []) or "none"
            logger.warning(f"  Orphaned: {row.dataset_name} [{ds_id}] | Views: {fqns}")
        print(f"\n  ORPHAN ALERT: {len(orphans)} dataset(s) no longer found in PBI.")
        print(f"  Their metric views are still deployed. Review cdc_state and DROP manually.")
    else:
        logger.info("No orphaned datasets detected.")
except Exception as e:
    logger.warning(f"Orphan detection skipped: {e}")

# COMMAND ----------

# DBTITLE 1,Append run log
if all_results:
    log_rows = [
        (r["run_id"], run_started_at, r["dataset_id"], r["workspace_id"], r.get("dataset_name"),
         r["last_run_status"], r.get("pbi_modified_time"), r.get("metric_view_fqns", []),
         float(r.get("confidence_avg", 0.0)), int(r.get("measures_total", 0)),
         int(r.get("measures_translated", 0)), r.get("error_msg"))
        for r in all_results
    ] + [
        (run_id, run_started_at, s["id"], s["workspace_id"], s.get("name"),
         "skipped", s.get("modified_time"), [], 0.0, 0, 0, None)
        for s in to_skip
    ]
    log_schema = StructType([
        StructField("run_id", StringType()), StructField("run_started_at", StringType()),
        StructField("dataset_id", StringType()), StructField("workspace_id", StringType()),
        StructField("dataset_name", StringType()), StructField("action", StringType()),
        StructField("pbi_modified_time", StringType()), StructField("metric_view_fqns", ArrayType(StringType())),
        StructField("confidence_avg", DoubleType()), StructField("measures_total", IntegerType()),
        StructField("measures_translated", IntegerType()), StructField("error_msg", StringType()),
    ])
    df_log = (spark.createDataFrame(log_rows, schema=log_schema)
                   .withColumn("run_started_at",   F.to_timestamp("run_started_at"))
                   .withColumn("pbi_modified_time", F.to_timestamp("pbi_modified_time")))
    df_log.createOrReplaceTempView("_run_log_batch")
    spark.sql(f"INSERT INTO {run_log_table} SELECT * FROM _run_log_batch")
    logger.info(f"Appended {len(log_rows)} row(s) to {run_log_table}")

# COMMAND ----------

# DBTITLE 1,Run summary
succ = sum(1 for r in all_results if r["last_run_status"] == "success")
part = sum(1 for r in all_results if r["last_run_status"] == "partial")
fail = sum(1 for r in all_results if r["last_run_status"] == "failed")
gate = sum(1 for r in all_results if r["last_run_status"] == "below_threshold")
dry  = sum(1 for r in all_results if r["last_run_status"] == "dry_run")
views = [fqn for r in all_results for fqn in r["metric_view_fqns"]]

print(f"\n{'='*60}")
print(f"RUN {'(DRY RUN) ' if dry_run else ''}COMPLETE  —  {run_id[:8]}...")
print(f"  ✓ Success         : {succ}")
print(f"  ⚠ Partial         : {part}")
print(f"  ✗ Failed          : {fail}")
print(f"  □ Below threshold : {gate}  (need overrides or lower min_confidence)")
print(f"  ▶ Dry run preview : {dry}")
print(f"  ◦ Skipped         : {len(to_skip)}  (unchanged)")
if views:
    print(f"\n  Metric views live ({len(views)}):")
    for v in views[:10]: print(f"    • {v}")
    if len(views) > 10: print(f"    ... and {len(views)-10} more")
print(f"{'='*60}")

if all_results:
    display(spark.sql(f"""
        SELECT dataset_name, last_run_status, confidence_avg,
               measures_translated, measures_total, size(metric_view_fqns) AS views_deployed,
               updated_at
        FROM {state_table}
        WHERE last_processed_time >= TIMESTAMP '{run_started_at}'
        ORDER BY confidence_avg DESC
    """))
