# Databricks notebook source
# DBTITLE 1,PBI Metric Harmonization — Single-Dataset Repair
# MAGIC %md
# MAGIC # PBI Metric Harmonization — Single-Dataset Repair
# MAGIC
# MAGIC Force-reprocesses a single Power BI dataset regardless of CDC state.
# MAGIC Use when:
# MAGIC - A dataset failed translation and you want to retry after fixing overrides
# MAGIC - You updated `VENDOR_REF.py` and want to re-translate one dataset before promoting
# MAGIC - `confidence_avg` is below threshold after adding new measures — re-run after adding overrides
# MAGIC
# MAGIC **Steps**: Auth → Extract model → Translate → (optionally) Deploy → Merge state → Append log → Show result

# COMMAND ----------
# DBTITLE 1,Parameters
def _get(key, default=""):
    try:
        v = dbutils.widgets.get(key)
        return v if v else default
    except Exception:
        return default

dataset_id            = _get("dataset_id")                # required
workspace_id          = _get("workspace_id")               # required
target_catalog        = _get("target_catalog")
target_schema         = _get("target_schema",      "pbi_migration")
warehouse_id          = _get("warehouse_id")
pbi_tenant_id         = _get("pbi_tenant_id")
pbi_client_id         = _get("pbi_client_id")
pbi_secret_scope      = _get("pbi_secret_scope",   "pbi-migration")
pbi_secret_key        = _get("pbi_secret_key",     "client_secret")
min_confidence        = float(_get("min_confidence", "0.60"))  # intentionally lower for repair
dry_run               = _get("dry_run",             "false").lower() == "true"
overrides_volume_path = _get("overrides_volume_path", "")

if not dataset_id:
    raise ValueError("dataset_id is required")
if not workspace_id:
    raise ValueError("workspace_id is required")

state_table   = f"{target_catalog}.{target_schema}.cdc_state"
run_log_table = f"{target_catalog}.{target_schema}.run_log"

print(f"Dataset    : {dataset_id}")
print(f"Workspace  : {workspace_id}")
print(f"Target     : {target_catalog}.{target_schema}")
print(f"Dry run    : {dry_run}")
print(f"Min confidence : {min_confidence}")

# COMMAND ----------
# DBTITLE 1,Install dependencies + resolve repo path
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

print(f"Backend : {_backend_path}")

# COMMAND ----------
# DBTITLE 1,Imports
import logging, uuid, threading
from datetime import datetime, timezone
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
logger = logging.getLogger("pbi_repair")
print("Imports OK.")

# COMMAND ----------
# DBTITLE 1,Auth + overrides
pbi_client_secret = dbutils.secrets.get(scope=pbi_secret_scope, key=pbi_secret_key)

client = PowerBIClient(tenant_id=pbi_tenant_id, client_id=pbi_client_id, client_secret=pbi_client_secret)
client.authenticate_service_principal()
logger.info("PBI authenticated")

_dbx_host  = spark.conf.get("spark.databricks.workspaceUrl", "").replace("https://", "")
_dbx_token = dbutils.notebook.entry_point.getDbutils().notebook().getContext().apiToken().get()
dbx_client = DatabricksClient(host=_dbx_host, token=_dbx_token)
logger.info(f"Databricks client: {_dbx_host}")

_overrides = Overrides()
if overrides_volume_path:
    try:
        import yaml
        with open(overrides_volume_path, "r") as f:
            _overrides_mgr = OverridesManager()
            _overrides = _overrides_mgr.load_from_dict(yaml.safe_load(f))
        logger.info(f"Loaded overrides from {overrides_volume_path}")
    except Exception as e:
        logger.warning(f"Could not load overrides: {e}")

# COMMAND ----------
# DBTITLE 1,Translate + deploy
config = MigrationConfig(
    catalog=target_catalog,
    schema=target_schema,
    warehouse_id=warehouse_id,
    deploy=(not dry_run),
    dry_run=dry_run,
    overrides=_overrides,
    generate_dashboard=False,
)

run_id         = str(uuid.uuid4())
run_started_at = datetime.now(timezone.utc).isoformat()
now            = run_started_at

print(f"Run ID : {run_id[:8]}...")
print(f"Extracting PBI semantic model {dataset_id} from workspace {workspace_id}...")

try:
    model_dict = client.extract_semantic_model(workspace_id, dataset_id).to_dict()
    result     = MigrationPipeline().run(model_dict, config, dbx_client=dbx_client)
    summary    = result.pipeline_summary or {}
    conf_avg   = float(summary.get("avg_confidence", 0.0))
    m_total    = int(summary.get("measures_total",      0))
    m_trans    = int(summary.get("measures_translated", 0))

    deployed_fqns = []
    if not dry_run and conf_avg >= min_confidence:
        deployed_fqns = [f"{config.catalog}.{config.schema}.{n}" for n in result.generated_sql]
        status = result.status
    elif dry_run:
        status = "dry_run"
    else:
        status = "below_threshold"

    ds_name   = model_dict.get("name", dataset_id)
    error_msg = ";".join(result.errors) if result.errors else None

except Exception as exc:
    status, conf_avg, m_total, m_trans = "failed", 0.0, 0, 0
    deployed_fqns, error_msg, ds_name = [], str(exc), dataset_id
    logger.error(f"Pipeline failed: {exc}")

print(f"Status     : {status}")
print(f"Confidence : {conf_avg:.2%}  ({m_trans}/{m_total} measures translated)")
print(f"Deployed   : {len(deployed_fqns)} view(s)")
if error_msg:
    print(f"Errors     : {error_msg[:400]}")

# COMMAND ----------
# DBTITLE 1,Merge state + append run log
_STATE_SCHEMA = StructType([
    StructField("dataset_id",          StringType()),  StructField("workspace_id",        StringType()),
    StructField("dataset_name",        StringType()),  StructField("workspace_name",      StringType()),
    StructField("pbi_modified_time",   StringType()),  StructField("last_processed_time", StringType()),
    StructField("last_run_status",     StringType()),  StructField("metric_view_fqns",    ArrayType(StringType())),
    StructField("confidence_avg",      DoubleType()),  StructField("measures_total",      IntegerType()),
    StructField("measures_translated", IntegerType()), StructField("error_msg",           StringType()),
    StructField("updated_at",          StringType()),
])

row = [(dataset_id, workspace_id, ds_name, "", None, now, status,
        deployed_fqns, conf_avg, m_total, m_trans, error_msg, now)]
df_state = (spark.createDataFrame(row, schema=_STATE_SCHEMA)
                 .withColumn("last_processed_time", F.to_timestamp("last_processed_time"))
                 .withColumn("updated_at",          F.to_timestamp("updated_at")))
df_state.createOrReplaceTempView("_repair_state")
spark.sql(f"""
    MERGE INTO {state_table} AS t USING _repair_state AS s
    ON t.dataset_id = s.dataset_id AND t.workspace_id = s.workspace_id
    WHEN MATCHED THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""")

log_schema = StructType([
    StructField("run_id", StringType()), StructField("run_started_at", StringType()),
    StructField("dataset_id", StringType()), StructField("workspace_id", StringType()),
    StructField("dataset_name", StringType()), StructField("action", StringType()),
    StructField("pbi_modified_time", StringType()), StructField("metric_view_fqns", ArrayType(StringType())),
    StructField("confidence_avg", DoubleType()), StructField("measures_total", IntegerType()),
    StructField("measures_translated", IntegerType()), StructField("error_msg", StringType()),
])
df_log = spark.createDataFrame(
    [(run_id, run_started_at, dataset_id, workspace_id, ds_name, status,
      None, deployed_fqns, conf_avg, m_total, m_trans, error_msg)],
    schema=log_schema
).withColumn("run_started_at", F.to_timestamp("run_started_at"))
df_log.createOrReplaceTempView("_repair_log")
spark.sql(f"INSERT INTO {run_log_table} SELECT * FROM _repair_log")

print("State merged and run log appended.")

# COMMAND ----------
# DBTITLE 1,Result
display(spark.sql(f"""
    SELECT dataset_name, last_run_status, confidence_avg,
           measures_translated, measures_total, size(metric_view_fqns) AS views_deployed,
           last_processed_time, error_msg
    FROM {state_table}
    WHERE dataset_id = '{dataset_id}' AND workspace_id = '{workspace_id}'
"""))
