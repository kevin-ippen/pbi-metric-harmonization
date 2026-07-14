# Databricks notebook source
# DBTITLE 1,PBI Metric Harmonization — Initialize State Tables
# MAGIC %md
# MAGIC # Initialize State Tables
# MAGIC
# MAGIC **One-time setup.** Creates the CDC infrastructure in Unity Catalog.
# MAGIC Idempotent — safe to re-run. Run via the `pbi_mv_init` job or manually.
# MAGIC
# MAGIC Creates:
# MAGIC - `{catalog}.{schema}.cdc_state` — per-dataset CDC tracking (MERGE target)
# MAGIC - `{catalog}.{schema}.run_log` — immutable audit log of every pipeline run

# COMMAND ----------
# DBTITLE 1,Parameters
def _get(key, default=""):
    try:
        v = dbutils.widgets.get(key)
        return v if v else default
    except Exception:
        return default

target_catalog = _get("target_catalog")
target_schema  = _get("target_schema", "pbi_migration")

if not target_catalog:
    raise ValueError("target_catalog must be set. Pass as job parameter or widget.")

print(f"Catalog : {target_catalog}")
print(f"Schema  : {target_schema}")

# COMMAND ----------
# DBTITLE 1,Create schema
spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{target_catalog}`.`{target_schema}`")
print(f"Schema ready: {target_catalog}.{target_schema}")

# COMMAND ----------
# DBTITLE 1,cdc_state — per-dataset CDC tracking
# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS ${target_catalog}.${target_schema}.cdc_state (
# MAGIC   dataset_id          STRING  NOT NULL COMMENT 'Power BI dataset GUID',
# MAGIC   workspace_id        STRING  NOT NULL COMMENT 'Power BI workspace GUID',
# MAGIC   dataset_name        STRING  COMMENT 'Human-readable dataset name',
# MAGIC   workspace_name      STRING  COMMENT 'Human-readable workspace name',
# MAGIC   pbi_modified_time   TIMESTAMP COMMENT 'Last modifiedTime from PBI REST API',
# MAGIC   last_processed_time TIMESTAMP COMMENT 'When this pipeline last ran for this dataset',
# MAGIC   last_run_status     STRING  COMMENT 'success | partial | failed | dry_run | below_threshold',
# MAGIC   metric_view_fqns    ARRAY<STRING> COMMENT 'Fully qualified names of deployed metric views',
# MAGIC   confidence_avg      DOUBLE  COMMENT 'Average DAX translation confidence score (0–1)',
# MAGIC   measures_total      INT     COMMENT 'Total number of measures in the dataset',
# MAGIC   measures_translated INT     COMMENT 'Measures successfully translated to SQL',
# MAGIC   error_msg           STRING  COMMENT 'Last error message (null on success)',
# MAGIC   updated_at          TIMESTAMP COMMENT 'Row last modified timestamp'
# MAGIC )
# MAGIC USING DELTA
# MAGIC CLUSTER BY (workspace_id, dataset_id)
# MAGIC TBLPROPERTIES ('delta.deletedFileRetentionDuration' = '30 days', 'delta.logRetentionDuration' = '30 days')
# MAGIC COMMENT 'CDC state tracking table for PBI metric harmonization. One row per dataset.'

# COMMAND ----------
# DBTITLE 1,run_log — immutable audit log
# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS ${target_catalog}.${target_schema}.run_log (
# MAGIC   run_id              STRING    NOT NULL COMMENT 'UUID assigned to each pipeline run',
# MAGIC   run_started_at      TIMESTAMP NOT NULL COMMENT 'When this pipeline run started (UTC)',
# MAGIC   dataset_id          STRING    COMMENT 'Power BI dataset GUID',
# MAGIC   workspace_id        STRING    COMMENT 'Power BI workspace GUID',
# MAGIC   dataset_name        STRING    COMMENT 'Human-readable dataset name',
# MAGIC   action              STRING    COMMENT 'success | partial | failed | dry_run | below_threshold | skipped',
# MAGIC   pbi_modified_time   TIMESTAMP COMMENT 'PBI modifiedTime at the time of this run',
# MAGIC   metric_view_fqns    ARRAY<STRING> COMMENT 'Metric views deployed in this run',
# MAGIC   confidence_avg      DOUBLE    COMMENT 'Avg translation confidence for this run',
# MAGIC   measures_total      INT,
# MAGIC   measures_translated INT,
# MAGIC   error_msg           STRING
# MAGIC )
# MAGIC USING DELTA
# MAGIC CLUSTER BY (run_started_at, dataset_id)
# MAGIC TBLPROPERTIES ('delta.deletedFileRetentionDuration' = '30 days', 'delta.logRetentionDuration' = '30 days')
# MAGIC COMMENT 'Append-only audit log for PBI metric harmonization pipeline runs.'

# COMMAND ----------
# DBTITLE 1,Verify + show
print("Infrastructure ready.")
spark.sql(f"SHOW TABLES IN `{target_catalog}`.`{target_schema}`").display()
