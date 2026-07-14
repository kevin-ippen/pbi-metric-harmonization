# Databricks notebook source
# DBTITLE 1,PBI Metric Harmonization — Governance Explorer
# MAGIC %md
# MAGIC # Governance Explorer
# MAGIC
# MAGIC Read-only. Six curated views of the CDC state for data governance and
# MAGIC data engineering audiences. Run any cell independently.
# MAGIC
# MAGIC **Sections:**
# MAGIC 1. Dataset inventory — all known datasets with current status
# MAGIC 2. Run history — recent pipeline runs with pass/fail/skip breakdown
# MAGIC 3. Quality overview — confidence distribution, below-threshold datasets
# MAGIC 4. Deployed metric views — lineage from PBI dataset → UC view
# MAGIC 5. Failed runs — error analysis for remediation
# MAGIC 6. Confidence trend — translation quality over time per dataset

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
lookback_days  = int(_get("lookback_days", "30"))

state_table   = f"`{target_catalog}`.`{target_schema}`.cdc_state"
run_log_table = f"`{target_catalog}`.`{target_schema}`.run_log"

print(f"State table   : {state_table}")
print(f"Run log table : {run_log_table}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## 1. Dataset Inventory
# MAGIC Current state of every known Power BI dataset.

# COMMAND ----------
# DBTITLE 1,Dataset inventory — all datasets with current status
display(spark.sql(f"""
    SELECT
        dataset_name,
        workspace_id,
        last_run_status,
        ROUND(confidence_avg, 3)            AS confidence,
        measures_translated,
        measures_total,
        size(metric_view_fqns)              AS views_deployed,
        DATE_FORMAT(pbi_modified_time,      'yyyy-MM-dd HH:mm') AS pbi_modified,
        DATE_FORMAT(last_processed_time,    'yyyy-MM-dd HH:mm') AS last_processed,
        CASE
            WHEN last_run_status = 'success'          THEN 'Deployed'
            WHEN last_run_status = 'partial'          THEN 'Partially deployed'
            WHEN last_run_status = 'below_threshold'  THEN 'Needs overrides'
            WHEN last_run_status = 'dry_run'          THEN 'Preview only'
            WHEN last_run_status = 'failed'           THEN 'ERROR'
            ELSE last_run_status
        END                                 AS health
    FROM {state_table}
    ORDER BY confidence_avg DESC
"""))

# COMMAND ----------
# MAGIC %md
# MAGIC ## 2. Run History
# MAGIC Recent pipeline runs — what ran, what changed, any errors.

# COMMAND ----------
# DBTITLE 1,Run history — last 30 days
display(spark.sql(f"""
    SELECT
        DATE_FORMAT(run_started_at, 'yyyy-MM-dd HH:mm') AS run_started,
        run_id,
        COUNT(*)                                AS total_datasets,
        SUM(CASE WHEN action = 'success'          THEN 1 ELSE 0 END) AS succeeded,
        SUM(CASE WHEN action = 'partial'          THEN 1 ELSE 0 END) AS partial,
        SUM(CASE WHEN action = 'failed'           THEN 1 ELSE 0 END) AS failed,
        SUM(CASE WHEN action = 'below_threshold'  THEN 1 ELSE 0 END) AS below_gate,
        SUM(CASE WHEN action = 'skipped'          THEN 1 ELSE 0 END) AS skipped,
        SUM(CASE WHEN action = 'dry_run'          THEN 1 ELSE 0 END) AS dry_run,
        SUM(size(metric_view_fqns))             AS views_deployed
    FROM {run_log_table}
    WHERE run_started_at >= CURRENT_TIMESTAMP() - INTERVAL {lookback_days} DAYS
    GROUP BY run_started_at, run_id
    ORDER BY run_started_at DESC
"""))

# COMMAND ----------
# MAGIC %md
# MAGIC ## 3. Translation Quality Overview
# MAGIC Confidence distribution and datasets that haven't cleared the quality gate.

# COMMAND ----------
# DBTITLE 1,Confidence distribution across all datasets
display(spark.sql(f"""
    SELECT
        CASE
            WHEN confidence_avg >= 0.90 THEN '0.90–1.00 (high)'
            WHEN confidence_avg >= 0.70 THEN '0.70–0.89 (med)'
            WHEN confidence_avg >= 0.50 THEN '0.50–0.69 (low)'
            ELSE '0.00–0.49 (needs work)'
        END                   AS confidence_band,
        COUNT(*)               AS datasets,
        SUM(measures_total)    AS measures_total,
        SUM(measures_translated) AS measures_translated,
        ROUND(AVG(confidence_avg), 3) AS avg_confidence
    FROM {state_table}
    GROUP BY confidence_band
    ORDER BY avg_confidence DESC
"""))

# COMMAND ----------
# DBTITLE 1,Datasets below threshold — need overrides or manual review
display(spark.sql(f"""
    SELECT
        dataset_name,
        workspace_id,
        ROUND(confidence_avg, 3)           AS confidence,
        measures_total - measures_translated AS untranslated_count,
        measures_total,
        last_run_status,
        error_msg
    FROM {state_table}
    WHERE last_run_status IN ('below_threshold', 'failed', 'partial')
    ORDER BY confidence_avg
"""))

# COMMAND ----------
# MAGIC %md
# MAGIC ## 4. Deployed Metric Views — PBI Lineage
# MAGIC Every metric view live in Unity Catalog with its source PBI dataset.

# COMMAND ----------
# DBTITLE 1,Deployed metric views with PBI lineage
display(spark.sql(f"""
    SELECT
        explode(metric_view_fqns)          AS metric_view_fqn,
        dataset_name                       AS source_pbi_dataset,
        dataset_id                         AS source_pbi_dataset_id,
        workspace_id                       AS source_pbi_workspace_id,
        ROUND(confidence_avg, 3)           AS translation_confidence,
        DATE_FORMAT(last_processed_time, 'yyyy-MM-dd HH:mm') AS deployed_at
    FROM {state_table}
    WHERE size(metric_view_fqns) > 0
    ORDER BY deployed_at DESC
"""))

# COMMAND ----------
# MAGIC %md
# MAGIC ## 5. Failed Runs — Error Analysis

# COMMAND ----------
# DBTITLE 1,Recent errors with context
display(spark.sql(f"""
    SELECT
        DATE_FORMAT(run_started_at, 'yyyy-MM-dd HH:mm') AS run_started,
        dataset_name,
        action,
        error_msg,
        run_id
    FROM {run_log_table}
    WHERE action IN ('failed', 'partial')
      AND run_started_at >= CURRENT_TIMESTAMP() - INTERVAL {lookback_days} DAYS
    ORDER BY run_started_at DESC
"""))

# COMMAND ----------
# MAGIC %md
# MAGIC ## 6. Confidence Trend — Translation Quality Over Time

# COMMAND ----------
# DBTITLE 1,Confidence trend by dataset
display(spark.sql(f"""
    SELECT
        dataset_name,
        DATE_FORMAT(run_started_at, 'yyyy-MM-dd') AS run_date,
        ROUND(AVG(confidence_avg), 3)             AS avg_confidence,
        SUM(measures_translated)                  AS translated,
        SUM(measures_total)                       AS total,
        COUNT(*)                                  AS run_count
    FROM {run_log_table}
    WHERE action NOT IN ('skipped')
      AND run_started_at >= CURRENT_TIMESTAMP() - INTERVAL {lookback_days} DAYS
    GROUP BY dataset_name, DATE_FORMAT(run_started_at, 'yyyy-MM-dd')
    ORDER BY dataset_name, run_date
"""))
