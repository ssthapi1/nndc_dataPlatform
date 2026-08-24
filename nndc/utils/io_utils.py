from pyspark.sql.types import *
from pyspark.sql import SparkSession

def write_audit_log(results, audit_table):
    spark = SparkSession.getActiveSession()

    schema = StructType([
        StructField("batch_run_id", StringType(), False),
        StructField("transferid", LongType(), True),
        StructField("site", StringType(), True),
        StructField("feed", StringType(), True),
        StructField("file_name", StringType(), True),
        StructField("status", StringType(), True),
        StructField("reason", StringType(), True),
        StructField("checked_at", TimestampType(), True)
    ])

    df = spark.createDataFrame(results, schema=schema)
    df.write.mode("append").format("delta").saveAsTable(audit_table)

    display(df)

def get_required_group_headers(feed_config):
    """
    Flatten all columns listed in required_header_groups.

    Example:
        [
            ["ENCOUNTERID", "MEASURE_DATE"],
            ["HT", "WT", "DIASTOLIC"]
        ]

        becomes:
        [
            "ENCOUNTERID",
            "MEASURE_DATE",
            "HT",
            "WT",
            "DIASTOLIC"
        ]
    """
    return [
        column
        for group in feed_config.get("required_header_groups", [])
        for column in group
    ]



def normalize_transfer_columns(df):
    """
    Rename historical TRANSFER date columns to the current canonical names.
    """
    rename_map = {
        "BEGINDT": "EXTRACT_BEGINDT",
        "ENDDT": "EXTRACT_ENDDT",
        "RAW_BEGINDT": "EXTRACT_BEGINDT",
        "RAW_ENDDT": "EXTRACT_ENDDT",
    }
    # Standardize headers first
    for col_name in df.columns:
        standardized = col_name.strip().upper()

        if standardized != col_name:
            df = df.withColumnRenamed(col_name, standardized)
    # Rename legacy TRANSFER aliases
    for old_name, new_name in rename_map.items():
        if old_name in df.columns and new_name not in df.columns:
            df = df.withColumnRenamed(old_name, new_name)

    return df



















