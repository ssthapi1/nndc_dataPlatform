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