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

def load_feed_dataframes(spark, landing_path, files, feed_config):
    """
    Load each submitted feed once for reuse across validations.

    Feeds with zero or multiple matching files are skipped here;
    file-level validation reports those conditions separately.
    """

    from nndc.validators.file_validators import get_valid_files_for_feed
    from nndc.config.feed_config import (
        FILE_DELIMITER,
        FILE_QUOTECHAR,
        FILE_ESCAPECHAR,
        SPARK_FILE_ENCODING,
        FILE_HAS_HEADER,
    )

    feed_data = {}

    for feed_name, cfg in feed_config.items():
        matched = get_valid_files_for_feed(files, cfg)

        if len(matched) != 1:
            continue

        file_name = matched[0]

        df = (
            spark.read
            .format("csv")
            .option("header", FILE_HAS_HEADER)
            .option("sep", FILE_DELIMITER)
            .option("quote", FILE_QUOTECHAR)
            .option("escape", FILE_ESCAPECHAR)
            .option("encoding", SPARK_FILE_ENCODING)
            .option("nullValue", "NULL")
            .option("inferSchema", False)
            .load(landing_path + file_name)
        )

        if feed_name == "TRANSFER":
            df = normalize_transfer_columns(df)

        feed_data[feed_name] = {
            "file_name": file_name,
            "df": df,
        }

    return feed_data
















