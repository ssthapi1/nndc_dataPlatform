# ============================================================
# NNDC Ingestion Engine
# ============================================================

from nndc.config.feed_config import (
    FILE_DELIMITER,
    FILE_QUOTECHAR,
    FILE_ESCAPECHAR,
    SPARK_FILE_ENCODING,
    FILE_HAS_HEADER,
)


from nndc.validators.file_validators import get_valid_files_for_feed

from nndc.utils.io_utils import normalize_transfer_columns

from pyspark.sql.functions import (
    col,
    current_timestamp,
    lit,
    to_date,
    coalesce,
    when,
)

def get_transferid(
    spark,
    landing_path,
    files,
    feed_config,
):
    """
    Read the validated TRANSFER file and return its single TRANSID.

    This function assumes the full batch has already passed validation.
    """

    transfer_cfg = feed_config["TRANSFER"]

    matching_files = get_valid_files_for_feed(
        files=files,
        cfg=transfer_cfg,
    )

    if len(matching_files) != 1:
        raise ValueError(
            "Expected exactly one validated TRANSFER file, "
            f"but found {len(matching_files)}."
        )

    transfer_file_name = matching_files[0]
    transfer_path = f"{landing_path}{transfer_file_name}"

    transfer_df = (
        spark.read
        .format("csv")
        .option("header", FILE_HAS_HEADER)
        .option("sep", FILE_DELIMITER)
        .option("quote", FILE_QUOTECHAR)
        .option("escape", FILE_ESCAPECHAR)
        .option("encoding", SPARK_FILE_ENCODING)
        .option("nullValue", "NULL")
        .option("inferSchema", False)
        .load(transfer_path)
    )

    transfer_rows = (
        transfer_df
        .select("TRANSID")
        .collect()
    )

    if len(transfer_rows) != 1:
        raise ValueError(
            "Expected exactly one row in the validated TRANSFER file, "
            f"but found {len(transfer_rows)}."
        )

    transferid = transfer_rows[0]["TRANSID"]

    if transferid is None or str(transferid).strip() == "":
        raise ValueError(
            "TRANSID is blank in the validated TRANSFER file."
        )

    return int(str(transferid).strip())


def prepare_feed_dataframe(
    spark,
    landing_path,
    files,
    feed_name,
    feed_config,
    transferid,
    batch_run_id,
):
    """
    Read and prepare one validated feed for ingestion.

    Returns:
        Prepared Spark DataFrame when the feed was submitted.
        None when an optional feed was not submitted.

    This function assumes the full batch has already passed validation.
    """

    cfg = feed_config[feed_name]

    matching_files = get_valid_files_for_feed(
        files=files,
        cfg=cfg,
    )

    # An optional feed may legitimately be absent.
    if len(matching_files) == 0:
        return None

    # After successful validation, a submitted feed must have one file.
    if len(matching_files) != 1:
        raise ValueError(
            f"Expected exactly one validated file for {feed_name}, "
            f"but found {len(matching_files)}."
        )

    source_file = matching_files[0]
    source_path = f"{landing_path}{source_file}"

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
        .load(source_path)
    )

    if feed_name == "TRANSFER":
        df = normalize_transfer_columns(df)

    # Standardize submitted column names to uppercase.
    for existing_column in df.columns:
        standardized_column = existing_column.strip().upper()

        if existing_column != standardized_column:
            df = df.withColumnRenamed(
                existing_column,
                standardized_column,
            )

    configured_columns = cfg["columns"]

    # Add configured columns that were not submitted.
    # These will be preferred or optional columns because required
    # columns have already passed validation.
    for column_name in configured_columns:
        if column_name not in df.columns:
            df = df.withColumn(
                column_name,
                lit(None),
            )

    # Cast every feed column according to feed_config.py.
    for column_name, rules in configured_columns.items():
        datatype = rules["datatype"].lower().strip()

        if datatype == "string":
            df = df.withColumn(
                column_name,
                col(column_name).cast("string"),
            )

        elif datatype == "integer":
            df = df.withColumn(
                column_name,
                col(column_name).cast("long"),
            )

        elif datatype == "date":
            date_format = rules.get("format", "yyyy-MM-dd")

            df = df.withColumn(
                column_name,
                to_date(
                    col(column_name),
                    date_format,
                ),
            )

        elif datatype == "double":
            df = df.withColumn(
                column_name,
                col(column_name).cast("double"),
            )

        else:
            raise ValueError(
                f"Unsupported datatype '{datatype}' for "
                f"{feed_name}.{column_name}."
            )

    # Calculate and add columns for PHQ9 and GAD7 total scores
    if feed_name == "PHQ9":

        score_items = [
            f"PHQ9Q{i}"
            for i in range(1, 10)
        ]

        any_answered = None
        score_sum = None

        for item in score_items:

            item_present = col(item).isNotNull()
            item_score = coalesce(
                col(item).cast("int"),
                lit(0)
            )

            any_answered = (
                item_present
                if any_answered is None
                else (any_answered | item_present)
            )

            score_sum = (
                item_score
                if score_sum is None
                else score_sum + item_score
            )

        df = df.withColumn(
            "PHQ9SCORE",
            when(any_answered, score_sum)
            .otherwise(lit(None).cast("long"))
        )


    elif feed_name == "GAD7":

        score_items = [
            f"GAD7Q{i}"
            for i in range(1, 8)
        ]

        any_answered = None
        score_sum = None

        for item in score_items:

            item_present = col(item).isNotNull()
            item_score = coalesce(
                col(item).cast("int"),
                lit(0)
            )

            any_answered = (
                item_present
                if any_answered is None
                else (any_answered | item_present)
            )

            score_sum = (
                item_score
                if score_sum is None
                else score_sum + item_score
            )

        df = df.withColumn(
            "GAD7SCORE",
            when(any_answered, score_sum)
            .otherwise(lit(None).cast("long"))
        )
   
    
    # Add standard ingestion metadata.
    df = (
        df
        .withColumn(
            "_batch_run_id",
            lit(batch_run_id).cast("string")
        )
        .withColumn(
            "_transferid",
            lit(transferid).cast("long"),
        )
        .withColumn(
            "_source_file",
            lit(source_file).cast("string"),
        )
        .withColumn(
            "_ingested_at",
            current_timestamp(),
        )
    )

    # Match the exact order used by the physical Delta table.
    final_columns = (
        list(configured_columns.keys())
        + [
            "_batch_run_id",
            "_transferid",
            "_source_file",
            "_ingested_at",
        ]
    )

    return df.select(*final_columns)


#------------------------------------------------------------#
# Prepare feed DataFrames for a validated batch
#------------------------------------------------------------#
def prepare_batch_dataframes(
    spark,
    landing_path,
    files,
    feed_config,
    transferid,
    batch_run_id,
):
    """
    Prepare every submitted feed in the validated batch.

    Returns a dictionary:
        {
            "DEMOGRAPHIC": <Spark DataFrame>,
            "TRANSFER": <Spark DataFrame>,
            ...
        }

    Feeds that were not submitted are omitted.
    """

    prepared_dataframes = {}

    for feed_name in feed_config:
        df = prepare_feed_dataframe(
            spark=spark,
            landing_path=landing_path,
            files=files,
            feed_name=feed_name,
            feed_config=feed_config,
            transferid=transferid,
            batch_run_id=batch_run_id,
        )

        if df is not None:
            prepared_dataframes[feed_name] = df

    return prepared_dataframes



#------------------------------------------------------------#
# Prepare batch dataframes
#------------------------------------------------------------#
def write_batch_to_staging(
    spark,
    prepared_dataframes,
    feed_config,
    catalog_name,
    staging_site_schema_name,
    staging_master_schema_name,
    batch_run_id,
):
    """
    Write every prepared feed to both shared staging schemas.

    For each write:
      1. Append the prepared DataFrame.
      2. Verify the staged row count for this batch_run_id.

    If any write or verification fails:
      - remove this batch_run_id from every staging table;
      - raise the original error.

    Returns:
        Dictionary of expected row counts by feed.
    """

    staging_schemas = [
        staging_site_schema_name,
        staging_master_schema_name,
    ]

    expected_row_counts = {}

    try:
        for feed_name, df in prepared_dataframes.items():
            table_name = (
                feed_config[feed_name]["base_filename"]
                .strip()
                .lower()
            )

            expected_count = df.count()
            expected_row_counts[feed_name] = expected_count

            for schema_name in staging_schemas:
                target_table = (
                    f"`{catalog_name}`."
                    f"`{schema_name}`."
                    f"`{table_name}`"
                )

                # Prevent accidental duplicate staging for the same run.
                existing_count = spark.sql(f"""
                    SELECT COUNT(*) AS row_count
                    FROM {target_table}
                    WHERE `_batch_run_id` = '{batch_run_id}'
                """).collect()[0]["row_count"]

                if existing_count != 0:
                    raise RuntimeError(
                        f"Staging table already contains "
                        f"{existing_count} rows for batch_run_id "
                        f"'{batch_run_id}': {target_table}"
                    )

                # Append this prepared feed.
                (
                    df.write
                    .format("delta")
                    .mode("append")
                    .saveAsTable(target_table)
                )

                # Verify what was actually persisted.
                actual_count = spark.sql(f"""
                    SELECT COUNT(*) AS row_count
                    FROM {target_table}
                    WHERE `_batch_run_id` = '{batch_run_id}'
                """).collect()[0]["row_count"]

                if actual_count != expected_count:
                    raise RuntimeError(
                        f"Staging verification failed for {target_table}. "
                        f"Expected {expected_count} rows, "
                        f"but found {actual_count}."
                    )

                print(
                    f"Verified {actual_count} staged rows: "
                    f"{feed_name} -> "
                    f"{catalog_name}.{schema_name}.{table_name}"
                )

    except Exception as error:
        print(
            "Staging failed. Removing this batch from "
            "both staging schemas."
        )

        cleanup_errors = []

        for feed_name in prepared_dataframes:
            table_name = (
                feed_config[feed_name]["base_filename"]
                .strip()
                .lower()
            )

            for schema_name in staging_schemas:
                target_table = (
                    f"`{catalog_name}`."
                    f"`{schema_name}`."
                    f"`{table_name}`"
                )

                try:
                    spark.sql(f"""
                        DELETE FROM {target_table}
                        WHERE `_batch_run_id` = '{batch_run_id}'
                    """)

                except Exception as cleanup_error:
                    cleanup_errors.append(
                        f"{target_table}: {cleanup_error}"
                    )
        
        if cleanup_errors:
            raise RuntimeError(
                "Staging failed, and cleanup also encountered errors.\n"
                f"Original error: {error}\n"
                "Cleanup errors:\n"
                + "\n".join(cleanup_errors)
            ) from error

        raise

    return expected_row_counts






def get_destination_insert_columns(
    spark,
    staging_table,
    feed_name,
    feed_config,
):
    """
    Return the ordered staging columns that should be promoted into
    destination tables.

    Columns configured as destination-generated are excluded because
    the destination table generates them automatically.
    """

    staging_columns = spark.table(staging_table).columns

    generated_columns = set(
        feed_config[feed_name]
        .get("destination_generated_columns", {})
        .keys()
    )

    return [
        column_name
        for column_name in staging_columns
        if column_name not in generated_columns
    ]








def promote_batch_from_staging(
    spark,
    prepared_dataframes,
    feed_config,
    catalog_name,
    site_schema_name,
    master_schema_name,
    staging_site_schema_name,
    staging_master_schema_name,
    batch_run_id,
):
    """
    Promote one fully staged batch into the committed site and master tables.

    Site tables are populated from staging_site.
    Master tables are populated from staging_master.

    Every append is verified by _batch_run_id.

    If any promotion or verification fails:
      - remove this batch from all committed site tables;
      - remove this batch from all committed master tables;
      - remove this batch from both staging schemas;
      - raise the error.
    """
    expected_row_counts = {
            feed_name: df.count()
            for feed_name, df in prepared_dataframes.items()
        }
    
    try:
        for feed_name in prepared_dataframes:
            table_name = (
                feed_config[feed_name]["base_filename"]
                .strip()
                .lower()
            )

            expected_count = expected_row_counts[feed_name]

            staging_site_table = (
                f"`{catalog_name}`."
                f"`{staging_site_schema_name}`."
                f"`{table_name}`"
            )

            site_table = (
                f"`{catalog_name}`."
                f"`{site_schema_name}`."
                f"`{table_name}`"
            )

            staging_master_table = (
                f"`{catalog_name}`."
                f"`{staging_master_schema_name}`."
                f"`{table_name}`"
            )

            master_table = (
                f"`{catalog_name}`."
                f"`{master_schema_name}`."
                f"`{table_name}`"
            )

            promotion_columns = get_destination_insert_columns(
                spark=spark,
                staging_table=staging_site_table,
                feed_name=feed_name,
                feed_config=feed_config,
            )

            column_list_sql = ", ".join(
                f"`{column}`"
                for column in promotion_columns
            )

            # ------------------------------------------------
            # Promote to committed site table
            # ------------------------------------------------

            existing_site_count = spark.sql(f"""
                SELECT COUNT(*) AS row_count
                FROM {site_table}
                WHERE `_batch_run_id` = '{batch_run_id}'
            """).collect()[0]["row_count"]

            if existing_site_count != 0:
                raise RuntimeError(
                    f"Site table already contains "
                    f"{existing_site_count} rows for batch_run_id "
                    f"'{batch_run_id}': {site_table}"
                )

            spark.sql(f"""
                INSERT INTO {site_table} (
                    {column_list_sql}
                )
                SELECT
                    {column_list_sql}
                FROM {staging_site_table}
                WHERE _batch_run_id = '{batch_run_id}'
            """)

            actual_site_count = spark.sql(f"""
                SELECT COUNT(*) AS row_count
                FROM {site_table}
                WHERE `_batch_run_id` = '{batch_run_id}'
            """).collect()[0]["row_count"]

            if actual_site_count != expected_count:
                raise RuntimeError(
                    f"Site promotion verification failed for {site_table}. "
                    f"Expected {expected_count} rows, "
                    f"but found {actual_site_count}."
                )

            print(
                f"Verified {actual_site_count} committed site rows: "
                f"{feed_name} -> "
                f"{catalog_name}.{site_schema_name}.{table_name}"
            )

            # ------------------------------------------------
            # Promote to committed master table
            # ------------------------------------------------

            existing_master_count = spark.sql(f"""
                SELECT COUNT(*) AS row_count
                FROM {master_table}
                WHERE `_batch_run_id` = '{batch_run_id}'
            """).collect()[0]["row_count"]


            if existing_master_count != 0:
                raise RuntimeError(
                    f"Master table already contains "
                    f"{existing_master_count} rows for batch_run_id "
                    f"'{batch_run_id}': {master_table}"
                )

            spark.sql(f"""
                INSERT INTO {master_table} (
                    {column_list_sql}
                )
                SELECT
                    {column_list_sql}
                FROM {staging_master_table}
                WHERE _batch_run_id = '{batch_run_id}'
            """)

            actual_master_count = spark.sql(f"""
                SELECT COUNT(*) AS row_count
                FROM {master_table}
                WHERE `_batch_run_id` = '{batch_run_id}'
            """).collect()[0]["row_count"]

            if actual_master_count != expected_count:
                raise RuntimeError(
                    f"Master promotion verification failed for {master_table}. "
                    f"Expected {expected_count} rows, "
                    f"but found {actual_master_count}."
                ) 

            print(
                f"Verified {actual_master_count} committed master rows: "
                f"{feed_name} -> "
                f"{catalog_name}.{master_schema_name}.{table_name}"
            )

    except Exception as error:
        print(
            "Promotion failed. Removing this batch from committed "
            "and staging tables."
        )

        cleanup_errors = []

        schemas_to_clean = [
            site_schema_name,
            master_schema_name,
            staging_site_schema_name,
            staging_master_schema_name,
        ]

        for feed_name in prepared_dataframes:
            table_name = (
                feed_config[feed_name]["base_filename"]
                .strip()
                .lower()
            )

            for schema_name in schemas_to_clean:
                target_table = (
                    f"`{catalog_name}`."
                    f"`{schema_name}`."
                    f"`{table_name}`"
                )

                try:
                    spark.sql(f"""
                        DELETE FROM {target_table}
                        WHERE `_batch_run_id` = '{batch_run_id}'
                    """)

                except Exception as cleanup_error:
                    cleanup_errors.append(
                        f"{target_table}: {cleanup_error}"
                    )
        if cleanup_errors:
            raise RuntimeError(
                "Promotion failed, and cleanup also encountered errors.\n"
                f"Original error: {error}\n"
                "Cleanup errors:\n"
                + "\n".join(cleanup_errors)
            ) from error

        raise

    return expected_row_counts



























































