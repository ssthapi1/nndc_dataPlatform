from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from nndc.engine.result_model import build_result
from nndc.validators.file_validators import get_valid_files_for_feed

from nndc.config.feed_config import (
    FILE_DELIMITER,
    FILE_QUOTECHAR,
    FILE_ESCAPECHAR,
    SPARK_FILE_ENCODING,
    FILE_HAS_HEADER,
)

from nndc.utils.io_utils import normalize_transfer_columns


def validate_required_values(site, landing_path, files, feed_name, cfg):
    """
    Required value validation.

    Rule:
      Every column listed in required_headers must be present AND
        every row must have a non-null / non-blank value for that column.

      For every group listed in required_header_groups,
        each row must have at least one non-null / non-blank value
        among the columns in that group.

    Missing required headers or completely missing required groups
    are already caught by validate_headers(), so this validator
    skips those cases to avoid duplicate/confusing failures.
    """

    spark = SparkSession.getActiveSession()
    results = []

    matched = get_valid_files_for_feed(files, cfg)
    required_headers = [h.upper().strip() for h in cfg.get("required_headers", [])]
    required_header_groups = [
        [h.upper().strip() for h in group]
        for group in cfg.get("required_header_groups", [])
    ]

    for file_name in matched:
        path = landing_path + file_name

        try:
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
                .load(path)
            )

            if feed_name == "TRANSFER":
                df = normalize_transfer_columns(df)

            # Normalize dataframe column lookup
            actual_cols = {c.upper().strip(): c for c in df.columns}

            for required_col in required_headers:

                # Header validator already reports this as FAIL.
                # Skip here to avoid duplicate/confusing failures.
                if required_col not in actual_cols:
                    continue

                actual_col_name = actual_cols[required_col]

                bad_count = (
                    df
                    .filter(
                        F.col(actual_col_name).isNull()
                        | (F.trim(F.col(actual_col_name).cast("string")) == "")
                    )
                    .count()
                )

                if bad_count > 0:
                    results.append(build_result(
                        site,
                        feed_name,
                        file_name,
                        "FAIL",
                        f"Required column has null/blank values: {required_col}. Bad row count: {bad_count}"
                    ))
                else:
                    results.append(build_result(
                        site,
                        feed_name,
                        file_name,
                        "PASS",
                        f"Required column populated: {required_col}"
                    ))
            
            # Required header groups:
            # fail rows where ALL available columns in a group are null/blank
            for group in required_header_groups:

                group_cols = [
                    actual_cols[col]
                    for col in group
                    if col in actual_cols
                ]

                # Missing group headers are handled by validate_headers()
                if not group_cols:
                    continue

                all_blank = (
                    F.col(group_cols[0]).isNull()
                    | (F.trim(F.col(group_cols[0]).cast("string")) == "")
                )

                for col_name in group_cols[1:]:
                    all_blank = all_blank & (
                        F.col(col_name).isNull()
                        | (F.trim(F.col(col_name).cast("string")) == "")
                    )
                
                bad_count = df.filter(all_blank).count()

                if bad_count > 0:
                    results.append(build_result(
                        site,
                        feed_name,
                        file_name,
                        "FAIL",
                        f"Required group has null/blank values in all columns: {group}. "
                        f"Bad row count: {bad_count}"
                    ))

                else:
                    results.append(build_result(
                        site,
                        feed_name,
                        file_name,
                        "PASS",
                        f"Required group populated: {group}"
                    ))
            

        except Exception as e:
            results.append(build_result(
                site,
                feed_name,
                file_name,
                "FAIL",
                f"Required value validation read error: {str(e)[:200]}"
            ))

    return results




def validate_column_datatypes_and_lengths(site, landing_path, files, feed_name, cfg):
    """
    Column-level validation.

    Checks:
      - date columns match yyyy-MM-dd
      - integer columns can cast to integer
      - numeric columns can cast to double
      - string columns do not exceed max_length

    Notes:
      - Blank/null values are ignored here.
      - Required null/blank checks are handled by validate_required_values().
    """

    spark = SparkSession.getActiveSession()
    results = []

    matched = get_valid_files_for_feed(files, cfg)
    column_rules = cfg.get("columns", {})

    for file_name in matched:
        path = landing_path + file_name

        try:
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
                .load(path)
            )

            if feed_name == "TRANSFER":
                df = normalize_transfer_columns(df)

            actual_cols = {c.upper().strip(): c for c in df.columns}

            for config_col, rules in column_rules.items():
                config_col_upper = config_col.upper().strip()

                # Header validator handles missing columns.
                if config_col_upper not in actual_cols:
                    continue

                actual_col = actual_cols[config_col_upper]
                datatype = rules.get("datatype")
                max_length = rules.get("max_length")

                non_blank = (
                    F.col(actual_col).isNotNull()
                    & (F.trim(F.col(actual_col).cast("string")) != "")
                )

                # -----------------------------
                # Max length validation
                # -----------------------------
                if max_length is not None:
                    bad_length_count = (
                        df
                        .filter(
                            non_blank
                            & (F.length(F.trim(F.col(actual_col).cast("string"))) > int(max_length))
                        )
                        .count()
                    )

                    if bad_length_count > 0:
                        results.append(build_result(
                            site,
                            feed_name,
                            file_name,
                            "FAIL",
                            f"Max length failed: {config_col_upper}. "
                            f"Max allowed: {max_length}. Bad row count: {bad_length_count}"
                        ))
                    else:
                        results.append(build_result(
                            site,
                            feed_name,
                            file_name,
                            "PASS",
                            f"Max length passed: {config_col_upper}"
                        ))

                # -----------------------------
                # Datatype validation
                # -----------------------------
                if datatype == "date":
                    date_format = rules.get("format", "yyyy-MM-dd")

                    bad_date_count = (
                        df
                        .filter(
                            non_blank
                            & F.to_date(F.col(actual_col), date_format).isNull()
                        )
                        .count()
                    )

                    if bad_date_count > 0:
                        results.append(build_result(
                            site,
                            feed_name,
                            file_name,
                            "FAIL",
                            f"Date format failed: {config_col_upper}. "
                            f"Expected format: {date_format}. Bad row count: {bad_date_count}"
                        ))
                    else:
                        results.append(build_result(
                            site,
                            feed_name,
                            file_name,
                            "PASS",
                            f"Date format passed: {config_col_upper}"
                        ))

                elif datatype == "integer":
                    bad_integer_count = (
                        df
                        .filter(
                            non_blank
                            & F.col(actual_col).cast("int").isNull()
                        )
                        .count()
                    )

                    if bad_integer_count > 0:
                        results.append(build_result(
                            site,
                            feed_name,
                            file_name,
                            "FAIL",
                            f"Integer datatype failed: {config_col_upper}. Bad row count: {bad_integer_count}"
                        ))
                    else:
                        results.append(build_result(
                            site,
                            feed_name,
                            file_name,
                            "PASS",
                            f"Integer datatype passed: {config_col_upper}"
                        ))

                elif datatype in ["numeric", "number"]:
                    bad_numeric_count = (
                        df
                        .filter(
                            non_blank
                            & F.col(actual_col).cast("double").isNull()
                        )
                        .count()
                    )

                    if bad_numeric_count > 0:
                        results.append(build_result(
                            site,
                            feed_name,
                            file_name,
                            "FAIL",
                            f"Numeric datatype failed: {config_col_upper}. Bad row count: {bad_numeric_count}"
                        ))
                    else:
                        results.append(build_result(
                            site,
                            feed_name,
                            file_name,
                            "PASS",
                            f"Numeric datatype passed: {config_col_upper}"
                        ))

                elif datatype == "string":
                    # Strings are already read as strings. Nothing else to validate here.
                    pass

                else:
                    results.append(build_result(
                        site,
                        feed_name,
                        file_name,
                        "WARN",
                        f"No datatype validator implemented for {config_col_upper}: datatype={datatype}"
                    ))

        except Exception as e:
            results.append(build_result(
                site,
                feed_name,
                file_name,
                "FAIL",
                f"Column validation read error: {str(e)[:200]}"
            ))

    return results


def validate_allowed_values(site, landing_path, files, feed_name, cfg, allowed_values_df):
    """
    Validate submitted values against the official NNDC/PCORnet allowed-value file.

    The reference dataframe contains:
      TABLE_NAME
      FIELD_NAME
      VALUESET_ITEM

    Blank/null submitted values are ignored here because required-value
    validation is handled separately.
    """

    spark = SparkSession.getActiveSession()
    results = []
    matched = get_valid_files_for_feed(files, cfg)

    # Official supplemental file uses LAB_RESULT_CM,
    # while the ingestion feed is named LAB_RESULTS_CM.
    valueset_table_name = (
        "LAB_RESULT_CM"
        if feed_name == "LAB_RESULTS_CM"
        else feed_name
    )

    feed_values = (
        allowed_values_df
        .filter(
            F.upper(F.trim(F.col("TABLE_NAME")))
            == valueset_table_name.upper()
        )
    )

    # No allowed-value definitions for this feed.
    if feed_values.limit(1).count() == 0:
        return results

    value_set_fields = [
        row["FIELD_NAME"].upper().strip()
        for row in (
            feed_values
            .select("FIELD_NAME")
            .distinct()
            .collect()
        )
    ]

    for file_name in matched:
        path = landing_path + file_name

        try:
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
                .load(path)
            )

            if feed_name == "TRANSFER":
                df = normalize_transfer_columns(df)

            actual_cols = {
                c.upper().strip(): c
                for c in df.columns
            }

            for field_name in value_set_fields:

                # Column not submitted; header validation handles that.
                if field_name not in actual_cols:
                    continue

                actual_col = actual_cols[field_name]

                allowed_values = [
                    row["VALUESET_ITEM"]
                    for row in (
                        feed_values
                        .filter(
                            F.upper(F.trim(F.col("FIELD_NAME")))
                            == field_name
                        )
                        .select("VALUESET_ITEM")
                        .distinct()
                        .collect()
                    )
                ]

                submitted_value = F.trim(
                    F.col(actual_col).cast("string")
                )

                bad_count = (
                    df
                    .filter(
                        F.col(actual_col).isNotNull()
                        & (submitted_value != "")
                        & ~submitted_value.isin(allowed_values)
                    )
                    .count()
                )

                if bad_count > 0:
                    results.append(build_result(
                        site,
                        feed_name,
                        file_name,
                        "FAIL",
                        f"Allowed value failed: {field_name}. "
                        f"Bad row count: {bad_count}"
                    ))
                else:
                    results.append(build_result(
                        site,
                        feed_name,
                        file_name,
                        "PASS",
                        f"Allowed value passed: {field_name}"
                    ))

        except Exception as e:
            results.append(build_result(
                site,
                feed_name,
                file_name,
                "FAIL",
                f"Allowed value read error: {str(e)[:200]}"
            ))
        
    return results








def validate_site_primary_key_uniqueness(site, landing_path, files, feed_name, cfg):
    """
    Validate that the site primary key is unique within the incoming file.

    Example:
      DEMOGRAPHIC -> PATID must be unique
      ENCOUNTER   -> ENCOUNTERID must be unique
    """

    spark = SparkSession.getActiveSession()
    results = []

    matched = get_valid_files_for_feed(files, cfg)

    site_primary_key = [
        c.upper().strip()
        for c in cfg.get("site_primary_key", [])
    ]

    if not site_primary_key:
        results.append(build_result(
            site,
            feed_name,
            None,
            "WARN",
            "No site_primary_key defined; uniqueness validation skipped."
        ))
        return results

    for file_name in matched:
        path = landing_path + file_name

        try:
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
                .load(path)
            )

            if feed_name == "TRANSFER":
                df = normalize_transfer_columns(df)

            actual_cols = {
                c.upper().strip(): c
                for c in df.columns
            }

            missing_key_cols = [
                c for c in site_primary_key
                if c not in actual_cols
            ]

            if missing_key_cols:
                results.append(build_result(
                    site,
                    feed_name,
                    file_name,
                    "FAIL",
                    f"Cannot validate site primary key uniqueness. Missing key columns: {missing_key_cols}"
                ))
                continue

            actual_key_cols = [
                actual_cols[c]
                for c in site_primary_key
            ]

            duplicate_key_count = (
                df
                .groupBy(*actual_key_cols)
                .count()
                .filter("count > 1")
                .count()
            )

            if duplicate_key_count > 0:
                results.append(build_result(
                    site,
                    feed_name,
                    file_name,
                    "FAIL",
                    f"Duplicate site primary key values found. Key: {site_primary_key}. Duplicate key count: {duplicate_key_count}"
                ))
            else:
                results.append(build_result(
                    site,
                    feed_name,
                    file_name,
                    "PASS",
                    f"Site primary key uniqueness passed. Key: {site_primary_key}"
                ))

        except Exception as e:
            results.append(build_result(
                site,
                feed_name,
                file_name,
                "FAIL",
                f"Site primary key uniqueness validation read error: {str(e)[:200]}"
            ))

    return results





def validate_expected_row_count(site, landing_path, files, feed_name, cfg):
    """
    Validate expected row count if configured.

    Example:
      TRANSFER.expected_row_count = 1

    If expected_row_count is not defined, this validator does nothing.
    """

    spark = SparkSession.getActiveSession()
    results = []

    expected_row_count = cfg.get("expected_row_count")

    if expected_row_count is None:
        return results

    matched = get_valid_files_for_feed(files, cfg)

    for file_name in matched:
        path = landing_path + file_name

        try:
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
                .load(path)
            )

            actual_row_count = df.count()

            if actual_row_count != expected_row_count:
                results.append(build_result(
                    site,
                    feed_name,
                    file_name,
                    "FAIL",
                    f"Expected row count failed. Expected: {expected_row_count}. Actual: {actual_row_count}"
                ))
            else:
                results.append(build_result(
                    site,
                    feed_name,
                    file_name,
                    "PASS",
                    f"Expected row count passed. Row count: {actual_row_count}"
                ))

        except Exception as e:
            results.append(build_result(
                site,
                feed_name,
                file_name,
                "FAIL",
                f"Expected row count validation read error: {str(e)[:200]}"
            ))

    return results