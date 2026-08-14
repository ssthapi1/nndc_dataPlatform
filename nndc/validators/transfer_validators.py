from pyspark.sql import SparkSession

from nndc.engine.result_model import build_result
from nndc.validators.file_validators import get_valid_files_for_feed


def validate_transfer_row_count(site, landing_path, files, feed_name, cfg):
    """
    TRANSFER-specific validation.

    Rule:
      TRANSFER must contain exactly one row.
    """

    if feed_name != "TRANSFER":
        return []

    spark = SparkSession.getActiveSession()
    results = []

    expected_row_count = cfg.get("expected_row_count", 1)
    matched = get_valid_files_for_feed(files, cfg)

    for file_name in matched:
        path = landing_path + file_name

        try:
            df = (
                spark.read
                .format("csv")
                .option("header", True)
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
                    f"TRANSFER row count failed. Expected: {expected_row_count}. Actual: {actual_row_count}"
                ))
            else:
                results.append(build_result(
                    site,
                    feed_name,
                    file_name,
                    "PASS",
                    f"TRANSFER row count passed. Row count: {actual_row_count}"
                ))

        except Exception as e:
            results.append(build_result(
                site,
                feed_name,
                file_name,
                "FAIL",
                f"TRANSFER row count validation read error: {str(e)[:200]}"
            ))

    return results