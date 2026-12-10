from datetime import timedelta

from pyspark.sql import functions as F
from pyspark.sql import SparkSession

from nndc.config.feed_config import CATALOG_NAME
from nndc.engine.result_model import build_result


def validate_extract_window_continuity(site, feed_data):
    """
    Validate that the current TRANSFER.EXTRACT_BEGINDT is exactly
    one day after the EXTRACT_ENDDT from the most recently accepted
    TRANSFER row for the same site.

     If there is no previous accepted TRANSFER row, this is treated
    as the site's first upload and the check passes.
    """

    results = []

    # TRANSFER validity itself is handled by existing validators.
    if "TRANSFER" not in feed_data:
        return results

    feed_info = feed_data["TRANSFER"]
    df = feed_info["df"]

    # Missing header is handled by validate_headers().
    if "EXTRACT_BEGINDT" not in df.columns:
        return results
    
    # Wrong TRANSFER row count is handled by validate_expected_row_count().
    rows = (
        df
        .select(
            F.to_date(
                F.col("EXTRACT_BEGINDT"),
                "yyyy-MM-dd"
            ).alias("EXTRACT_BEGINDT")
        )
        .take(2)
    )

    if len(rows) != 1:
        return results
    
    current_begin = rows[0]["EXTRACT_BEGINDT"]

    # Blank/invalid date is handled by existing content validation.
    if current_begin is None:
        return results

    spark = SparkSession.getActiveSession()

    site_schema_name = site.strip().lower()

    transfer_table = (
        f"`{CATALOG_NAME}`."
        f"`{site_schema_name}`."
        f"`transfer`"
    )

    previous_rows = (
        spark.table(transfer_table)
        .orderBy(F.col("_ingested_at").desc())
        .select("EXTRACT_ENDDT")
        .limit(1)
        .collect()
    )

    # First accepted upload for this site.
    if not previous_rows:
        results.append(
            build_result(
                site,
                "TRANSFER",
                feed_info["file_name"],
                "PASS",
                "No previous accepted TRANSFER found; "
                "extract-window continuity not applicable."
            )
        )
        return results

    previous_end = previous_rows[0]["EXTRACT_ENDDT"]

    # A committed TRANSFER should not have this null, but don't let
    # historical corruption crash the current validation run.
    if previous_end is None:
        return results

    expected_begin = previous_end + timedelta(days=1)

    if current_begin == expected_begin:
        results.append(
            build_result(
                site,
                "TRANSFER",
                feed_info["file_name"],
                "PASS",
                f"EXTRACT_BEGINDT {current_begin} is exactly one day "
                f"after previous EXTRACT_ENDDT {previous_end}."
            )
        )
    else:
        results.append(
            build_result(
                site,
                "TRANSFER",
                feed_info["file_name"],
                "FAIL",
                f"EXTRACT_BEGINDT is {current_begin}; expected "
                f"{expected_begin}, one day after previous "
                f"EXTRACT_ENDDT {previous_end}."
            )
        )

    return results