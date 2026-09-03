import re
from pyspark.sql import SparkSession

from nndc.config.feed_config import (
    FILE_DELIMITER,
    FILE_QUOTECHAR,
    FILE_ESCAPECHAR,
    SPARK_FILE_ENCODING,
    FILE_HAS_HEADER,
)

from nndc.engine.result_model import build_result
from nndc.validators.file_validators import get_valid_files_for_feed
from nndc.utils.io_utils import (
    get_required_group_headers,
    normalize_transfer_columns,
)


def validate_headers_2(site, landing_path, files, feed_name, cfg, feed_data):
    spark = SparkSession.getActiveSession()
    results = []

    matched = get_valid_files_for_feed(files, cfg)

    required_headers = [h.upper().strip() for h in cfg.get("required_headers", [])]
    preferred_headers = [h.upper().strip() for h in cfg.get("preferred_headers", [])]
    optional_headers = [h.upper().strip() for h in cfg.get("optional_headers", [])]
    required_header_groups = [
        [h.upper().strip() for h in group]
        for group in cfg.get("required_header_groups", [])
    ]
    required_group_headers = [
        h.upper().strip()
        for h in get_required_group_headers(cfg)
    ]

    accepted_headers = set(required_headers + preferred_headers + optional_headers + required_group_headers)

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

            actual_headers = [c.upper().strip() for c in df.columns]
            actual_header_set = set(actual_headers)

            missing_required = set(required_headers) - actual_header_set
            missing_preferred = set(preferred_headers) - actual_header_set
            unexpected = actual_header_set - accepted_headers

            if missing_required:
                results.append(build_result(
                    site,
                    feed_name,
                    file_name,
                    "FAIL",
                    f"Missing required headers: {sorted(missing_required)}"
                ))

            else:
                results.append(build_result(
                    site,
                    feed_name,
                    file_name,
                    "PASS",
                    "Required headers present."
                ))

            # Validate required header groups.
            # At least one header from each configured group must be present.
            for group in required_header_groups:
                present_group_headers = [
                    header
                    for header in group
                    if header in actual_header_set
                ]
                if not present_group_headers:
                    results.append(build_result(
                        site,
                        feed_name,
                        file_name,
                        "FAIL",
                        f"Missing required header group. At least one of: {group}"
                    ))
                else:
                    results.append(build_result(
                        site,
                        feed_name,
                        file_name,
                        "PASS",
                        f"Required header group satisfied. Present: {present_group_headers}"
                    ))

            if missing_preferred:
                results.append(build_result(
                    site,
                    feed_name,
                    file_name,
                    "WARN",
                    f"Missing preferred headers: {sorted(missing_preferred)}"
                ))

            if unexpected:
                results.append(build_result(
                    site,
                    feed_name,
                    file_name,
                    "FAIL",
                    f"Unexpected headers found: {sorted(unexpected)}"
                ))

        except Exception as e:
            results.append(build_result(
                site,
                feed_name,
                file_name,
                "FAIL",
                f"Header validation read error: {str(e)[:200]}"
            ))

    return results




def validate_headers(site, landing_path, files, feed_name, cfg, feed_data):
    results = []

    # If this feed was not loaded, file-level validation handles that.
    if feed_name not in feed_data:
        return results

    file_name = feed_data[feed_name]["file_name"]
    df = feed_data[feed_name]["df"]

    required_headers = [
        h.upper().strip()
        for h in cfg.get("required_headers", [])
    ]

    preferred_headers = [
        h.upper().strip()
        for h in cfg.get("preferred_headers", [])
    ]

    optional_headers = [
        h.upper().strip()
        for h in cfg.get("optional_headers", [])
    ]

    required_header_groups = [
        [h.upper().strip() for h in group]
        for group in cfg.get("required_header_groups", [])
    ]

    required_group_headers = [
        h.upper().strip()
        for h in get_required_group_headers(cfg)
    ]

    accepted_headers = set(
        required_headers
        + preferred_headers
        + optional_headers
        + required_group_headers
    )

    actual_headers = [
        c.upper().strip()
        for c in df.columns
    ]

    actual_header_set = set(actual_headers)

    missing_required = (
        set(required_headers)
        - actual_header_set
    )

    missing_preferred = (
        set(preferred_headers)
        - actual_header_set
    )

    unexpected = (
        actual_header_set
        - accepted_headers
    )

    # Required headers
    if missing_required:
        results.append(build_result(
            site,
            feed_name,
            file_name,
            "FAIL",
            f"Missing required headers: {sorted(missing_required)}"
        ))
    else:
        results.append(build_result(
            site,
            feed_name,
            file_name,
            "PASS",
            "Required headers present."
        ))

    # Required header groups:
    # at least one header from each configured group must be present.
    for group in required_header_groups:

        present_group_headers = [
            header
            for header in group
            if header in actual_header_set
        ]

        if not present_group_headers:
            results.append(build_result(
                site,
                feed_name,
                file_name,
                "FAIL",
                f"Missing required header group. At least one of: {group}"
            ))
        else:
            results.append(build_result(
                site,
                feed_name,
                file_name,
                "PASS",
                f"Required header group satisfied. Present: {present_group_headers}"
            ))
    
    # Preferred headers
    if missing_preferred:
        results.append(build_result(
            site,
            feed_name,
            file_name,
            "WARN",
            f"Missing preferred headers: {sorted(missing_preferred)}"
        ))

    # Unexpected headers
    if unexpected:
        results.append(build_result(
            site,
            feed_name,
            file_name,
            "FAIL",
            f"Unexpected headers found: {sorted(unexpected)}"
        ))

    return results