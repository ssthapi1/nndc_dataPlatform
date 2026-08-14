import re
import csv
from nndc.engine.result_model import build_result

# import file format config
from nndc.config.feed_config import (
    FILE_DELIMITER,
    FILE_QUOTECHAR,
    FILE_ESCAPECHAR,
    PYTHON_FILE_ENCODING,
)


def build_valid_filename_regex(base_filename):
    """
    Valid filename convention:
    <BASE_FILENAME>_YYYYMMDD_HHMM.csv

    Example:
    DEMOGRAPHIC_20260515_1430.csv
    """
    return rf"^{re.escape(base_filename)}_\d{{8}}_\d{{4}}\.csv$"


def get_valid_files_for_feed(files, cfg):
    base_filename = cfg["base_filename"]
    pattern = build_valid_filename_regex(base_filename)

    return [
        f for f in files
        if re.match(pattern, f, re.IGNORECASE)
    ]


def validate_expected_file_present(site, files, feed_name, cfg):
    results = []

    matched = get_valid_files_for_feed(files, cfg)
    required_in_batch = cfg.get("required_in_batch", False)

    if len(matched) == 0:

        if required_in_batch:
            results.append(build_result(
                site,
                feed_name,
                None,
                "FAIL",
                f"Missing required batch file for {feed_name}. "
                f"Expected pattern: {cfg['base_filename']}_YYYYMMDD_HHMM.csv"
            ))
        else:
            results.append(build_result(
                site,
                feed_name,
                None,
                "PASS",
                f"Optional batch file not submitted for {feed_name}."
            ))

    elif len(matched) > 1:
        results.append(build_result(
            site,
            feed_name,
            ", ".join(matched),
            "FAIL",
            f"Multiple files found for {feed_name}. Expected at most one file per feed per batch."
        ))

    else:
        results.append(build_result(
            site,
            feed_name,
            matched[0],
            "PASS",
            f"Valid batch file found: {matched[0]}"
        ))

    return results


def validate_no_unexpected_files(site, files, feed_config):
    results = []

    valid_files = set()

    for _, cfg in feed_config.items():
        valid_files.update(get_valid_files_for_feed(files, cfg))

    unexpected_files = [
        f for f in files
        if f not in valid_files
    ]

    if unexpected_files:
        for f in unexpected_files:
            results.append(build_result(
                site,
                "BATCH",
                f,
                "FAIL",
                f"Unexpected file found in landing folder: {f}"
            ))
    else:
        results.append(build_result(
            site,
            "BATCH",
            None,
            "PASS",
            "No unexpected files found."
        ))

    return results


def validate_csv_structure(site, landing_path, files, feed_name, cfg):
    """
    Basic CSV structure validation:
    - file is readable
    - file is not empty
    - header row exists
    - each data row has same number of columns as header

    This is intentionally simple and readable.
    """
    results = []
    matched = get_valid_files_for_feed(files, cfg)

    for file_name in matched:
        path = landing_path + file_name

        try:
            with open(path, mode="r", encoding=PYTHON_FILE_ENCODING, newline="") as f:
                reader = csv.reader(
                    f,
                    delimiter=FILE_DELIMITER,
                    quotechar=FILE_QUOTECHAR,
                    escapechar=FILE_ESCAPECHAR
                )

                try:
                    header = next(reader)
                except StopIteration:
                    results.append(build_result(
                        site,
                        feed_name,
                        file_name,
                        "FAIL",
                        "CSV structure failed: file is empty."
                    ))
                    continue

                expected_col_count = len(header)

                if expected_col_count == 0:
                    results.append(build_result(
                        site,
                        feed_name,
                        file_name,
                        "FAIL",
                        "CSV structure failed: header row has zero columns."
                    ))
                    continue

                bad_rows = []
                row_count = 0

                for row_number, row in enumerate(reader, start=2):
                    row_count += 1

                    if len(row) != expected_col_count:
                        bad_rows.append(
                            f"row {row_number}: expected {expected_col_count}, found {len(row)}"
                        )

                    if len(bad_rows) >= 10:
                        break

                if bad_rows:
                    results.append(build_result(
                        site,
                        feed_name,
                        file_name,
                        "FAIL",
                        "CSV structure failed: inconsistent column counts. "
                        + " | ".join(bad_rows)
                    ))

                elif row_count == 0:
                    results.append(build_result(
                        site,
                        feed_name,
                        file_name,
                        "FAIL",
                        "CSV structure failed: file has header but no data rows."
                    ))

                else:
                    results.append(build_result(
                        site,
                        feed_name,
                        file_name,
                        "PASS",
                        f"CSV structure passed. Data rows checked: {row_count}."
                    ))

        except Exception as e:
            results.append(build_result(
                site,
                feed_name,
                file_name,
                "FAIL",
                f"CSV structure read error: {str(e)[:200]}"
            ))

    return results