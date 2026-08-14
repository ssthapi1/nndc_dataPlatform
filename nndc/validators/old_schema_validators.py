"""
File:       RIT1117-NNDC-Prod-DBW/Workspace/User/ssthapi1/nndc/validators/validate_headers.py

Purpose:    Validates incoming NNDC site feed files by checking that each CSV
            contains the expected header schema prior to downstream parsing,
            validation, and loading.

Scope:      - Identifies files matching the configured filename pattern
            - Reads header-only using Spark (no full data scan)
            - Compares observed vs. expected headers (missing/extra)
            - Emits standardized PASS/FAIL results via NNDC result model

Context:    Part of the NNDC national Parse–Validate–Load consolidation layer
            implemented in Databricks to enforce schema consistency and data
            quality before data are admitted into the unified national dataset.

Author:     Sazal Sthapit (ssthapi1@jh.edu)
Created:    2025-12-18
Updated:    2026-01-05

Notes:      - Uses Spark CSV reader with header=True and inferSchema=False
              to avoid unnecessary compute and prevent type inference drift.
            - Designed to run across multiple NNDC member-site feeds using
              configuration-driven expected header definitions.
"""

import re
from nndc.engine.result_model import build_result
from pyspark.sql import SparkSession

def validate_headers(site, landing_path, files, cfg):
    spark = SparkSession.getActiveSession()

    feed = cfg["feed"]
    pattern = cfg["pattern"]
    expected_headers = [h.lower() for h in cfg["expected_headers"]]

    results = []

    matched = [f for f in files if re.match(pattern, f)]

    for f in matched:
        try:
            path = landing_path + f

            # Read ONLY Header using Spark
            df = (spark.read
                        .format("csv")
                        .option("header", True)
                        .option("inferSchema", False)
                        .load(path))

            headers = [c.lower().strip() for c in df.columns]

            missing = set(expected_headers) - set(headers)
            extra   = set(headers) - set(expected_headers)

            if missing or extra:
                results.append(build_result(
                    site, feed, f,
                    "FAIL",
                    f"Header mismatch: missing={missing}, extra={extra}"
                ))
            else:
                results.append(build_result(
                    site, feed, f,
                    "PASS",
                    ""
                ))

        except Exception as e:
            results.append(build_result(
                site, feed, f,
                "FAIL",
                f"Read error: {str(e)[:150]}"
            ))

    return results

