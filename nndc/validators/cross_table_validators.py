from pyspark.sql import functions as F

from nndc.engine.result_model import build_result


def validate_feed_patids_exist_in_demographic(site, feed_data):
    """
    Validate that every PATID appearing in a submitted feed
    also exists in DEMOGRAPHIC.
    """

    results = []

    if "DEMOGRAPHIC" not in feed_data:
        return results

    demographic_patids = (
        feed_data["DEMOGRAPHIC"]["df"]
        .select(
            F.trim(F.col("PATID").cast("string")).alias("PATID")
        )
        .filter(
            F.col("PATID").isNotNull()
            & (F.col("PATID") != "")
        )
        .distinct()
    )

    for feed_name, feed_info in feed_data.items():

        if feed_name == "DEMOGRAPHIC":
            continue

        df = feed_info["df"]

        if "PATID" not in df.columns:
            continue

        feed_patids = (
            df
            .select(
                F.trim(F.col("PATID").cast("string")).alias("PATID")
            )
            .filter(
                F.col("PATID").isNotNull()
                & (F.col("PATID") != "")
            )
            .distinct()
        )

        missing_count = (
            feed_patids
            .join(
                demographic_patids,
                on="PATID",
                how="left_anti"
            )
            .count()
        )

        if missing_count > 0:
            results.append(build_result(
                site,
                feed_name,
                feed_info["file_name"],
                "FAIL",
                f"{missing_count} PATID(s) not found in DEMOGRAPHIC."
            ))
        else:
            results.append(build_result(
                site,
                feed_name,
                feed_info["file_name"],
                "PASS",
                "All PATIDs found in DEMOGRAPHIC."
            ))

    return results






def validate_demographic_patids_present_in_encounter_and_diagnosis(
    site,
    feed_data
):
    """
    Validate that every DEMOGRAPHIC PATID appears in both
    ENCOUNTER and DIAGNOSIS.
    """

    results = []

    if "DEMOGRAPHIC" not in feed_data:
        return results
    
    demographic_patids = (
        feed_data["DEMOGRAPHIC"]["df"]
        .select(
            F.trim(F.col("PATID").cast("string")).alias("PATID")
        )
        .filter(
            F.col("PATID").isNotNull()
            & (F.col("PATID") != "")
        )
        .distinct()
    )

    for feed_name in ["ENCOUNTER", "DIAGNOSIS"]:
        if feed_name not in feed_data:
            continue

        feed_info = feed_data[feed_name]

        feed_patids = (
            feed_info["df"]
            .select(
                F.trim(F.col("PATID").cast("string")).alias("PATID")
            )
            .filter(
                F.col("PATID").isNotNull()
                & (F.col("PATID") != "")
            )
            .distinct()
        )

        missing_count = (
            demographic_patids
            .join(
                feed_patids,
                on="PATID",
                how="left_anti"
            )
            .count()
        )

        if missing_count > 0:
            results.append(build_result(
                site,
                feed_name,
                feed_info["file_name"],
                "FAIL",
                f"{missing_count} DEMOGRAPHIC PATID(s) not found in {feed_name}."
            ))
        else:
            results.append(build_result(
                site,
                feed_name,
                feed_info["file_name"],
                "PASS",
                f"All DEMOGRAPHIC PATIDs found in {feed_name}."
            ))

    return results








def validate_feed_encounterids_exist_in_encounter(site, feed_data):
    results = []

    if "ENCOUNTER" not in feed_data:
        return results

    encounter_ids = (
        feed_data["ENCOUNTER"]["df"]
        .select(
            F.trim(F.col("ENCOUNTERID").cast("string")).alias("ENCOUNTERID")
        )
        .filter(
            F.col("ENCOUNTERID").isNotNull()
            & (F.col("ENCOUNTERID") != "")
        )
        .distinct()
    )

    for feed_name, feed_info in feed_data.items():

        if feed_name == "ENCOUNTER":
            continue

        df = feed_info["df"]

        if "ENCOUNTERID" not in df.columns:
            continue

        feed_encounter_ids = (
            df
            .select(
                F.trim(F.col("ENCOUNTERID").cast("string")).alias("ENCOUNTERID")
            )
            .filter(
                F.col("ENCOUNTERID").isNotNull()
                & (F.col("ENCOUNTERID") != "")
            )
            .distinct()
        )

        missing_count = (
            feed_encounter_ids
            .join(
                encounter_ids,
                on="ENCOUNTERID",
                how="left_anti"
            )
            .count()
        )
        if missing_count > 0:
            results.append(build_result(
                site,
                feed_name,
                feed_info["file_name"],
                "FAIL",
                f"{missing_count} ENCOUNTERID(s) not found in ENCOUNTER."
            ))
        else:
            results.append(build_result(
                site,
                feed_name,
                feed_info["file_name"],
                "PASS",
                "All ENCOUNTERIDs found in ENCOUNTER."
            ))

    return results






def validate_feed_patid_matches_encounter_patid(site, feed_data):
    results = []

    if "ENCOUNTER" not in feed_data:
        return results

    encounter_df = (
        feed_data["ENCOUNTER"]["df"]
        .select(
            F.trim(F.col("ENCOUNTERID").cast("string")).alias("ENCOUNTERID"),
            F.trim(F.col("PATID").cast("string")).alias("ENCOUNTER_PATID")
        )
        .filter(
            F.col("ENCOUNTERID").isNotNull()
            & (F.col("ENCOUNTERID") != "")
        )
        .distinct()
    )

    for feed_name, feed_info in feed_data.items():

        if feed_name == "ENCOUNTER":
            continue

        df = feed_info["df"]

        if "ENCOUNTERID" not in df.columns or "PATID" not in df.columns:
            continue

        feed_pairs = (
            df
            .select(
                F.trim(F.col("ENCOUNTERID").cast("string")).alias("ENCOUNTERID"),
                F.trim(F.col("PATID").cast("string")).alias("PATID")
            )
            .filter(
                F.col("ENCOUNTERID").isNotNull()
                & (F.col("ENCOUNTERID") != "")
                & F.col("PATID").isNotNull()
                & (F.col("PATID") != "")
            )
        )

        mismatch_count = (
            feed_pairs
            .join(
                encounter_df,
                on="ENCOUNTERID",
                how="inner"
            )
            .filter(
                F.col("PATID") != F.col("ENCOUNTER_PATID")
            )
            .count()
        )

        if mismatch_count > 0:
            results.append(build_result(
                site,
                feed_name,
                feed_info["file_name"],
                "FAIL",
                f"{mismatch_count} row(s) have PATID inconsistent with ENCOUNTER."
            ))
        else:
            results.append(build_result(
                site,
                feed_name,
                feed_info["file_name"],
                "PASS",
                "PATID matches ENCOUNTER PATID."
            ))

    return results













































