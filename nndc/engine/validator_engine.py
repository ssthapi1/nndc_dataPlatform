from nndc.validators.file_validators import (
    validate_expected_file_present,
    validate_no_unexpected_files,
    validate_csv_structure
)

from nndc.validators.schema_validators import validate_headers

from nndc.validators.content_validators import (
    validate_required_values,
    validate_column_datatypes_and_lengths,
    validate_allowed_values,
    validate_site_primary_key_uniqueness,
    validate_expected_row_count
)

from nndc.validators.cross_table_validators import (
    validate_feed_patids_exist_in_demographic,
    validate_demographic_patids_present_in_encounter_and_diagnosis,
    validate_feed_encounterids_exist_in_encounter,
    validate_feed_patid_matches_encounter_patid
)

from nndc.validators.transfer_history_validators import (
    validate_extract_window_continuity
)

from pyspark.sql import SparkSession
from nndc.utils.io_utils import load_feed_dataframes



def run_validations(site, landing_path, files, feed_config, allowed_values_df):
    results = []

    spark = SparkSession.getActiveSession()

    feed_data = load_feed_dataframes(
        spark,
        landing_path,
        files,
        feed_config
    ) 

    # Batch-level file check
    results.extend(validate_no_unexpected_files(site, files, feed_config))

    # Feed-level checks
    for feed_name, cfg in feed_config.items():

        results.extend(
            validate_expected_file_present(site, files, feed_name, cfg)
        )

        results.extend(
            validate_csv_structure(site, landing_path, files, feed_name, cfg)
        )

        results.extend(
            validate_headers(site, landing_path, files, feed_name, cfg, feed_data)
        )

        results.extend(
            validate_required_values(site, landing_path, files, feed_name, cfg, feed_data)
        )

        results.extend(
            validate_column_datatypes_and_lengths(site, landing_path, files, feed_name, cfg, feed_data)
        )

        results.extend(
            validate_allowed_values(site, landing_path, files, feed_name, cfg, allowed_values_df, feed_data)
        )

        results.extend(
            validate_site_primary_key_uniqueness(site, landing_path, files, feed_name, cfg, feed_data)
        )

        results.extend(
            validate_expected_row_count(site, landing_path, files, feed_name, cfg, feed_data)
        )

    # Batch-level cross-table checks
    results.extend(validate_feed_patids_exist_in_demographic(site, feed_data))

    results.extend(validate_demographic_patids_present_in_encounter_and_diagnosis(site,feed_data))

    results.extend(validate_feed_encounterids_exist_in_encounter(site,feed_data))

    results.extend(validate_feed_patid_matches_encounter_patid(site,feed_data))

    # Historical checks against previously accepted site data
    results.extend(
        validate_extract_window_continuity(site, feed_data)
    )
        
    return results
