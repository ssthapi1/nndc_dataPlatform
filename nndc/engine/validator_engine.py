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
    validate_site_primary_key_uniqueness
)

def run_validations(site, landing_path, files, feed_config, allowed_values_df):
    results = []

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
            validate_headers(site, landing_path, files, feed_name, cfg)
        )

        results.extend(
            validate_required_values(site, landing_path, files, feed_name, cfg)
        )

        results.extend(
            validate_column_datatypes_and_lengths(site, landing_path, files, feed_name, cfg)
        )

        results.extend(
            validate_allowed_values(site, landing_path, files, feed_name, cfg, allowed_values_df)
        )

        results.extend(
            validate_site_primary_key_uniqueness(site, landing_path, files, feed_name, cfg)
        )

    return results