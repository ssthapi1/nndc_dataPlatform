from nndc.validators.file_validators import validate_file_presence
from nndc.validators.schema_validators import validate_headers

def run_validations(site, landing_path, files, feed_config):
    results = []

    for cfg in feed_config:
        # File-level
        results.extend(validate_file_presence(site, files, cfg))

        # Schema / header-level
        results.extend(validate_headers(site, landing_path, files, cfg))

    return results
