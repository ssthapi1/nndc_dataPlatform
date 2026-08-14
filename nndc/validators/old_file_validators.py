import re
from nndc.engine.result_model import build_result

def validate_file_presence(site, files, cfg):
    feed = cfg["feed"]
    pattern = cfg["pattern"]
    results = []

    matched = [f for f in files if re.match(pattern, f)]

    if not matched:
        results.append(build_result(
            site, feed, None, "FAIL", "Missing expected file"
        ))
    else:
        for f in matched:
            results.append(build_result(
                site, feed, f, "PASS", ""
            ))

    return results
