from datetime import datetime

def build_result(site, feed, file_name, status, reason):
    return {
        "site": site,
        "feed": feed,
        "file_name": file_name,
        "status": status,
        "reason": reason,
        "checked_at": datetime.now()
    }
