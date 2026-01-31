"""
Rate limiter — in-memory for demo; Redis in production.
"""
from collections import defaultdict
from datetime import datetime, timedelta
import threading

# key -> [(timestamp, ...), ...]
_requests: dict[str, list[datetime]] = defaultdict(list)
_lock = threading.Lock()
DEFAULT_LIMIT = 60  # per minute


def check_rate_limit(api_key: str, limit: int = DEFAULT_LIMIT) -> bool:
    now = datetime.utcnow()
    cutoff = now - timedelta(minutes=1)
    with _lock:
        _requests[api_key] = [t for t in _requests[api_key] if t > cutoff]
        if len(_requests[api_key]) >= limit:
            return False
        _requests[api_key].append(now)
    return True
