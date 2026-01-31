"""
API key manager — validate keys, map to tier (free/pro/enterprise).
Production: use Secrets Manager, DB, or Auth0.
"""
import os
from dotenv import load_dotenv

load_dotenv()

# Mock keys; production: DB/Secrets Manager
MOCK_KEYS = {
    "ak-free-demo": "free",
    "ak-pro-demo": "pro",
    "ak-enterprise-demo": "enterprise",
}


def validate_api_key(key: str | None) -> bool:
    if not key:
        return False
    return key in MOCK_KEYS or key == os.getenv("ADMIN_API_KEY")


def get_tier(key: str | None) -> str:
    if not key:
        return "free"
    return MOCK_KEYS.get(key, "free")
