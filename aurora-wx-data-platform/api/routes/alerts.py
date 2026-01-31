"""
Alerts API — heatwave, storm, rainfall alerts.
"""
from flask import Blueprint, request, jsonify
from api.auth.api_key_manager import validate_api_key
from api.rate_limit.throttler import check_rate_limit

alerts_bp = Blueprint("alerts", __name__)

# Mock active alerts
MOCK_ALERTS = [
    {"type": "heatwave", "region": "Asia_Pacific", "severity": "high", "expires": "2025-02-01T12:00:00Z"},
    {"type": "storm", "region": "Americas", "severity": "medium", "expires": "2025-01-31T18:00:00Z"},
]


@alerts_bp.route("/active")
def active():
    api_key = request.headers.get("X-API-Key")
    if not validate_api_key(api_key):
        return jsonify({"error": "Invalid API key"}), 401
    if not check_rate_limit(api_key):
        return jsonify({"error": "Rate limit exceeded"}), 429
    return jsonify({"alerts": MOCK_ALERTS})


@alerts_bp.route("/subscribe", methods=["POST"])
def subscribe():
    return jsonify({"status": "Subscription endpoint (webhook/email)"})
