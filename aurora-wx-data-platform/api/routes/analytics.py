"""
Analytics API — climate trends, aggregations.
"""
from flask import Blueprint, request, jsonify
from api.auth.api_key_manager import validate_api_key
from api.rate_limit.throttler import check_rate_limit

analytics_bp = Blueprint("analytics", __name__)

# Mock analytics
MOCK_TRENDS = {
    "avg_temp_7d": 18.5,
    "avg_temp_30d": 17.2,
    "trend": "warming",
}


@analytics_bp.route("/trends")
def trends():
    api_key = request.headers.get("X-API-Key")
    if not validate_api_key(api_key):
        return jsonify({"error": "Invalid API key"}), 401
    if not check_rate_limit(api_key):
        return jsonify({"error": "Rate limit exceeded"}), 429
    region = request.args.get("region", "global")
    return jsonify({"region": region, "metrics": MOCK_TRENDS})


@analytics_bp.route("/summary")
def summary():
    api_key = request.headers.get("X-API-Key")
    if not validate_api_key(api_key):
        return jsonify({"error": "Invalid API key"}), 401
    return jsonify({"cities": 150, "sensors": 5000, "events_today": 1200000})
