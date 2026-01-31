"""
Weather API routes — current conditions, forecasts.
"""
import os
from flask import Blueprint, request, jsonify
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from api.auth.api_key_manager import validate_api_key, get_tier
from api.rate_limit.throttler import check_rate_limit
from governance.pii_masking.mask_location import mask_for_tier

weather_bp = Blueprint("weather", __name__)

# Mock data for demo; production: read from curated/Redis
MOCK_WEATHER = {
    "London": {"temp_c": 12, "humidity": 75, "conditions": "Clouds", "lat": 51.5074, "lon": -0.1278},
    "New York": {"temp_c": 5, "humidity": 60, "conditions": "Clear", "lat": 40.7128, "lon": -74.0060},
}


@weather_bp.route("/current/<city>")
def current(city):
    api_key = request.headers.get("X-API-Key")
    if not validate_api_key(api_key):
        return jsonify({"error": "Invalid API key"}), 401
    if not check_rate_limit(api_key):
        return jsonify({"error": "Rate limit exceeded"}), 429

    tier = get_tier(api_key)
    data = MOCK_WEATHER.get(city, {"temp_c": 20, "humidity": 70, "conditions": "Unknown", "lat": 0, "lon": 0})
    masked = mask_for_tier(data, tier)
    return jsonify(masked)


@weather_bp.route("/sources")
def sources():
    api_key = request.headers.get("X-API-Key")
    if not validate_api_key(api_key):
        return jsonify({"error": "Invalid API key"}), 401
    return jsonify({"sources": ["openweathermap", "noaa", "iot_sensor"]})
