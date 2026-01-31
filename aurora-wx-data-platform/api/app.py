"""
AURORA-WX REST API — tiered access, rate limiting.
Run from project root: python -m api.app
"""
import os
import sys
from pathlib import Path

# Ensure project root on path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
os.chdir(Path(__file__).resolve().parent.parent)

from flask import Flask
from flask_cors import CORS
from dotenv import load_dotenv

load_dotenv()

app = Flask(__name__)
app.config["SECRET_KEY"] = os.getenv("API_SECRET_KEY", "dev-secret")
CORS(app)

from api.routes.weather import weather_bp
from api.routes.alerts import alerts_bp
from api.routes.analytics import analytics_bp

app.register_blueprint(weather_bp, url_prefix="/api/v1/weather")
app.register_blueprint(alerts_bp, url_prefix="/api/v1/alerts")
app.register_blueprint(analytics_bp, url_prefix="/api/v1/analytics")


@app.route("/health")
def health():
    return {"status": "ok", "service": "aurora-wx-api"}


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.getenv("PORT", 5000)), debug=True)
