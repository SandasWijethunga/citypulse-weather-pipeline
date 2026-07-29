"""
Open-Meteo client for CityPulse.

Fixed set of cities, per the assignment spec - do not change these.
"""
from datetime import datetime, timezone

import requests

CITIES = {
    "Colombo":  (6.9271, 79.8612),
    "London":   (51.5072, -0.1276),
    "New York": (40.7128, -74.0060),
    "Tokyo":    (35.6895, 139.6917),
    "Sydney":   (-33.8688, 151.2093),
}

BASE_URL = "https://api.open-meteo.com/v1/forecast"
CURRENT_FIELDS = "temperature_2m,relative_humidity_2m,precipitation,weather_code,wind_speed_10m"


def get_weather(city: str, timeout: int = 10) -> dict:
    """
    Call the Open-Meteo endpoint for a single city and return a flat dict
    combining the API's "current" object with city identity and a
    fetch timestamp. Raises requests.HTTPError on non-2xx responses so
    the Airflow task fails loudly (and retries) instead of silently
    producing bad data.
    """
    if city not in CITIES:
        raise ValueError(f"Unknown city '{city}'. Must be one of {list(CITIES)}")

    lat, lon = CITIES[city]
    params = {
        "latitude": lat,
        "longitude": lon,
        "current": CURRENT_FIELDS,
        "timezone": "auto",
    }

    response = requests.get(BASE_URL, params=params, timeout=timeout)
    response.raise_for_status()
    payload = response.json()
    current = payload["current"]

    return {
        "city": city,
        "latitude": lat,
        "longitude": lon,
        "time": current["time"],  # ISO timestamp reported by the API, this city's local time
        "temperature_2m": current.get("temperature_2m"),
        "relative_humidity_2m": current.get("relative_humidity_2m"),
        "precipitation": current.get("precipitation"),
        "weather_code": current.get("weather_code"),
        "wind_speed_10m": current.get("wind_speed_10m"),
        "fetched_at": datetime.now(timezone.utc).isoformat(),
    }


def get_weather_all_cities() -> list[dict]:
    """Fetch current weather for every fixed city. One HTTP call per city."""
    return [get_weather(city) for city in CITIES]
