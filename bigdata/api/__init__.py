
from __future__ import annotations

import os
from pathlib import Path
from typing import Any, Dict

from fastapi import FastAPI, Query
from fastapi.middleware.cors import CORSMiddleware
from pymongo import MongoClient

from api.geojson_ref import load_segments_geojson

app = FastAPI(title="SmartPath API", version="0.1.0")

# ----------------------------
# CORS (dev)
# If you use the Nginx gateway (/api proxy) and the dashboard calls same-origin,
# CORS is not required. Keeping it is fine for local dev.
# ----------------------------
app.add_middleware(
    CORSMiddleware,
    allow_origins=[
        "http://localhost:8085",
        "http://127.0.0.1:8085",
        "http://192.168.1.31:8085",
    ],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)

# ----------------------------
# Mongo (Docker-ready via env vars)
# ----------------------------
MONGO_URI = os.getenv(
    "MONGO_URI",
    "mongodb://root:rootpass@smartpath-mongo:27017/?authSource=admin",
)
MONGO_DB = os.getenv("MONGO_DB", "smartpath")

client = MongoClient(MONGO_URI)
db = client[MONGO_DB]

# ----------------------------
# Reference GeoJSON (robust path + env override)
# ----------------------------
API_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = API_DIR.parent

DEFAULT_OUTDOOR_GEOJSON_PATH = (
    PROJECT_ROOT / "data" / "reference" / "outdoor" / "nav_academy_walkways.geojson"
)

OUTDOOR_GEOJSON_PATH = Path(
    os.getenv("OUTDOOR_GEOJSON_PATH", str(DEFAULT_OUTDOOR_GEOJSON_PATH))
).resolve()

segments_gj = load_segments_geojson(str(OUTDOOR_GEOJSON_PATH))

# ----------------------------
# Helpers
# ----------------------------
def color_for_load(load_index: float) -> str:
    if load_index >= 0.80:
        return "#d7191c"  # red
    if load_index >= 0.50:
        return "#fdae61"  # orange
    if load_index >= 0.20:
        return "#ffffbf"  # yellow
    return "#1a9641"  # green


def to_float(x: Any, default: float = 0.0) -> float:
    try:
        return float(x)
    except Exception:
        return default


def to_int(x: Any, default: int = 0) -> int:
    try:
        return int(x)
    except Exception:
        return default


# ----------------------------
# Routes
# ----------------------------
@app.get("/health")
def health():
    return {"status": "ok"}


# Serve segments GeoJSON from the backend to guarantee segment_id matching
@app.get("/v1/outdoor/segments.geojson")
def outdoor_segments_geojson() -> Dict[str, Any]:
    return segments_gj


# Dictionary keyed by segment_id for O(1) join in frontend.
@app.get("/v1/outdoor/congestion/latest/map")
def outdoor_congestion_latest_map(limit: int = Query(5000, ge=1, le=20000)) -> Dict[str, Any]:
    out: Dict[str, Any] = {}

    cursor = (
        db["congestion_outdoor_latest"]
        .find({}, projection={"_id": 1, "event_count": 1, "load_index": 1, "window_end": 1})
        .limit(limit)
    )

    for doc in cursor:
        sid = str(doc.get("_id"))
        load_index = to_float(doc.get("load_index"), 0.0)
        out[sid] = {
            "segment_id": sid,
            "severity": load_index,  # dashboard uses "severity"
            "load_index": load_index,
            "event_count": to_int(doc.get("event_count"), 0),
            "window_end": doc.get("window_end"),
            "color": color_for_load(load_index),
        }

    return out


# GeoJSON endpoint (useful for debugging or alternative mode)
@app.get("/v1/outdoor/congestion/geojson")
def outdoor_congestion_geojson() -> Dict[str, Any]:
    latest = {str(doc["_id"]): doc for doc in db["congestion_outdoor_latest"].find({})}

    out: Dict[str, Any] = {"type": "FeatureCollection", "features": []}

    for feat in segments_gj.get("features", []):
        props = dict(feat.get("properties") or {})
        sid = str(props.get("segment_id", ""))

        doc = latest.get(sid)
        if doc:
            load_index = to_float(doc.get("load_index"), 0.0)
            props["event_count"] = to_int(doc.get("event_count", 0), 0)
            props["load_index"] = load_index
            props["severity"] = load_index
            props["color"] = color_for_load(load_index)
            props["window_end"] = doc.get("window_end")
        else:
            props["event_count"] = 0
            props["load_index"] = 0.0
            props["severity"] = 0.0
            props["color"] = color_for_load(0.0)

        out["features"].append(
            {
                "type": "Feature",
                "geometry": feat.get("geometry"),
                "properties": props,
            }
        )

    return out
