"""
smartpath-api
-------------
FastAPI service to expose Big Data outputs stored in MongoDB.

Key endpoint for UI performance (Flutter):
- GET /v1/outdoor/congestion/latest/map
  Returns a dictionary keyed by segment_id for O(1) lookups when styling map segments.
  This avoids O(n^2) loops (for each segment, scanning the whole list of metrics).
"""

import os
from typing import Optional, Dict, Any, List

from fastapi import FastAPI, Query, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field
from pymongo import MongoClient, DESCENDING
from pymongo.errors import ServerSelectionTimeoutError, PyMongoError


# -----------------------------
# Config
# -----------------------------
APP_NAME = "smartpath-api"
APP_VERSION = "1.1.0"


def env(name: str, default: str) -> str:
    v = os.getenv(name)
    return v if v is not None and v.strip() != "" else default


MONGO_URI = env("MONGO_URI", "mongodb://root:rootpass@localhost:27018/?authSource=admin")
MONGO_DB = env("MONGO_DB", "smartpath")

COL_LATEST = env("MONGO_COL_LATEST", "congestion_outdoor_latest")
COL_EXACT = env("MONGO_COL_EXACT", "exact_agg_outdoor_1m")
COL_CMS = env("MONGO_COL_CMS", "cms_outdoor_1m")

MONGO_TIMEOUT_MS = int(env("MONGO_TIMEOUT_MS", "3000"))

# CORS: open for local demo. Tighten in production.
CORS_ORIGINS = env("CORS_ORIGINS", "*").split(",")


# -----------------------------
# Models (API Contracts)
# -----------------------------
class HealthResponse(BaseModel):
    ok: bool = True
    service: str
    version: str
    db: str
    collections: Dict[str, str]


class CongestionLatestItem(BaseModel):
    segment_id: str = Field(..., description="Stable segment identifier (matches GeoJSON feature properties).")
    window_end: str = Field(..., description="Window end time (ISO-8601 string).")
    event_count: int = Field(..., ge=0)
    load_index: float = Field(..., ge=0.0)
    updated_at: str = Field(..., description="Document update time (ISO-8601 string).")


class CongestionLatestListResponse(BaseModel):
    items: List[CongestionLatestItem]
    count: int


class CongestionLatestMapResponse(BaseModel):
    items: Dict[str, CongestionLatestItem] = Field(
        ...,
        description="Dictionary keyed by segment_id for O(1) client lookups."
    )
    count: int


class ExactHistoryItem(BaseModel):
    window_start: str
    window_end: str
    segment_id: str
    event_count: int
    updated_at: str


class ExactHistoryResponse(BaseModel):
    segment_id: str
    items: List[ExactHistoryItem]
    count: int


class CmsHistoryResponse(BaseModel):
    items: List[Dict[str, Any]]
    count: int


# -----------------------------
# App + Mongo
# -----------------------------
app = FastAPI(title=APP_NAME, version=APP_VERSION)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"] if (len(CORS_ORIGINS) == 1 and CORS_ORIGINS[0].strip() == "*") else [o.strip() for o in CORS_ORIGINS],
    allow_credentials=False,
    allow_methods=["GET", "OPTIONS"],
    allow_headers=["*"],
)

client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=MONGO_TIMEOUT_MS)
db = client[MONGO_DB]

latest_col = db[COL_LATEST]
exact_col = db[COL_EXACT]
cms_col = db[COL_CMS]


@app.on_event("startup")
def _startup() -> None:
    """
    Create helpful indexes (idempotent). This is a “company-grade” step:
    - helps sorting/filtering responsiveness
    - reduces demo hiccups under load
    """
    try:
        client.admin.command("ping")

        # latest collection is usually keyed by _id = segment_id
        latest_col.create_index([("updated_at", DESCENDING)], name="idx_latest_updated_at_desc")
        latest_col.create_index([("segment_id", 1)], name="idx_latest_segment_id")

        # exact history queries are (segment_id, window_end desc)
        exact_col.create_index([("segment_id", 1), ("window_end", DESCENDING)], name="idx_exact_segment_windowend_desc")

        # cms history sorted by window_end
        cms_col.create_index([("window_end", DESCENDING)], name="idx_cms_window_end_desc")

    except (ServerSelectionTimeoutError, PyMongoError) as e:
        # Do not crash app on startup; allow /health to show failure reason by returning 503.
        # However, most demos prefer failing fast — if you want fail-fast, raise the exception.
        print(f"[startup] Mongo not ready: {e}")


@app.get("/", tags=["meta"])
def root() -> Dict[str, Any]:
    return {"service": APP_NAME, "version": APP_VERSION}


@app.get("/health", response_model=HealthResponse, tags=["meta"])
def health() -> HealthResponse:
    try:
        client.admin.command("ping")
    except (ServerSelectionTimeoutError, PyMongoError) as e:
        raise HTTPException(status_code=503, detail=f"MongoDB not reachable: {str(e)}")

    return HealthResponse(
        service=APP_NAME,
        version=APP_VERSION,
        db=MONGO_DB,
        collections={"latest": COL_LATEST, "exact": COL_EXACT, "cms": COL_CMS},
    )


# -----------------------------
# Outdoor Congestion Endpoints
# -----------------------------
@app.get(
    "/v1/outdoor/congestion/latest",
    response_model=CongestionLatestListResponse,
    tags=["outdoor"],
)
def latest_congestion(
    limit: int = Query(500, ge=1, le=5000),
    since: Optional[str] = Query(None, description="ISO-8601 string; compares lexicographically if stored as string."),
    ids: Optional[str] = Query(None, description="Comma-separated segment_ids."),
) -> CongestionLatestListResponse:
    q: Dict[str, Any] = {}

    if since:
        q["updated_at"] = {"$gte": since}

    if ids:
        segs = [s.strip() for s in ids.split(",") if s.strip()]
        if segs:
            q["segment_id"] = {"$in": segs}

    try:
        cur = (
            latest_col.find(q, projection={"_id": 0})
            .sort("updated_at", DESCENDING)
            .limit(limit)
        )
        items = list(cur)
        return CongestionLatestListResponse(items=items, count=len(items))
    except PyMongoError as e:
        raise HTTPException(status_code=500, detail=f"Mongo query failed: {str(e)}")


@app.get(
    "/v1/outdoor/congestion/latest/map",
    response_model=CongestionLatestMapResponse,
    tags=["outdoor"],
)
def latest_congestion_map(
    limit: int = Query(5000, ge=1, le=5000),
    since: Optional[str] = Query(None, description="ISO-8601 string; compares lexicographically if stored as string."),
    ids: Optional[str] = Query(None, description="Comma-separated segment_ids."),
) -> CongestionLatestMapResponse:
    """
    Performance endpoint for clients (Flutter):
    Returns a dict keyed by segment_id:
      segment_id -> payload

    Client styling becomes O(segments) instead of O(segments * metrics).
    """
    q: Dict[str, Any] = {}

    if since:
        q["updated_at"] = {"$gte": since}

    if ids:
        segs = [s.strip() for s in ids.split(",") if s.strip()]
        if segs:
            q["segment_id"] = {"$in": segs}

    try:
        cur = (
            latest_col.find(q, projection={"_id": 0})
            .sort("updated_at", DESCENDING)
            .limit(limit)
        )

        items: Dict[str, Any] = {}
        for doc in cur:
            sid = doc.get("segment_id")
            if sid:
                items[sid] = doc

        return CongestionLatestMapResponse(items=items, count=len(items))
    except PyMongoError as e:
        raise HTTPException(status_code=500, detail=f"Mongo query failed: {str(e)}")


@app.get(
    "/v1/outdoor/congestion/exact/history",
    response_model=ExactHistoryResponse,
    tags=["outdoor"],
)
def exact_history(
    segment_id: str = Query(..., description="segment_id (e.g., way/882481281 or hashed id)"),
    limit: int = Query(120, ge=1, le=5000),
) -> ExactHistoryResponse:
    try:
        cur = (
            exact_col.find({"segment_id": segment_id}, projection={"_id": 0})
            .sort("window_end", DESCENDING)
            .limit(limit)
        )
        items = list(cur)
        return ExactHistoryResponse(segment_id=segment_id, items=items, count=len(items))
    except PyMongoError as e:
        raise HTTPException(status_code=500, detail=f"Mongo query failed: {str(e)}")


@app.get(
    "/v1/outdoor/congestion/cms/history",
    response_model=CmsHistoryResponse,
    tags=["outdoor"],
)
def cms_history(
    limit: int = Query(120, ge=1, le=5000),
) -> CmsHistoryResponse:
    """
    CMS documents are returned "as-is" because CMS schema depends on your aggregator.
    """
    try:
        cur = (
            cms_col.find({}, projection={"_id": 0})
            .sort("window_end", DESCENDING)
            .limit(limit)
        )
        items = list(cur)
        return CmsHistoryResponse(items=items, count=len(items))
    except PyMongoError as e:
        raise HTTPException(status_code=500, detail=f"Mongo query failed: {str(e)}")
