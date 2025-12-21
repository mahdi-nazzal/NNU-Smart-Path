import json
import hashlib

def segment_id_for_feature(feature: dict) -> str:
    props = feature.get("properties") or {}
    if "segment_id" in props:
        return str(props["segment_id"])

    geom = feature.get("geometry") or {}
    geom_str = json.dumps(geom, sort_keys=True, separators=(",", ":"))
    return hashlib.sha1(geom_str.encode("utf-8")).hexdigest()[:16]

def load_segments_geojson(path: str) -> dict:
    with open(path, "r", encoding="utf-8") as f:
        gj = json.load(f)

    for feat in gj.get("features", []):
        sid = segment_id_for_feature(feat)
        feat.setdefault("properties", {})
        feat["properties"]["segment_id"] = sid

    return gj
