import json
import hashlib
from typing import Any, Dict, List, Tuple


def _stable_fallback_id_from_geometry(geometry: Dict[str, Any]) -> str:
    """
    Fallback only: create a deterministic ID from geometry if @id is missing.
    This should not happen for OSM-derived datasets that include properties['@id'].
    """
    geom_str = json.dumps(geometry, sort_keys=True, separators=(",", ":"))
    short = hashlib.sha1(geom_str.encode("utf-8")).hexdigest()[:16]
    return f"geom/{short}"


def load_line_features(geojson_path: str) -> List[Dict[str, Any]]:
    """
    Load LineString/MultiLineString features and ensure each one has:
      - properties['segment_id'] = properties['@id'] (preferred), else a stable fallback.
    """
    with open(geojson_path, "r", encoding="utf-8") as f:
        gj = json.load(f)

    feats = gj.get("features", [])
    out: List[Dict[str, Any]] = []

    for feat in feats:
        geom = feat.get("geometry") or {}
        gtype = geom.get("type")
        if gtype not in ("LineString", "MultiLineString"):
            continue

        props = feat.get("properties") or {}

        # Option A: use the GeoJSON OSM identifier as the segment_id.
        # Example: "@id": "way/882148947"
        sid = props.get("@id")
        if sid and isinstance(sid, str) and sid.strip():
            sid = sid.strip()
        else:
            sid = _stable_fallback_id_from_geometry(geom)

        props["segment_id"] = sid  # ensure downstream always uses segment_id

        out.append({"type": "Feature", "geometry": geom, "properties": props})

    if not out:
        raise RuntimeError(f"No LineString/MultiLineString features found in {geojson_path}")

    return out


def _pick_point_on_coords(coords: List[List[float]], event_index: int) -> Tuple[float, float]:
    if not coords:
        return 0.0, 0.0
    i = event_index % len(coords)
    lon, lat = coords[i]  # GeoJSON is [lon, lat]
    return float(lat), float(lon)


def pick_event_point(feature: Dict[str, Any], event_index: int) -> Tuple[float, float]:
    geom = feature["geometry"]
    gtype = geom.get("type")

    if gtype == "LineString":
        coords = geom.get("coordinates") or []
        return _pick_point_on_coords(coords, event_index)

    lines = geom.get("coordinates") or []
    if not lines:
        return 0.0, 0.0

    line = lines[event_index % len(lines)]
    return _pick_point_on_coords(line, event_index)
