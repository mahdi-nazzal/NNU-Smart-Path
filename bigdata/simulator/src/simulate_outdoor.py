import argparse
import os
import sys
import time
import uuid
import random
from datetime import datetime, timedelta, timezone


_THIS_DIR = os.path.dirname(os.path.abspath(__file__))
if _THIS_DIR not in sys.path:
    sys.path.insert(0, _THIS_DIR)

from geojson_loader import load_line_features, pick_event_point
from kafka_producer import JsonKafkaProducer


def _iso_utc(dt: datetime) -> str:
    """Return ISO-8601 string in UTC (Z-normalized format)."""
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def main() -> int:
    p = argparse.ArgumentParser(description="Outdoor mobility event simulator (GeoJSON -> Kafka).")
    p.add_argument("--bootstrap", required=True, help="Kafka bootstrap, e.g. localhost:9092")
    p.add_argument("--topic", required=True, help="Kafka topic, e.g. mobility.outdoor.raw.v1")
    p.add_argument("--geojson", required=True, help="Path to outdoor walkways GeoJSON")
    p.add_argument("--eps", type=int, default=20000, help="Events per second")
    p.add_argument("--devices", type=int, default=5000, help="Number of distinct device IDs")
    p.add_argument("--late-rate", type=float, default=0.03, help="Fraction of events that are late/out-of-order")
    p.add_argument("--late-max-sec", type=int, default=120, help="Max lateness in seconds")
    p.add_argument("--seed", type=int, default=42, help="Random seed")
    p.add_argument("--chunk-ms", type=int, default=100, help="Send bursts every N milliseconds")
    p.add_argument("--debug-every", type=int, default=0, help="Print one sample event every N events (0 disables)")

    # NEW: hotspot controls
    p.add_argument("--hotspot-rate", type=float, default=0.55,
                   help="Probability an event targets a hotspot segment (0..1).")
    p.add_argument("--hotspot-k", type=int, default=20,
                   help="How many hotspot segments to bias toward (<= number of segments).")
    p.add_argument("--hotspot-rotate-sec", type=int, default=30,
                   help="Rotate hotspot set every N seconds (0 disables rotation).")

    args = p.parse_args()

    random.seed(args.seed)

    segments = load_line_features(args.geojson)
    if not segments:
        raise RuntimeError("No segments loaded from GeoJSON.")

    producer = JsonKafkaProducer(args.bootstrap)
    device_ids = [f"dev-{i:05d}" for i in range(args.devices)]

    chunk_interval = args.chunk_ms / 1000.0
    per_chunk = max(1, int(args.eps * chunk_interval))

    # ---- hotspot selection setup ----
    seg_count = len(segments)
    hotspot_k = max(0, min(args.hotspot_k, seg_count))

    def _new_hotspots():
        if hotspot_k <= 0:
            return []
        return random.sample(range(seg_count), k=hotspot_k)

    hotspot_idxs = _new_hotspots()
    next_rotate_ts = time.time() + args.hotspot_rotate_sec if args.hotspot_rotate_sec > 0 else None

    def pick_feature(event_index: int):
        nonlocal hotspot_idxs, next_rotate_ts

        if args.hotspot_rotate_sec > 0 and next_rotate_ts is not None:
            now_ts = time.time()
            if now_ts >= next_rotate_ts:
                hotspot_idxs = _new_hotspots()
                next_rotate_ts = now_ts + args.hotspot_rotate_sec
                print(f"[Simulator] rotated hotspots: k={hotspot_k} rate={args.hotspot_rate}")

        # Bias a portion of traffic to hotspots
        if hotspot_idxs and random.random() < args.hotspot_rate:
            return segments[random.choice(hotspot_idxs)]

        # Otherwise keep baseline coverage
        return segments[event_index % seg_count]

    print(f"[Simulator] geojson={args.geojson}")
    print(f"[Simulator] segments={len(segments)} eps={args.eps} chunk_ms={args.chunk_ms} per_chunk={per_chunk}")
    print(f"[Simulator] topic={args.topic} bootstrap={args.bootstrap}")
    print(f"[Simulator] hotspots: rate={args.hotspot_rate} k={hotspot_k} rotate_sec={args.hotspot_rotate_sec}")
    print("[Simulator] Ctrl+C to stop.")

    event_index = 0

    try:
        while True:
            t0 = time.perf_counter()
            now = datetime.now(timezone.utc)

            for _ in range(per_chunk):
                feat = pick_feature(event_index)
                props = feat.get("properties") or {}

                segment_id = props.get("segment_id")
                if not segment_id:
                    raise RuntimeError("Missing properties['segment_id'] on a feature.")

                device_id = device_ids[event_index % len(device_ids)]
                lat, lon = pick_event_point(feat, event_index)

                if random.random() < args.late_rate:
                    late_sec = random.randint(1, args.late_max_sec)
                    event_time = now - timedelta(seconds=late_sec)
                else:
                    event_time = now

                payload = {
                    "event_id": str(uuid.uuid4()),
                    "device_id": device_id,
                    "user_id": None,
                    "event_time": _iso_utc(event_time),
                    "ingest_time": _iso_utc(datetime.now(timezone.utc)),
                    "segment_id": str(segment_id),
                    "lat": float(lat),
                    "lon": float(lon),
                    "speed_mps": None,
                    "heading_deg": None,
                    "accuracy_m": None,
                    "source": "sim",
                }

                producer.send(args.topic, payload, key=str(segment_id))

                event_index += 1
                if args.debug_every and (event_index % args.debug_every == 0):
                    print(f"[Simulator] sample event: seg={segment_id} lat={lat:.6f} lon={lon:.6f} t={payload['event_time']}")

            producer.flush()

            elapsed = time.perf_counter() - t0
            sleep_for = chunk_interval - elapsed
            if sleep_for > 0:
                time.sleep(sleep_for)

    except KeyboardInterrupt:
        print("\n[Simulator] stopping...")
    finally:
        producer.close()

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
