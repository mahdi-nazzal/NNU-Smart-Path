import json
import os
import sys
import time
from datetime import datetime
from dateutil import parser as dtparser

from kafka import KafkaConsumer
from pymongo import MongoClient, UpdateOne


def env(name: str, default: str) -> str:
    return os.environ.get(name, default)


def to_dt(value):
    if value is None:
        return None
    if isinstance(value, datetime):
        return value
    # Spark output typically ISO8601 strings
    return dtparser.isoparse(str(value))


def main() -> int:
    kafka_bootstrap = env("KAFKA_BOOTSTRAP", "localhost:9092")
    topic = env("KAFKA_TOPIC", "congestion.outdoor.1m.v1")
    group_id = env("KAFKA_GROUP_ID", "mongo-writer.outdoor.1m.v1")

    mongo_uri = env("MONGO_URI", "mongodb://root:rootpass@localhost:27018/?authSource=admin")
    mongo_db = env("MONGO_DB", "smartpath")
    mongo_collection = env("MONGO_COLLECTION", "outdoor_congestion_1m")

    print(f"[mongo-writer] kafka={kafka_bootstrap} topic={topic} group={group_id}")
    print(f"[mongo-writer] mongo={mongo_uri} db={mongo_db} coll={mongo_collection}")

    mongo = MongoClient(mongo_uri)
    coll = mongo[mongo_db][mongo_collection]

    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=[kafka_bootstrap],
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        group_id=group_id,
        value_deserializer=lambda v: v.decode("utf-8"),
        key_deserializer=lambda v: v.decode("utf-8") if v else None,
        consumer_timeout_ms=0,  # block
        max_poll_records=500,
    )

    batch_ops: list[UpdateOne] = []
    last_flush = time.time()

    FLUSH_EVERY_N = int(env("FLUSH_EVERY_N", "200"))
    FLUSH_EVERY_SEC = float(env("FLUSH_EVERY_SEC", "2.0"))

    for msg in consumer:
        try:
            payload = json.loads(msg.value)
        except Exception as e:
            print(f"[mongo-writer] bad json: {e} value={msg.value[:200]}", file=sys.stderr)
            continue

        segment_id = payload.get("segment_id") or payload.get("segmentId")
        window_end = payload.get("window_end") or payload.get("windowEnd")
        window_start = payload.get("window_start") or payload.get("windowStart")

        if not segment_id or not window_end:
            print(f"[mongo-writer] missing segment_id/window_end: {payload}", file=sys.stderr)
            continue

        # Deterministic document key: one doc per (segment_id, window_end)
        doc_id = f"{segment_id}|{window_end}"

        doc = {
            "_id": doc_id,
            "segment_id": segment_id,
            "window_start": to_dt(window_start),
            "window_end": to_dt(window_end),
            "event_count": payload.get("event_count"),
            "load_index": payload.get("load_index"),
            "updated_at": to_dt(payload.get("updated_at")) or datetime.utcnow(),
            # Keep the raw payload for debugging/demo
            "raw": payload,
        }

        batch_ops.append(
            UpdateOne({"_id": doc_id}, {"$set": doc}, upsert=True)
        )

        now = time.time()
        if len(batch_ops) >= FLUSH_EVERY_N or (now - last_flush) >= FLUSH_EVERY_SEC:
            try:
                res = coll.bulk_write(batch_ops, ordered=False)
                print(
                    f"[mongo-writer] upserted={res.upserted_count} modified={res.modified_count} matched={res.matched_count}"
                )
            except Exception as e:
                print(f"[mongo-writer] bulk_write error: {e}", file=sys.stderr)
            finally:
                batch_ops.clear()
                last_flush = now

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
