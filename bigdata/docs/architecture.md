# NNU SmartPath Big Data — Architecture (Outdoor v1)

## هدف النسخة الليلة
- توليد أحداث حركة (mobility events) على مسارات الجامعة الخارجية (Outdoor).
- Kafka يستقبل stream خام.
- Spark Structured Streaming يعمل windowing (1 دقيقة) + watermark (2 دقيقة).
- نحسب ازدحام لكل Segment:
    - Exact counts (للتحقق/validation)
    - Count-Min Sketch (CMS)
- نكتب النتائج إلى MongoDB وننشر آخر النتائج إلى Kafka.
- API ترجع GeoJSON segments مع لون حسب الازدحام لتظهر في CampusCompass.

---

## Components

### 1) Simulator (Python)
- يقرأ Outdoor GeoJSON (walkways/segments).
- يولد events بمعدل EPS.
- يدعم late/out-of-order events لإثبات watermark + event-time correctness.
- يرسل إلى Kafka topic:
    - `mobility.outdoor.raw.v1`

### 2) Kafka
- Raw topic: `mobility.outdoor.raw.v1` (events)
- Output topic: `congestion.outdoor.1m.v1` (latest congestion)

### 3) Spark Structured Streaming (Scala)
- يقرأ Kafka.
- يطبق:
    - `withWatermark("event_ts", "2 minutes")`
    - `window(event_ts, "1 minute")`
- ينتج:
    1) Exact aggregation per segment per window
    2) CMS sketch per window (mergeable)
- يكتب إلى MongoDB (upsert) + ينشر latest إلى Kafka.

### 4) MongoDB
Collections:
- `exact_agg_outdoor_1m`
    - `_id = "{windowEnd}|{segmentId}"`
    - `window_start, window_end, segment_id, event_count, updated_at`
- `cms_outdoor_1m`
    - `_id = "{windowEnd}"`
    - `window_start, window_end, total_events, cms_bytes, updated_at`
- `congestion_outdoor_latest`
    - `_id = "{segmentId}"`
    - `segment_id, window_end, event_count, load_index, updated_at`

### 5) API (FastAPI)
- يقرأ reference GeoJSON.
- يقرأ latest congestion من MongoDB.
- يرجع FeatureCollection جاهز للعرض في التطبيق.

---

## Data Flow (High Level)

GeoJSON -> Simulator -> Kafka (raw) -> Spark Streaming
-> Exact counts -> Mongo (exact_agg_outdoor_1m)
-> CMS sketch   -> Mongo (cms_outdoor_1m)
-> Latest per segment -> Mongo (congestion_outdoor_latest)
-> Latest per segment -> Kafka (congestion.outdoor.1m.v1)
-> API -> CampusCompass map rendering

---

## Why Count-Min Sketch here?
- probabilistic DS (CMS).
- نقوم بتخزين sketch لكل دقيقة:
    - حجم ثابت (sublinear memory)
    - mergeable بين partitions
    - يسمح بالتوسع لاحقاً حتى لو زاد keyspace

Exact counts محفوظة للتأكد من صحة النتائج (validation).

