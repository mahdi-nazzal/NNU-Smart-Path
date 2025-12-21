import json
from typing import Optional
from kafka import KafkaProducer


# Student note:
# Compression can improve throughput, but some codecs (lz4/snappy) need extra native libs on Windows.
# For reliability in demo, we default to no compression.
# If you want compression later, install lz4 or snappy and set compression_type accordingly.


class JsonKafkaProducer:
    def __init__(
        self,
        bootstrap_servers: str,
        client_id: str = "smartpath-simulator",
        linger_ms: int = 10,
        batch_size: int = 32768,
        compression_type: Optional[str] = None,  # <-- default: None for Windows compatibility
        acks: int = 1,
    ):
        kwargs = dict(
            bootstrap_servers=bootstrap_servers,
            client_id=client_id,
            acks=acks,
            linger_ms=linger_ms,
            batch_size=batch_size,
            key_serializer=lambda k: k.encode("utf-8") if k is not None else None,
            value_serializer=lambda v: json.dumps(v, separators=(",", ":"), ensure_ascii=False).encode("utf-8"),
        )

        # Only set compression if explicitly requested AND library exists.
        if compression_type:
            kwargs["compression_type"] = compression_type

        self._producer = KafkaProducer(**kwargs)

    def send(self, topic: str, value: dict, key: Optional[str] = None) -> None:
        self._producer.send(topic, key=key, value=value)

    def flush(self) -> None:
        self._producer.flush()

    def close(self) -> None:
        try:
            self._producer.flush()
        finally:
            self._producer.close()
