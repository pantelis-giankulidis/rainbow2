import asyncio
import json
import os
import time
from contextlib import asynccontextmanager
from typing import Any

from aiokafka import AIOKafkaProducer
from fastapi import FastAPI, HTTPException, Query

TOPIC = os.getenv("KAFKA_TOPIC", "demo-messages")
BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS", "kafka-1:29092,kafka-2:29092,kafka-3:29092"
)
ACKS_SETTING = os.getenv("KAFKA_ACKS", "all")
PRODUCER_CONFIG = {
    "linger_ms": int(os.getenv("KAFKA_LINGER_MS", "0")),
    "max_batch_size": int(os.getenv("KAFKA_BATCH_SIZE", "16384")),
    "compression_type": os.getenv("KAFKA_COMPRESSION_TYPE") or None,
    "acks": int(ACKS_SETTING) if ACKS_SETTING in {"0", "1", "-1"} else ACKS_SETTING,
}


@asynccontextmanager
async def lifespan(app: FastAPI):
    producer = AIOKafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS, **PRODUCER_CONFIG
    )
    await producer.start()
    app.state.kafka_producer = producer
    try:
        yield
    finally:
        await producer.stop()


app = FastAPI(title="Kafka Message Demo", lifespan=lifespan)


@app.get("/health")
async def health_check() -> dict[str, str]:
    return {"status": "healthy"}


@app.post("/triggerMessages")
async def trigger_messages(
    count: int = Query(default=10_000, ge=1, le=100_000),
    key_count: int = Query(default=10, ge=1, le=1_000),
) -> dict[str, Any]:
    producer: AIOKafkaProducer = app.state.kafka_producer
    key_partitions: dict[str, set[int]] = {}
    pending = []
    started_at = time.perf_counter()
    try:
        for index in range(count):
            key = f"customer-{index % key_count}"
            event = {
                "event_id": f"experiment-1-{index:06d}",
                "event_type": "partitioning_demo",
                "entity_id": key,
                "sequence": index,
            }
            delivery = await producer.send(
                TOPIC,
                json.dumps(event).encode("utf-8"),
                key=key.encode("utf-8"),
            )
            pending.append((key, delivery))
        for key, metadata in zip(
            [key for key, _ in pending], await asyncio.gather(*(f for _, f in pending))
        ):
            key_partitions.setdefault(key, set()).add(metadata.partition)
    except Exception as exc:
        raise HTTPException(status_code=503, detail="Unable to publish messages to Kafka") from exc
    elapsed_seconds = time.perf_counter() - started_at

    partition_map = {
        key: sorted(partitions) for key, partitions in sorted(key_partitions.items())
    }
    return {
        "status": "sent",
        "count": count,
        "topic": TOPIC,
        "key_count": key_count,
        "elapsed_seconds": round(elapsed_seconds, 6),
        "events_per_second": round(count / elapsed_seconds, 2),
        "producer_config": PRODUCER_CONFIG,
        "key_partitions": partition_map,
        "same_key_same_partition": all(
            len(partitions) == 1 for partitions in partition_map.values()
        ),
    }
