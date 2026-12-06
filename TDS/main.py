import asyncio
import json
import os
import random
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from typing import Any

from aiokafka import AIOKafkaProducer
from fastapi import FastAPI, HTTPException, Query

TOPIC = os.getenv("KAFKA_TOPIC", "feed")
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

_TODAY = datetime.now(timezone.utc).date()
_FILES = [
    {
        "file_name": f"{name}_{_TODAY:%Y%m%d}.csv",
        "file_correlation_id": str(uuid.uuid4()),
        "file_location": f"s3://tds-landing/{target}/{name}_{_TODAY:%Y%m%d}.csv",
        "data_target_name": target,
        "business_date": (_TODAY - timedelta(days=random.randint(0, 3))).isoformat(),
        "expected_rowcount": random.randint(100, 250_000),
    }
    for name, target in [
        ("customer_balances", "customer_balance_feed"),
        ("daily_transactions", "transaction_feed"),
        ("security_positions", "position_feed"),
        ("account_reference", "account_reference_feed"),
        ("payment_status", "payment_status_feed"),
        ("risk_metrics", "risk_metrics_feed"),
    ]
]


def _timestamp() -> str:
    value = datetime.now(timezone.utc) - timedelta(seconds=random.randint(0, 900))
    return value.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _create_event(event_type: str) -> tuple[str, dict[str, Any]]:
    file_info = random.choice(_FILES)
    event_time = _timestamp()
    common = {
        "event_id": str(uuid.uuid4()),
        "app_name": "TDS",
        "message_timestamp": event_time,
    }

    if event_type == "file_arrived":
        body = {
            **common,
            "arrival_time": event_time,
            **file_info,
        }
    elif event_type == "file_rejected":
        body = {
            **common,
            "rejection_timestamp": event_time,
            "file_name": file_info["file_name"],
            "file_correlation_id": file_info["file_correlation_id"],
            "file_location": file_info["file_location"],
        }
    elif event_type == "feed_error":
        body = {
            **common,
            "error_timestamp": event_time,
            "file_name": file_info["file_name"],
        }
    elif event_type == "feed_success":
        body = {
            **common,
            "success_timestamp": event_time,
            "file_name": file_info["file_name"],
        }
    else:
        raise ValueError(f"Unsupported feed event type: {event_type}")

    return file_info["file_correlation_id"], {event_type: body}


@asynccontextmanager
async def lifespan(app: FastAPI):
    producer = AIOKafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        **PRODUCER_CONFIG,
    )
    await producer.start()
    app.state.kafka_producer = producer
    try:
        yield
    finally:
        await producer.stop()


app = FastAPI(title="TDS Feed Publisher", lifespan=lifespan)


@app.get("/health")
async def health_check() -> dict[str, str]:
    return {"status": "healthy", "service": "TDS"}


async def _publish(event_type: str, count: int) -> dict[str, Any]:
    producer: AIOKafkaProducer = app.state.kafka_producer
    pending = []
    try:
        for _ in range(count):
            key, event = _create_event(event_type)
            delivery = await producer.send(
                TOPIC,
                json.dumps(event).encode("utf-8"),
                key=key.encode("utf-8"),
            )
            pending.append((key, delivery))
        metadata = await asyncio.gather(*(future for _, future in pending))
    except Exception as exc:
        raise HTTPException(
            status_code=503, detail="Unable to publish messages to Kafka"
        ) from exc

    key_partitions: dict[str, set[int]] = {}
    for (key, _), record_metadata in zip(pending, metadata):
        key_partitions.setdefault(key, set()).add(record_metadata.partition)

    partition_map = {
        key: sorted(partitions) for key, partitions in sorted(key_partitions.items())
    }
    return {
        "status": "sent",
        "event_type": event_type,
        "count": count,
        "topic": TOPIC,
        "key_partitions": partition_map,
        "same_key_same_partition": all(
            len(partitions) == 1 for partitions in partition_map.values()
        ),
    }


@app.post("/triggerFileArrived")
async def trigger_file_arrived(
    count: int = Query(default=1, ge=1, le=10_000),
) -> dict[str, Any]:
    return await _publish("file_arrived", count)


@app.post("/triggerFileRejected")
async def trigger_file_rejected(
    count: int = Query(default=1, ge=1, le=10_000),
) -> dict[str, Any]:
    return await _publish("file_rejected", count)


@app.post("/triggerFeedError")
async def trigger_feed_error(
    count: int = Query(default=1, ge=1, le=10_000),
) -> dict[str, Any]:
    return await _publish("feed_error", count)


@app.post("/triggerFeedSuccess")
async def trigger_feed_success(
    count: int = Query(default=1, ge=1, le=10_000),
) -> dict[str, Any]:
    return await _publish("feed_success", count)
