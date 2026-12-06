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

TOPIC = os.getenv("KAFKA_TOPIC", "process")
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

_PROCESSES = [
    "daily_customer_balances",
    "transaction_reconciliation",
    "security_positions_refresh",
    "account_reference_load",
    "payment_status_rollup",
    "risk_metrics_calculation",
]
_PROCESS_TRIGGERS = ["OTHER_PROCESS", "CRON", "ROLLOVER"]
_DATASETS = [
    "customer_balances",
    "daily_transactions",
    "security_positions",
    "account_reference",
    "payment_status",
    "risk_metrics",
]


def _timestamp() -> str:
    value = datetime.now(timezone.utc) - timedelta(seconds=random.randint(0, 900))
    return value.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _create_event(event_type: str) -> tuple[str, dict[str, Any]]:
    event_id = str(uuid.uuid4())
    process_name = random.choice(_PROCESSES)
    process_trigger = random.choice(_PROCESS_TRIGGERS)
    event_time = _timestamp()

    if event_type == "process_queued":
        body = {
            "event_id": event_id,
            "app_name": "AXIOS",
            "message_timestamp": event_time,
            "queued_time": event_time,
            "process_name": process_name,
            "process_correlation_id": str(uuid.uuid4()),
            "process_trigger": process_trigger,
            "business_date": (
                datetime.now(timezone.utc).date()
                - timedelta(days=random.randint(0, 3))
            ).isoformat(),
        }
        key = process_name
    elif event_type == "process_cancelled":
        body = {
            "event_id": event_id,
            "app_name": "AXIOS",
            "process_name": process_name,
            "message_timestamp": event_time,
            "process_trigger": process_trigger,
        }
        key = process_trigger
    elif event_type == "process_fail":
        body = {
            "event_id": event_id,
            "app_name": "AXIOS",
            "end_time": event_time,
            "process_name": process_name,
            "datasets_read": random.sample(
                _DATASETS, k=random.randint(1, len(_DATASETS))
            ),
        }
        key = process_name
    elif event_type == "process_complete":
        body = {"event_id": event_id}
        key = event_id
    else:
        raise ValueError(f"Unsupported process event type: {event_type}")

    return key, {event_type: body}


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


app = FastAPI(title="AXIOS Process Publisher", lifespan=lifespan)


@app.get("/health")
async def health_check() -> dict[str, str]:
    return {"status": "healthy", "service": "AXIOS"}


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


@app.post("/triggerProcessQueued")
async def trigger_process_queued(
    count: int = Query(default=1, ge=1, le=10_000),
) -> dict[str, Any]:
    return await _publish("process_queued", count)


@app.post("/triggerProcessCancelled")
async def trigger_process_cancelled(
    count: int = Query(default=1, ge=1, le=10_000),
) -> dict[str, Any]:
    return await _publish("process_cancelled", count)


@app.post("/triggerProcessFailed")
async def trigger_process_failed(
    count: int = Query(default=1, ge=1, le=10_000),
) -> dict[str, Any]:
    return await _publish("process_fail", count)


@app.post("/triggerProcessComplete")
async def trigger_process_complete(
    count: int = Query(default=1, ge=1, le=10_000),
) -> dict[str, Any]:
    return await _publish("process_complete", count)
