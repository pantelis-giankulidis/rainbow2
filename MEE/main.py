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

TOPIC = os.getenv("KAFKA_TOPIC", "Dataset")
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

_DATASETS = [
    ("customer_balances", "daily_snapshot"),
    ("daily_transactions", "incremental"),
    ("security_positions", "daily_snapshot"),
    ("account_reference", "reference_data"),
    ("payment_status", "incremental"),
    ("risk_metrics", "calculated"),
]
_KEY_VALUE_FACTORIES = {
    "account_id": lambda: str(random.randint(100_000, 999_999)),
    "customer_id": lambda: f"customer-{random.randint(1, 10_000)}",
    "business_date": lambda: (
        datetime.now(timezone.utc).date() - timedelta(days=random.randint(0, 7))
    ).isoformat(),
    "region": lambda: random.choice(["emea", "amer", "apac"]),
    "currency": lambda: random.choice(["EUR", "USD", "GBP", "JPY"]),
}


def _timestamp() -> str:
    value = datetime.now(timezone.utc) - timedelta(seconds=random.randint(0, 900))
    return value.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _create_event() -> tuple[str, dict[str, Any]]:
    data_name, classifier = random.choice(_DATASETS)
    selected_keys = random.sample(
        list(_KEY_VALUE_FACTORIES), k=random.randint(2, 4)
    )
    data_keys = {key: _KEY_VALUE_FACTORIES[key]() for key in selected_keys}
    event_id = str(uuid.uuid4())
    event_time = _timestamp()
    event = {
        "data_available": {
            "event_id": event_id,
            "app_name": "MEE",
            "message_timestamp": event_time,
            "available_time": event_time,
            "data_name": data_name,
            "data_name_classifier": classifier,
            "data_keys": data_keys,
        }
    }
    # Keep records for a dataset together and preserve their order within its partition.
    return data_name, event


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


app = FastAPI(title="MEE Dataset Publisher", lifespan=lifespan)


@app.get("/health")
async def health_check() -> dict[str, str]:
    return {"status": "healthy", "service": "MEE"}


@app.post("/triggerDatasetMessage")
async def trigger_dataset_message(
    count: int = Query(default=1, ge=1, le=10_000),
) -> dict[str, Any]:
    producer: AIOKafkaProducer = app.state.kafka_producer
    pending = []
    try:
        for _ in range(count):
            key, event = _create_event()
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
        "event_type": "data_available",
        "count": count,
        "topic": TOPIC,
        "key_partitions": partition_map,
        "same_key_same_partition": all(
            len(partitions) == 1 for partitions in partition_map.values()
        ),
    }
