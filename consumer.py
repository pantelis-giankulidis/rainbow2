import asyncio
import os

from aiokafka import AIOKafkaConsumer
from aiokafka.abc import ConsumerRebalanceListener

TOPIC = os.getenv("KAFKA_TOPIC", "demo-messages")
GROUP_ID = os.getenv("KAFKA_GROUP_ID", "experiment1-consumers")
INSTANCE = os.getenv("CONSUMER_INSTANCE", "consumer")
BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS", "kafka-1:29092,kafka-2:29092,kafka-3:29092"
)


class AssignmentLogger(ConsumerRebalanceListener):
    def on_partitions_revoked(self, revoked):
        partitions = sorted(partition.partition for partition in revoked)
        print(f"REVOKED partitions={partitions}", flush=True)

    def on_partitions_assigned(self, assigned):
        partitions = sorted(partition.partition for partition in assigned)
        print(f"ASSIGNED partitions={partitions}", flush=True)


async def consume() -> None:
    consumer = AIOKafkaConsumer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=GROUP_ID,
        auto_offset_reset="latest",
        enable_auto_commit=True,
    )
    consumer.subscribe([TOPIC], listener=AssignmentLogger())
    await consumer.start()
    try:
        print(
            f"READY instance={INSTANCE} topic={TOPIC} group={GROUP_ID}",
            flush=True,
        )
        async for message in consumer:
            key = message.key.decode("utf-8") if message.key is not None else None
            print(
                f"RECEIVED partition={message.partition} offset={message.offset} key={key}",
                flush=True,
            )
    finally:
        await consumer.stop()


if __name__ == "__main__":
    asyncio.run(consume())
