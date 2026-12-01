# Experiment 1: Kafka producer settings, throughput, and key partitioning

## Goal

Measure how Kafka producer settings affect delivered events per second, while checking that repeated keys stay on the same partition.

## Producer changes

`app.py`'s `POST /triggerMessages` endpoint generates events with a sequential `event_id`, an `event_type`, an `entity_id`, and a `sequence` number. It cycles through `customer-0` to `customer-(key_count - 1)`, so each key is reused across multiple events. The JSON event is the Kafka record value; the matching `customer-N` string is separately UTF-8 encoded and sent as the Kafka record key. Records are queued before delivery futures are awaited, allowing the producer to batch them.

Producer settings are read from `KAFKA_LINGER_MS`, `KAFKA_BATCH_SIZE` (aiokafka's `max_batch_size`), `KAFKA_COMPRESSION_TYPE`, and `KAFKA_ACKS`. Defaults are 0 ms, 16,384 bytes, no compression, and `all`. The endpoint reports these settings, elapsed send-and-delivery time, and `events_per_second`, along with the acknowledged partition mapping.

The endpoint defaults to 10,000 events and 10 keys. For the check below, it was called with 20 events and 4 keys, yielding five records per key.

## Throughput configuration and results

The three-broker Compose cluster and `demo-messages` topic were used. Each run sent 10,000 events with 10 repeating keys to the same app instance. The baseline was followed by runs changing one setting at a time; unspecified settings stayed at their defaults. Results below are a single run per configuration, so they show observed throughput rather than a stable capacity estimate.

| Setting varied | Value | Other settings | Elapsed (s) | Events/s | Change vs. baseline |
|---|---:|---|---:|---:|---:|
| Baseline | defaults | 0 ms, 16 KiB, none, all | 0.182922 | 54,668 | — |
| `linger.ms` | 5 ms | 16 KiB, none, all | 0.218573 | 45,751 | −16.3% |
| `batch.size` | 65,536 bytes | 0 ms, none, all | 0.122924 | 81,351 | +48.8% |
| `compression.type` | gzip | 0 ms, 16 KiB, all | 0.150023 | 66,657 | +22.0% |
| `acks` | 1 | 0 ms, 16 KiB, none | 0.102573 | 97,492 | +78.3% |

The fastest observed run used `acks=1`; it reduces the acknowledgement requirement compared with `acks=all`, so this result is a throughput/safety tradeoff. The single sample per setting and small 10,000-event workload make these directional observations only. Repeat runs with larger event counts and alternating configuration order to estimate variance and reduce warm-up/order effects.

## Partitioning procedure

The existing `demo-messages` topic initially had one partition. Since every record would then necessarily land in partition 0, it was expanded to six partitions for this experiment:

```sh
docker compose exec -T kafka-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka-1:29092 \
  --alter --topic demo-messages --partitions 6
```

Then the app containers were rebuilt and restarted to load the updated `app.py`:

```sh
docker compose up -d --build \
  message-app-1 message-app-2 message-app-3 message-app-4
```

The following request published the sample events:

```sh
curl --request POST \
  'http://localhost:8001/triggerMessages?count=20&key_count=4'
```

The response included the broker-acknowledged partition mapping:

```json
{
  "status": "sent",
  "count": 20,
  "topic": "demo-messages",
  "key_count": 4,
  "key_partitions": {
    "customer-0": [1],
    "customer-1": [3],
    "customer-2": [2],
    "customer-3": [4]
  },
  "same_key_same_partition": true
}
```

To verify the stored records independently, Kafka's console consumer was run with key and partition printing enabled:

```sh
docker compose exec -T kafka-1 /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka-1:29092 \
  --topic demo-messages --from-beginning --max-messages 20 \
  --timeout-ms 10000 \
  --property print.key=true --property print.partition=true
```

The consumer showed all five `customer-0` records in partition 1, all five `customer-1` records in partition 3, all five `customer-2` records in partition 2, and all five `customer-3` records in partition 4. For example, records with sequences 0, 4, 8, 12, and 16 all had key `customer-0` and appeared in partition 1. The same-key check passed in both producer metadata and the consumed records, while different keys were distributed across four partitions.

## Consumer group implementation and rebalance results

### Implementation

`consumer.py` creates an aiokafka consumer subscribed to `demo-messages` with group ID `experiment1-consumers`. It uses `auto_offset_reset=latest` and logs each received record's partition, offset, and key. Its rebalance listener logs revoked and newly assigned partitions. Compose defines `consumer-1` and `consumer-2` with the same topic and group ID and distinct instance names.

### Procedure and results

With the six-partition topic from the previous part, start the first member and inspect its log:

```sh
docker compose up -d --build consumer-1
docker compose logs --tail=20 consumer-1
```

The first member received all six partitions: `ASSIGNED partitions=[0, 1, 2, 3, 4, 5]`. Starting the second member triggered a group rebalance:

```sh
docker compose up -d consumer-2
docker compose logs --tail=30 consumer-1 consumer-2
```

The logs showed the first member revoking `[0, 1, 2, 3, 4, 5]`; after rebalance, `consumer-1` owned `[1, 3, 5]` and `consumer-2` owned `[0, 2, 4]`. The two members therefore shared the six partitions evenly.

To verify both members were consuming, publish 24 events and inspect their logs:

```sh
curl --request POST \
  'http://localhost:8001/triggerMessages?count=24&key_count=6'
docker compose logs --tail=60 consumer-1 consumer-2
```

The publish request succeeded, and the logs showed records from all six partitions: partitions 1, 3, and 5 were consumed by `consumer-1`; partitions 0, 2, and 4 by `consumer-2`. Each record remained assigned to one member in the group.

### Conclusion

Kafka assigned all partitions to the sole group member, then revoked and redistributed them when the second member joined. With six partitions and two active consumers, the group settled into an even three-partition assignment per member. The assignment callback and consumed-record logs confirmed the rebalance and continued consumption.

## Conclusion

Within a topic with a fixed partition count and partitioning configuration, Kafka consistently assigned each repeated key to the same partition. This preserves ordering for records with that key within the partition. Increasing a topic's partition count can change key-to-partition assignments, so the consistency check assumes the topic's partition count remains fixed during the experiment.
