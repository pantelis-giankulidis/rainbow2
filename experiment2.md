# Experiment 2: AXIOS `process_cancelled` message and partitioning

## Goal

Verify the corrected `process_cancelled` message definition in `architecture.md`, publish messages through AXIOS to the six-partition `process` topic, and confirm the actual Kafka key-to-partition mapping and consumed payload.

## Setup and procedure

The running three-broker Kafka cluster had `process` configured with six partitions, replication factor three, and `min.insync.replicas=2`. AXIOS was rebuilt from the current project and publishes to `process`. Its `process_cancelled` generator creates an event with `event_id`, `app_name`, `process_name`, `message_timestamp`, and `process_trigger`. The Kafka key is the `process_trigger` value.

I started a fresh console consumer group with `auto.offset.reset=latest`, key and partition printing enabled, and a 300-message limit. Then I called:

```sh
curl --request POST \
  'http://localhost:8007/triggerProcessCancelled?count=300'
```

AXIOS acknowledged all 300 messages and reported:

```json
{
  "status": "sent",
  "event_type": "process_cancelled",
  "count": 300,
  "topic": "process",
  "key_partitions": {
    "CRON": [1],
    "OTHER_PROCESS": [5],
    "ROLLOVER": [2]
  },
  "same_key_same_partition": true
}
```

The console consumer received all 300 new records. Its output showed the corrected fields in the consumed JSON, with each record's key matching `process_trigger` and all records for a given key in that key's reported partition.

I repeated the run with 60 messages and a separate fresh consumer group to count the observed distribution:

| Kafka key (`process_trigger`) | Partition | Records in 60-message sample |
|---|---:|---:|
| `CRON` | 1 | 23 |
| `OTHER_PROCESS` | 5 | 16 |
| `ROLLOVER` | 2 | 21 |
| **Total** | — | **60** |

All 60 consumed values parsed as JSON and contained the expected `process_cancelled` envelope and fields. The trigger in each payload matched its Kafka key, and the producer reported `same_key_same_partition=true`.

## Conclusion

The corrected `process_cancelled` schema is being emitted and consumed successfully. With six partitions and the current aiokafka partitioner, `CRON` maps to partition 1, `OTHER_PROCESS` to partition 5, and `ROLLOVER` to partition 2. Repeated records with each trigger key stayed in one partition across both runs.

Because AXIOS keys cancelled events by `process_trigger`, Kafka preserves order among events sharing a trigger, but it does not group a process's full lifecycle together. If consumers need per-process ordering across queued, cancelled, failed, and complete events, those event types need a shared process identifier as the Kafka key.
