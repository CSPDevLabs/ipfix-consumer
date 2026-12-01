# IPFIX Kafka Consumer

An asynchronous Python consumer that reads IPFIX flow records from Kafka, validates and processes the messages, and stores the raw IPFIX data in PostgreSQL.

The consumer is designed for a multi-cluster IPFIX telemetry pipeline. It dynamically discovers IPFIX Kafka topics, processes messages concurrently across Kafka partitions, supports batched database inserts, handles database failures with retries, and routes invalid or unpersistable records to a Dead Letter Queue (DLQ).

## 1. Overview

The consumer is responsible for transferring IPFIX records from Kafka into PostgreSQL while preserving the original message data.

### Key capabilities

- **Dynamic Kafka topic discovery:** Automatically subscribes to topics matching the `ipfix-` naming convention.
- **Multi-cluster support:** Derives the cluster identifier from the Kafka topic name.
- **Asynchronous processing:** Uses `asyncio`, `aiokafka`, and `asyncpg`.
- **Partition-level concurrency:** Runs an independent worker for each assigned Kafka topic-partition.
- **Batch processing:** Groups messages from the same partition and inserts valid records using a multi-row PostgreSQL INSERT.
- **Database retry handling:** Uses exponential backoff with randomized retry delays.
- **Duplicate protection:** Uses Kafka topic, partition, and offset as the database conflict key.
- **Dead Letter Queue:** Routes invalid messages and records that cannot be stored after database retries to a DLQ topic.
- **Manual offset commits:** Commits offsets only after the messages in a processing batch have reached a terminal outcome.
- **Kubernetes health checks:** Exposes separate liveness and readiness endpoints.
- **Graceful partition handling:** Drains queued messages during partition revocation and cancels workers when partitions are lost.

## 2. Architecture

```mermaid
flowchart TD
    subgraph KAFKA["Kafka Cluster"]
        direction LR
        A["ipfix-cluster-a"]
        B["ipfix-cluster-b"]
        C["ipfix-cluster-c"]
    end

    KAFKA --> CONSUMER["Python IPFIX Consumer"]

    CONSUMER --> DISCOVERY["Dynamic Topic Discovery"]
    DISCOVERY --> GROUP["Kafka Consumer Group"]
    GROUP --> ASSIGN["Partition Assignment"]

    subgraph WORKERS["Partition Workers"]
        direction LR
        W1["Worker 1<br/>Partition 0"]
        W2["Worker 2<br/>Partition 1"]
        WN["Worker N<br/>Partition N"]
    end

    ASSIGN --> W1
    ASSIGN --> W2
    ASSIGN --> WN

    W1 --> BATCH["Batch Processing"]
    W2 --> BATCH
    WN --> BATCH

    BATCH --> VALIDATION["IPFIX Validation"]

    VALIDATION -->|Valid Record| PG["PostgreSQL"]
    VALIDATION -->|Invalid Record| DLQ["Kafka DLQ"]

    PG --> TABLE[("ipfix_flows")]

    classDef kafka fill:#fff0d9,stroke:#e69a32,color:#222
    classDef consumer fill:#dceeff,stroke:#3986d8,color:#123
    classDef worker fill:#e5f7e8,stroke:#45a65a,color:#123
    classDef process fill:#eee7ff,stroke:#9270d9,color:#222
    classDef database fill:#dceeff,stroke:#3986d8,color:#123
    classDef dlq fill:#ffe5e5,stroke:#d9534f,color:#222

    class A,B,C kafka
    class CONSUMER consumer
    class W1,W2,WN worker
    class DISCOVERY,GROUP,ASSIGN,BATCH,VALIDATION process
    class PG,TABLE database
    class DLQ dlq
```

The consumer processes records from multiple IPFIX topics using a shared Kafka consumer group.

Each assigned topic-partition gets its own worker. A worker processes its partition sequentially, while workers for different partitions can operate concurrently.

## 3. Kafka Topic Discovery

The consumer uses a regular expression to discover IPFIX topics dynamically.

```python
KAFKA_TOPIC_PATTERN = (
    rf"^(?!{re.escape(KAFKA_DLQ_TOPIC)}$)ipfix-.+$"
)
```

For example, the following topics match the subscription pattern:

| Kafka topic | Subscription |
|---|---|
| `ipfix-cluster-a` | Yes |
| `ipfix-cluster-b` | Yes |
| `ipfix-cluster-c` | Yes |
| `ipfix-dlq` | No |
| `application-logs` | No |

The DLQ topic is excluded from normal IPFIX consumption.

### Cluster identification

The consumer derives the cluster identifier directly from the source topic:

```python
cluster_id = message.topic.removeprefix("ipfix-")
```

Examples:

| Source topic | Derived cluster ID |
|---|---|
| `ipfix-cluster-a` | `cluster-a` |
| `ipfix-cluster-b` | `cluster-b` |
| `ipfix-cluster-c` | `cluster-c` |

This allows the same consumer implementation to process records from multiple exporting clusters without maintaining a hardcoded cluster-to-topic mapping.

## 4. Kafka Consumer Group

The consumer uses a configurable Kafka consumer group.

Default configuration:

```text
KAFKA_GROUP_ID=ipfix-postgres-consumer
```

Multiple consumer replicas can run with the same group ID.

Kafka manages partition assignment across the consumer instances. The implementation uses the `RoundRobinPartitionAssignor`.

### Scaling behavior

For example, consider three IPFIX topics, each containing three partitions.

```text
ipfix-cluster-a: 3 partitions
ipfix-cluster-b: 3 partitions
ipfix-cluster-c: 3 partitions

Total: 9 partitions
```

With one consumer instance, that instance can process all nine assigned partitions.

With three consumer instances, Kafka can distribute the partitions across the instances.

With nine consumer instances, each instance can receive one partition.

Adding more consumers than the number of available partitions does not increase the number of actively consumed partitions in that consumer group.

The actual scaling limit should also account for PostgreSQL connection capacity and database write throughput.

## 5. Partition-Level Processing

The consumer separates message dispatching from message processing.

### Dispatcher

The dispatcher continuously reads messages from Kafka and routes each message to the corresponding partition worker.

It does not perform database operations or commit offsets.

### Partition workers

Each worker:

1. Receives messages from its assigned partition queue.
2. Collects messages into a batch.
3. Validates the messages.
4. Inserts valid records into PostgreSQL.
5. Routes failed records to the DLQ where applicable.
6. Commits the offset after the batch has been resolved.

The queue is maintained separately for every `TopicPartition`, not just the partition number. This is important because partition 0 of two different Kafka topics represents two independent processing streams.

### Bounded queues

Each partition worker has a bounded asynchronous queue.

Default:

```text
PARTITION_QUEUE_MAXSIZE=1000
```

This prevents the application from buffering an unlimited number of messages when downstream processing is slower than Kafka message dispatch.

When a queue reaches its configured capacity, the dispatcher waits for space instead of continuing to accumulate messages in memory.

## 6. Batch Processing

The consumer collects messages from each partition independently.

Default configuration:

```text
BATCH_SIZE=10
BATCH_COLLECTION_TIMEOUT_SECONDS=0.1
```

A worker collects messages until either:

- The configured batch size is reached, or
- The batch collection timeout expires.

This allows the consumer to benefit from batch inserts during high-volume traffic without indefinitely delaying low-volume traffic.

### PostgreSQL batch insertion

Valid records are inserted using a single multi-row SQL INSERT inside a PostgreSQL transaction.

The database operation uses:

```sql
INSERT INTO ipfix_flows (
    cluster_id,
    device,
    source_topic,
    source_partition,
    source_offset,
    time_received_ns,
    observation_domain_id,
    raw_data
)
VALUES (...)
ON CONFLICT (
    source_topic,
    source_partition,
    source_offset
) DO NOTHING;
```

If the batch insert fails, its transaction is rolled back. The consumer then falls back to processing the valid records individually using the database retry mechanism.

This provides a recovery path for records that may otherwise be affected by a batch-level database failure.

## 7. IPFIX Message Validation

Each Kafka message is decoded and validated before database insertion.

The consumer performs the following checks:

1. The Kafka message value must not be null.
2. The message must be valid UTF-8.
3. The message must contain valid JSON.
4. The decoded JSON must be an object.
5. The message `type` must be `IPFIX`.

The expected message type is:

```json
{
  "type": "IPFIX"
}
```

Messages that fail validation are sent to the DLQ using the `message_validation` failure stage.

The original message is retained in the DLQ record when available.

## 8. PostgreSQL Storage

The consumer stores the IPFIX data in the `ipfix_flows` table.

### Stored fields

| Column | Description |
|---|---|
| `cluster_id` | Exporting cluster identifier derived from the Kafka topic |
| `device` | Device identifier extracted from the IPFIX message |
| `source_topic` | Original Kafka topic |
| `source_partition` | Original Kafka partition |
| `source_offset` | Original Kafka offset |
| `time_received_ns` | Timestamp supplied in the IPFIX message |
| `observation_domain_id` | IPFIX observation domain identifier |
| `raw_data` | Original decoded IPFIX JSON stored as JSONB |

### Device identification

The consumer determines the device identifier using the following priority:

1. `sampler_address`
2. `device`
3. `exporter_name`

```python
device = (
    data.get("sampler_address")
    or data.get("device")
    or data.get("exporter_name")
)
```

This allows the consumer to work with different exporter message formats without maintaining a cluster-specific device mapping.

### Duplicate protection

The source Kafka coordinates are used as the database conflict key:

```text
source_topic
source_partition
source_offset
```

If a record with the same source coordinates already exists, PostgreSQL skips the duplicate using `ON CONFLICT DO NOTHING`.

This helps prevent duplicate database rows when Kafka replays messages after a consumer restart, rebalance, or processing failure.

**Database prerequisite:** The `ipfix_flows` table must already exist, and its unique constraint or primary key must cover `source_topic`, `source_partition`, and `source_offset`. This consumer does not create the table or manage its schema.

## 9. PostgreSQL Retry Mechanism

Database operations use configurable retries with exponential backoff and randomized delays.

Default configuration:

```text
DB_MAX_RETRIES=5
DB_RETRY_BASE_SECONDS=1
DB_RETRY_MAX_SECONDS=30
```

The retry delay is calculated using:

```python
maximum_delay = min(
    DB_RETRY_MAX_SECONDS,
    DB_RETRY_BASE_SECONDS * (2 ** (attempt - 1)),
)

retry_delay = random.uniform(0, maximum_delay)
```

This reduces synchronized retry attempts when multiple workers encounter database failures.

If all individual insertion attempts fail, the record is sent to the DLQ with the failure stage:

```text
postgres_insert
```

The DLQ record includes the database error details and the number of retries attempted.

## 10. Dead Letter Queue (DLQ)

The consumer uses a dedicated Kafka topic for failed records.

Default:

```text
KAFKA_DLQ_TOPIC=ipfix-dlq
```

Records are sent to the DLQ in the following situations:

| Failure stage | Description |
|---|---|
| `message_validation` | The Kafka message cannot be decoded or does not meet the expected IPFIX message format |
| `postgres_insert` | PostgreSQL insertion fails after the configured individual retry attempts |

### DLQ record structure

The DLQ message contains the following information:

```json
{
  "cluster_id": "cluster-a",
  "source": {
    "topic": "ipfix-cluster-a",
    "partition": 0,
    "offset": 125,
    "timestamp": 1764500000000
  },
  "failure": {
    "stage": "postgres_insert",
    "error_type": "PostgresError",
    "error_message": "Database insertion failed",
    "retry_count": 5,
    "failed_at": "2026-12-01T10:00:00+00:00"
  },
  "original_message": {
    "type": "IPFIX"
  }
}
```

The example illustrates the record structure; actual error types, messages, timestamps, and IPFIX fields depend on runtime conditions.

### DLQ producer configuration

The DLQ producer uses:

```python
AIOKafkaProducer(
    bootstrap_servers=[KAFKA_BROKER],
    acks="all",
    enable_idempotence=False,
)
```

The consumer waits for the broker acknowledgement from `send_and_wait()` before considering DLQ publication successful.

### Important: DLQ failure behavior

In the current implementation, DLQ publishing is best-effort.

If DLQ publication fails:

- The consumer logs the publishing failure.
- Processing continues according to the configured behavior.
- The source batch can still be committed.

Therefore, a failed DLQ publication does not guarantee that the original record will be replayed.

This is an intentional behavior in the current implementation and should be considered when defining data-loss and recovery requirements.

## 11. Kafka Offset Management

Automatic offset commits are disabled:

```python
enable_auto_commit=False
```

The consumer commits offsets manually after processing a batch.

The committed offset is:

```python
message.offset + 1
```

The consumer commits the next offset after the last message in the processed batch for that specific topic-partition.

### Processing sequence

```mermaid
flowchart TD
    A["Read Kafka Messages"] --> B["Collect Partition Batch"]
    B --> C["Validate Messages"]

    C --> D["Insert Valid Records into PostgreSQL"]

    D --> E{"Database Insert Successful?"}

    E -->|Yes| F["Resolve Record"]

    E -->|No| G["Retry Individual Record Insertion"]

    G --> H{"Retries Exhausted?"}

    H -->|No - Retry Successful| F

    H -->|Yes| I["Publish Record to Kafka DLQ"]

    I --> J["Continue According to Best-Effort DLQ Handling"]

    F --> K["Commit Batch Offset"]
    J --> K

    C -.->|Invalid Message| L["Publish Invalid Record to Kafka DLQ"]
    L --> J

    classDef process fill:#dceeff,stroke:#3986d8,color:#123
    classDef decision fill:#fff0d9,stroke:#e69a32,color:#222
    classDef success fill:#e5f7e8,stroke:#45a65a,color:#123
    classDef failure fill:#ffe5e5,stroke:#d9534f,color:#222

    class A,B,C,D,G process
    class E,H decision
    class F,K success
    class I,J,L failure
```

The batch offset is committed only after the batch has been resolved according to the application's configured handling.

This supports Kafka replay when processing fails before the commit is completed.

### Delivery semantics

The consumer combines manual Kafka offset commits with database deduplication.

This provides replay protection for PostgreSQL inserts when the same Kafka record is processed again.

It should not be described as unconditional end-to-end exactly-once delivery. In particular, DLQ publication is not transactional with the source offset commit, and DLQ publishing failures are handled on a best-effort basis.

## 12. Kafka Rebalance Handling

The consumer implements `ConsumerRebalanceListener` to manage partition worker lifecycle.

### Partition assignment

When Kafka assigns partitions:

- A new queue is created for each assigned topic-partition.
- A dedicated worker task is started.
- The worker begins processing messages from its queue.

### Partition revocation

When Kafka revokes partitions, the consumer:

- Stops accepting further work for the revoked partition through its worker lifecycle.
- Waits for the existing queue to drain.
- Allows the worker to finish its queued messages.
- Stops the worker before relinquishing the partition.

### Partition loss

When a partition is lost:

- The worker is cancelled.
- Queued, uncommitted messages are discarded from local memory.
- The consumer does not attempt to drain or commit a partition it no longer owns.

Kafka can replay uncommitted records when they are assigned again.

## 13. Kubernetes Health Checks

The consumer exposes a lightweight HTTP health server.

Default:

```text
HEALTH_PORT=8080
```

### Liveness endpoint

```http
GET /health/live
```

Returns:

```text
HTTP 200 OK
```

The liveness endpoint indicates that the health server is responding. It does not independently verify Kafka or PostgreSQL connectivity.

### Readiness endpoint

```http
GET /health/ready
```

Returns HTTP 200 when the application has completed its startup sequence and is not shutting down.

Otherwise, it returns:

```text
HTTP 503 Service Unavailable
```

The readiness state is set after the Kafka consumer has started and the dispatcher task has been launched.

During shutdown, readiness is disabled before the application closes its resources.

### Example Kubernetes probes

```yaml
livenessProbe:
  httpGet:
    path: /health/live
    port: 8080
  initialDelaySeconds: 10
  periodSeconds: 10

readinessProbe:
  httpGet:
    path: /health/ready
    port: 8080
  initialDelaySeconds: 5
  periodSeconds: 5
```

These values are examples and can be adjusted to match the deployment environment.

## 14. Configuration Reference

The consumer is configured using environment variables.

### Kafka configuration

| Variable | Default | Description |
|---|---|---|
| `KAFKA_BROKER` | `kafka.nok-ipfix.svc.cluster.local:9092` | Kafka bootstrap broker |
| `KAFKA_GROUP_ID` | `ipfix-postgres-consumer` | Kafka consumer group |
| `KAFKA_DLQ_TOPIC` | `ipfix-dlq` | Dead Letter Queue topic |
| `KAFKA_METADATA_MAX_AGE_MS` | `30000` | Kafka metadata refresh interval in milliseconds |

### PostgreSQL configuration

| Variable | Default | Description |
|---|---|---|
| `POSTGRES_HOST` | `ipfix-postgres.nok-ipfix.svc.cluster.local` | PostgreSQL hostname |
| `POSTGRES_PORT` | `5432` | PostgreSQL port |
| `POSTGRES_DB` | `ipfix` | Database name |
| `POSTGRES_USER` | `ipfix` | Database username |
| `POSTGRES_PASSWORD` | `ipfix-playground` | Database password |

### Database processing configuration

| Variable | Default | Description |
|---|---:|---|
| `DB_MAX_RETRIES` | `5` | Maximum individual database insertion attempts |
| `DB_RETRY_BASE_SECONDS` | `1` | Initial retry backoff ceiling |
| `DB_RETRY_MAX_SECONDS` | `30` | Maximum retry backoff ceiling |
| `DB_POOL_MIN_SIZE` | `1` | Minimum PostgreSQL pool connections |
| `DB_POOL_MAX_SIZE` | `10` | Maximum PostgreSQL pool connections |
| `PARTITION_QUEUE_MAXSIZE` | `1000` | Maximum queued messages per partition |
| `BATCH_SIZE` | `10` | Maximum messages collected per batch |
| `BATCH_COLLECTION_TIMEOUT_SECONDS` | `0.1` | Maximum batch collection wait time |

### Health configuration

| Variable | Default | Description |
|---|---:|---|
| `HEALTH_PORT` | `8080` | HTTP health server port |

### Startup retry configuration

The following settings are currently constants in the Python source, not environment variables:

| Setting | Value | Description |
|---|---:|---|
| `STARTUP_MAX_ATTEMPTS` | `3` | Maximum PostgreSQL pool startup attempts |
| `STARTUP_RETRY_DELAY_SECONDS` | `5` | Delay between startup attempts |

Kafka consumer and producer startup do not use the application's startup retry helper.

## 15. Example Environment Configuration

The following configuration illustrates how the consumer can be configured through environment variables.

```yaml
env:
  - name: KAFKA_BROKER
    value: "kafka.nok-ipfix.svc.cluster.local:9092"

  - name: KAFKA_GROUP_ID
    value: "ipfix-postgres-consumer"

  - name: KAFKA_DLQ_TOPIC
    value: "ipfix-dlq"

  - name: KAFKA_METADATA_MAX_AGE_MS
    value: "30000"

  - name: POSTGRES_HOST
    value: "ipfix-postgres.nok-ipfix.svc.cluster.local"

  - name: POSTGRES_PORT
    value: "5432"

  - name: POSTGRES_DB
    value: "ipfix"

  - name: POSTGRES_USER
    value: "ipfix"

  - name: POSTGRES_PASSWORD
    valueFrom:
      secretKeyRef:
        name: ipfix-postgres-secret
        key: POSTGRES_PASSWORD

  - name: DB_MAX_RETRIES
    value: "5"

  - name: DB_POOL_MIN_SIZE
    value: "1"

  - name: DB_POOL_MAX_SIZE
    value: "10"

  - name: PARTITION_QUEUE_MAXSIZE
    value: "1000"

  - name: BATCH_SIZE
    value: "10"

  - name: BATCH_COLLECTION_TIMEOUT_SECONDS
    value: "0.1"

  - name: HEALTH_PORT
    value: "8080"
```

Use Kubernetes Secrets or an equivalent secret-management mechanism for database credentials. The default password in the Python source is intended only as a development default and should not be used in production.

## 16. Dependencies

The consumer requires:

- Python
- `aiokafka`
- `asyncpg`

Example `requirements.txt`:

```text
aiokafka
asyncpg
```

For reproducible deployments, use tested and explicitly pinned dependency versions in the actual project requirements file.


## 17. KEDA Integration

The consumer can be deployed as a Kubernetes Deployment and scaled externally using KEDA.

KEDA is not part of the Python message-processing code. It monitors Kafka consumer group lag and can adjust the number of consumer Deployment replicas according to the configured Kafka scaler and ScaledObject.

The relationship is:

```mermaid
flowchart TD
    K["Kafka Cluster"]
    L["Consumer Group Lag"]
    KEDA["KEDA Kafka Scaler"]
    SO["KEDA ScaledObject"]
    HPA["Kubernetes HPA"]
    DEP["Python Consumer Deployment"]
    PODS["Python Consumer Pods"]
    PG[("PostgreSQL")]

    K -.->|Monitors| L
    L -.-> KEDA
    KEDA --> SO
    SO --> HPA
    HPA -->|Adjusts replica count| DEP
    DEP --> PODS

    K -->|IPFIX Messages| PODS
    PODS -->|Processed records| PG

    classDef kafka fill:#fff0d9,stroke:#e69a32,color:#222
    classDef keda fill:#dceeff,stroke:#3986d8,color:#123
    classDef consumer fill:#e5f7e8,stroke:#45a65a,color:#123
    classDef database fill:#eee7ff,stroke:#9270d9,color:#222

    class K,L kafka
    class KEDA,SO,HPA keda
    class DEP,PODS consumer
    class PG database
```

All consumer replicas should use the same Kafka consumer group ID so that Kafka can distribute topic partitions among them.

The KEDA configuration, including trigger topics, consumer group, lag threshold, minimum replicas, and maximum replicas, is maintained separately from `consumer.py`.

## 18. Summary

This Python consumer provides an asynchronous, partition-aware ingestion component for a multi-cluster IPFIX telemetry pipeline.

Its main responsibilities are:

- Dynamically discovering IPFIX Kafka topics.
- Processing messages concurrently across assigned partitions.
- Validating incoming IPFIX JSON messages.
- Inserting raw IPFIX records into PostgreSQL using batch operations.
- Handling individual database failures with retry and backoff.
- Publishing failed records to a dedicated Kafka DLQ on a best-effort basis.
- Managing Kafka offsets manually.
- Handling partition assignment, revocation, and loss.
- Exposing Kubernetes liveness and readiness endpoints.
- Supporting horizontal scaling through Kafka consumer groups and external KEDA configuration.

The implementation keeps cluster identification, message processing, and database storage generic, allowing additional IPFIX-exporting clusters to be introduced without adding cluster-specific processing logic to the consumer.
