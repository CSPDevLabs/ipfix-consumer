# How Partition Workers Are Automatically Created

This document explains which component discovers Kafka partitions, how those partitions are assigned to a consumer instance, and how the Python application creates one asyncio worker for every partition assigned to it.

## 1. The overall idea

There are two separate responsibilities:

1. **Kafka and `aiokafka` discover and assign partitions.**
2. **The Python application creates worker tasks for the partitions assigned to it.**

The application receives the partition-assignment callback and uses `asyncio.create_task()` to create the workers.

## 2. Which component discovers the topics and partitions?

The code creates an `AIOKafkaConsumer` and subscribes to topics using a regular-expression pattern:

```python
KAFKA_TOPIC_PATTERN = rf"^(?!{re.escape(KAFKA_DLQ_TOPIC)}$)ipfix-.+$"
```

The consumer subscribes using:

```python
consumer.subscribe(
    pattern=KAFKA_TOPIC_PATTERN,
    listener=worker_manager,
)
```

This pattern matches topics whose names begin with `ipfix-`, while excluding the exact configured DLQ topic. For example, `ipfix-bng-1` and `ipfix-dia-1` match; `ipfix-dlq` is excluded when that is the configured DLQ name.

`AIOKafkaConsumer` obtains topic and partition metadata from Kafka. With a pattern subscription, it can discover matching topics as metadata is refreshed.

The configured metadata refresh interval is:

```python
KAFKA_METADATA_MAX_AGE_MS = int(
    os.getenv("KAFKA_METADATA_MAX_AGE_MS", "30000")
)
```

The default is 30,000 milliseconds (30 seconds). This is a metadata refresh setting; it does **not** guarantee that a new topic will be discovered and assigned at exactly the 30-second mark. Discovery and assignment also depend on metadata refresh and the consumer-group rebalance lifecycle.

### Topic discovery sequence

```mermaid
sequenceDiagram
    participant App as Python application
    participant Consumer as AIOKafkaConsumer
    participant Kafka as Kafka broker

    App->>Consumer: subscribe(pattern="ipfix-*")
    Consumer->>Kafka: Request topic/partition metadata
    Kafka-->>Consumer: Matching topics and partitions
    Note over Consumer: Consumer tracks matching topic metadata
    Kafka-->>Consumer: Metadata changes / new matching topic
    Consumer->>Kafka: Refresh metadata
    Kafka-->>Consumer: Updated topic/partition metadata
```


## 3. Who assigns partitions to the consumer instance?

The consumer belongs to a Kafka consumer group:

```python
KAFKA_GROUP_ID = os.getenv(
    "KAFKA_GROUP_ID",
    "ipfix-postgres-consumer",
)
```

The consumer is configured with:

```python
partition_assignment_strategy=[RoundRobinPartitionAssignor]
```

`RoundRobinPartitionAssignor` determines how available partitions are distributed among the consumer instances in the group.


Suppose there are two topics, each with three partitions:

```text
Topic: ipfix-bng-1
    Partition 0
    Partition 1
    Partition 2

Topic: ipfix-dia-1
    Partition 0
    Partition 1
    Partition 2
```

That gives Kafka six topic-partitions in total.

If one consumer instance owns all six partitions, its assignment looks like this:

```mermaid
flowchart TB
    K[Kafka consumer group] --> C1[Consumer instance / Pod 1]
    C1 --> A[ipfix-bng-1, partition 0]
    C1 --> B[ipfix-bng-1, partition 1]
    C1 --> C[ipfix-bng-1, partition 2]
    C1 --> D[ipfix-dia-1, partition 0]
    C1 --> E[ipfix-dia-1, partition 1]
    C1 --> F[ipfix-dia-1, partition 2]
```

With multiple consumer instances, Kafka distributes those six partitions among the instances. Each instance creates workers only for the partitions assigned to it.

For example, an illustrative two-instance distribution could look like this:

```mermaid
flowchart TB
    K[Kafka consumer group] --> C1[Consumer instance / Pod 1]
    K --> C2[Consumer instance / Pod 2]

    C1 --> A[ipfix-bng-1, partition 0]
    C1 --> B[ipfix-bng-1, partition 2]
    C1 --> C[ipfix-dia-1, partition 1]

    C2 --> D[ipfix-bng-1, partition 1]
    C2 --> E[ipfix-dia-1, partition 0]
    C2 --> F[ipfix-dia-1, partition 2]
```

This is an illustrative distribution. The exact assignment depends on group membership, subscriptions, partitions, and the assignor.

## 4. Where are the Python workers actually created?

The application implements a rebalance listener:

```python
class PartitionWorkerManager(ConsumerRebalanceListener):
    def __init__(self, ...):
        self.queues = {}
        self.tasks = {}
```

The manager maintains two dictionaries:

- `self.queues`: one message queue for each assigned `TopicPartition`.
- `self.tasks`: one asyncio task for each assigned `TopicPartition`.

The dictionaries are keyed by `TopicPartition` (topic + partition), not just the partition number.

That matters because these are different partitions:

```text
ipfix-bng-1, partition 0
ipfix-dia-1, partition 0
```

Even though both have partition number `0`, they belong to different topics and have different `TopicPartition` identities.

### Worker creation diagram

```mermaid
flowchart TD
    A[Kafka assigns partitions to consumer] --> B[aiokafka calls on_partitions_assigned]
    B --> C{For each assigned TopicPartition}
    C --> D[Create asyncio.Queue]
    D --> E[Store queue in self.queues]
    E --> F[Call asyncio.create_task]
    F --> G[Start partition_worker coroutine]
    G --> H[Store task in self.tasks]
    H --> C
    C -->|All assigned partitions processed| I[Worker tasks are running]
```


## 5. How do messages reach the correct worker?

The dispatcher is like a traffic controller. It receives messages from Kafka and sends each message to the correct partition worker. It does not process the message or write anything to PostgreSQL. It continuously reads messages from the Kafka consumer:

```python
async def dispatch_messages(consumer, worker_manager):
    async for message in consumer:
        topic_partition = TopicPartition(
            message.topic,
            message.partition,
        )

        queue = worker_manager.queues.get(topic_partition)

        if queue is None:
            raise RuntimeError(
                f"No worker queue found for {topic_partition}"
            )

        await queue.put(message)
```

The dispatcher does not insert records into PostgreSQL. Its job is to route each message to the queue belonging to that message's topic-partition.


### Message-routing diagram

```mermaid
flowchart TD
    A[Kafka messages received by dispatcher] --> B{Read message topic and partition}
    B --> C[Build TopicPartition key]
    C --> D[Look up matching queue]
    D --> E[Queue for topic A / partition 0]
    D --> F[Queue for topic A / partition 1]
    D --> G[Queue for topic B / partition 0]
    E --> H[Worker A / partition 0]
    F --> I[Worker A / partition 1]
    G --> J[Worker B / partition 0]
```

Because the queue lookup uses both topic and partition, messages are routed to the correct worker even when different topics have the same partition number.

## 6. What does each worker do?

Each `partition_worker()` runs independently as an asyncio task.

The worker:

1. Waits for messages in its own partition queue.
2. Collects up to the configured batch size (default: 10).
3. Attempts a multi-row PostgreSQL insert for the batch.
4. If the batch fails, falls back to individual inserts using the existing retry mechanism.
5. Handles messages that fail validation or exhaust database retries according to the DLQ policy.
6. Commits the resolved offset for its own partition.
7. Repeats the process.

```mermaid
flowchart TD
    A[Partition worker starts] --> B[Wait for message in its own queue]
    B --> C[Collect up to 10 messages]
    C --> D[Process batch]
    D --> E{Batch insert successful?}
    E -->|Yes| F[Commit PostgreSQL transaction]
    E -->|No| G[Rollback batch transaction]
    G --> H[Retry valid messages individually]
    H --> I[Send exhausted failures to DLQ best effort]
    F --> J[Commit source Kafka offset]
    I --> J
    J --> B
```

A worker processes its own partition sequentially. Different partition workers can make progress concurrently because they are separate asyncio tasks and yield control while awaiting I/O.

For example:

```text
Worker: ipfix-bng-1 / partition 0
    Batch 1 -> PostgreSQL -> commit its offset
    Batch 2 -> PostgreSQL -> commit its offset
    Batch 3 -> PostgreSQL -> commit its offset

Worker: ipfix-bng-1 / partition 1
    Batch 1 -> PostgreSQL -> commit its offset
    Batch 2 -> PostgreSQL -> commit its offset

Worker: ipfix-dia-1 / partition 0
    Batch 1 -> PostgreSQL -> commit its offset
    Batch 2 -> PostgreSQL -> commit its offset
```

One worker does not have to wait for another worker to finish its batch. Each worker manages its own partition's processing and offset commits.

## 7. What happens when partitions are revoked or lost?

Kafka can rebalance a consumer group when membership or partition assignments change. The listener handles this lifecycle.

| Callback | Meaning | Worker action |
|---|---|---|
| `on_partitions_assigned()` | Partitions are assigned to this consumer | Create queues and worker tasks |
| `on_partitions_revoked()` | This consumer is about to give up partitions | Drain queued work while ownership is still held, then stop the relevant workers |
| `on_partitions_lost()` | Ownership has already been lost | Cancel the relevant workers |

### Rebalance lifecycle

```mermaid
flowchart TD
    A[Consumer starts] --> B[Kafka assigns partitions]
    B --> C[on_partitions_assigned]
    C --> D[Create queues and worker tasks]
    D --> E[Workers process messages]
    E --> F{Rebalance event?}
    F -->|No| E
    F -->|Partitions revoked| G[Drain queued messages while still owner]
    G --> H[Stop workers for revoked partitions]
    H --> I[Kafka assigns partitions again]
    I --> C
    F -->|Partitions lost| J[Cancel workers for lost partitions]
```

This is how the application adapts when Kafka changes which partitions belong to a consumer instance.


## 8. Which component is responsible for what?

| Component | Responsibility |
|---|---|
| Kafka broker | Stores topics, partitions, and messages; coordinates consumer-group membership and assignment |
| `AIOKafkaConsumer` | Subscribes to topics, fetches messages, participates in group management, and exposes assigned partitions |
| `RoundRobinPartitionAssignor` | Determines how partitions are distributed among consumer instances |
| `ConsumerRebalanceListener` | Notifies the application when partitions are assigned, revoked, or lost |
| `PartitionWorkerManager` | Maintains per-partition queues and worker tasks |
| `asyncio.Queue` | Buffers messages for an individual partition worker |
| `asyncio.create_task()` | Creates the Python asyncio worker task |
| `dispatch_messages()` | Routes each received message to the queue for its topic-partition |
| `partition_worker()` | Processes batches for its assigned partition |
| `asyncpg` pool | Provides PostgreSQL connections for concurrent database operations |

## 9. Final flowchart

```mermaid
flowchart TD
    A[Kafka has matching ipfix topics and partitions] --> B[AIOKafkaConsumer discovers metadata]
    B --> C[Kafka consumer group assigns partitions]
    C --> D[aiokafka invokes assignment callback]
    D --> E[PartitionWorkerManager receives assigned partitions]
    E --> F[Create one queue per TopicPartition]
    F --> G[asyncio.create_task per TopicPartition]
    G --> H[One worker coroutine per assigned partition]
    H --> I[Dispatcher routes messages to the matching queue]
    I --> J[Workers batch, persist, retry, and commit independently]
```

That is how the consumer can automatically adapt to matching IPFIX topics and their partitions without hardcoding a worker count or manually creating a worker for every topic-partition.
