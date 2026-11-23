# Dead Letter Queue (DLQ) processing

> This document explains how the current IPFIX Kafka-to-PostgreSQL
> consumer publishes failed records to the Kafka Dead Letter Queue
> (`ipfix-dlq`), what information is retained, and what happens if DLQ
> publishing itself fails.

------------------------------------------------------------------------

## 1. What is a Dead Letter Queue?

A **Dead Letter Queue (DLQ)** is a separate Kafka topic used to retain
messages that the main processing pipeline cannot successfully process.

If a message is invalid, or PostgreSQL insertion fails after all
configured retries, the consumer attempts to publish a diagnostic record
to `ipfix-dlq`.

### Why is a DLQ useful?

A DLQ helps with:

-   **Troubleshooting:** retain the error type, error message,
    processing stage, and original record.
-   **Failure visibility:** identify the source topic, partition, and
    offset that produced the failure.
-   **Data inspection:** inspect problematic IPFIX messages without
    relying on application logs alone.
-   **Recovery planning:** retain records for later investigation,
    correction, or controlled reprocessing.
-   **Main-pipeline isolation:** avoid retrying a permanently bad
    message forever in the normal processing path.

A DLQ does not automatically repair or replay failed messages. It
provides a place to retain them for investigation and a possible
recovery workflow.

------------------------------------------------------------------------

## 2. DLQ topic configuration

The supplied Kubernetes Job creates the topic with three partitions and
a replication factor of one:

``` yaml
apiVersion: batch/v1
kind: Job
metadata:
  name: kafka-create-topic-ipfix-dlq
  namespace: nok-ipfix
spec:
  backoffLimit: 3
  template:
    spec:
      restartPolicy: OnFailure
      containers:
        - name: kafka-topic
          image: apache/kafka:4.1.0
          command:
            - /bin/bash
            - -c
            - |
              /opt/kafka/bin/kafka-topics.sh \
                --bootstrap-server kafka.nok-ipfix.svc.cluster.local:9092 \
                --create \
                --if-not-exists \
                --topic ipfix-dlq \
                --partitions 3 \
                --replication-factor 1
```

The three partitions provide storage partitions for DLQ records and
allow a future DLQ consumer group to process them in parallel.

**Important:** Three partitions do not create three workers. The current
Python application does not consume the DLQ topic and has no
DLQ-processing workers. It only publishes records to the topic.

------------------------------------------------------------------------

## 3. How the DLQ producer is created

The application creates one shared asynchronous Kafka producer:

``` python
def create_producer():
    logger.info("Creating Kafka DLQ producer")

    return AIOKafkaProducer(
        bootstrap_servers=[KAFKA_BROKER],
        acks="all",
        enable_idempotence=False,
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    )
```

The producer is started in `main()`:

``` python
producer = create_producer()

await producer.start()
producer_started = True
```

Key points:

  -----------------------------------------------------------------------
  Setting                             Meaning
  ----------------------------------- -----------------------------------
  `bootstrap_servers`                 Connects to the configured Kafka
                                      broker

  `acks="all"`                        Requests acknowledgement from all
                                      in-sync replicas

  `value_serializer`                  Converts the Python DLQ dictionary
                                      to JSON bytes

  `enable_idempotence=False`          Producer idempotence is not enabled
                                      in this release
  -----------------------------------------------------------------------

The same producer instance is passed to all partition workers. There is
not a separate producer for each source partition worker.

------------------------------------------------------------------------

## 4. What information is stored in a DLQ record?

The `publish_to_dlq()` function builds a structured record:

``` python
dlq_record = {
    "cluster_id": cluster_id,
    "source": {
        "topic": message.topic,
        "partition": message.partition,
        "offset": message.offset,
        "timestamp": message.timestamp,
    },
    "failure": {
        "stage": error_stage,
        "error_type": type(error).__name__,
        "error_message": str(error),
        "retry_count": retry_count,
        "failed_at": datetime.now(timezone.utc).isoformat(),
    },
    "original_message": original_message,
}
```

  -----------------------------------------------------------------------
  Field                               Purpose
  ----------------------------------- -----------------------------------
  `cluster_id`                        Identifies the source cluster;
                                      derived from the source topic name

  `source.topic`                      Original Kafka topic

  `source.partition`                  Original Kafka partition

  `source.offset`                     Original Kafka message offset

  `source.timestamp`                  Original Kafka message timestamp

  `failure.stage`                     Processing stage where the failure
                                      occurred

  `failure.error_type`                Exception class name

  `failure.error_message`             Error details

  `failure.retry_count`               Number of PostgreSQL attempts;
                                      validation failures use zero

  `failure.failed_at`                 UTC time when the DLQ record was
                                      constructed

  `original_message`                  Original message content, or the
                                      decoded IPFIX JSON object
  -----------------------------------------------------------------------

This metadata makes it possible to trace a DLQ record back to its
original Kafka message.

### Example DLQ record

The following is illustrative:

``` json
{
  "cluster_id": "bng-1",
  "source": {
    "topic": "ipfix-bng-1",
    "partition": 1,
    "offset": 105,
    "timestamp": 1795430000000
  },
  "failure": {
    "stage": "postgres_insert",
    "error_type": "ConnectionDoesNotExistError",
    "error_message": "Connection to PostgreSQL lost",
    "retry_count": 5,
    "failed_at": "2026-11-23T10:00:00+00:00"
  },
  "original_message": {
    "type": "IPFIX",
    "example": "original IPFIX fields are retained here"
  }
}
```

The actual `original_message` contains the original decoded message
fields; the example is abbreviated.

------------------------------------------------------------------------

## 5. Scenario A -- Invalid IPFIX message

Every source message is decoded and validated before PostgreSQL
insertion.

The validation function checks that:

1.  The Kafka message value is not null.
2.  The value can be decoded as UTF-8.
3.  The content is valid JSON.
4.  The JSON value is an object/dictionary.
5.  The `type` field is `IPFIX`.

``` python
def decode_ipfix_message(message):
    if message.value is None:
        raise ValueError("Kafka message contains a null value")

    raw_message = message.value.decode("utf-8")
    data = json.loads(raw_message)

    if not isinstance(data, dict):
        raise ValueError("IPFIX message must be a JSON object")

    if data.get("type") != "IPFIX":
        raise ValueError(
            f"Unexpected message type: {data.get('type')}"
        )

    return data
```

If validation fails, `process_batch()` catches the exception and
attempts to publish the message to DLQ:

``` python
except Exception as exc:
    original_message = (
        message.value.decode("utf-8", errors="replace")
        if message.value is not None
        else None
    )

    await publish_to_dlq_best_effort(
        producer=producer,
        message=message,
        cluster_id=cluster_id,
        error_stage="message_validation",
        error=exc,
        retry_count=0,
        original_message=original_message,
    )
    continue
```

For this scenario:

-   `failure.stage` is `message_validation`.
-   `failure.retry_count` is `0`.
-   PostgreSQL insertion is not attempted for that message.
-   The original content is retained as text where possible. A null
    Kafka value is represented as `null`.

### Validation flow

``` text
Receive source message
        |
        v
Decode and validate
        |
        +---- Valid ----> Add to PostgreSQL batch
        |
        +---- Invalid
                 |
                 v
          Attempt DLQ publish
                 |
                 v
          Continue processing batch
```

------------------------------------------------------------------------

## 6. Scenario B -- PostgreSQL batch fails and individual retries are exhausted

The consumer first attempts to insert valid records as a multi-row
PostgreSQL batch:

``` python
await insert_flow_batch(pool, valid_records)
```

If the batch operation fails, its PostgreSQL transaction is rolled back.
The consumer then falls back to individual insertion with the existing
retry mechanism:

``` python
for cluster_id, message, data in valid_records:
    db_error = await insert_with_retry(
        pool,
        cluster_id,
        message,
        data,
    )
```

The default retry configuration is:

``` python
DB_MAX_RETRIES = int(os.getenv("DB_MAX_RETRIES", "5"))
DB_RETRY_BASE_SECONDS = float(
    os.getenv("DB_RETRY_BASE_SECONDS", "1")
)
DB_RETRY_MAX_SECONDS = float(
    os.getenv("DB_RETRY_MAX_SECONDS", "30")
)
```

The retry mechanism uses exponential backoff with jitter. If an
individual record still fails after all attempts, the consumer attempts
to publish that record to DLQ:

``` python
if db_error is not None:
    await publish_to_dlq_best_effort(
        producer=producer,
        message=message,
        cluster_id=cluster_id,
        error_stage="postgres_insert",
        error=db_error,
        retry_count=DB_MAX_RETRIES,
        original_message=data,
    )
```

For this scenario:

-   `failure.stage` is `postgres_insert`.
-   `failure.retry_count` is the configured maximum number of attempts
    (five by default).
-   The PostgreSQL error is included in the DLQ record.
-   The original decoded IPFIX JSON is retained.

**A failed batch does not automatically send every record to DLQ.** Each
valid record gets an individual retry path first. Only records that
exhaust those retries are sent to DLQ.

### Batch fallback flow

``` text
Valid records
      |
      v
PostgreSQL batch INSERT
      |
      +---- Success ----> Batch stored
      |
      +---- Failure
               |
               v
        Roll back batch transaction
               |
               v
      Retry each record individually
               |
          +----+----+
          |         |
       Success   Retries exhausted
          |         |
          v         v
      Stored    Attempt DLQ publish
```

------------------------------------------------------------------------

## 7. How a message is published to the DLQ

The actual Kafka publishing operation is:

``` python
await asyncio.wait_for(
    producer.send_and_wait(KAFKA_DLQ_TOPIC, value=dlq_record),
    timeout=30,
)
```

-   `send_and_wait()` waits for the send operation and broker
    acknowledgement.
-   `asyncio.wait_for(..., timeout=30)` limits how long this operation
    can wait before raising a timeout exception.

The topic name is configurable:

``` python
KAFKA_DLQ_TOPIC = os.getenv("KAFKA_DLQ_TOPIC", "ipfix-dlq")
```

### Which partition receives a DLQ record?

The current code does not specify a Kafka partition or a message key:

``` python
producer.send_and_wait(
    KAFKA_DLQ_TOPIC,
    value=dlq_record,
)
```

Therefore, aiokafka's default partitioner selects the destination
partition from the available partitions. The application does not
explicitly route a source partition to a corresponding DLQ partition.

For example, a DLQ record originating from source partition 1 is not
necessarily sent to DLQ partition 1.

The three DLQ partitions are storage partitions, not three application
workers.

------------------------------------------------------------------------

## 8. What if publishing to DLQ fails?

The application deliberately uses a best-effort wrapper:

``` python
async def publish_to_dlq_best_effort(
    producer,
    message,
    cluster_id,
    error_stage,
    error,
    retry_count,
    original_message,
):
    try:
        await publish_to_dlq(
            producer=producer,
            message=message,
            cluster_id=cluster_id,
            error_stage=error_stage,
            error=error,
            retry_count=retry_count,
            original_message=original_message,
        )
    except Exception:
        logger.exception(
            "DLQ publishing failed; continuing as configured: "
            "source_topic=%s partition=%s offset=%s",
            message.topic,
            message.partition,
            message.offset,
        )
```

If DLQ publishing fails:

1.  The exception is caught.
2.  An error is written to the application log.
3.  The exception is not propagated to the partition worker.
4.  The batch continues towards its final source-offset commit.

This is intentional for application point-of-view: a DLQ outage should not
freeze a source partition worker.

### Important first-release trade-off

At the end of `process_batch()`, the consumer commits the offset
corresponding to the last message in the batch:

``` python
last_message = messages[-1]
await commit_message(consumer, last_message)
```

Consequently, if a message fails PostgreSQL insertion and DLQ publishing
also fails, the source offset can still be committed. Once committed,
Kafka will not normally replay that message to this consumer group.

**This means the current design prioritizes continued processing over
guaranteed retention of every failed message.** A DLQ publish failure
can result in loss of that failed record from the normal source-topic
replay path.

The same best-effort behaviour applies to invalid messages.

------------------------------------------------------------------------

## 9. Source offset commit behaviour

The source offset is committed only after the worker has resolved every
message in its batch through one of the implemented outcomes:

-   PostgreSQL batch insertion succeeded.
-   Individual PostgreSQL insertion succeeded.
-   Individual insertion was recognized as a duplicate
    (`ON CONFLICT DO NOTHING`).
-   DLQ publishing succeeded.
-   DLQ publishing failed, but the error was logged and processing
    continued.

The commit is performed for the source partition:

``` python
async def commit_message(consumer, message):
    topic_partition = TopicPartition(
        message.topic,
        message.partition,
    )

    await consumer.commit({
        topic_partition: message.offset + 1,
    })
```

The committed value is the **next offset to consume**, which is the
message's offset plus one.

Each partition worker commits its own partition progress. One worker
does not wait for another partition worker to finish its batch before
committing its own offset.

------------------------------------------------------------------------

## 10. DLQ workers and parallelism

The current application has:

-   One shared DLQ producer.
-   Three partitions in the `ipfix-dlq` topic.
-   No DLQ consumer.
-   No DLQ-processing workers.

The source consumer subscription pattern excludes the DLQ topic:

``` python
KAFKA_TOPIC_PATTERN = (
    rf"^(?!{re.escape(KAFKA_DLQ_TOPIC)}$)ipfix-.+$"
)
```

This means the consumer discovers and consumes source IPFIX topics
matching the pattern, but it does not subscribe to `ipfix-dlq`.

### Current architecture

``` text
Source IPFIX topics
        |
        v
Source Kafka consumer
        |
        v
One worker per assigned source partition
        |
        +----------------------+
        |                      |
        v                      v
   PostgreSQL             Failed record
                               |
                               v
                      Shared DLQ producer
                               |
                               v
                         ipfix-dlq
                       /     |     \
                      v      v      v
                     P0     P1     P2

             No DLQ consumer in this release
```

If a future release introduces a separate DLQ consumer group, it can
process the three partitions concurrently with up to three active
consumer instances (subject to partition assignment).

------------------------------------------------------------------------

## 11. Scenario summary

  -----------------------------------------------------------------------
  Scenario          PostgreSQL action DLQ action        Source offset
  ----------------- ----------------- ----------------- -----------------
  Valid message;    Stored or         Not sent          Committed
  batch succeeds    duplicate skipped                   

  Invalid message   Not attempted for Published best    Committed
                    that message      effort            

  Batch fails;      Stored            Not sent          Committed
  individual insert individually                        
  succeeds                                              

  Batch fails;      Individual insert Published best    Committed
  individual        fails             effort            
  retries exhausted                                     

  DLQ publishing    Depends on        Error logged; no  Still committed
  fails             original failure  propagation       
  -----------------------------------------------------------------------

------------------------------------------------------------------------

## 12. First-release behaviour and limitations

The current DLQ implementation provides useful failure capture, but the
following limitations should be understood:

1.  **Best-effort DLQ delivery:** DLQ publishing errors are logged and
    swallowed. The source offset can still be committed.
2.  **No automatic replay:** this application does not read from the DLQ
    or reinsert DLQ records into PostgreSQL.
3.  **No DLQ processing workers:** the three DLQ partitions do not
    create workers by themselves.
4.  **Producer idempotence is disabled:** `enable_idempotence=False`;
    producer-level idempotent publishing is not enabled in this release.
5.  **No explicit partition routing:** the application leaves partition
    selection to aiokafka's default partitioner.
6.  **Replication factor is one in the supplied topic manifest:**
    `acks="all"` does not provide multi-replica fault tolerance when the
    topic has only one replica.

These are release characteristics, not claims that the DLQ guarantees
recovery.

------------------------------------------------------------------------

## 13. Key takeaways

-   The DLQ is a separate Kafka topic named `ipfix-dlq`.
-   It stores failed-message details and the original message.
-   Invalid messages are sent to DLQ without attempting PostgreSQL
    insertion.
-   Valid messages are sent to DLQ only after the batch fails and their
    individual PostgreSQL retries are exhausted.
-   One shared asynchronous producer publishes DLQ records.
-   Kafka's default partitioner chooses among the three DLQ partitions
    because no key or partition is specified.
-   There are no DLQ consumers or DLQ workers in the current release.
-   DLQ publishing is best effort. If publishing fails, the error is
    logged and source processing continues; the source offset can still
    be committed.

**The purpose of the DLQ in this first release is to make processing
failures visible and retain failed records when Kafka accepts the DLQ
publish, without allowing DLQ publishing problems to block the main
IPFIX consumer.**
