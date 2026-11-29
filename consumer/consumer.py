import asyncio
import json
import logging
import os
import random
import re
from datetime import datetime, timezone

import asyncpg
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.coordinator.assignors.roundrobin import RoundRobinPartitionAssignor
from aiokafka.abc import ConsumerRebalanceListener
from aiokafka.structs import TopicPartition


# ---------------------------------------------------------------------
# Kafka configuration
# ---------------------------------------------------------------------

KAFKA_BROKER = os.getenv(
    "KAFKA_BROKER",
    "kafka.nok-ipfix.svc.cluster.local:9092",
)
KAFKA_GROUP_ID = os.getenv(
    "KAFKA_GROUP_ID",
    "ipfix-postgres-consumer",
)
KAFKA_DLQ_TOPIC = os.getenv("KAFKA_DLQ_TOPIC", "ipfix-dlq")
KAFKA_METADATA_MAX_AGE_MS = int(
    os.getenv("KAFKA_METADATA_MAX_AGE_MS", "30000")
)
KAFKA_TOPIC_PATTERN = (
    rf"^(?!{re.escape(KAFKA_DLQ_TOPIC)}$)ipfix-.+$"
)


# ---------------------------------------------------------------------
# PostgreSQL configuration
# ---------------------------------------------------------------------

POSTGRES_HOST = os.getenv(
    "POSTGRES_HOST",
    "ipfix-postgres.nok-ipfix.svc.cluster.local",
)
POSTGRES_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
POSTGRES_DB = os.getenv("POSTGRES_DB", "ipfix")
POSTGRES_USER = os.getenv("POSTGRES_USER", "ipfix")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "ipfix-playground")

DB_MAX_RETRIES = int(os.getenv("DB_MAX_RETRIES", "5"))
DB_RETRY_BASE_SECONDS = float(
    os.getenv("DB_RETRY_BASE_SECONDS", "1")
)
DB_RETRY_MAX_SECONDS = float(
    os.getenv("DB_RETRY_MAX_SECONDS", "30")
)

# A pool with multiple connections allows different partition workers
# to perform PostgreSQL operations concurrently.
DB_POOL_MIN_SIZE = int(os.getenv("DB_POOL_MIN_SIZE", "1"))
DB_POOL_MAX_SIZE = int(os.getenv("DB_POOL_MAX_SIZE", "10"))

# Bound per-partition buffering so a slow database cannot grow memory forever.
PARTITION_QUEUE_MAXSIZE = int(
    os.getenv("PARTITION_QUEUE_MAXSIZE", "1000")
)

# Each partition worker batches only messages from its own queue.
BATCH_SIZE = max(1, int(os.getenv("BATCH_SIZE", "10")))
BATCH_COLLECTION_TIMEOUT_SECONDS = max(
    0.0,
    float(os.getenv("BATCH_COLLECTION_TIMEOUT_SECONDS", "0.1")),
)

# Startup dependency retry configuration
STARTUP_MAX_ATTEMPTS = 3
STARTUP_RETRY_DELAY_SECONDS = 5


# ---------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------
# Kubernetes health checks
# ---------------------------------------------------------------------

HEALTH_PORT = int(os.getenv("HEALTH_PORT", "8080"))
HEALTH_READY = False
HEALTH_SHUTTING_DOWN = False

async def health_check_handler(reader, writer):
    try:
        request = await asyncio.wait_for(
            reader.readline(),
            timeout=2,
        )

        parts = request.decode("utf-8").strip().split()

        if len(parts) < 2:
            status = "400 Bad Request"
        elif parts[1] == "/health/live":
            status = "200 OK"
        elif parts[1] == "/health/ready":
            status = (
                "200 OK"
                if HEALTH_READY and not HEALTH_SHUTTING_DOWN
                else "503 Service Unavailable"
            )
        else:
            status = "404 Not Found"

        body = b"OK\n" if status == "200 OK" else b"NOT READY\n"

        response = (
            f"HTTP/1.1 {status}\r\n"
            "Content-Type: text/plain\r\n"
            f"Content-Length: {len(body)}\r\n"
            "Connection: close\r\n"
            "\r\n"
        ).encode("utf-8") + body

        writer.write(response)
        await writer.drain()

    except (asyncio.TimeoutError, ConnectionError):
        pass

    finally:
        writer.close()
        try:
            await writer.wait_closed()
        except ConnectionError:
            pass

# ---------------------------------------------------------------------
# PostgreSQL connection pool
# ---------------------------------------------------------------------

async def create_postgres_pool():
    logger.info(
        "Connecting to PostgreSQL %s:%s/%s",
        POSTGRES_HOST,
        POSTGRES_PORT,
        POSTGRES_DB,
    )

    pool = await asyncpg.create_pool(
        host=POSTGRES_HOST,
        port=POSTGRES_PORT,
        database=POSTGRES_DB,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD,
        min_size=DB_POOL_MIN_SIZE,
        max_size=DB_POOL_MAX_SIZE,
        timeout=5,
    )

    logger.info(
        "Connected to PostgreSQL (pool min_size=%s, max_size=%s)",
        DB_POOL_MIN_SIZE,
        DB_POOL_MAX_SIZE,
    )
    return pool


# ---------------------------------------------------------------------
# Generic IPFIX storage
# ---------------------------------------------------------------------

async def insert_flow(connection, cluster_id, message, data):
    # TABLE CONTRACT PRESERVED:
    # Same table, columns, conflict key, and values as supplied.
    # This consumer file contains no CREATE TABLE statement.
    sql = """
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
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8::jsonb)
        ON CONFLICT (
            source_topic,
            source_partition,
            source_offset
        ) DO NOTHING
    """

    device = (
        data.get("sampler_address")
        or data.get("device")
        or data.get("exporter_name")
    )

    values = (
        cluster_id,
        device,
        message.topic,
        message.partition,
        message.offset,
        data.get("time_received_ns"),
        data.get("observation_domain_id"),
        json.dumps(data),
    )

    command_status = await connection.execute(sql, *values)
    return command_status.endswith(" 1")


async def insert_flow_batch(pool, records):
    """
    Insert a batch in one PostgreSQL transaction using one multi-row INSERT.

    Each record is (cluster_id, message, data). The table, columns, values,
    JSONB conversion, and ON CONFLICT key match insert_flow().
    """
    if not records:
        return

    values = []
    placeholders = []

    for record_index, (cluster_id, message, data) in enumerate(records):
        device = (
            data.get("sampler_address")
            or data.get("device")
            or data.get("exporter_name")
        )

        row_values = (
            cluster_id,
            device,
            message.topic,
            message.partition,
            message.offset,
            data.get("time_received_ns"),
            data.get("observation_domain_id"),
            json.dumps(data),
        )
        values.extend(row_values)

        first_parameter = record_index * 8 + 1
        placeholders.append(
            "("
            + ", ".join(
                f"${parameter}"
                for parameter in range(first_parameter, first_parameter + 7)
            )
            + f", ${first_parameter + 7}::jsonb)"
        )

    sql = """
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
        VALUES
    """ + ",\n".join(placeholders) + """
        ON CONFLICT (
            source_topic,
            source_partition,
            source_offset
        ) DO NOTHING
    """

    async with pool.acquire() as connection:
        async with connection.transaction():
            await connection.execute(sql, *values)


# ---------------------------------------------------------------------
# Database insertion with retry and exponential backoff
# ---------------------------------------------------------------------

async def insert_with_retry(pool, cluster_id, message, data):
    for attempt in range(1, DB_MAX_RETRIES + 1):
        try:
            async with pool.acquire() as connection:
                async with connection.transaction():
                    inserted = await insert_flow(
                        connection,
                        cluster_id,
                        message,
                        data,
                    )

            if inserted:
                logger.info(
                    "Stored IPFIX record: cluster=%s topic=%s "
                    "partition=%s offset=%s",
                    cluster_id,
                    message.topic,
                    message.partition,
                    message.offset,
                )
            else:
                logger.info(
                    "Duplicate IPFIX record skipped: cluster=%s "
                    "topic=%s partition=%s offset=%s",
                    cluster_id,
                    message.topic,
                    message.partition,
                    message.offset,
                )
            return None

        except Exception as exc:
            logger.error(
                "PostgreSQL attempt %s/%s failed: %s",
                attempt,
                DB_MAX_RETRIES,
                exc,
            )

            if attempt == DB_MAX_RETRIES:
                return exc

            maximum_delay = min(
                DB_RETRY_MAX_SECONDS,
                DB_RETRY_BASE_SECONDS * (2 ** (attempt - 1)),
            )
            retry_delay = random.uniform(0, maximum_delay)

            logger.info(
                "Retrying PostgreSQL in %.2f seconds",
                retry_delay,
            )
            await asyncio.sleep(retry_delay)

    return RuntimeError("Database retries exhausted")


# ---------------------------------------------------------------------
# Kafka setup
# ---------------------------------------------------------------------

def create_consumer():
    logger.info("Connecting to Kafka: %s", KAFKA_BROKER)

    return AIOKafkaConsumer(
        bootstrap_servers=[KAFKA_BROKER],
        group_id=KAFKA_GROUP_ID,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        metadata_max_age_ms=KAFKA_METADATA_MAX_AGE_MS,
        partition_assignment_strategy=[RoundRobinPartitionAssignor],
    )


# ---------------------------------------------------------------------
# Startup retry helper
# ---------------------------------------------------------------------

async def start_with_retry(operation_name, operation):
    for attempt in range(1, STARTUP_MAX_ATTEMPTS + 1):
        try:
            logger.info(
                "Startup: %s (attempt %s/%s)",
                operation_name,
                attempt,
                STARTUP_MAX_ATTEMPTS,
            )

            result = await operation()

            logger.info("Startup successful: %s", operation_name)
            return result

        except Exception:
            logger.exception(
                "Startup failed: %s (attempt %s/%s)",
                operation_name,
                attempt,
                STARTUP_MAX_ATTEMPTS,
            )

            if attempt == STARTUP_MAX_ATTEMPTS:
                raise

            logger.info(
                "Retrying %s in %s seconds",
                operation_name,
                STARTUP_RETRY_DELAY_SECONDS,
            )

            await asyncio.sleep(STARTUP_RETRY_DELAY_SECONDS)

def create_producer():
    logger.info("Creating Kafka DLQ producer")

    return AIOKafkaProducer(
        bootstrap_servers=[KAFKA_BROKER],
        acks="all",
        enable_idempotence=False,
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    )


# ---------------------------------------------------------------------
# DLQ publishing
# ---------------------------------------------------------------------

async def publish_to_dlq(
    producer,
    message,
    cluster_id,
    error_stage,
    error,
    retry_count,
    original_message,
):
    # DLQ record structure preserved.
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

    # Do not commit the source offset until this broker acknowledgement
    # has been received.
    await asyncio.wait_for(
        producer.send_and_wait(KAFKA_DLQ_TOPIC, value=dlq_record),
        timeout=30,
    )

    logger.error(
        "Published failed record to DLQ: cluster=%s "
        "source_topic=%s partition=%s offset=%s",
        cluster_id,
        message.topic,
        message.partition,
        message.offset,
    )


# ---------------------------------------------------------------------
# Kafka offset commit
# ---------------------------------------------------------------------

async def commit_message(consumer, message):
    topic_partition = TopicPartition(message.topic, message.partition)

    # Commit the next offset, and only for this message's partition.
    await consumer.commit({
        topic_partition: message.offset + 1,
    })

    logger.debug(
        "Committed Kafka offset: topic=%s partition=%s offset=%s",
        message.topic,
        message.partition,
        message.offset + 1,
    )


# ---------------------------------------------------------------------
# Message validation and batch processing
# ---------------------------------------------------------------------

def decode_ipfix_message(message):
    """Decode and validate one Kafka message without touching the database."""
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


async def publish_to_dlq_best_effort(
    producer,
    message,
    cluster_id,
    error_stage,
    error,
    retry_count,
    original_message,
):
    """
    DLQ failure is deliberately non-fatal for this first release.
    The caller will continue and the batch offset can be committed.
    """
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


async def process_batch(consumer, producer, pool, messages):
    """
    Resolve every message in this worker's batch, then commit one offset
    for the last message in the partition-ordered batch.
    """
    valid_records = []

    for message in messages:
        cluster_id = message.topic.removeprefix("ipfix-")

        try:
            data = decode_ipfix_message(message)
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

        valid_records.append((cluster_id, message, data))

    if valid_records:
        try:
            await insert_flow_batch(pool, valid_records)

            logger.info(
                "PostgreSQL batch stored: records=%s topic=%s partition=%s "
                "first_offset=%s last_offset=%s",
                len(valid_records),
                messages[0].topic,
                messages[0].partition,
                valid_records[0][1].offset,
                valid_records[-1][1].offset,
            )

        except Exception:
            logger.exception(
                "PostgreSQL batch INSERT failed; falling back to "
                "individual retry handling: topic=%s partition=%s "
                "records=%s",
                messages[0].topic,
                messages[0].partition,
                len(valid_records),
            )

            # The batch transaction has rolled back. Recover each record
            # independently using the existing retry/backoff mechanism.
            for cluster_id, message, data in valid_records:
                db_error = await insert_with_retry(
                    pool,
                    cluster_id,
                    message,
                    data,
                )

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

    # All messages in this batch now have a terminal outcome:
    # PostgreSQL success, successful DLQ publication, or logged DLQ failure.
    # Commit only the final offset after every message has been resolved.
    last_message = messages[-1]
    await commit_message(consumer, last_message)


# ---------------------------------------------------------------------
# Partition workers and Kafka rebalance handling
# ---------------------------------------------------------------------

class PartitionWorkerManager(ConsumerRebalanceListener):
    def __init__(self, consumer, producer, pool, fatal_error):
        self.consumer = consumer
        self.producer = producer
        self.pool = pool
        self.fatal_error = fatal_error

        # Keyed by TopicPartition, not just partition number:
        # partition 0 from two different topics is two separate workers.
        self.queues = {}
        self.tasks = {}

    async def on_partitions_assigned(self, assigned):
        for topic_partition in assigned:
            if topic_partition in self.tasks:
                continue

            queue = asyncio.Queue(maxsize=PARTITION_QUEUE_MAXSIZE)
            self.queues[topic_partition] = queue

            self.tasks[topic_partition] = asyncio.create_task(
                self.partition_worker(topic_partition, queue),
                name=(
                    f"ipfix-worker-{topic_partition.topic}-"
                    f"{topic_partition.partition}"
                ),
            )

            logger.info(
                "Started partition worker: topic=%s partition=%s",
                topic_partition.topic,
                topic_partition.partition,
            )

    async def on_partitions_revoked(self, revoked):
        logger.info("Kafka partitions being revoked: %s", revoked)

        for topic_partition in revoked:
            # Still owns these partitions during the revoke callback.
            # Finish queued messages before relinquishing them.
            await self.stop_partition_worker(
                topic_partition,
                drain=True,
            )

    async def on_partitions_lost(self, lost):
        logger.warning("Kafka partitions lost: %s", lost)

        # Ownership is already lost. Cancel workers; do not try to drain
        # messages or commit offsets for partitions no longer owned.
        for topic_partition in lost:
            await self.stop_partition_worker(
                topic_partition,
                drain=False,
            )

    async def partition_worker(self, topic_partition, queue):
        while True:
            first_message = await queue.get()

            if first_message is None:
                queue.task_done()
                return

            batch = [first_message]
            stop_after_batch = False

            # Give the dispatcher a short window to fill this worker's
            # batch. The timeout ensures low-volume traffic is not held
            # indefinitely waiting for BATCH_SIZE messages.
            while len(batch) < BATCH_SIZE:
                try:
                    if BATCH_COLLECTION_TIMEOUT_SECONDS == 0:
                        message = queue.get_nowait()
                    else:
                        message = await asyncio.wait_for(
                            queue.get(),
                            timeout=BATCH_COLLECTION_TIMEOUT_SECONDS,
                        )
                except asyncio.QueueEmpty:
                    break
                except asyncio.TimeoutError:
                    break

                if message is None:
                    # Finish the messages already collected before exiting.
                    stop_after_batch = True
                    break

                batch.append(message)

            try:
                logger.debug(
                    "Processing batch: topic=%s partition=%s "
                    "batch_size=%s first_offset=%s last_offset=%s",
                    topic_partition.topic,
                    topic_partition.partition,
                    len(batch),
                    batch[0].offset,
                    batch[-1].offset,
                )

                # One worker processes its own partition sequentially.
                # Different partition workers continue concurrently.
                await process_batch(
                    self.consumer,
                    self.producer,
                    self.pool,
                    batch,
                )

            except asyncio.CancelledError:
                raise

            except Exception as exc:
                logger.exception(
                    "Partition worker failed: topic=%s partition=%s",
                    topic_partition.topic,
                    topic_partition.partition,
                )

                # In particular, a Kafka commit failure is fatal. Do not
                # process a later batch and risk committing past this one.
                if not self.fatal_error.done():
                    self.fatal_error.set_exception(exc)
                return

            finally:
                for _ in batch:
                    queue.task_done()

            if stop_after_batch:
                queue.task_done()
                return

    async def stop_partition_worker(self, topic_partition, drain):
        queue = self.queues.get(topic_partition)
        task = self.tasks.get(topic_partition)

        if queue is None or task is None:
            return

        if drain and not self.fatal_error.done() and not task.done():
            join_task = asyncio.create_task(queue.join())

            done, _ = await asyncio.wait(
                {join_task, self.fatal_error},
                return_when=asyncio.FIRST_COMPLETED,
            )

            if join_task in done:
                queue.put_nowait(None)
                await task
            else:
                join_task.cancel()
                await asyncio.gather(join_task, return_exceptions=True)
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)

        else:
            if not task.done():
                task.cancel()

            await asyncio.gather(task, return_exceptions=True)

            # These queued copies were not committed; Kafka can replay them.
            while True:
                try:
                    queue.get_nowait()
                    queue.task_done()
                except asyncio.QueueEmpty:
                    break

        self.queues.pop(topic_partition, None)
        self.tasks.pop(topic_partition, None)

        logger.info(
            "Stopped partition worker: topic=%s partition=%s",
            topic_partition.topic,
            topic_partition.partition,
        )

    async def stop_all(self, drain):
        for topic_partition in list(self.tasks):
            await self.stop_partition_worker(
                topic_partition,
                drain=drain,
            )


# ---------------------------------------------------------------------
# Dispatcher
# ---------------------------------------------------------------------

async def dispatch_messages(consumer, worker_manager):
    # The dispatcher only routes messages. It does not process or commit.
    async for message in consumer:
        topic_partition = TopicPartition(
            message.topic,
            message.partition,
        )

        queue = worker_manager.queues.get(topic_partition)

        if queue is None:
            # Fail rather than silently lose a message if assignment state
            # and worker state unexpectedly disagree.
            raise RuntimeError(
                "No worker exists for assigned partition "
                f"{message.topic}[{message.partition}]"
            )

        await queue.put(message)


# ---------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------

async def main():
    global HEALTH_READY, HEALTH_SHUTTING_DOWN
    HEALTH_READY = False
    HEALTH_SHUTTING_DOWN = False

    consumer = create_consumer()
    producer = create_producer()

    pool = None
    producer_started = False
    consumer_started = False
    worker_manager = None
    dispatcher_task = None
    fatal_error = None
    health_server = None

    try:
        health_server = await asyncio.start_server(
            health_check_handler,
            "0.0.0.0",
            HEALTH_PORT,
        )
        
        logger.info("Health server listening on port %s", HEALTH_PORT)
        
        # Kafka producer: direct startup, no application-level retry.
        await producer.start()
        producer_started = True

        pool = await start_with_retry(
            "PostgreSQL connection pool",
            create_postgres_pool,
        )

        fatal_error = asyncio.get_running_loop().create_future()

        worker_manager = PartitionWorkerManager(
            consumer,
            producer,
            pool,
            fatal_error,
        )

        # Regex topic discovery and dynamic worker creation on assignment.
        consumer.subscribe(
            pattern=KAFKA_TOPIC_PATTERN,
            listener=worker_manager,
        )

        logger.info(
            "Subscribed to IPFIX topic pattern: %s",
            KAFKA_TOPIC_PATTERN,
        )
        logger.info(
            "Kafka metadata refresh interval: %s ms",
            KAFKA_METADATA_MAX_AGE_MS,
        )
        logger.info(
            "Kafka partition assignment strategy: RoundRobinPartitionAssignor"
        )

        # Kafka consumer: direct startup, no application-level retry.
        await consumer.start()
        consumer_started = True

        dispatcher_task = asyncio.create_task(
            dispatch_messages(consumer, worker_manager),
            name="ipfix-message-dispatcher",
        )

        HEALTH_READY = True
        logger.info("IPFIX consumer is ready")

        done, _ = await asyncio.wait(
            {dispatcher_task, fatal_error},
            return_when=asyncio.FIRST_COMPLETED,
        )

        if fatal_error in done:
            raise fatal_error.exception()

        # Propagate an unexpected dispatcher exit.
        await dispatcher_task

    finally:
        HEALTH_READY = False
        HEALTH_SHUTTING_DOWN = True
        if dispatcher_task is not None and not dispatcher_task.done():
            dispatcher_task.cancel()
            await asyncio.gather(
                dispatcher_task,
                return_exceptions=True,
            )

        if worker_manager is not None:
            # On fatal failure, do not drain queued records. They remain
            # uncommitted and are eligible for Kafka replay.
            drain_workers = (
                fatal_error is None or not fatal_error.done()
            )
            await worker_manager.stop_all(drain=drain_workers)

        if consumer_started:
            await consumer.stop()

        if pool is not None:
            await pool.close()

        if producer_started:
            await producer.stop()
        
        if health_server is not None:
            health_server.close()
            await health_server.wait_closed()


if __name__ == "__main__":
    asyncio.run(main())
