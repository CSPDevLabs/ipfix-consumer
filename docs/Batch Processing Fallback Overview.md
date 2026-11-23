# Batch Processing Fallback Overview

**Batch processing is the normal path. Individual message processing is
the fallback path, used only when the batch INSERT fails.**

This implementation is designed to get the performance benefit of batch
processing without losing the existing individual retry mechanism.

# 1. Normal batch processing (when everything works)

Suppose Kafka delivers these 10 messages to one partition worker.

### Step 1: Collect messages

``` text
                 Kafka partition 0
             ┌────┬────┬────┬────┬────┐
             │  1 │  2 │  3 │  4 │  5 │
             ├────┼────┼────┼────┼────┤
             │  6 │  7 │  8 │  9 │ 10 │
             └────┴────┴────┴────┴────┘
                    10 messages
                         |
                         v
```

### Step 2: One worker collects up to 10 messages

``` text
             ┌─────────────────────────┐
             │    Partition Worker 0   │
             │                         │
             │ Collects from its own   │
             │ internal queue          │
             │                         │
             │ BATCH_SIZE = 10         │
             └─────────────────────────┘
                         |
                         v
```

The worker collects messages from its own internal queue. The collection
timeout ensures low-volume traffic is not held indefinitely while
waiting for a full batch.

### Step 3: One multi-row INSERT into PostgreSQL

``` text
             ┌─────────────────────────┐
             │     ONE database       │
             │       operation        │
             └─────────────────────────┘

INSERT INTO ipfix_flows (...)
VALUES
    (...message 1...),
    (...message 2...),
    (...message 3...),
    (...message 4...),
    (...message 5...),
    (...message 6...),
    (...message 7...),
    (...message 8...),
    (...message 9...),
    (...message 10...)
ON CONFLICT (...) DO NOTHING;
```

### Step 4: PostgreSQL transaction commits

``` text
             ┌─────────────────────────┐
             │  All 10 records handled │
             │       successfully      │
             │                         │
             │ PostgreSQL COMMIT       │
             └─────────────────────────┘
                         |
                         v
```

PostgreSQL commits the transaction. There is no need to execute 10
separate INSERT operations.

### Step 5: Kafka offset commit

``` text
             ┌─────────────────────────┐
             │   Commit Kafka offset   │
             │           10            │
             └─────────────────────────┘
```

This tells Kafka that offsets 0--9 have been resolved.

That's the normal execution path.

# 2. Batch fallback (ONLY when batch INSERT fails)

Now let's consider a different situation.

You collected 10 messages, but PostgreSQL rejects the multi-row INSERT.

For example:

-   A database constraint violation.
-   A particular record contains data PostgreSQL cannot accept.
-   A data-related issue causes the entire SQL statement to fail.

What happens?

**Important:** The code does NOT immediately send all 10 messages to
the DLQ.

Instead, it rolls back the batch transaction and attempts to insert each
message individually.

## Step-by-step fallback diagram

### Step 1: Batch INSERT fails

``` text
             ┌─────────────────────────┐
             │  10 messages collected  │
             └─────────────────────────┘
                         |
                         v
             ┌─────────────────────────┐
             │   ONE multi-row INSERT  │
             └─────────────────────────┘
                         |
                         v
             ┌─────────────────────────┐
             │     POSTGRESQL ERROR    │
             │                         │
             │   Batch transaction    │
             │       ROLLBACK          │
             └─────────────────────────┘
```

The entire batch transaction is rolled back.

### Step 2: Individual fallback begins

``` text
             Batch of 10 messages
                       |
                       v
        ┌──────────────────────────────┐
        │   Process each message       │
        │      independently           │
        └──────────────────────────────┘
                       |
       ┌───────────────┼───────────────┐
       v               v               v
   Message 1       Message 2       Message 3
       .               .               .
       .               .               .
       .               .               .
       v               v               v
   Message 10
```

Each message uses `insert_with_retry()`.

### Step 3: Individual INSERT and retry

For example, the outcome could look like this:

  Message          Individual processing result
  ---------------- ------------------------------
  Message 1        Inserted successfully
  Message 2        Inserted successfully
  Message 3        Failed after retries
  Message 4        Inserted successfully
  Messages 5--10   Processed individually

Each message gets its own database transaction and retry handling.

### Step 4: Permanently failed messages go to DLQ

``` text
             ┌─────────────────────────┐
             │       Message 3         │
             │                         │
             │ PostgreSQL retries      │
             │ exhausted (5 attempts)  │
             └─────────────────────────┘
                         |
                         v
             ┌─────────────────────────┐
             │ Attempt to publish to   │
             │       ipfix-dlq         │
             └─────────────────────────┘
                         |
                         v
             ┌─────────────────────────┐
             │ If DLQ publishing fails │
             │ log error and continue  │
             └─────────────────────────┘
```

If DLQ publishing fails, the error is logged and processing continues,
as configured in your first release.

### Step 5: Commit Kafka offset

``` text
             ┌─────────────────────────┐
             │   Commit Kafka offset   │
             │           10            │
             └─────────────────────────┘
```

All 10 messages have reached a terminal outcome under your current
processing policy.

# 3. What exactly happens in the Python code?

These are the important functions responsible for this behaviour.

### First: Batch INSERT

``` python
await insert_flow_batch(pool, valid_records)
```

This attempts one multi-row INSERT inside a PostgreSQL transaction.

### Second: Catch batch failure

``` python
except Exception:
    logger.exception(
        "PostgreSQL batch INSERT failed; falling back..."
    )
```

The batch transaction has already been rolled back by the transaction
context manager.

### Third: Individual fallback

``` python
for cluster_id, message, data in valid_records:

    db_error = await insert_with_retry(
        pool,
        cluster_id,
        message,
        data,
    )
```

We go ahead with the retry mechanism.

### Fourth: DLQ for individual failures

``` python
if db_error is not None:
    await publish_to_dlq_best_effort(...)
```

Only messages that exhaust their individual PostgreSQL retries are sent
to the DLQ.

# 4. Why is batch processing useful?

Let's compare the two approaches.

Suppose you have 1,000 IPFIX messages.

  Operation                        Individual INSERT   Batch INSERT
  ------------------------------ ------------------- --------------
  PostgreSQL INSERT executions                 1,000            100
  Batch size                                       1             10
  Transactions                                 1,000            100
  Database round trips                       \~1,000          \~100

**Up to 90% fewer INSERT executions**

These numbers assume full batches of 10, no retries, and no
duplicate-related complications.

The benefits are:

1.  **Fewer database round trips:** Instead of communicating with
    PostgreSQL 1,000 times, you communicate approximately 100 times.

2.  **Lower transaction overhead:** PostgreSQL handles 10 records in one
    transaction rather than opening and committing 10 separate
    transactions.

3.  **Better throughput:** Your consumer can potentially store more
    IPFIX records per second.

4.  **Less database overhead:** Fewer individual SQL executions and
    transaction commits.

5.  **Parallelism is preserved:** Different partition workers can still
    insert their batches concurrently using the PostgreSQL connection
    pool.

# 5. What about the parallel worker architecture?

Batch processing does not replace parallel processing.

They complement each other.

Example: Two Kafka partitions

``` text
       KAFKA PARTITION 0                 KAFKA PARTITION 1
      ┌──────────────────┐             ┌──────────────────┐
      │    Worker 0      │             │    Worker 1      │
      │                  │             │                  │
      │   10 messages    │             │   10 messages    │
      └──────────────────┘             └──────────────────┘
               |                                |
               v                                v
      ┌──────────────────┐             ┌──────────────────┐
      │   Batch INSERT   │             │   Batch INSERT   │
      │                  │             │                  │
      │ PostgreSQL conn 1│             │ PostgreSQL conn 2│
      └──────────────────┘             └──────────────────┘
               |                                |
               └──────────────┬─────────────────┘
                              v
                    ┌──────────────────┐
                    │   PostgreSQL     │
                    │                  │
                    │ 20 records       │
                    │ processed        │
                    │ concurrently     │
                    └──────────────────┘
```

Worker 0 does not have to wait for Worker 1.

Each worker:

-   Collects its own messages.
-   Creates its own batch.
-   Executes its own PostgreSQL transaction.
-   Commits its own Kafka partition offset.

This means you have two levels of optimization:

-   **Parallel processing:** Multiple partitions processed concurrently.
-   **Batch processing:** Multiple messages inserted together within
    each partition.

------------------------------------------------------------------------

## Final takeaway

Remember this simple flow:

``` text
              ┌──────────────────────┐
              │  Collect 10 messages │
              └──────────────────────┘
                         |
                         v
              ┌──────────────────────┐
              │ Attempt ONE batch    │
              │ INSERT               │
              └──────────────────────┘
                         |
                         v
                  ┌─────────────┐
                  │   SUCCESS?  │
                  └─────────────┘
                    /         \
                  YES          NO
                   |            |
                   v            v
          ┌──────────────┐  ┌────────────────┐
          │ Commit batch │  │ Rollback batch │
          └──────────────┘  └────────────────┘
                   |            |
                   |            v
                   |     ┌──────────────────┐
                   |     │ Individual INSERT│
                   |     │ + retries        │
                   |     └──────────────────┘
                   |            |
                   |            v
                   |     ┌──────────────────┐
                   |     │ DLQ for exhausted│
                   |     │ failures         │
                   |     └──────────────────┘
                   |            |
                   └─────┬──────┘
                         v
              ┌──────────────────────┐
              │ Commit Kafka offset  │
              └──────────────────────┘
```


One distinction worth remembering: a successful PostgreSQL batch
transaction is atomic, but your fallback is not atomic across all
messages. That is intentional: it allows good records to be stored even
when one problematic record prevents the batch from succeeding.
