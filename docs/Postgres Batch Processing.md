# Postgres Batch Processing

## Overview

Each Kafka partition has its own dedicated asynchronous worker. Every worker independently collects messages, performs batch insertion into PostgreSQL, handles failures, and commits Kafka offsets.

This design ensures sequential processing within each partition while allowing concurrent processing across different partition workers.

## Batch Processing Workflow

```mermaid
flowchart TD
    A["Partition Worker"] --> B["Collect Up to 10 Messages"]
    B --> C["Execute Multi-row PostgreSQL INSERT"]
    C --> D{"Batch INSERT Successful?"}

    D -->|Yes| E["Commit PostgreSQL Transaction"]
    D -->|No| F["Rollback PostgreSQL Transaction"]

    F --> G["Retry Individual Messages"]
    G --> H{"PostgreSQL Insert Successful?"}

    H -->|Yes| I["Record Successfully Stored"]
    H -->|No| J{"Maximum Retries Reached?"}

    J -->|No| G
    J -->|Yes| K["Publish Individual Message to DLQ"]

    K --> L{"DLQ Publishing Successful?"}
    L -->|Yes| M["Message Sent to DLQ"]
    L -->|No| N["Log DLQ Publishing Error and Continue"]

    E --> O["All Batch Messages Resolved"]
    I --> O
    M --> O
    N --> O

    O --> P["Commit Batch Kafka Offset"]
    P --> Q["Collect Next Batch"]
    Q --> B

    style C fill:#d6eaf8,stroke:#2874a6,color:#154360
    style E fill:#d5f5e3,stroke:#239b56,color:#145a32
    style K fill:#fdebd0,stroke:#ca6f1e,color:#784212
    style N fill:#fce4ec,stroke:#c0392b,color:#78281f
    style P fill:#d5f5e3,stroke:#239b56,color:#145a32
```

## Agreed Processing Steps

1. **Batch collection:** Each worker collects up to 10 messages from its own internal queue.

2. **Batch insertion:** The worker attempts one multi-row PostgreSQL INSERT for the collected batch.

3. **Successful insertion:** If the batch INSERT succeeds, the PostgreSQL transaction is committed.

4. **Batch failure:** If the batch INSERT fails, the PostgreSQL transaction is rolled back. The worker then retries individual messages using the existing retry mechanism.

5. **Individual message failure:** Messages that exhaust their PostgreSQL retries are individually sent to the Dead Letter Queue (DLQ).

6. **DLQ failure handling:** If DLQ publishing fails, the error is logged and processing continues. DLQ failure must not freeze or block the worker.

7. **Kafka offset commit:** The worker commits the batch's Kafka offset only after processing all messages in that batch according to the agreed handling policy.

8. **Next batch:** After the offset commit, the worker moves on to collect and process the next batch.

9. **Independent workers:** Other partition workers continue processing their own batches independently. One worker does not wait for another worker to finish.

## Processing Guarantees and Design Decisions

| Area | Agreed behaviour |
|---|---|
| Batch size | Maximum 10 messages per batch |
| Batch insertion | Single multi-row PostgreSQL INSERT |
| Batch transaction | Commit on success; rollback on failure |
| Failure fallback | Individual message retries |
| Retry exhaustion | Send individual message to DLQ |
| DLQ publishing failure | Log error and continue |
| Kafka offset commit | After the entire batch is resolved |
| Processing within partition | Sequential |
| Processing across partitions | Concurrent |
| Worker independence | Each worker manages its own partition |

## Important Offset Management Rule

Kafka offsets are maintained independently for each topic-partition.

A worker must commit only after all messages in its current batch have reached a resolved state under the agreed policy.

If a DLQ publish fails, the current policy is to log the failure and continue. Consequently, the failed message may be lost after the source offset is committed.

## Final Design

**One partition = One asynchronous worker = Independent batch processing.**

- Each worker processes its own partition sequentially.
- Each worker performs batch-oriented PostgreSQL operations.
- Failed batches fall back to individual message retries.
- DLQ failures do not block processing.
- Kafka offsets are committed independently after batch processing.
- Other workers continue concurrently without waiting.

This design provides controlled batch processing, partition-level concurrency, and a foundation for Kubernetes horizontal scaling.