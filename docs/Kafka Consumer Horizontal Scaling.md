# Kafka Consumer Horizontal Scaling

**Independent batch processing continues to work when increasing Kubernetes Deployment replicas**.

The architecture supports horizontal scaling.

## Example: 2 Topics × 3 Partitions

Total = **6 Kafka partitions**.

### Scenario 1: 1 Consumer Replica

```mermaid
flowchart TD
    A["Consumer Pod 1"]

    A --> W1["Worker 1"]
    A --> W2["Worker 2"]
    A --> W3["Worker 3"]
    A --> W4["Worker 4"]
    A --> W5["Worker 5"]
    A --> W6["Worker 6"]

    W1 --> P1["Cluster 1 · Partition 0"]
    W2 --> P2["Cluster 1 · Partition 1"]
    W3 --> P3["Cluster 1 · Partition 2"]
    W4 --> P4["Cluster 2 · Partition 0"]
    W5 --> P5["Cluster 2 · Partition 1"]
    W6 --> P6["Cluster 2 · Partition 2"]
```

**6 partitions → 6 workers in one pod.**

### Scenario 2: 2 Consumer Replicas

```mermaid
flowchart TD
    A["Kafka Consumer Group"]

    A --> B["Consumer Pod 1"]
    A --> C["Consumer Pod 2"]

    B --> W1["Worker 1"]
    B --> W2["Worker 2"]
    B --> W3["Worker 3"]

    C --> W4["Worker 4"]
    C --> W5["Worker 5"]
    C --> W6["Worker 6"]

    W1 --> P1["Cluster 1 · Partition 0"]
    W2 --> P2["Cluster 1 · Partition 1"]
    W3 --> P3["Cluster 1 · Partition 2"]

    W4 --> P4["Cluster 2 · Partition 0"]
    W5 --> P5["Cluster 2 · Partition 1"]
    W6 --> P6["Cluster 2 · Partition 2"]
```

**Illustrative assignment:** Kafka decides the actual partition distribution among consumer replicas.

## What Happens When We Scale?

| Deployment Replicas | Total Partitions | Maximum Active Workers |
|---:|---:|---:|
| 1 | 6 | 6 |
| 2 | 6 | 6 |
| 3 | 6 | 6 |
| 6 | 6 | 6 |

Each partition is assigned to only one consumer in the same consumer group at a time.

## Important Considerations

1. **Independent commits:** Each worker commits offsets for its own partition. One worker does not need to wait for another worker's batch.

2. **No additional parallelism beyond partitions:** Increasing replicas beyond the partition count will leave some consumer replicas without assigned partitions.

3. **PostgreSQL capacity:** More replicas mean more concurrent database operations. Ensure your PostgreSQL connection pool and database can handle the combined load.

4. **Rebalancing:** When replicas are added or removed, Kafka redistributes partitions. The assignment/revocation handling must correctly stop and recreate workers.

## Conclusion

The **one-partition-one-worker** design is suitable for Kubernetes horizontal scaling.

You can increase replicas without changing the PostgreSQL table schema or introducing a hardcoded worker-to-cluster mapping.

Kafka manages partition assignment, while the consumer dynamically creates workers for the partitions assigned to each replica.