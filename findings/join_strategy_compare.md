
# Join Strategy Comparison

## 1. Objective

Evaluate the performance impact of replacing a Sort Merge Join
with a Broadcast Hash Join when joining a large viewing sessions
dataset with a relatively small content catalog.

The objective is to reduce unnecessary shuffle operations and
sorting overhead while preserving the business results.

## 2. Dataset

Both experiments use the original, non-skewed datasets.

| Dataset           | Record Count  |
|---                |---:           |
| Viewing sessions  | 5,000,000     |
| Content catalog   | 10,000        |
| Join key          | content_id    |
| Storage format    | Parquet       |

## 3. Experiment Configuration

| Configuration | Baseline | Broadcast Join |
|---                    |---                |---                    |
| AQE                   | Disabled          | Disabled              |
| Shuffle partitions    | 200               | 200                   |
| Join strategy         | Sort Merge Join   | Broadcast Hash Join   |
| Join type             | Inner             | Inner                 |
| Broadcast method      | None              | Explicit broadcast    |

Adaptive Query Execution remains disabled to isolate the
performance impact of changing the join strategy.

## 4. Sort Merge Join

The baseline uses a Sort Merge Join to combine the viewing
sessions and content catalog datasets.

### Execution Process

1. Read both datasets from Parquet.
2. Shuffle both datasets using content_id.
3. Sort both datasets within their respective partitions.
4. Perform the Sort Merge Join.
5. Perform partial aggregation.
6. Shuffle the aggregated data by genre.
7. Perform the final aggregation.

### Simplified Execution Plan

```text
Project
└── HashAggregate
    └── Exchange
        └── HashAggregate
            └── Project
                └── SortMergeJoin
                    ├── Sort
                    │   └── Exchange
                    │       └── Scan parquet
                    └── Sort
                        └── Exchange
                            └── Scan parquet
```

### Spark UI Evidence

![Sort Merge Join stages](screenshots/baseline/stages.png)

### Limitations

- Both datasets require redistribution across shuffle partitions.
- Both datasets require sorting before the join.
- Shuffle operations introduce serialization and data movement.
- The small content catalog does not necessarily require a
  distributed shuffle-based join.

### Partition Tuning Visualization

![Partition Tuning Comparison](charts/partition_tuning_comparison.png)

## 5. Broadcast Hash Join

The content catalog contains only 10,000 records, making it
a suitable candidate for broadcasting in this experiment.

The broadcast function explicitly instructs Spark to use
the content catalog as the broadcast side of the join.

### Implementation

```python
joined_df = sessions.join(
    F.broadcast(catalog),
    on="content_id",
    how="inner"
)
```

### Execution Process

1. Read both datasets from Parquet.
2. Build and broadcast a hash relation from the content catalog.
3. Process the viewing sessions using their existing partitions.
4. Match viewing sessions against the broadcast hash relation.
5. Perform partial aggregation.
6. Shuffle the aggregated data by genre.
7. Perform the final aggregation.

### Simplified Execution Plan

```text
Project
└── HashAggregate
    └── Exchange
        └── HashAggregate
            └── Project
                └── BroadcastHashJoin Inner BuildRight
                    ├── Scan parquet
                    └── BroadcastExchange
                        └── Scan parquet
```

### Execution Plan Observations

- BroadcastHashJoin replaces SortMergeJoin.
- BuildRight confirms that the content catalog is the build side.
- BroadcastExchange distributes the small dataset.
- Join-related shuffle exchanges are eliminated.
- Sorting operations are eliminated.
- The shuffle required for the final aggregation remains.

### Spark UI Evidence

![Broadcast Hash Join stages](screenshots/broadcast_join_stages.png)

## 6. Performance Comparison

| Metric                            | Sort Merge Join   | Broadcast Hash Join   |
|---                                |---:               |---:                   |
| Execution time                    | 8.76 seconds      | 3.50 seconds          |
| Join-related shuffle read         | 53.7 MiB          | 0 B                   |
| Sorting required for join         | Yes               | No                    |
| Total sessions after aggregation  | 5,000,000         | 5,000,000             |

The baseline execution time is the average of the two original
baseline runs of 7.62 seconds and 9.89 seconds.

The baseline shuffle read measurement is taken from the
200-partition reference run.

### Execution Time Reduction

```text
Improvement (%) =
    (Baseline Time - Optimized Time) / Baseline Time * 100

Improvement (%) =
    (8.76 - 3.50) / 8.76 * 100

Improvement = approximately 60.05%
```

The Broadcast Hash Join completed approximately 2.5 times
as fast as the average baseline execution.

## 7. Data Validation

| Validation Metric                 | Baseline  | Broadcast Join    |
|---                                |---:       |---:               |
| Total input viewing sessions      | 5,000,000 | 5,000,000         |
| Total sessions after aggregation  | 5,000,000 | 5,000,000         |

Both join strategies preserved the total viewing session count.

The optimization changes the physical execution strategy
without changing the intended business logic.

Matching session counts alone does not independently prove
that every individual aggregated business metric is identical.

## 8. Trade-Offs and Considerations

### Broadcast Hash Join Advantages

- Eliminates join-related shuffle operations.
- Eliminates sorting requirements for the join.
- Reduces data redistribution.
- Improves performance when joining large and small datasets.
- Avoids repartitioning the large dataset by the join key.

### Broadcast Hash Join Limitations

- The broadcast dataset must fit within available memory.
- Broadcasting large datasets can introduce memory pressure.
- Large broadcasts can cause timeouts or out-of-memory errors.
- Broadcasting may become unsuitable as the smaller dataset grows.

### Sort Merge Join Advantages

- Suitable for joining two large datasets.
- Does not require broadcasting an entire dataset.
- Can scale across distributed computing resources.
- Can benefit from partition tuning and AQE.

## 9. Conclusion

The Broadcast Hash Join significantly outperformed the
Sort Merge Join for this workload.

### Key Findings

- Execution time decreased from 8.76 seconds to 3.50 seconds.
- Execution time was reduced by approximately 60%.
- Join-related shuffle operations were eliminated.
- Sorting operations were eliminated.
- All 5,000,000 viewing sessions were preserved.

Broadcasting is the preferred join strategy for this particular
workload because the content catalog is substantially smaller
than the viewing sessions dataset.

However, join strategy selection should consider dataset size,
available memory, data distribution and execution statistics
rather than assuming that one join strategy is always superior.

These results are specific to the local test environment
and should not be interpreted as guaranteed improvements
for all distributed Spark workloads.
