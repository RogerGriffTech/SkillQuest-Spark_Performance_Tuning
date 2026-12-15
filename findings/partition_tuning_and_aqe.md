
# Partition Tuning and Adaptive Query Execution

## 1. Objective

Evaluate how different shuffle partition configurations affect
Spark workload performance and determine whether Adaptive Query
Execution (AQE) can improve partition management automatically.

The experiment focuses on:

- Shuffle partition sizing
- Task scheduling overhead
- Parallelism
- Shuffle data volume
- Adaptive partition coalescing
- Overall execution time

## 2. Dataset and Workload

All experiments use the original, non-skewed datasets and
the same genre-level aggregation workload.

| Dataset | Record Count |
|---|---:|
| Viewing sessions | 5,000,000 |
| Content catalog | 10,000 |
| Join key | content_id |
| Storage format | Parquet |

A Sort Merge Join is maintained throughout the experiments
to isolate the impact of partition tuning.

## 3. Manual Partition Tuning

### Experiment Configuration

| Configuration | Value |
|---|---|
| Adaptive Query Execution | Disabled |
| Automatic broadcast joins | Disabled |
| Join strategy | Sort Merge Join |
| Shuffle partitions tested | 5, 20, 50, 100, 200, 500 |

The shuffle partition count is controlled using the following
Spark configuration:

```python
spark.conf.set("spark.sql.shuffle.partitions", "200")
```

The configuration value is changed for each experiment while
maintaining the same business logic.

## 4. Manual Partition Tuning Results

| Shuffle Partitions | Execution Time (s) | Completed Stages | Join Stage Tasks | Join Stage Shuffle Read | Total Sessions |
|---:|---:|---:|---:|---:|---:|
| 5 | 4.16 | 6 | 5 | 57.4 MiB | 5,000,000 |
| 20 | 4.22 | 6 | 20 | 55.9 MiB | 5,000,000 |
| 50 | 5.03 | 6 | 50 | 54.7 MiB | 5,000,000 |
| 100 | 6.29 | 6 | 100 | 54.1 MiB | 5,000,000 |
| 200 | 8.64 | 6 | 200 | 53.7 MiB | 5,000,000 |
| 500 | 10.52 | 6 | 500 | 53.4 MiB | 5,000,000 |

### Join Stage and Final Aggregation Metrics

| Shuffle Partitions | Join Stage Duration | Final Aggregation Duration | Total Completed Tasks |
|---:|---:|---:|---:|
| 5 | 1 s | 87 ms | 28 |
| 20 | 2 s | 0.1 s | 58 |
| 50 | 2 s | 0.2 s | 118 |
| 100 | 3 s | 0.4 s | 218 |
| 200 | 4 s | 0.9 s | 418 |
| 500 | 6 s | 2 s | 1,018 |

Total completed tasks include all six completed stages
for each Spark application.

## 5. Spark UI Evidence

### 5 Shuffle Partitions

![5 partitions](screenshots/partition_tuning/partitions_5.png)

### 20 Shuffle Partitions

![20 partitions](screenshots/partition_tuning/partitions_20.png)

### 50 Shuffle Partitions

![50 partitions](screenshots/partition_tuning/partitions_50.png)

### 100 Shuffle Partitions

![100 partitions](screenshots/partition_tuning/partitions_100.png)

### 200 Shuffle Partitions

![200 partitions](screenshots/partition_tuning/partitions_200.png)

### 500 Shuffle Partitions

![500 partitions](screenshots/partition_tuning/partitions_500.png)

## 6. Manual Partition Tuning Analysis

### Low Partition Counts

The 5-partition configuration produced the fastest measured
execution time of 4.16 seconds.

The 20-partition configuration produced a similar execution
time of 4.22 seconds.

Lower partition counts reduced the number of tasks Spark
needed to schedule and execute.

However, excessively low partition counts can reduce
parallelism, increase memory pressure and create large
partitions in larger workloads.

### High Partition Counts

Execution time increased as the shuffle partition count
increased beyond 20 partitions.

The 500-partition configuration generated 1,018 completed
tasks across the application and produced the slowest
execution time of 10.52 seconds.

Although individual partitions became smaller, the additional
task scheduling and execution overhead outweighed the
potential benefits of increased parallelism.

### Shuffle Data Volume

The join-stage shuffle read decreased slightly as the
partition count increased.

However, reducing shuffle data volume did not necessarily
improve execution time.

For example:

- 5 partitions: 57.4 MiB of shuffle read in 4.16 seconds.
- 500 partitions: 53.4 MiB of shuffle read in 10.52 seconds.

This demonstrates that shuffle volume alone is insufficient
for evaluating Spark performance.

Task count, partition size, scheduling overhead and available
computing resources must also be considered.

### Performance Improvement

Using the 200-partition reference run as the baseline:

```text
Improvement (%) =
    (Baseline Time - Optimized Time) / Baseline Time * 100

Improvement (%) =
    (8.64 - 4.16) / 8.64 * 100

Improvement = 51.85%
```

Reducing the shuffle partition count from 200 to 5 reduced
the measured execution time by approximately 51.85%.

## 7. Adaptive Query Execution (AQE)

### Objective

Evaluate whether Spark can dynamically optimize shuffle
partitions using runtime execution statistics instead of
relying entirely on manually configured partition counts.

### Configuration

| Configuration | Value |
|---|---|
| Adaptive Query Execution | Enabled |
| Partition coalescing | Enabled |
| Initial shuffle partitions | 200 |
| Join strategy | Sort Merge Join |

AQE and partition coalescing are enabled using the following
Spark configurations:

```python
spark.conf.set("spark.sql.adaptive.enabled", "true")

spark.conf.set(
    "spark.sql.adaptive.coalescePartitions.enabled",
    "true"
)
```

AQE evaluates runtime shuffle statistics and can combine
small shuffle partitions into larger partitions before
downstream processing.

## 8. AQE Execution Plans

### Initial Execution Plan

The initial execution plan uses the configured shuffle
partition count and a Sort Merge Join.

```text
Project
└── HashAggregate
    └── Exchange
        └── HashAggregate
            └── Project
                └── SortMergeJoin
                    ├── Sort
                    │   └── Exchange
                    │       └── Filter
                    │           └── Scan parquet
                    └── Sort
                        └── Exchange
                            └── Filter
                                └── Scan parquet
```

### Final Execution Plan

After executing the workload, Spark produces an adapted
physical execution plan.

```text
AdaptiveSparkPlan
└── ResultQueryStage
    └── Project
        └── HashAggregate
            └── AQEShuffleRead, coalesced
                └── ShuffleQueryStage
                    └── Exchange
                        └── HashAggregate
                            └── Project
                                └── SortMergeJoin
                                    ├── Sort
                                    │   └── AQEShuffleRead, coalesced
                                    │       └── ShuffleQueryStage
                                    │           └── Exchange
                                    │               └── Scan parquet
                                    └── Sort
                                        └── AQEShuffleRead, coalesced
                                            └── ShuffleQueryStage
                                                └── Exchange
                                                    └── Scan parquet
```

Both execution plans are simplified for readability.

### Execution Plan Observations

The final execution plan contains:

- AdaptiveSparkPlan
- ShuffleQueryStage
- ResultQueryStage
- AQEShuffleRead, coalesced

The presence of coalesced AQEShuffleRead operators confirms
that Spark dynamically combined shuffle partitions.

The Sort Merge Join remained unchanged, allowing the
experiment to focus on adaptive partition optimization.

## 9. AQE Performance Results

| Metric | AQE Disabled | AQE Enabled |
|---|---:|---:|
| Initial shuffle partitions | 200 | 200 |
| Join stage tasks | 200 | 9 |
| Final aggregation tasks | 200 | 1 |
| Total completed tasks | 418 | 28 |
| Completed stages | 6 | 6 |
| Skipped stages | 0 | 5 |
| Join stage shuffle read | 53.7 MiB | 53.7 MiB |
| Execution time | 8.64 s | 5.23 s |
| Total sessions after aggregation | 5,000,000 | 5,000,000 |

### Spark UI Evidence

![AQE stages](screenshots/aqe_stages.png)

### Execution Time Improvement

```text
Improvement (%) =
    (8.64 - 5.23) / 8.64 * 100

Improvement = 39.47%
```

### Join Stage Task Reduction

```text
Task Reduction (%) =
    (200 - 9) / 200 * 100

Task Reduction = 95.5%
```

### Total Completed Task Reduction

```text
Task Reduction (%) =
    (418 - 28) / 418 * 100

Task Reduction = 93.30%
```

AQE reduced the number of downstream tasks without
reducing the measured join-stage shuffle read volume.

The skipped stages reflect adaptive execution and reuse
of previously materialized stage outputs. They should not
be interpreted as failed stages.

### AQE Task Reduction Visualization

![AQE Task Reduction](charts/aqe_task_reduction.png)

## 10. Manual Tuning vs. AQE

| Configuration | Execution Time | Improvement vs. 200 Partitions |
|---|---:|---:|
| 200 partitions, AQE disabled | 8.64 s | Reference |
| 5 partitions, AQE disabled | 4.16 s | 51.85% |
| 20 partitions, AQE disabled | 4.22 s | 51.16% |
| 200 initial partitions, AQE enabled | 5.23 s | 39.47% |

Manual partition tuning produced the fastest observed
execution time for this particular dataset.

However, manual tuning requires knowledge of the workload,
data volume and available computing resources.

AQE provides a more flexible approach by adapting partition
sizes using runtime statistics.

This can be particularly useful in production environments
where data volumes and distributions change over time.

## 11. Data Validation

All seven experiments returned exactly 5,000,000 viewing
sessions after aggregation.

| Validation | Result |
|---|---|
| Input session count | 5,000,000 |
| Output session count across all runs | 5,000,000 |
| Session count preserved | Yes |

Partition tuning and AQE change the physical execution
strategy without changing the intended business logic.

Session count validation does not independently establish
that every individual business metric is identical.

## 12. Limitations

- Experiments were performed in a local Spark environment.
- Each partition configuration has one recorded timed run.
- Runtime can be affected by JVM initialization, operating
  system activity and filesystem caching.
- The fastest partition count for this workload may not be
  appropriate for larger datasets or distributed clusters.
- Repeated benchmark runs would provide stronger evidence
  of statistically consistent performance improvements.

## 13. Conclusion

The experiments demonstrate that increasing shuffle partitions
does not necessarily improve Spark performance.

For this workload:

- 5 partitions produced the fastest observed execution time.
- 20 partitions produced nearly identical performance.
- 500 partitions introduced excessive task overhead.
- Manual partition tuning reduced execution time by up to 51.85%.
- AQE reduced execution time by 39.47%.
- AQE reduced join-stage tasks from 200 to 9.
- AQE reduced final aggregation tasks from 200 to 1.
- All 5,000,000 viewing sessions were preserved.

Manual tuning is effective when workload characteristics are
well understood.

AQE is a valuable production optimization because it can
adapt to changing workload characteristics without requiring
constant manual partition adjustments.

Partition configuration should be selected based on actual
execution metrics rather than relying on default settings
or assuming that more partitions always improve performance.
