
# Data Skew Identification and Mitigation

## 1. Objective

Identify the performance impact of data skew on a Spark
Sort Merge Join and evaluate different mitigation strategies.

The experiment compares four execution strategies:

- Skewed baseline without optimization
- Adaptive Query Execution skew join optimization
- Manual key salting
- Broadcast Hash Join

The objective is to evaluate both overall execution time
and the distribution of work across Spark tasks.

## 2. Skewed Dataset

A separate viewing sessions dataset was generated with
an intentionally uneven distribution of content_id values.

Approximately 60% of all viewing sessions were assigned
to a single content_id to simulate a scenario where one
piece of content becomes disproportionately popular.

The content catalog and business aggregation logic
remain unchanged.

### Dataset Characteristics

| Metric | Value |
|---|---:|
| Total viewing sessions | 5,000,000 |
| Content catalog records | 10,000 |
| Distinct content IDs in viewing sessions | 10,000 |
| Skewed content ID | 1 |
| Sessions associated with skewed key | 3,001,338 |
| Percentage associated with skewed key | 60.0268% |
| Minimum sessions per content ID | 153 |
| Maximum sessions per content ID | 3,001,338 |
| Average sessions per content ID | 500 |
| Standard deviation | 30,011.38 |
| Second-highest content ID frequency | 254 |
| Unmatched content IDs | 0 |

### Skew Identification

The most frequently occurring content ID contains more
than three million viewing sessions, while the second-most
frequent content ID contains only 254 sessions.

This confirms that the dataset contains significant
key-based data skew.

When Spark partitions the dataset using content_id,
records associated with the same key are assigned to
the same shuffle partition unless a mitigation strategy
is applied.

## 3. Skewed Baseline

### Configuration

| Configuration | Value |
|---|---|
| Adaptive Query Execution | Disabled |
| Automatic broadcast joins | Disabled |
| Shuffle partitions | 200 |
| Join strategy | Sort Merge Join |
| Salting | Disabled |

### Execution Plan

The baseline uses hash partitioning on content_id
followed by sorting and a Sort Merge Join.

```text id="b7ov18"
SortMergeJoin [content_id], [content_id], Inner
├── Sort
│   └── Exchange hashpartitioning(content_id, 200)
│       └── Scan parquet
└── Sort
    └── Exchange hashpartitioning(content_id, 200)
        └── Scan parquet
```

The execution plan is simplified to highlight the
join-related operators.

### Performance Results

| Metric | Result |
|---|---:|
| Execution time | 7.93 s |
| Completed stages | 6 |
| Join stage tasks | 200 |
| Join stage duration | 4 s |
| Total join stage task time | 30 s |
| Join stage shuffle read | 45.0 MiB |
| Join stage shuffle read records | 5,010,000 |
| Median task duration | 99 ms |
| Maximum task duration | 2 s |
| Median task shuffle read | 111.3 KiB |
| Maximum task shuffle read | 23.3 MiB |
| Median task shuffle records | 10,009 |
| Maximum task shuffle records | 3,009,498 |
| Maximum task GC time | 23 ms |
| Total sessions after aggregation | 5,000,000 |

### Spark UI Evidence

#### Completed Stages

![Skewed baseline stages](screenshots/skewed_baseline/stages.png)

#### Stage Summary Metrics

![Skewed baseline summary metrics](screenshots/skewed_baseline/summary_metrics.png)

#### Individual Task Metrics

![Skewed baseline task metrics](screenshots/skewed_baseline/task_metrics.png)

### Analysis

Task index 43, corresponding to task ID 61, processed
3,009,498 shuffle records and read 23.3 MiB of shuffle data.

The task required approximately 2 seconds to complete,
compared with a median task duration of 99 milliseconds.

The maximum task processed approximately 301 times as
many shuffle records as the median task.

This demonstrates that the skewed content ID caused
a disproportionate amount of data to be assigned to
a single shuffle partition.

The remaining tasks processed substantially smaller
amounts of data.

This imbalance creates a potential straggler task that
can delay completion of the entire stage.

## 4. Mitigation Strategy 1: Adaptive Query Execution

### Objective

Evaluate Spark's ability to automatically identify
and split skewed shuffle partitions using runtime
execution statistics.

### Configuration

| Configuration | Value |
|---|---|
| Adaptive Query Execution | Enabled |
| AQE skew join optimization | Enabled |
| Initial shuffle partitions | 200 |
| Join strategy | Sort Merge Join |
| Salting | Disabled |

AQE skew join optimization can be enabled using:

```python id="n05qp3"
spark.conf.set("spark.sql.adaptive.enabled", "true")

spark.conf.set(
    "spark.sql.adaptive.skewJoin.enabled",
    "true"
)
```

Spark evaluates shuffle partition statistics during
execution and identifies partitions that satisfy
the configured skew detection criteria.

Skewed partitions can be split into smaller pieces,
with corresponding partitions from the other join
side replicated as necessary.

### Execution Plan

The initial execution plan contains a standard
Sort Merge Join.

The final adaptive execution plan contains the
following join-related operators:

```text id="wxv3v0"
SortMergeJoin [content_id], [content_id], Inner, skew=true
├── Sort
│   └── AQEShuffleRead skewed
│       └── ShuffleQueryStage
└── Sort
    └── AQEShuffleRead
        └── ShuffleQueryStage
```

The presence of skew=true and AQEShuffleRead skewed
confirms that Spark applied skew join optimization.

The execution plan is simplified for readability.

### Performance Results

| Metric | Result |
|---|---:|
| Execution time | 9.82 s |
| Completed stages | 6 |
| Skipped stages | 5 |
| Join stage tasks | 207 |
| Join stage duration | 5 s |
| Total join stage task time | 35 s |
| Join stage shuffle read | 45.0 MiB |
| Join stage shuffle read records | 5,010,294 |
| Median task duration | 0.1 s |
| Maximum task duration | 0.7 s |
| Median task shuffle read | 111.7 KiB |
| Maximum task shuffle read | 2.9 MiB |
| Median task shuffle records | 10,043 |
| Maximum task shuffle records | 376,885 |
| Maximum task GC time | 15 ms |
| Total sessions after aggregation | 5,000,000 |

### Spark UI Evidence

#### Completed Stages

![Skewed AQE stages](screenshots/skewed_aqe/stages.png)

#### Stage Summary Metrics

![Skewed AQE summary metrics](screenshots/skewed_aqe/summary_metrics.png)

#### Individual Task Metrics

![Skewed AQE task metrics](screenshots/skewed_aqe/task_metrics.png)

### Analysis

AQE increased the number of join-stage tasks from
200 to 207 by splitting skewed shuffle work.

The maximum task shuffle record count decreased
from 3,009,498 to 376,885 records.

```text id="0zz1gm"
Maximum Task Record Reduction =
    (3,009,498 - 376,885) / 3,009,498 * 100

Reduction = approximately 87.48%
```

The maximum task duration also decreased from
approximately 2 seconds to 0.7 seconds.

Although AQE successfully improved workload
distribution, overall execution time increased
from 7.93 seconds to 9.82 seconds.

The additional adaptive execution and task overhead
may have outweighed the benefits of skew mitigation
for this relatively small local workload.

The measurements confirm successful skew mitigation,
but do not establish an overall runtime improvement.

## 5. Mitigation Strategy 2: Manual Salting

### Objective

Distribute records associated with the skewed content
ID across multiple logical join keys to reduce the
amount of data assigned to a single shuffle partition.

### Configuration

| Configuration | Value |
|---|---|
| Adaptive Query Execution | Disabled |
| Automatic broadcast joins | Disabled |
| Shuffle partitions | 200 |
| Join strategy | Sort Merge Join |
| Skewed content ID | 1 |
| Salt buckets | 8 |
| Random seed | 42 |

### Implementation

A salt column is added to the viewing sessions dataset.

Records associated with the skewed content ID receive
a randomly assigned salt value between 0 and 7.

All other records receive a salt value of 0.

```python id="98zzqa"
SALT_BUCKETS = 8
SKEWED_CONTENT_ID = 1

salted_sessions = sessions.withColumn(
    "salt",
    F.when(
        F.col("content_id") == SKEWED_CONTENT_ID,
        F.floor(F.rand(seed=42) * SALT_BUCKETS).cast("int")
    ).otherwise(F.lit(0))
)
```

The corresponding content catalog record is replicated
across all eight salt values.

```python id="j2pgq8"
salted_catalog = catalog.withColumn(
    "salt",
    F.explode(
        F.when(
            F.col("content_id") == SKEWED_CONTENT_ID,
            F.sequence(F.lit(0), F.lit(SALT_BUCKETS - 1))
        ).otherwise(F.array(F.lit(0)))
    )
)
```

The datasets are joined using both content_id and salt.

```python id="49qk61"
joined_df = salted_sessions.hint("MERGE").join(
    salted_catalog,
    on=["content_id", "salt"],
    how="inner"
).drop("salt")
```

The salt column is removed after the join because
it is not required by the business aggregation.

### Salting Concept

Before salting:

```text id="6gsg0b"
content_id = 1
    |
    +-- Approximately 3,000,000 records
    |
    v
One heavily skewed shuffle partition
```

After salting:

```text id="25fpjg"
(content_id, salt)

(1, 0) --> Approximately 375,000 records
(1, 1) --> Approximately 375,000 records
(1, 2) --> Approximately 375,000 records
(1, 3) --> Approximately 375,000 records
(1, 4) --> Approximately 375,000 records
(1, 5) --> Approximately 375,000 records
(1, 6) --> Approximately 375,000 records
(1, 7) --> Approximately 375,000 records
```

The record counts above are illustrative estimates.

The composite join keys allow Spark to distribute
the skewed records across multiple shuffle partitions.

Different salted keys can still hash to the same
physical partition.

### Execution Plan

```text id="wdh0v1"
SortMergeJoin [content_id, salt], [content_id, salt], Inner
├── Sort
│   └── Exchange hashpartitioning(content_id, salt, 200)
│       └── Project
│           └── Scan parquet
└── Sort
    └── Exchange hashpartitioning(content_id, salt, 200)
        └── Generate explode
            └── Scan parquet
```

The physical execution plan confirms that both
content_id and salt are used for shuffle partitioning
and join matching.

The execution plan is simplified for readability.

### Performance Results

| Metric | Result |
|---|---:|
| Execution time | 10.81 s |
| Completed stages | 6 |
| Join stage tasks | 200 |
| Join stage duration | 6 s |
| Total join stage task time | 46 s |
| Join stage shuffle read | 46.1 MiB |
| Join stage shuffle read records | 5,010,007 |
| Median task duration | 0.2 s |
| Maximum task duration | 1 s |
| Median task shuffle read | 112.5 KiB |
| Maximum task shuffle read | 3.2 MiB |
| Median task shuffle records | 10,124 |
| Maximum task shuffle records | 387,762 |
| Maximum task GC time | 12 ms |
| Total sessions after aggregation | 5,000,000 |

### Spark UI Evidence

#### Completed Stages

![Skewed salting stages](screenshots/skewed_salting/stages.png)

#### Stage Summary Metrics

![Skewed salting summary metrics](screenshots/skewed_salting/summary_metrics.png)

#### Individual Task Metrics

![Skewed salting task metrics](screenshots/skewed_salting/task_metrics.png)

### Analysis

Manual salting reduced the maximum task shuffle
record count from 3,009,498 to 387,762 records.

```text id="a3ckd6"
Maximum Task Record Reduction =
    (3,009,498 - 387,762) / 3,009,498 * 100

Reduction = approximately 87.12%
```

The maximum task duration decreased from approximately
2 seconds to 1 second.

The content catalog increased from 10,000 to 10,007
records because the skewed catalog record was replicated
across eight salt values instead of one.

The overall shuffle read volume increased slightly
because of the additional salt column and replicated
catalog records.

Despite improving workload distribution, salting
increased overall execution time to 10.81 seconds.

Generating salt values, expanding the catalog and
processing composite join keys introduced additional
computational overhead.

Manual salting successfully mitigated the skew but
did not improve overall runtime in this experiment.

## 6. Mitigation Strategy 3: Broadcast Hash Join

### Objective

Eliminate join-related shuffle operations so that
the skewed content ID does not force millions of
viewing sessions into a single join partition.

### Configuration

| Configuration | Value |
|---|---|
| Adaptive Query Execution | Disabled |
| Shuffle partitions | 200 |
| Join strategy | Broadcast Hash Join |
| Broadcast side | Content catalog |
| Salting | Disabled |

### Implementation

```python id="8utkza"
joined_df = sessions.join(
    F.broadcast(catalog),
    on="content_id",
    how="inner"
)
```

Instead of repartitioning both datasets by content_id,
Spark broadcasts the small content catalog.

The viewing sessions are processed using their
existing input partitions.

### Execution Plan

```text id="qj6ukd"
BroadcastHashJoin [content_id], [content_id], Inner, BuildRight
├── Scan parquet
└── BroadcastExchange
    └── Scan parquet
```

The execution plan confirms that:

- BroadcastHashJoin replaces SortMergeJoin.
- The content catalog is the broadcast build side.
- Join-related shuffle exchanges are eliminated.
- Join-related sorting operations are eliminated.
- The final aggregation shuffle remains necessary.

### Performance Results

| Metric | Result |
|---|---:|
| Execution time | 3.27 s |
| Completed stages | 5 |
| Join and partial aggregation tasks | 8 |
| Join and partial aggregation stage duration | 1 s |
| Total stage task time | 8 s |
| Join-related shuffle read | 0 B |
| Stage input records | 5,000,000 |
| Records processed per task | 625,000 |
| Median task duration | 0.9 s |
| Maximum task duration | 1 s |
| Maximum task GC time | 22 ms |
| Partial aggregation shuffle write | 7.3 KiB |
| Partial aggregation shuffle records | 80 |
| Final aggregation tasks | 200 |
| Final aggregation stage duration | 0.8 s |
| Total sessions after aggregation | 5,000,000 |

### Spark UI Evidence

#### Completed Stages

![Skewed broadcast join stages](screenshots/skewed_broadcast_join/stages.png)

#### Stage Summary Metrics

![Skewed broadcast join summary metrics](screenshots/skewed_broadcast_join/summary_metrics.png)

### Analysis

The Broadcast Hash Join eliminated the need to
repartition the viewing sessions by content_id.

All eight tasks processed 625,000 input viewing
session records each.

Unlike the Sort Merge Join, the skewed content ID
did not cause a disproportionate number of viewing
sessions to be assigned to one join task.

The final aggregation still required a shuffle,
but partial aggregation reduced the shuffle output
to only 80 records and 7.3 KiB.

The Broadcast Hash Join reduced overall execution
time from 7.93 seconds to 3.27 seconds.

```text id="0mb2s4"
Execution Time Improvement =
    (7.93 - 3.27) / 7.93 * 100

Improvement = approximately 58.76%
```

Broadcasting produced the fastest measured execution
time for the skewed workload.

## 7. Skew Mitigation Comparison

### Overall Performance

| Strategy | Execution Time | Join Stage Tasks | Join Shuffle Read | Total Sessions |
|---|---:|---:|---:|---:|
| Skewed baseline | 7.93 s | 200 | 45.0 MiB | 5,000,000 |
| AQE skew optimization | 9.82 s | 207 | 45.0 MiB | 5,000,000 |
| Manual salting | 10.81 s | 200 | 46.1 MiB | 5,000,000 |
| Broadcast Hash Join | 3.27 s | 8 | 0 B | 5,000,000 |

### Workload Distribution

| Metric | Baseline | AQE | Salting | Broadcast |
|---|---:|---:|---:|---:|
| Maximum task shuffle records | 3,009,498 | 376,885 | 387,762 | N/A |
| Median task shuffle records | 10,009 | 10,043 | 10,124 | N/A |
| Maximum task shuffle read | 23.3 MiB | 2.9 MiB | 3.2 MiB | N/A |
| Maximum task duration | 2 s | 0.7 s | 1 s | 1 s |
| Maximum task GC time | 23 ms | 15 ms | 12 ms | 22 ms |

Broadcast Hash Join does not perform a join-related
shuffle, so its input record counts are not directly
comparable to the shuffle record counts of the
Sort Merge Join experiments.

Maximum task metrics are reported independently and
do not necessarily originate from the same task.

### Performance Improvement Summary

| Strategy | Runtime Change vs. Baseline | Maximum Task Shuffle Record Reduction |
|---|---:|---:|
| Skewed baseline | Reference | Reference |
| AQE skew optimization | 23.83% slower | 87.48% |
| Manual salting | 36.32% slower | 87.12% |
| Broadcast Hash Join | 58.76% faster | Join shuffle eliminated |

### Skew Mitigation Visualization

![Skew Mitigation Comparison](charts/skew_mitigation_comparison.png)

## 8. Strategy Selection and Trade-Offs

### Adaptive Query Execution

Advantages:

- Automatically identifies qualifying skewed partitions.
- Splits skewed shuffle work at runtime.
- Requires minimal changes to application logic.
- Adapts to changing data distributions.

Limitations:

- Introduces adaptive execution overhead.
- Depends on configured skew detection criteria.
- Does not guarantee improved overall execution time.
- May replicate partitions from the other join side.

### Manual Salting

Advantages:

- Provides explicit control over skew mitigation.
- Distributes heavily skewed keys across logical buckets.
- Can be useful when automatic optimization is insufficient.
- Can support joins where broadcasting is not practical.

Limitations:

- Requires additional transformation logic.
- Requires identification of skewed keys.
- Requires selection of an appropriate salt bucket count.
- Replicates matching records on the other join side.
- Can increase shuffle volume and computational overhead.
- Requires maintenance as data distributions change.

### Broadcast Hash Join

Advantages:

- Eliminates join-related shuffle operations.
- Avoids repartitioning the large dataset by skewed join keys.
- Eliminates join-related sorting.
- Produced the fastest runtime in this experiment.

Limitations:

- Requires the broadcast dataset to fit in available memory.
- May introduce memory pressure or broadcast timeouts.
- Is not suitable for every large-to-large join.
- Does not automatically resolve skew in unrelated
  downstream operations.

## 9. Data Validation

All four experiments returned exactly 5,000,000
viewing sessions after aggregation.

| Validation | Result |
|---|---|
| Original skewed session count | 5,000,000 |
| Skewed baseline output count | 5,000,000 |
| AQE output count | 5,000,000 |
| Manual salting output count | 5,000,000 |
| Broadcast join output count | 5,000,000 |
| Unmatched content IDs in source validation | 0 |
| Total session count preserved | Yes |

The matching session counts provide evidence that
the mitigation strategies preserved the overall
viewing session count.

For manual salting, the matching count also provides
evidence that replicating the catalog did not inflate
the total aggregated session count.

However, matching total session counts alone does
not independently establish equivalence of every
individual genre-level business metric.

## 10. Limitations

- The dataset contains intentionally generated key-based skew.
- Experiments were performed in a local Spark environment.
- Each strategy has one recorded timed execution.
- Stage and task durations displayed by Spark UI are rounded.
- Runtime differences may be affected by JVM initialization,
  filesystem caching and operating system activity.
- AQE and manual salting may provide greater runtime benefits
  for larger workloads or distributed computing environments.
- The small content catalog makes broadcasting particularly
  suitable for this experiment.

## 11. Conclusion

The skewed baseline demonstrated that a heavily
skewed join key can cause significant workload
imbalance across Spark tasks.

Both AQE and manual salting successfully reduced
the amount of shuffle data processed by the largest
join task.

However, neither strategy improved overall execution
time in the measured local experiments.

Broadcast Hash Join provided the best overall
performance because it eliminated the join shuffle
responsible for the workload imbalance.

### Key Findings

- The skewed content ID represented 60.0268% of all sessions.
- The largest baseline task processed over 3 million records.
- AQE reduced the maximum task shuffle record count by 87.48%.
- Manual salting reduced it by 87.12%.
- Broadcast Hash Join eliminated the join-related shuffle.
- Broadcast Hash Join reduced execution time by 58.76%.
- All four strategies preserved the total session count.

The experiments demonstrate that successful skew
mitigation does not necessarily result in faster
overall execution.

Optimization strategies should be evaluated using
multiple metrics, including execution time, task
distribution, shuffle volume and resource utilization.

For this workload, broadcasting is the preferred
strategy because the content catalog is small enough
to broadcast and the skew originates from join-key
partitioning.
