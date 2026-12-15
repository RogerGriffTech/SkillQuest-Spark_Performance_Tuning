
# Baseline Performance Analysis

## 1. Objective

Establish a performance baseline for the StreamFlix analytics workload
before applying Spark optimization techniques.

The baseline will be used to evaluate the effectiveness of:

- Broadcast joins
- Shuffle partition tuning
- Adaptive Query Execution (AQE)
- Data skew mitigation

## 2. Workload Description

The workload joins viewing session records with a content catalog
using `content_id` and aggregates viewing metrics by genre.

### Dataset

| Dataset           | Record Count  |
|---                |---:           |
| Viewing sessions  | 5,000,000     |
| Content catalog   | 10,000        |

### Business Metrics

- Total viewing sessions
- Total watch hours
- Average watch duration
- Completed sessions
- Completion rate

## 3. Baseline Configuration

| Configuration                     | Value             |
|---                                |---                |
| Adaptive Query Execution          | Disabled          |
| Automatic broadcast joins         | Disabled          |
| Shuffle partitions                | 200               |
| Join strategy                     | Sort Merge Join   |
| Storage format                    | Parquet           |

These settings establish a controlled baseline without adaptive
optimization or broadcast join conversion.

## 4. Execution Plan

The baseline physical execution plan uses the following operators
(simplified for readability):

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

### Execution Plan Observations

- Both datasets are shuffled by the join key.
- Both datasets are sorted before the join.
- A Sort Merge Join combines the datasets.
- Partial aggregation reduces the intermediate data volume.
- An additional shuffle supports the final aggregation by genre.
- Column pruning reduces unnecessary data reads.

## 5. Performance Results

| Metric                                    | Result        |
|---                                        |---:           |
| Initial execution time                    | 7.62 seconds  |
| Subsequent baseline execution time        | 9.89 seconds  |
| 200-partition tuning reference run        | 8.64 seconds  |
| Completed stages in reference run         | 6             |
| Join-stage tasks in reference run         | 200           |
| Join-stage shuffle read in reference run  | 53.7 MiB      |
| Total sessions after aggregation          | 5,000,000     |   

Execution times varied between runs. The 200-partition reference
run provides an additional measurement under the baseline
configuration for the partition tuning comparison.

## 6. Spark UI Evidence

### Baseline Stages

![Baseline stages](screenshots/baseline/stages.png)

### Initial Baseline Run

![Initial baseline stages](screenshots/baseline/initial_run_stages.png)

### SQL Execution Overview

![SQL execution overview](screenshots/baseline/sql_overview.png)

### Stage Summary Metrics

![Baseline summary metrics](screenshots/baseline/summary_metrics.png)

### Performance Visualization

![Join Strategy Comparison](charts/join_strategy_comparison.png)

## 7. Identified Performance Bottlenecks

### Shuffle Overhead

The Sort Merge Join requires both datasets to be redistributed
across shuffle partitions using the join key.

### Sorting Overhead

Both sides of the join must be sorted before the Sort Merge Join
can be performed.

### Excessive Task Scheduling

The 200 shuffle partitions create a relatively large number of
tasks for this local workload, potentially introducing unnecessary
task scheduling overhead.

### Inefficient Join Strategy

The content catalog contains only 10,000 records, making it a
potential candidate for a Broadcast Hash Join instead of a
Sort Merge Join.

## 8. Data Validation

The aggregation returned a total of 5,000,000 viewing sessions,
matching the original viewing session count.

This confirms that the total session count was preserved through
the join and aggregation. Individual business metric equivalence
must be evaluated separately when comparing optimized workloads.

## 9. Conclusion

The baseline successfully processes the complete dataset and
produces the required business metrics.

However, the execution plan identifies several opportunities
for performance improvement:

- Eliminate unnecessary join shuffles through broadcasting.
- Reduce sorting overhead.
- Tune shuffle partitions to match the workload and available resources.
- Enable Adaptive Query Execution to optimize runtime partition sizes.
- Evaluate skew mitigation techniques using a deliberately skewed dataset.

These opportunities will be evaluated in the subsequent experiments.
