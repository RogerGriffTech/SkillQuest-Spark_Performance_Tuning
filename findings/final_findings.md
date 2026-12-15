
# StreamFlix — Spark Performance Tuning: Final Findings

## 1. Executive Summary

This project evaluated Apache Spark performance optimization
techniques using a simulated streaming entertainment analytics
workload containing 5 million viewing sessions and a content
catalog containing 10,000 records.

The project investigated four primary optimization areas:

- Join strategy optimization
- Shuffle partition tuning
- Adaptive Query Execution (AQE)
- Data skew identification and mitigation

Each optimization was evaluated using measured execution
times, physical execution plans and Spark UI metrics.

The experiments demonstrated that selecting an appropriate
join strategy and managing shuffle partitions can significantly
improve Spark performance.

Broadcast Hash Join produced the fastest observed execution
times for both the original and skewed datasets.

The experiments also demonstrated that improving workload
distribution does not necessarily improve overall execution
time, as observed with AQE skew optimization and manual salting.

## 2. Project Scope

### Business Scenario

StreamFlix requires genre-level analytics to understand
viewing behavior and content engagement.

The workload joins viewing session records with content
catalog records and calculates business metrics by genre.

### Business Metrics

- Total viewing sessions
- Total watch hours
- Average watch duration
- Completed sessions
- Completion rate

### Dataset Characteristics

| Dataset | Record Count | Description |
|---|---:|---|
| Original viewing sessions | 5,000,000 | Non-skewed viewing activity |
| Skewed viewing sessions | 5,000,000 | Intentionally skewed viewing activity |
| Content catalog | 10,000 | Content metadata and genre information |

Both viewing session datasets are synthetic and stored
in Parquet format.

## 3. Benchmark Methodology

The experiments were performed using a local Apache Spark
environment.

The following principles were maintained throughout testing:

- Consistent business aggregation logic.
- Consistent source datasets within each experiment group.
- Controlled Spark configuration changes.
- Explicit join strategy selection where appropriate.
- Execution timing using Python's perf_counter.
- Workload materialization using collect().
- Physical execution plan inspection.
- Spark UI stage and task metric analysis.
- Validation of total viewing session counts.

Execution timing measures the collect() action used to
materialize the workload results.

Spark session initialization, execution plan printing
and manual Spark UI inspection are excluded from the
measured execution time.

The original and skewed datasets are evaluated separately
because their data distributions differ.

## 4. Consolidated Performance Results

### Original Dataset

| Experiment | Execution Time | Join Strategy | Shuffle Partitions | AQE |
|---|---:|---|---:|---|
| Initial baseline | 7.62 s | Sort Merge | 200 | Disabled |
| Subsequent baseline | 9.89 s | Sort Merge | 200 | Disabled |
| Average original baseline | 8.76 s | Sort Merge | 200 | Disabled |
| Broadcast join | 3.50 s | Broadcast Hash | 200 | Disabled |
| Partition tuning | 4.16 s | Sort Merge | 5 | Disabled |
| Partition tuning | 4.22 s | Sort Merge | 20 | Disabled |
| Partition tuning | 5.03 s | Sort Merge | 50 | Disabled |
| Partition tuning | 6.29 s | Sort Merge | 100 | Disabled |
| Partition tuning reference | 8.64 s | Sort Merge | 200 | Disabled |
| Partition tuning | 10.52 s | Sort Merge | 500 | Disabled |
| Adaptive Query Execution | 5.23 s | Sort Merge | 200 initial | Enabled |

### Skewed Dataset

| Experiment | Execution Time | Join Strategy | Shuffle Partitions | AQE |
|---|---:|---|---:|---|
| Skewed baseline | 7.93 s | Sort Merge | 200 | Disabled |
| AQE skew optimization | 9.82 s | Sort Merge | 200 initial | Enabled |
| Manual salting | 10.81 s | Sort Merge | 200 | Disabled |
| Broadcast join | 3.27 s | Broadcast Hash | 200 | Disabled |

### Overall Performance Visualization

![Overall Performance Comparison](charts/overall_performance_comparison.png)

## 5. Optimization Impact Summary

| Optimization | Reference Runtime | Optimized Runtime | Measured Improvement |
|---|---:|---:|---:|
| Broadcast join — original dataset | 8.76 s | 3.50 s | 60.05% |
| Manual partition tuning | 8.64 s | 4.16 s | 51.85% |
| AQE partition coalescing | 8.64 s | 5.23 s | 39.47% |
| Broadcast join — skewed dataset | 7.93 s | 3.27 s | 58.76% |

Each improvement is calculated against the appropriate
reference execution for that experiment.

The original broadcast comparison uses the average of
the two original baseline runs.

The partition tuning and AQE comparisons use the
200-partition reference run.

The skewed broadcast comparison uses the skewed baseline.

These improvements represent separate experiments and
should not be added together.

A combined optimization configuration was not benchmarked.

## 6. Key Finding 1: Join Strategy Selection

The Broadcast Hash Join significantly outperformed
the Sort Merge Join for the original dataset.

| Metric | Sort Merge Join | Broadcast Hash Join |
|---|---:|---:|
| Execution time | 8.76 s | 3.50 s |
| Join-related shuffle | Required | Eliminated |
| Join-related sorting | Required | Eliminated |
| Total sessions | 5,000,000 | 5,000,000 |

The content catalog was sufficiently small to broadcast,
allowing Spark to process the larger viewing sessions
dataset without repartitioning it by content_id.

The final aggregation still required a shuffle by genre.

### Technical Conclusion

Join strategy selection should consider:

- Dataset sizes
- Available executor memory
- Join type
- Data distribution
- Shuffle requirements
- Runtime execution statistics

Broadcasting is particularly effective for large-to-small
joins when the smaller dataset can safely fit in memory.

Sort Merge Join remains an appropriate strategy for
many large-to-large dataset joins.

### Supporting Analysis

[Join Strategy Comparison](join_strategy_comparison.md)

## 7. Key Finding 2: Shuffle Partition Tuning

The experiments demonstrated that increasing shuffle
partitions does not necessarily improve Spark performance.

| Shuffle Partitions | Execution Time | Total Completed Tasks |
|---:|---:|---:|
| 5 | 4.16 s | 28 |
| 20 | 4.22 s | 58 |
| 50 | 5.03 s | 118 |
| 100 | 6.29 s | 218 |
| 200 | 8.64 s | 418 |
| 500 | 10.52 s | 1,018 |

The 5-partition configuration produced the fastest
observed execution time among the manual partition
tuning experiments.

The 20-partition configuration produced nearly identical
performance.

Increasing the partition count to 500 increased task
scheduling and execution overhead, resulting in the
slowest measured runtime.

Reducing the partition count from 200 to 5 improved
execution time by approximately 51.85%.

### Technical Conclusion

Partition sizing should balance:

- Available computing resources
- Task parallelism
- Shuffle data volume
- Partition size
- Task scheduling overhead
- Memory pressure
- Data distribution

Too many partitions can introduce unnecessary overhead,
while too few partitions can reduce parallelism and
increase memory pressure.

The optimal partition count depends on the workload
and execution environment.

### Supporting Analysis

[Partition Tuning and AQE](partition_tuning_and_aqe.md)

## 8. Key Finding 3: Adaptive Query Execution

AQE dynamically optimized shuffle partitions using
runtime execution statistics.

The experiment started with 200 configured shuffle
partitions and maintained the Sort Merge Join strategy.

| Metric | AQE Disabled | AQE Enabled |
|---|---:|---:|
| Execution time | 8.64 s | 5.23 s |
| Join stage tasks | 200 | 9 |
| Final aggregation tasks | 200 | 1 |
| Total completed tasks | 418 | 28 |
| Join stage shuffle read | 53.7 MiB | 53.7 MiB |

AQE achieved:

- 39.47% reduction in execution time.
- 95.50% reduction in join-stage tasks.
- 99.50% reduction in final aggregation tasks.
- 93.30% reduction in total completed tasks.

The final physical execution plan confirmed that
Spark applied adaptive shuffle partition coalescing.

### Technical Conclusion

AQE can reduce the need for manual partition tuning
by adapting to runtime data characteristics.

Although manual partition tuning produced the fastest
observed Sort Merge Join execution in this experiment,
AQE provides greater flexibility for workloads with
changing data volumes and distributions.

AQE should be evaluated using actual execution metrics
rather than assuming it will always improve performance.

### Supporting Analysis

[Partition Tuning and AQE](partition_tuning_and_aqe.md)

## 9. Key Finding 4: Data Skew Mitigation

The skewed dataset assigned approximately 60% of
all viewing sessions to a single content_id.

| Skew Characteristic | Value |
|---|---:|
| Skewed content ID | 1 |
| Sessions associated with skewed key | 3,001,338 |
| Percentage of total sessions | 60.0268% |
| Maximum baseline task shuffle records | 3,009,498 |
| Median baseline task shuffle records | 10,009 |

The largest baseline task processed approximately
301 times as many shuffle records as the median task.

Three mitigation strategies were evaluated.

### Skew Mitigation Results

| Strategy | Runtime | Maximum Task Shuffle Records | Runtime Change |
|---|---:|---:|---:|
| Skewed baseline | 7.93 s | 3,009,498 | Reference |
| AQE skew optimization | 9.82 s | 376,885 | 23.83% slower |
| Manual salting | 10.81 s | 387,762 | 36.32% slower |
| Broadcast Hash Join | 3.27 s | N/A | 58.76% faster |

AQE reduced the maximum task shuffle record count
by approximately 87.48%.

Manual salting reduced the maximum task shuffle
record count by approximately 87.12%.

Both strategies successfully improved workload
distribution but increased overall execution time.

Broadcast Hash Join eliminated the join-related
shuffle and produced the fastest observed runtime.

The broadcast join processed the viewing sessions
using eight input tasks, each containing 625,000 records.

Broadcast input records and Sort Merge Join shuffle
records are different measurements and should not
be compared directly.

### Technical Conclusion

Skew mitigation should be evaluated using multiple
performance indicators rather than execution time alone.

Relevant indicators include:

- Maximum task duration
- Median task duration
- Maximum partition size
- Task-level record distribution
- Shuffle read and write volume
- Garbage collection time
- Overall execution time

AQE and manual salting can be valuable when a skewed
shuffle-based join cannot be avoided.

Broadcasting is preferable for this workload because
the smaller dataset fits in memory and the skew
originates from join-key partitioning.

### Supporting Analysis

[Data Skew Identification and Mitigation](skew_id_and_mitigation.md)

## 10. Data Validation

All recorded optimization experiments preserved the
total viewing session count.

| Experiment Group | Expected Sessions | Observed Sessions |
|---|---:|---:|
| Original baseline | 5,000,000 | 5,000,000 |
| Original broadcast join | 5,000,000 | 5,000,000 |
| Manual partition tuning | 5,000,000 | 5,000,000 |
| AQE partition coalescing | 5,000,000 | 5,000,000 |
| Skewed baseline | 5,000,000 | 5,000,000 |
| AQE skew optimization | 5,000,000 | 5,000,000 |
| Manual salting | 5,000,000 | 5,000,000 |
| Skewed broadcast join | 5,000,000 | 5,000,000 |

The optimization techniques were designed to change
physical execution without changing the intended
business aggregation logic.

The matching session counts provide evidence that
the overall viewing session count was preserved.

However, total session count validation alone does
not independently establish that every genre-level
business metric is identical across all experiments.

Full business metric equivalence would require
comparing individual aggregation results against
the corresponding baseline output.

## 11. Production Recommendations

### Recommendation 1: Inspect Before Optimizing

Establish a baseline before changing Spark configurations.

Review physical execution plans and Spark UI metrics
to identify the actual source of performance bottlenecks.

Avoid applying optimization techniques without
understanding the workload.

### Recommendation 2: Select Appropriate Join Strategies

Evaluate broadcasting when joining a large dataset
with a sufficiently small reference or dimension dataset.

Consider the in-memory size of the broadcast relation,
executor memory and potential broadcast timeouts.

Use shuffle-based joins when broadcasting is not
appropriate.

### Recommendation 3: Enable and Evaluate AQE

Use AQE as a starting point for workloads with changing
data volumes and distributions.

Inspect the final adaptive execution plan to verify
which optimizations Spark actually applied.

Monitor adaptive execution overhead and compare
performance against representative workloads.

### Recommendation 4: Tune Shuffle Partitions Using Evidence

Avoid relying exclusively on default shuffle
partition configurations.

Evaluate partition sizes, task counts, available
resources and execution time.

Use representative production-scale data when
determining appropriate partition configurations.

### Recommendation 5: Address Skew Based on Its Root Cause

Identify whether skew originates from:

- Join-key distribution
- Aggregation-key distribution
- Uneven input partitions
- Changes in source data characteristics

For skewed joins, consider:

1. Broadcasting when the smaller dataset fits in memory.
2. AQE skew join optimization for qualifying partitions.
3. Manual salting when additional control is required.

The appropriate strategy depends on the join
characteristics and available resources.

### Recommendation 6: Validate Business Results

Performance improvements must not compromise
data correctness.

Production validation should include:

- Record count reconciliation
- Duplicate detection
- Join cardinality validation
- Null and unmatched key checks
- Business metric reconciliation
- Baseline-to-optimized output comparison

### Recommendation 7: Monitor Performance Continuously

Track workload performance over time using:

- Execution duration
- Shuffle read and write volume
- Task duration distribution
- Executor memory utilization
- Garbage collection
- Disk and memory spill
- Failed and retried tasks

Reevaluate optimization decisions as data volumes,
data distributions and infrastructure change.

## 12. Recommended Optimization Workflow

```text id="p1k9zv"
Establish Performance Baseline
            |
            v
Inspect Physical Execution Plan
            |
            v
Analyze Spark UI Metrics
            |
            v
Identify Primary Bottleneck
            |
            v
Select Optimization Strategy
            |
            v
Execute Controlled Experiment
            |
            v
Compare Performance Metrics
            |
            v
Validate Business Results
            |
            v
Document Findings and Trade-Offs
            |
            v
Monitor and Reevaluate
```

This workflow emphasizes evidence-based performance
optimization rather than configuration changes based
on assumptions.

## 13. Project Limitations

The following limitations should be considered when
interpreting the results:

- The datasets are synthetic.
- Experiments were performed in a local Spark environment.
- Most configurations have one recorded timed execution.
- Runtime variability was observed between baseline runs.
- JVM initialization, filesystem caching and operating
  system activity may influence execution times.
- Spark UI stage and task durations are rounded.
- Local execution does not reproduce all network and
  resource contention characteristics of distributed clusters.
- Total session counts were validated, but full metric
  equivalence was not independently established.
- Optimization techniques were evaluated individually.
- Combined optimization configurations were not benchmarked.

Repeated benchmark executions and distributed cluster
testing would provide stronger evidence of consistent
production-scale performance improvements.

## 14. Potential Future Enhancements

The project could be extended by:

- Benchmarking larger datasets.
- Running experiments on a distributed Spark cluster.
- Performing repeated executions and calculating median runtimes.
- Automating benchmark metric collection.
- Comparing full business metric outputs across strategies.
- Testing combined optimization configurations.
- Evaluating multiple salt bucket counts.
- Testing different AQE advisory partition sizes.
- Evaluating workloads where broadcasting is not feasible.

These enhancements represent potential future work
and are not part of the completed experiments.

## 15. Final Conclusion

This project demonstrated how Apache Spark performance
can be evaluated and improved through controlled
experimentation and execution metric analysis.

The most significant observed improvements were:

- Approximately 60% runtime reduction through broadcasting
  on the original dataset.
- 51.85% runtime reduction through manual partition tuning.
- 39.47% runtime reduction through AQE partition coalescing.
- 87.48% reduction in maximum task shuffle records through
  AQE skew optimization.
- 87.12% reduction in maximum task shuffle records through
  manual salting.
- 58.76% runtime reduction through broadcasting on the
  skewed dataset.

Broadcast Hash Join produced the fastest observed
execution time for both dataset distributions.

The experiments also demonstrated that successful
workload redistribution does not guarantee improved
overall execution time.

Effective Spark performance tuning requires understanding
the execution plan, identifying bottlenecks, selecting
appropriate optimization strategies and validating
the resulting business outputs.

The preferred optimization strategy should be determined
by workload characteristics and measured execution
behavior rather than a universal configuration.

## 16. Detailed Experiment Documentation

| Document | Description |
|---|---|
| [Baseline Analysis](baseline_analysis.md) | Initial execution plan, performance metrics and bottleneck identification |
| [Join Strategy Comparison](join_strategy_comparison.md) | Sort Merge Join versus Broadcast Hash Join |
| [Partition Tuning and AQE](partition_tuning_and_aqe.md) | Manual partition tuning and adaptive partition coalescing |
| [Data Skew Identification and Mitigation](skew_id_and_mitigation.md) | Skew identification, AQE, salting and broadcasting |
