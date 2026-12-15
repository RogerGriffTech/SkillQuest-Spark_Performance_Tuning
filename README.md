
# StreamFlix — Apache Spark Performance Tuning

## Learning Objective

Explain why a Spark job is slow and make it faster using
the Spark UI, partitioning, joins and Adaptive Query Execution.

## Expected Findings

1. Run a job with a join and a groupBy on a sample dataset
   (for example NYC taxi trips) and read its stages, tasks
   and shuffle sizes in the Spark UI.

2. Compare a sort-merge join with a broadcast join, and
   show the explain() plan for both.

3. Show the effect of spark.sql.shuffle.partitions and
   of AQE (coalescing and skew-join handling) on run time.

4. Create a skewed key on purpose and fix it
   (salting or AQE).

5. Notebook or code link, screenshots and a before/after
   timing table.

## Grading Rubric — Up to 30 XP

| Grading Criteria | Maximum XP |
|---|---:|
| Reads the Spark UI correctly (stages, shuffle, skew) | 8 |
| Join strategy comparison with plans | 7 |
| Partitions and AQE experiment with numbers | 8 |
| Skew fix demonstrated | 7 |
| **Total** | **30** |