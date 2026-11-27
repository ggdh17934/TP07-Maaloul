# TP07 — Hadoop MapReduce report

## Data flow and execution

HDFS stores the input and output files in blocks. YARN manages cluster resources and schedules containers. MapReduce runs the map and reduce computation in those containers.

The default TextInputFormat creates logical splits and gives one mapper task each split. Its record reader produces a LongWritable byte offset and a Text line. In this lab Hadoop Streaming sends the line to the Python mapper's standard input. WordCount emits a lowercase token and the integer 1, separated by a tab. The first input line begins with the pairs (hadoop, 1), (makes, 1), and (big, 1). The campus department mapper emits (Computer Science, 1) for event 1 and (Mathematics, 1) for event 2, and skips the course event on row 3. The partitioner assigns each key to a reducer, and shuffle and sort transfer, sort, and group the intermediate records. The reducer sums each group's counts and writes its output part file to HDFS. If some values for a key reach a different reducer, both reducers produce partial totals.

One file can contain several splits. Split size depends on the input format, block size and split configuration, so file count alone is insufficient to predict mapper count. Hadoop checks for a fresh output path at job submission to avoid overwriting existing results. When possible, YARN schedules mapper containers near the input blocks to reduce network reads. The scaled job recorded two data-local map tasks on the single node.

## Optimization experiments

A combiner can aggregate counts on each mapper before shuffle. Integer addition is associative and commutative, so grouping intermediate counts differently preserves the sum. Hadoop can invoke the combiner zero, one or multiple times. For averages, carry sum and count together and divide after reduction.

One reducer normally writes one part file. Two reducers normally write two part files and distribute keys between them while preserving combined totals. A map-only job writes each mapper's output directly and skips reducer-side grouping. With small inputs, container startup and shuffle overhead can dominate.

| Run | HDFS input bytes | Mapper tasks | Reducer tasks | Wall time | Observations |
| --- | ---: | ---: | ---: | ---: | --- |
| WordCount | 185 | 2 | 1 | 28.80 s | 21 distinct tokens, including two occurrences of `in`. |
| Department counts | 668 | 2 | 1 | 26.03 s | All three departments have 3 check-ins. |
| Event type counts | 668 | 2 | 1 | 20.99 s | 9 check-in, 2 open-course, 1 library-entry. |
| Late check-ins | 668 | 2 | 1 | 21.54 s | Four records strictly after 08:15 UTC. |
| Two reducers | 668 | 2 | 2 | 23.65 s | Two reducer part files. The combined totals match the one-reducer job. |
| Combiner | 668 | 2 | 1 | 25.91 s | The totals match the baseline. See the counter comparison below. |
| Map-only late check-ins | 668 | 2 | 0 | 20.07 s | Same four records. The output uses mapper part files. |
| Scaled department counts | 538,948 | 2 | 1 | 22.64 s | Three department totals from 10,000 generated records. |

The jobs ran on a pseudo-distributed Apache Hadoop 3.4.2 cluster under Ubuntu 24.04 in WSL2, with OpenJDK 11.0.33.1, Python 3.12.3, one DataNode and one YARN NodeManager. Wall time covers the Streaming client command from submission through completion. The ResourceManager reported WordCount application application_1795800005151_0001 as FINISHED and SUCCEEDED after 23.15 seconds, with an empty Diagnostics field. The screenshots show excerpts of the captured Hadoop terminal output and the YARN ResourceManager status page.

In experiment A, combining the two reducer part files gives the same three department totals as the one-reducer job. Wall time was 26.03 s with one reducer and 23.65 s with two. In experiment B, the baseline produced 9 map output records and 9 reduce input records. With the combiner, the mapper still emitted 9 records and the reducer received 6. The combiner input and output counters were 9 and 6. Reducer shuffle bytes fell from 159 to 110. In experiment C, the map-only job returned the same late check-ins as the identity-reducer job in 20.07 s versus 21.54 s.

In experiment D, the final counts were Computer Science = 2500, Mathematics = 2500, Physics = 2500. HDFS used a configured block size of 128 MiB, and the scaled job launched 2 mapper tasks. Hadoop Streaming's input-split settings can make more than one split from a file smaller than a block. The single WSL2 NodeManager advertised two vcores and 1,792 MiB of memory to YARN. The timings come from one run per configuration on that machine, so container startup and shuffle overhead limit what the timings say about performance on larger clusters.

## TP06 and TP07

TP06 ingests events continuously through Kafka. Spark Structured Streaming uses incremental processing, windows and checkpoints to maintain state and recover streaming progress. It suits continuous campus alerts because records can be evaluated soon after they arrive. TP07 reads a finite set of files from HDFS and writes a new batch result. Hadoop can retry failed tasks within the job. Each job starts from its input files, so no streaming checkpoint carries state between batches. For nightly analysis of a large historical dataset, I would choose MapReduce to process the HDFS files in parallel because the results can wait until the batch finishes.

## Troubleshooting

1. WSL2 initially reported that no Linux distribution was installed. I installed Ubuntu 24.04, installed Java, and confirmed the Hadoop setup with one running DataNode and one running NodeManager.
2. The first combiner submission failed with `Unrecognized option: -files`. Hadoop Streaming expects generic options before Streaming options. Moving `-files` before `-combiner` fixed the submission.

Two expected values in the handout differed from its input files. WordCount returned `in = 2` because the word appears in two lines. The campus job returned `Mathematics = 3` because events 2, 6 and 12 are check-ins. I checked the input records and kept both datasets as supplied.
