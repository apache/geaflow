# Temporal four-method benchmark

Protocol: `temporal-four-method-v1`. This benchmark evaluates the four temporal state-maintenance methods; the standalone `CLIMATE-FEVER` evidence-retrieval evaluation is reported separately and is not part of these scores. Historical matrix coverage is summarized below and in [LIMITATIONS](LIMITATIONS.md#historical-week-13-coverage). These metrics reflect author-reported observations from retained local evidence. Because this documentation contribution does not bundle historical raw CSV records, see [evidence availability](VERIFICATION.md#evidence-availability) for scope boundaries.

## Reproduction and scope

First, build the updated shuffle dependency and `geaflow-ai` assembly by following [REPRODUCING.md](REPRODUCING.md). Note that the explicit package and single-test sequence for commit `ad0b4a44` serves as a bounded functional gate rather than a formal performance benchmark, and earlier Week 13 wrapper scripts rely on historical build assumptions rather than representing the current reproduction entry point.

`TemporalBenchmarkCli` provides the following distinct subcommands:

| Command | Effect |
| --- | --- |
| `ablation-plan output formal\|smoke` | Writes six template cells and configuration hashes without executing measurements |
| `stress scenario scale output` | Generates an independently versioned stress workload and hash manifest |
| `verify config method scale batch unused output` | Executes the chosen method alongside independent Oracle reference checks in a dedicated correctness gate |
| `measure config method scale batch reference output` | Consumes a matching completed reference to execute configured warmup and measured sequences |
| `recompute measured-directory` | Streams raw CSV records to validate and recompute aggregate metrics for a completed cell |

Always supply fresh output directories and exact frozen configurations. Supported batch sizes are `1`, `100`, and `1000`, and methods are specified as enum constants (such as `UDGA` or `FULL_REPLAY_ORACLE`). Never launch `measure` after an incomplete `verify` run, and never pool repetitions across distinct build artifacts.

Formal benchmark execution requires Linux Java 8 in the UTC timezone with `-Xms2g -Xmx2g -XX:+UseG1GC`, pinned source/artifact/input/configuration hashes, one isolated JVM fork per cell, and `5` warmup sequences followed by `20` measured sequences (`5 + 20`). Running `matrix output [budgetSeconds trialTimeoutSeconds]` schedules all 36 matrix cells (defaulting to an 86,400-second overall budget and an 1,800-second per-trial timeout, which require dedicated compute and disk allocation). By contrast, `smoke` executes 24 attempts, 72 queries, 1 warmup, and 2 measured sequences per method, while `pilot output batchSize` runs `N=1000` with 900 queries, 0 warmups, and 1 diagnostic sequence. Neither `smoke` nor `pilot` constitutes a formal run, and none of these benchmark drivers is a lightweight documentation check.

## Week 14 ablations and observed coverage

Candidate-strategy ablations vary the retrieval profile across `RULE_ONLY`, `RULE_BM25`, `RULE_MINHASH`, and `RULE_ALL` while holding the workload and all other policy settings constant. Threshold ablations fix the profile at `RULE_ONLY` and vary only the active-vertex ratio across `0.05`, `0.20`, and `0.50`, keeping all other bounds unchanged. While the six-cell template ablation plan shares the `RULE_ONLY` / `20%` baseline cell between the two comparisons, the sensitive candidate and threshold ablations use dedicated input families rather than taking an unconstrained Cartesian product of all parameters.

On the standard template workload, candidate generation produced zero soft candidate edges and triggered 100% fallback, meaning its minor timing variations do not differentiate candidate strategies or fallback thresholds. On the sensitive candidate workload, `RULE_ONLY`, `RULE_MINHASH`, `RULE_BM25`, and `RULE_ALL` produced `0`, `12`, `72`, and `72` soft edges and `20,000`, `27,440`, `96,320`, and `96,320` messages, respectively. On the sensitive threshold workload, setting the active-vertex threshold to `5%`, `20%`, and `50%` yielded fallback on `100`, `40`, and `0` out of `100` update batches, with median sequence latencies of approximately `12.260 s`, `12.319 s`, and `12.332 s`. Thus, lowering the fallback rate did not reduce end-to-end latency or justify changing the default threshold.

| Frozen segment | Artifact SHA prefix | Completed formal groups | Interpretation |
| --- | --- | --- | --- |
| Initial template ablation | `e9852858` | `6/6`, each `5 + 20` | Functionally correct, but insensitive to the ablated policy variables |
| Sensitive ablation | `cdf81ea5` | `7/7`, each `5 + 20` | Candidate and threshold workloads diverge as designed; report each input family separately |
| Earlier larger-scale segment | `cdf81ea5` | `2/12` | `INCOMPLETE`; retain failure and timeout records |
| Reference-workset repair | `be392b1c` | `3/3` | `SAME1k`, `HOT10k`, and `TEMPLATE10k` completed; all batches committed via fallback |
| Original dense `N200` repair | `8abd5e4a` | `1/1` | `N200` / `B100` / `RULE_ALL` completed with 18,000 correct formal queries; all 40 batches committed via fallback |

Treat these rows as independent frozen experiment segments rather than a single pooled sample. While the artifact prefixes and completion counts above identify each historical segment, their full hashes, raw CSV records, and recomputation logs are retained locally outside this documentation package, meaning the reported figures cannot be independently recomputed from these Markdown files alone. Any new benchmark run must preserve the full manifest and raw-record set described below. Stress workloads (`HOT_KEY`, `SAME_KEY_DISORDER`, `DENSE_CANDIDATES`, and the sensitive ablation variants) carry their own version identities and hashes. Completing the dense `N200` cell does not certify dense `N1000` / `N10000` or template `N100000` capacity; those larger runs remain deferred due to disk-budget constraints.

## Methods and materialization

* **LWW v2** retains only the highest `(recordedAt,eventId)` write or delete marker per full `FactKey`, preserving a delete marker even when current state is empty.
* **Single-timestamp v2** maintains current distinct values alongside an ordered per-key reset marker. `CORRECT` overwrites older values under the key, and `RETRACT` removes older values under the key, while late resets leave newer assertions intact. Neither baseline resolves explicit bitemporal version targets.
* **FullReplayOracle** replays the entire accepted event prefix from an empty state on every batch, including full `MemoryGraph` projection and validated reverse reconstruction.
* **UDGA** executes the production `BatchCoordinator.applyBatch` pipeline: checkpoint restoration, full Java preflight validation, candidate planning, a fresh GeaFlow Local Mode job, post-job validation, trace construction, atomic publication, and classified external Oracle fallback.

The `v2` baseline behaviors apply specifically to opt-in benchmark sessions, leaving legacy `LwwBaseline` and `SingleTimestampBaseline` replay defaults unchanged. In `v2`, a unique retraction against an empty key is recorded as `LOSSY_NOOP` and consumes its event ID; exact duplicate deliveries report `DUPLICATE_NOOP`, and reusing a committed ID with a modified payload rejects the entire batch.

Every method materializes a canonical snapshot and an accepted-event ledger inside its timed update call. For the baselines, snapshot construction and ledger copying are intentionally included in the measured update time—this benchmark measures full contract materialization rather than bare in-memory map updates. Similarly, UDGA's Java preflight check is an integral part of its current production contract rather than a stand-in for the Oracle method. The Week 12 audited-window verification harness is not part of the timed benchmark loop.

## Frozen workload and correctness

All template workloads use master seed `261450009`. Scales `N = 1000`, `10000`, and `100000` count total event attempts (including 10% exact duplicates), while batch sizes `B = 1`, `100`, and `1000` partition the arrival stream. Existing `v1` generator artifacts and hashes remain frozen: child processes deterministically regenerate the normalized stream from the frozen JAR and verify both the event-stream SHA-256 and the query-plan SHA-256 before starting.

The query plan (`temporal-queries-v1`) comprises 900 query IDs (300 per mode), probing early assertion/conflict/correction/retraction prefixes, half-open valid-time boundaries, adjacent system-time nanoseconds, sampled keys, and unpopulated scopes. Each query executes immediately after the first atomic batch commit that reaches or exceeds its target attempt index; if multiple queries map to the same batch boundary, all of them execute at that commit. Consequently, coarser batch sizes naturally observe fewer distinct intermediate commit states.

Before any timing occurs, each matrix cell runs a dedicated verification JVM that compares the candidate method against a fresh `FullReplayOracle` after every batch. For `UDGA` and `FULL_REPLAY_ORACLE`, canonical snapshots must match identically across accepted events, versions, intervals, evidence, relations, and generation mappings, and every query answer is verified against the reference prefix. Any verification discrepancy aborts the cell before the measurement JVM can launch. During formal measurement sequences, the driver continues to assert accepted event counts, query responses, and the final canonical snapshot. Although these assertions and raw CSV writes occur outside the timed API calls, they can still influence JVM garbage collection and overall driver wall time—a difference captured by the scenario-loop wall-time metric.

For `CURRENT` queries, accuracy compares logical `(FactKey, value.kind, value.value)` tuples so that internal version ID differences do not penalize baseline methods. For `HISTORICAL` and `AS_OF` queries, supported methods compare exact bitemporal version records, whereas the two baselines explicitly return `UNSUPPORTED` (recording latency as `NA`). Always report full-task accuracy, supported-mode accuracy, and query coverage side by side. Conflict F1 on `CURRENT` queries is computed from the method's visible conflict relations using micro-averaged true positives, false positives, and false negatives; when both ground-truth positives and predicted conflicts are zero, F1 is reported as `NA` rather than `1.0`. Evidence retrieval `Recall@K` is evaluated as a separate task.

## Isolation, configuration and observations

Each matrix cell runs in an isolated measurement JVM executing `5` full warmup sequences followed by `20` full measured sequences, instantiating a fresh business session and ledger at the start of every sequence. Cells execute serially in a seeded method order with logging set to `WARN`. Because the assembled classpath includes both Log4j 1.x and Log4j 2.x, child processes explicitly configure both root loggers, and the packaged integration test fails if any measurement child emits `INFO` or `DEBUG` output.

At the end of each finite Local Mode job, normal environment teardown is followed by a scoped cleanup pass that releases unique Hadoop `FileSystem` instances, RPC clients, and server/component shutdown hooks registered during that job. This cleanup overhead is included inside the timed update call. Preexisting resources and shared Hadoop cache entries are left untouched, under the invariant that only one Local Mode job runs at a time within the JVM.

UDGA Local Mode runs with 1 shard, explicit parallelism `1` across source, table, and traversal operators, and a worker thread pool of `16`. Candidate planning uses `RULE_ONLY`, `TopK = 10`, `validAt = 2024-06-02T00:00:00Z`, and `systemAt = 2025-01-01T00:00:00Z`, with application and runtime iteration caps set to `64` and `65`. Default fallback thresholds remain strictly greater than `20%` active vertices, `20` active rounds, or `10x` staged vertices in sent messages, and every Local Mode attempt logs its effective configuration.

* **Batch E2E wall time** spans the complete update API call and return, including any aborted local attempt and subsequent Oracle fallback.
* **Query latency** spans the method's query API call and its explanation trace construction (`UNSUPPORTED` baseline dispatches are excluded from supported query latency samples).
* **Initialization, supported API totals, and scenario-loop wall time** are recorded in separate columns. Initialization covers session creation and starting the 20 ms background heap sampler. Scenario-loop wall time runs through final metric capture—encompassing raw CSV writes, correctness assertions, unsupported query dispatches, and diagnostic observations—and stops just before writing the final trial-CSV row and shutting down the heap sampler (`session.close()` is currently a no-op).
* **Child-process wall time** (in `matrix.json`) covers full child JVM startup, all trial sequences, and final teardown, while `preparation.json` records input/reference preparation and JVM uptime prior to the trial loop.

Enabling `-Dtemporal.benchmark.profile=true` records driver-phase wall/CPU times and UDGA vertex-callback CPU times in separate `PROFILE` rows, which are excluded from business state, traces, snapshot digests, and work-tracker counters. Note that coordinator timings nest session timings, and session timings nest worker callbacks; similarly, `localAttempt`, `fallbackReplay`, and `semanticTrace` timers are nested observations rather than additive components. Because worker callback CPU excludes initialization, teardown, runtime scheduling, and I/O, no cross-method "pure compute" ranking is claimed.

Memory monitoring uses a 20 ms daemon heap sampler supplemented by endpoint reads (capturing sampled heap peaks rather than exact allocation spikes), standard JVM MXBeans for GC counts and pause times, and Linux `VmHWM` for process-wide peak RSS (which monotonically reflects warmups and earlier sequences within the same JVM).

## Raw records and recomputation

At the root of a benchmark output directory, `manifest.json` binds the execution environment, configuration hash, JAR digest, and source commit. Normalized input streams and `benchmark-queries.jsonl` are shared across all four methods, while `matrix.csv` and `matrix.json` catalog every requested cell—including unrun, timed-out, or failed cells—alongside per-cell verification and measurement logs and exit codes.

Inside each cell's `measure` subdirectory, the runner writes `trials.csv`, `batches.csv`, `queries.csv`, `profiles.jsonl`, `reference.json`, `progress.json`, `result.json`, and `summary.json`. When a cell fails, available failure prefixes and snapshot diffs are preserved; if a process is terminated externally, the shared input stream, the last attempted batch range in `progress.json`, the frozen JAR, and the execution log uniquely identify the reproducible failure prefix. Native Local Mode working directories remain on disk in the logged workspace path.

To validate and recompute summary statistics from raw CSV records, run:

```bash
java -cp application.jar \
  org.apache.geaflow.ai.temporal.benchmark.TemporalBenchmarkCli \
  recompute /absolute/path/METHOD-N-B/measure
```

The `recompute` command streams `batches.csv` and `queries.csv`, verifies sequence IDs, prefixes, accepted counts, latency/quality totals, and trial indices, and filters out warmup sequences. Latency quantiles use the one-based nearest-rank formula `ceil(p * n)` over the pooled raw samples across all 20 measured sequences rather than averaging per-trial quantiles. Update throughput is reported separately for total attempts and unique events. Incomplete cells retain their raw CSV logs but never emit aggregate `P50`, `P95`, or throughput figures; an incomplete matrix exits with status `2` and never promotes `smoke` or `pilot` runs to formal status. See [LIMITATIONS.md](LIMITATIONS.md) for current coverage gaps.

During `VERIFY` runs, the phase breakdown CSV records `METHOD_UPDATE`, `ORACLE_REFERENCE`, `SNAPSHOT_COMPARE`, `REFERENCE_DIGEST`, `QUERY_COMPARE`, and `REFERENCE_EXPORT` separately. These phases explain verification harness overhead and must not be conflated with measured API latency; an out-of-memory error or timeout inside the `VERIFY` harness does not by itself indict the method kernel.
