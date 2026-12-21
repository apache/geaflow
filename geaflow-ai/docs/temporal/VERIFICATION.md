# Verification scope and public evidence

The functional baseline corresponds to code commit `ad0b4a449152d71a35d273744324092b73e1aab6`. This documentation contribution is an explicit fifteen-file package comprising eleven Markdown guides, two example assets, and two Python verification scripts. It has zero dependencies on private weekly reports, local handoff notes, or generated output directories.

## Evidence availability

The GitHub Actions CI runs listed below provide public verification for the stated code commit. By contrast, local regression counts and historical benchmark figures are author-reported observations summarized here and in [BENCHMARK](BENCHMARK.md). Their underlying raw logs, Surefire XML reports, CSV records, manifests, and binary artifacts are retained locally and are not bundled with this documentation commit. While the summaries and artifact SHA prefixes identify those historical runs, they do not substitute for publicly hosted raw data or allow third parties to independently recompute historical timings from these Markdown files alone.

Readers can compile the committed source, run the regression suites, and generate their own identity-bound verification manifests by following [REPRODUCING](REPRODUCING.md). Every new verification run should record its own source, document, and JAR hashes, command lines, outputs, and host environment. Re-executing a verification protocol on a new machine is distinct from auditing the author's locally retained historical files, and no private filesystem paths are needed to read or validate these guides.

## Repeatable documentation gate

[tools/check_examples.py](tools/check_examples.py) compiles the current temporal production `.java` sources into a fresh class overlay and executes eighteen CLI and Java example checks. These checks assert exact Current, Historical, and five As-of city answers, past provenance sets, tombstone statuses, an exclusive interval boundary, mandatory candidate retention, decision traces, invariant validation, CLI error rejection, the Java API example, an entity-relationship assertion, and rejected-target / same-ID retry behavior. The supplied fat JAR provides third-party libraries and GeaFlow classes outside the freshly compiled temporal source overlay. Its version and SHA-256 therefore remain part of the verification identity. This tool serves as a source-overlay documentation gate rather than a Maven packaging build or a native UDGA recovery test.

Before compiling, the checker validates every local Markdown link. Every relative target must either belong to the exact fifteen-file `PUBLIC_FILES` list or be tracked at `HEAD` outside `geaflow-ai/docs/temporal`. Consequently, an untracked source file or private weekly report cannot pass the link check simply by existing in the author's working tree. `file://` URLs and machine-local URI schemes are also rejected. The accompanying unit test suite ([tools/test_check_examples.py](tools/test_check_examples.py)) exercises both link-boundary violations and incorrect temporal query outputs.

Every invocation of the checker requires a fresh, non-existent `--output` directory. Its generated `result.json` records Git commit and dirty status, individual source, document, and compiled `.class` SHA-256 hashes, the dependency JAR SHA-256, the ordered classpath, JDK and OS identifiers, executed commands, exit codes, and stdout/stderr hashes. Only a completed `PASSED` manifest with all eighteen checks establishes a pass; missing, `IN_PROGRESS`, and `FAILED` runs remain explicitly distinguishable. Generated output directories are local verification artifacts rather than part of the committed documentation package.

To ensure clean execution, ambient `JAVA_TOOL_OPTIONS`, `_JAVA_OPTIONS`, and `JDK_JAVA_OPTIONS` environment variables are stripped from child JVM processes (with their variable names logged in `result.json`). Note that the documentation gate does not execute Maven builds, fresh-cache dependency bootstrapping, native RocksDB recovery, or formal benchmark sequences, nor does passing Bash or PowerShell syntax checks guarantee that an unprovisioned machine has all runtime dependencies installed.

## Committed-source regression and CI

| Evidence | Identity | Reported result and scope |
| --- | --- | --- |
| JDK 8 fork CI | [Run 47974598379](https://github.com/Gardenia-zx/geaflow/actions/runs/47974598379), commit `ad0b4a44` | Completed / success, observed on 2026-12-08 |
| JDK 11 fork CI | [Run 47974577931](https://github.com/Gardenia-zx/geaflow/actions/runs/47974577931), commit `ad0b4a44` | Completed / success, observed on 2026-12-08 |
| Local bug-only regression | Pre-commit `1ecbb940` plus the three files subsequently committed as `ad0b4a44` | Shuffle: `22`, AI default: `514`, explicitly selected packaged continuation: `1`, focused unit checks: `2`; zero failures, errors, or skips |
| Target-guard red/green regression | Four-case legacy-target integration test before and after adding the two target guards | Red (before): exactly `2` expected assertion failures, zero errors or skips. Green (after): all `4` passed (included in the `514` default tests) |

In the reference local build, the assembled fat JAR SHA-256 was `861d3c8a153f458108ae0adcd2d6a55917aa450c652530977b92dffd96093d7d`. The verification pass compared all 374 `geaflow-ai` class and resource entries and all 118 `geaflow-shuffle` class entries inside the fat JAR against the freshly compiled target directories, confirming exact byte equality alongside passing Checkstyle, Apache RAT, Maven packaging, and standalone integration-test compilation. Javadoc generation was explicitly skipped (`-Dmaven.javadoc.skip=true`). Raw local build logs are not bundled in this contribution, and these records do not automatically certify subsequent source modifications or upstream PR merge status.

Commit `ad0b4a44` does not include the separate historical Week 15 `temporal-regression` candidate Maven profile or its test extensions; the historical `510 + 1` count belongs to that earlier candidate branch rather than the `514 + 1` committed-source gate above. Use the explicit committed-source commands in [REPRODUCING](REPRODUCING.md#build-and-bounded-regression).

## Test entry points

The links below point to committed test classes in the repository. Note that the presence of a test source file is not itself a pass record; the CI and local regression entries above identify the exact tested revision and execution scope.

| Contract | Selected source entry |
| --- | --- |
| Normalization and identity | [EventNormalizerTest.java](../../src/test/java/org/apache/geaflow/ai/temporal/semantics/EventNormalizerTest.java) |
| Hand-authored state Gold | [TemporalGoldTest.java](../../src/test/java/org/apache/geaflow/ai/temporal/TemporalGoldTest.java) |
| Coordinator Gold fixtures | [FactGoldEvaluationTest.java](../../src/test/java/org/apache/geaflow/ai/temporal/benchmark/FactGoldEvaluationTest.java) |
| Fixed-seed differential replay | [TemporalDifferentialTest.java](../../src/test/java/org/apache/geaflow/ai/temporal/integration/TemporalDifferentialTest.java) |
| Temporal query semantics | [TemporalQueryServiceTest.java](../../src/test/java/org/apache/geaflow/ai/temporal/query/TemporalQueryServiceTest.java) |
| Checked graph round trip | [MemoryGraphAdapterTest.java](../../src/test/java/org/apache/geaflow/ai/temporal/adapter/MemoryGraphAdapterTest.java) |
| Local Mode, coordinator, and packaged continuation | [TemporalUdgaIntegrationTest.java](../../src/test/java/org/apache/geaflow/ai/temporal/udga/TemporalUdgaIntegrationTest.java) |
| Native state recovery | [TemporalStateRecoveryTest.java](../../src/test/java/org/apache/geaflow/ai/temporal/integration/TemporalStateRecoveryTest.java) |
| Legacy target rejection and normalized compatibility | [TemporalLegacyTargetIntegrationTest.java](../../src/test/java/org/apache/geaflow/ai/temporal/integration/TemporalLegacyTargetIntegrationTest.java) |

## Experimental coverage

[BENCHMARK](BENCHMARK.md#week-14-ablations-and-observed-coverage) and [LIMITATIONS](LIMITATIONS.md#historical-week-13-coverage) summarize the author-reported historical benchmark record. In Week 13, `22/36` formal cells completed the full `5 + 20` protocol, while `14` cells timed out during `VERIFY`. Subsequent Week 14 ablation and stress segments carry their own frozen artifact, workload, and configuration identities and are never pooled into a single aggregate sample.

Passing the documentation example gate and fork CI does not fill in uncompleted benchmark cells, certify `N = 100000` or larger dense workloads, demonstrate a general incremental speedup, or grant third-party binary/dataset redistribution rights. Any new formal performance claim requires a fresh, complete benchmark gate backed by its own retained raw records.
