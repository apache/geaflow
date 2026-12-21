# Bitemporal memory for Apache GeaFlow

This experimental package integrates structured facts and relationships while preserving when a fact is valid, when the system learned it, and which evidence supports each version. It provides deterministic assertion, targeted correction, targeted retraction, duplicate handling, late-arrival support, and conflict coexistence. Applications can inspect current knowledge, audit history, and past system-time views through Java APIs or a file-based CLI.

The implementation resides in `org.apache.geaflow.ai.temporal` within `geaflow-ai`. This documentation describes the functionality reviewed on 2026-12-08, including the legacy targeted-change guard in commit `ad0b4a44`. Weekly reports and benchmark manifests retain their original source and artifact identities.

## Documentation

| Document | Purpose |
| --- | --- |
| [FEATURES.md](FEATURES.md) | Functional requirements, supported behavior, and differences from the proposal |
| [SEMANTICS.md](SEMANTICS.md) | Identity, ordering, state transitions, queries, and invariants |
| [INPUT_SCHEMA.md](INPUT_SCHEMA.md) | JSONL fields, values, evidence, target references, and error codes |
| [DESIGN.md](DESIGN.md) | Component architecture, graph projections, propagation, fallback, and recovery |
| [API.md](API.md) | Java signatures, result types, CLI commands, and persistence formats |
| [EXAMPLES.md](EXAMPLES.md) | City-history walkthrough and expected query results |
| [REPRODUCING.md](REPRODUCING.md) | Dependency preparation, isolated builds, and regression commands |
| [BENCHMARK.md](BENCHMARK.md) | Four-method comparisons, ablations, and metric definitions |
| [LIMITATIONS.md](LIMITATIONS.md) | Experimental coverage, resource limits, and distribution boundaries |
| [VERIFICATION.md](VERIFICATION.md) | Commit and artifact identities, current documentation gate, and separate regression/CI evidence |

The seven core functional guides are README, FEATURES, SEMANTICS, DESIGN, API, INPUT_SCHEMA, and EXAMPLES. Because the proposal also explicitly specifies BENCHMARK, REPRODUCING, and LIMITATIONS, those guides are included in this documentation contribution as well. Historical raw evidence is summarized alongside its availability limits in VERIFICATION and is not a dependency of the public guides. Optional state adapters fall outside the core scope. [FEATURES.md](FEATURES.md) maps all sixteen core requirements and distinguishes validated functionality from incomplete experiments.

## Publication scope

This documentation contribution consists of exactly fifteen files: the eleven Markdown guides listed above, `examples/relationship.jsonl`, `examples/TemporalTargetRetryExample.java`, `tools/check_examples.py`, and `tools/test_check_examples.py`. The checker defines this exact list as `PUBLIC_FILES`. Weekly reports, private handoffs, generated output directories, and raw logs are excluded. A link check must not mask their absence by resolving against a larger local workspace.

Keep the documentation under `geaflow-ai/docs/temporal` in the source checkout so relative links to committed Java, SQL, and JSONL files resolve cleanly after cloning. The checker validates this publication boundary before executing examples. [VERIFICATION.md](VERIFICATION.md#evidence-availability) clarifies which evidence is public and which observations are author-reported.

## Choose an execution path

| Entry point | Execution and persistence |
| --- | --- |
| `TemporalMemoryFacade`, unprefixed CLI | Java replay and staged integration, checked MemoryGraph projection, facade run journal |
| `BatchCoordinator`, `udga` CLI | Real GeaFlow Local Mode with classified external Oracle fallback, coordinated commit file |
| `TemporalUdgaSession` | Direct Local Mode execution, session checkpoint, caller-managed error handling |

All execution paths consume normalized events, though only `BatchCoordinator` provides the complete fallback-and-publication contract. Inspect `method` and `fallbackStatus` in mutation results to distinguish local commits from Oracle fallback. Note that a duplicate-only batch may complete without launching a Local Mode job.

## Quick start

Build the project using the committed-`ad0b4a44` route described in [REPRODUCING.md](REPRODUCING.md), which does not require the pending Week 15 Maven profile. In Bash, point `APP` to the assembled JAR, `SOURCE` to the source checkout used for the build, and `RUN` to a new writable directory.

```bash
export SOURCE=/path/to/geaflow
export APP="$SOURCE/geaflow-ai/target/geaflow-ai-0.8.0-SNAPSHOT-jar-with-dependencies.jar"
export RUN="$SOURCE/tmp/temporal-example"
mkdir -p "$RUN"

java -Duser.timezone=UTC -cp "$APP" \
  org.apache.geaflow.ai.temporal.cli.TemporalMemoryCli replay \
  --input "$SOURCE/geaflow-ai/src/main/resources/temporal/example-events.jsonl" \
  --output "$RUN/replay.json" --candidate-profile RULE_ALL --candidate-top-k 20

java -Duser.timezone=UTC -cp "$APP" \
  org.apache.geaflow.ai.temporal.cli.TemporalMemoryCli query \
  --run "$RUN/replay.json" --mode AS_OF \
  --subject alice --predicate city --scope profile \
  --valid-at 2024-01-16T00:00:00Z --system-at 2024-03-04T00:00:00Z

java -Duser.timezone=UTC -cp "$APP" \
  org.apache.geaflow.ai.temporal.cli.TemporalMemoryCli validate \
  --run "$RUN/replay.json"
```

The query returns the coexisting Shanghai and Tianjin versions known to the system on March 4, and validation returns `valid: true`. The subsequent targeted retraction does not overwrite this past system-time view. [EXAMPLES.md](EXAMPLES.md) expands on this workflow with Current, Historical, candidate, and trace queries, PowerShell equivalents, and coordinated batch continuation.

To run an automated check of exact values, evidence history, tombstones, and interval boundaries, use the [documentation gate](REPRODUCING.md#documentation-example-gate). [EXAMPLES.md](EXAMPLES.md#relationship-and-target-retry) also provides a complete relationship event alongside an executable rejection and same-ID retry example. The gate produces a fresh identity-bound manifest and restricts local links to the fifteen publication files or committed repository files; its scope and reported results are detailed in [VERIFICATION.md](VERIFICATION.md).

## Scope

The package operates on structured inputs using CPU-based algorithms. Core functionality requires neither paid APIs nor model downloads. It executes as finite local jobs over local files; it does not provide an online extraction service, REST endpoint, UI, distributed transaction protocol, or production high availability. The `scope` field participates in key identity and query filtering, rather than serving as an authentication or tenant-isolation mechanism.

Execution still entails full Java preflight validation, complete key histories, conservative candidate rebuilding, and per-job startup overhead. Functional correctness and reliable fallback do not by themselves imply an incremental speedup. Performance coverage and optional state-adapter considerations are discussed separately in [BENCHMARK.md](BENCHMARK.md) and [LIMITATIONS.md](LIMITATIONS.md).

