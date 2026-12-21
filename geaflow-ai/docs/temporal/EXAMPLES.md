# Running and inspecting a temporal memory history

This walkthrough uses the committed [five-event city fixture](../../src/main/resources/temporal/example-events.jsonl) to illustrate structured event ingestion, partial corrections and retractions, conflict coexistence, historical provenance, and query/decision explanations. Build instructions are available in [REPRODUCING.md](REPRODUCING.md), and wire-format rules are defined in [INPUT_SCHEMA.md](INPUT_SCHEMA.md).

## Understand the history

All five events apply to `FactKey(alice,city,profile)`. Timestamps are in UTC, and valid intervals are half-open (excluding their end timestamp).

| Event ID | Recorded date | Operation and valid interval |
| --- | --- | --- |
| `city-01-assert` | 2024-03-01 | `ASSERT` Beijing over `[Jan 1, Feb 1)` |
| `city-02-evidence` | 2024-03-02 | `ASSERT` Beijing with an additional evidence item over `[Jan 10, Feb 1)`; merges the overlapping same-value history |
| `city-03-correct` | 2024-03-03 | `CORRECT` the merged Beijing version to Shanghai over `[Jan 10, Jan 25)` |
| `city-04-conflict` | 2024-03-04 | `ASSERT` Tianjin independently over `[Jan 12, Jan 22)`; preserves the coexisting conflict |
| `city-05-retract` | 2024-03-05 | `RETRACT` only the Shanghai target version over `[Jan 15, Jan 20)` |

Notice that the final event leaves Tianjin untouched, preserves Shanghai outside the retracted `[Jan 15, Jan 20)` sub-interval, and retains Beijing outside the corrected `[Jan 10, Jan 25)` sub-interval.

## Replay with the Java facade

In Bash, point `APP` to the assembled JAR, `SOURCE` to the source checkout, and `RUN` to a fresh output directory. The `temporal` shell function below is simply a convenient wrapper around the CLI entry point.

```bash
export SOURCE=/path/to/geaflow
export APP="$SOURCE/geaflow-ai/target/geaflow-ai-0.8.0-SNAPSHOT-jar-with-dependencies.jar"
export RUN="$SOURCE/tmp/temporal-walkthrough"
mkdir -p "$RUN"
temporal() {
  java -Duser.timezone=UTC -cp "$APP" \
    org.apache.geaflow.ai.temporal.cli.TemporalMemoryCli "$@"
}

temporal replay \
  --input "$SOURCE/geaflow-ai/src/main/resources/temporal/example-events.jsonl" \
  --output "$RUN/replay.json" --candidate-profile RULE_ALL --candidate-top-k 20
temporal validate --run "$RUN/replay.json"
```

Replaying this fixture produces five accepted events, nine temporal versions, and ten version relations. The facade reports method `JAVA_CONFLICT_RESOLVER_MEMORY_GRAPH` and fallback status `NOT_APPLICABLE`, while validation returns an empty violations list and `valid: true`.

The equivalent setup and replay commands in PowerShell are:

```powershell
$source = (Get-Location).Path
$app = Join-Path $source 'geaflow-ai/target/geaflow-ai-0.8.0-SNAPSHOT-jar-with-dependencies.jar'
$run = Join-Path $source 'tmp/temporal-walkthrough-powershell'
$cli = 'org.apache.geaflow.ai.temporal.cli.TemporalMemoryCli'
New-Item -ItemType Directory -Path $run -Force | Out-Null

& java '-Duser.timezone=UTC' -cp $app $cli replay `
  --input (Join-Path $source 'geaflow-ai/src/main/resources/temporal/example-events.jsonl') `
  --output (Join-Path $run 'replay.json') --candidate-profile RULE_ALL --candidate-top-k 20
if ($LASTEXITCODE -ne 0) { throw 'Replay failed' }
& java '-Duser.timezone=UTC' -cp $app $cli validate --run (Join-Path $run 'replay.json')
if ($LASTEXITCODE -ne 0) { throw 'Validation failed' }
```

In PowerShell, wrap JVM `-D` flags in quotes so the shell passes the complete property name without splitting on periods. While subsequent sections use the `temporal` Bash helper for brevity, PowerShell users can pass identical arguments to `& java '-Duser.timezone=UTC' -cp $app $cli`.

## Compare temporal views

```bash
temporal query --run "$RUN/replay.json" --mode CURRENT \
  --subject alice --predicate city --scope profile --valid-at 2024-01-16T00:00:00Z
temporal query --run "$RUN/replay.json" --mode HISTORICAL \
  --subject alice --predicate city --scope profile --valid-at 2024-01-16T00:00:00Z
temporal query --run "$RUN/replay.json" --mode AS_OF \
  --subject alice --predicate city --scope profile \
  --valid-at 2024-01-16T00:00:00Z --system-at 2024-03-04T00:00:00Z
```

| Query at valid time Jan 16 | Expected result |
| --- | --- |
| Current (after all five events) | Tianjin only; Shanghai has been retracted at this valid time |
| Historical | Five audit versions: two Beijing versions, the superseded Shanghai version, Tianjin, and a `RETRACTED` Shanghai tombstone |
| As-of March 1 | Beijing backed by the original evidence item only |
| As-of March 2 | Beijing backed by both merged evidence items |
| As-of March 3 | Shanghai |
| As-of March 4 | Shanghai and Tianjin (coexisting conflict) |
| As-of March 5 | Tianjin only |

All As-of dates in the table above correspond to `00:00:00Z`. Querying Current at valid time `2024-02-01T00:00:00Z` returns zero versions because every interval in the fixture ends at or before that exclusive boundary. In the JSON response, `versions` lists the structured version records while `trace` explains matching versions, tombstones, and provenance links. Because running `query` appends a `QueryTrace` to the run journal, operate on a copy if you need the original journal file to remain byte-identical.

## Inspect candidates and decisions

```bash
temporal candidates --run "$RUN/replay.json" --mode AS_OF \
  --subject alice --predicate city --scope profile \
  --valid-at 2024-01-16T00:00:00Z --system-at 2024-03-04T00:00:00Z \
  --text 'Alice city Shanghai' --profile RULE_ALL --top-k 1
temporal trace --run "$RUN/replay.json" --id city-05-retract
```

Even with `--top-k 1`, the candidate query retains both mandatory same-key versions. The output reports per-channel scores, ranks, and provenance (note that retrieval scores reflect ranking relevance rather than truth probabilities), and candidate queries do not modify the saved run journal. Inspecting the `city-05-retract` decision trace reveals the resolved target version, applied rule, closed and generated version IDs, and relation updates. Reading a trace never turns a retracted tombstone back into an active query answer.

## Relationship and target retry

Set `DOCS` to the `geaflow-ai/docs/temporal` directory of your local checkout (which may reside outside `SOURCE`). The [complete synthetic relationship event](INPUT_SCHEMA.md#complete-relationship-assertion) is located at [relationship.jsonl](examples/relationship.jsonl).

```bash
export DOCS=/path/to/review-packet/geaflow-ai/docs/temporal
temporal replay --input "$DOCS/examples/relationship.jsonl" --output "$RUN/relationship.json"
temporal query --run "$RUN/relationship.json" --mode CURRENT \
  --subject alice --predicate worksAt --scope profile --valid-at 2024-01-16T00:00:00Z
```

The query returns a single `ACTIVE` version whose value is `value.kind: ENTITY_REF`, `value.value: acme`, and `value.label: organization`, representing an entity relationship rather than a literal city string.

The self-contained Java program [TemporalTargetRetryExample.java](examples/TemporalTargetRetryExample.java) walks through a complete normalized facade transaction:

1. Assert Alice's employment relationship with Acme and query the returned version ID.
2. Submit an `employment-change` correction targeting `missing-version`; verify that it fails with `REJECT_TARGET_NOT_FOUND` and leaves the committed snapshot and accepted event history completely unchanged.
3. Retry the exact same event ID (`employment-change`) using the valid returned target version ID. Current knowledge updates to Globex, As-of March 1 remains Acme, and the accepted ledger contains exactly two events.

```bash
mkdir -p "$RUN/retry-classes"
javac -encoding UTF-8 -cp "$APP" -d "$RUN/retry-classes" \
  "$DOCS/examples/TemporalTargetRetryExample.java"
java -Duser.timezone=UTC -cp "$RUN/retry-classes:$APP" TemporalTargetRetryExample
```

In PowerShell, pass `-cp "$retryClasses;$app"` when invoking `java`. The program throws an exception if any check fails and prints the following summary on success:

```json
{"rejectedCode":"REJECT_TARGET_NOT_FOUND","stateUnchanged":true,"sameIdRetry":"ACCEPTED","current":"globex","past":"acme","acceptedEvents":2}
```

This example uses `EventNormalizer` alongside the normalized facade, which supports explicit target resolution (whereas raw legacy replay APIs deliberately reject targeted changes). While diagnostic traces from rejected attempts may be recorded, the state-preservation guarantee applies strictly to the committed temporal state and accepted event ledger.

## Continue batches through the coordinator

Coordinated UDGA execution uses its own commit envelope format. In the sequence below, the first command replays the initial two events into `coordinated.json`, and the second command reloads that commit in a new process to apply the remaining three events. Within the second batch, `city-03-correct` targets the Beijing version created by `city-02-evidence` in the first batch, while `city-05-retract` targets the Shanghai version created earlier in the second batch by `city-03-correct`.

```bash
head -n 2 "$SOURCE/geaflow-ai/src/main/resources/temporal/example-events.jsonl" > "$RUN/first.jsonl"
tail -n +3 "$SOURCE/geaflow-ai/src/main/resources/temporal/example-events.jsonl" > "$RUN/next.jsonl"

temporal udga replay --input "$RUN/first.jsonl" \
  --output "$RUN/coordinated.json" --work-dir "$RUN/local-first" \
  --profile RULE_ALL --top-k 10 \
  --valid-at 2024-01-16T00:00:00Z --system-at 2024-03-05T00:00:00Z
temporal udga apply-batch --input "$RUN/next.jsonl" \
  --run "$RUN/coordinated.json" --work-dir "$RUN/local-next" \
  --profile RULE_ALL --top-k 10 \
  --valid-at 2024-01-16T00:00:00Z --system-at 2024-03-05T00:00:00Z
temporal udga query --run "$RUN/coordinated.json" --mode CURRENT \
  --subject alice --predicate city --scope profile --valid-at 2024-01-16T00:00:00Z
temporal udga validate --run "$RUN/coordinated.json"
```

These commands execute real GeaFlow Local Mode jobs with native dependencies. Because default work thresholds can trigger Oracle fallback even on small graphs, inspect `method`, `fallbackStatus`, `fallback`, and `statistics` in the command output—a zero exit code confirms a valid commit, not whether it committed locally or via fallback. The final Current answer is Tianjin, and restoration verifies the commit envelope's checksum. Note that an unprefixed facade journal cannot be passed in place of `coordinated.json`.

## Handle failure

The CLI rejects unknown JSON fields, missing targets, lowercase query modes, unsupported schema versions, and nonfinite fallback thresholds. Exit code `2` indicates invalid input or arguments, `3` indicates an execution or I/O failure, and `0` indicates success. Never treat a diagnostic error output as a published revision; capture `stderr` to inspect the structured JSON error payload alongside any UDGA runtime logs.

For instance, passing `--mode as-of` fails with exit code `2`; use `--mode AS_OF` together with `--system-at`. Because any failed mutation leaves the prior committed state intact and does not consume new event IDs, you can fix the input and resubmit directly against the last valid checkpoint. If a checkpoint file itself becomes corrupted, restore from a valid backup or replay from the original event log—never bypass checksum verification or hand-edit digest fields.

For multi-JVM recovery tests, bounded regression suites, and formal benchmark protocols, proceed to [REPRODUCING.md](REPRODUCING.md) and [BENCHMARK.md](BENCHMARK.md).

The automated [documentation gate](REPRODUCING.md#documentation-example-gate) verifies exact city query answers, evidence counts, tombstone statuses, exclusive interval boundaries, mandatory candidate retention, CLI error codes, relationship ingestion, and same-ID retry behavior. It compiles fresh temporal source classes and writes identity-bound manifests to a new output directory; see [VERIFICATION.md](VERIFICATION.md) for its exact verification scope.
