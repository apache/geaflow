# Temporal Java API and CLI

All class names below belong to `org.apache.geaflow.ai.temporal`. These APIs provide experimental finite-batch and file-based interfaces; they consume structured facts and events rather than acting as an automated natural-language fact extractor.

## Java entry points

| Class | Selected public contract |
| --- | --- |
| `codec.TemporalJsonCodec` | Decode and encode events, canonical snapshots, and JSON; normalized schema version 2 represents external `ASSERT`, `CORRECT`, and `RETRACT` operations |
| `api.TemporalMemoryFacade` | `replay(events)`, `applyBatch(events)`, and overloads accepting `RetrievalProfile` and `topK`; `getSnapshot()`, `query(mode,key,validAt,systemAt)`, candidates, traces, and invariant checks |
| `udga.BatchCoordinator` | `new BatchCoordinator(workDirectory)`; `applyBatch(events)` or `applyBatch(events,propagation,policy)`; `applyBatchAndSave(events,propagation,policy,checkpoint)`; `save(path)`, `load(workDirectory,path)`, `checkpoint()`, and `restore(workDirectory,json)` |
| `udga.TemporalBatchResult` | Committed result and JSON diagnostics, including execution method, fallback status, and runtime statistics |
| `udga.TemporalUdgaSession` | Direct Local Mode batch execution with its own session save/load API (without the coordinator fallback contract) |
| `udga.TemporalPropagation` | Candidate profile, valid/system time slice, TopK, and local iteration cap |
| `udga.FallbackPolicy` | `new FallbackPolicy(maxActiveRatio,maxIterations,messageMultiplier)`; `defaults()` sets `0.2`, `20`, and `10`, evaluated with strict greater-than comparisons |
| `query.TemporalQueryService` | `current`, `historical`, and `asOf` queries over a committed temporal state, optionally scoped to a single `FactKey` |

A `FactKey` consists of `subjectId`, `predicate`, and `scope`, while `CanonicalSnapshot` represents the complete audit view. Current and Historical queries require a valid time (`validAt`), whereas As-of queries require both valid time and system time (`systemAt`). See [SEMANTICS.md](SEMANTICS.md) for details on tombstones, half-open intervals, and conflict resolution.

### Facade usage

Unlike the proposal's illustrative raw `List<MemoryEvent>`, the facade consumes `List<NormalizedMemoryEvent>`. Decode JSON events via `TemporalJsonCodec` or normalize raw events with `new EventNormalizer().normalize(rawEvent,factKey)`; both paths enforce normalized target semantics. Calling `replay` replaces the business history with the supplied event set, while `applyBatch` extends the existing history. Both methods stage changes and validate invariants before publishing a new snapshot.

Save the complete example below as `TemporalApiExample.java`. It reads the committed city JSONL fixture, while an optional second argument specifies a fresh native working directory for the coordinated UDGA path.

```java
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.apache.geaflow.ai.temporal.api.QueryMode;
import org.apache.geaflow.ai.temporal.api.QueryResult;
import org.apache.geaflow.ai.temporal.api.ReplayResult;
import org.apache.geaflow.ai.temporal.api.TemporalMemoryFacade;
import org.apache.geaflow.ai.temporal.candidate.RetrievalProfile;
import org.apache.geaflow.ai.temporal.codec.TemporalJsonCodec;
import org.apache.geaflow.ai.temporal.model.FactKey;
import org.apache.geaflow.ai.temporal.semantics.NormalizedMemoryEvent;
import org.apache.geaflow.ai.temporal.udga.BatchCoordinator;
import org.apache.geaflow.ai.temporal.udga.FallbackPolicy;
import org.apache.geaflow.ai.temporal.udga.TemporalBatchResult;
import org.apache.geaflow.ai.temporal.udga.TemporalPropagation;

public final class TemporalApiExample {
    public static void main(String[] args) throws Exception {
        TemporalJsonCodec codec = new TemporalJsonCodec();
        List<NormalizedMemoryEvent> events = new ArrayList<>();
        for (String line : Files.readAllLines(java.nio.file.Paths.get(args[0]),
                                             StandardCharsets.UTF_8)) {
            events.add(codec.decodeEvent(line));
        }
        TemporalMemoryFacade memory = new TemporalMemoryFacade();
        ReplayResult replay = memory.replay(events, RetrievalProfile.RULE_ALL, 20);
        FactKey key = new FactKey("alice", "city", "profile");
        QueryResult current = memory.query(QueryMode.CURRENT, key,
            Instant.parse("2024-01-16T00:00:00Z"), null);
        if (replay.getSnapshot().getEvents().size() != 5
            || current.getVersions().size() != 1
            || !memory.validateInvariants().isValid()) {
            throw new IllegalStateException("Unexpected city example result");
        }
        System.out.println(codec.toJson(current.getTrace().toJson()));
        if (args.length > 1) {
            applyCoordinated(events, java.nio.file.Paths.get(args[1]));
        }
    }

    private static void applyCoordinated(List<NormalizedMemoryEvent> events,
                                         Path work) throws Exception {
        BatchCoordinator coordinator = new BatchCoordinator(work);
        TemporalPropagation propagation = new TemporalPropagation(
            RetrievalProfile.RULE_ALL,
            Instant.parse("2024-01-16T00:00:00Z"),
            Instant.parse("2024-03-05T00:00:00Z"), 10, 64);
        TemporalBatchResult result = coordinator.applyBatchAndSave(events,
            propagation, FallbackPolicy.defaults(), work.resolve("commit.json"));
        System.out.println(result.toJson());
        BatchCoordinator restored = BatchCoordinator.load(work.resolve("restored"),
            work.resolve("commit.json"));
        if (restored.getRevision() != result.getRevision()) {
            throw new IllegalStateException("Revision did not survive restoration");
        }
    }
}
```

In Bash, compile with `javac -cp "$APP" TemporalApiExample.java` and run with `java -Duser.timezone=UTC -cp ".:$APP" TemporalApiExample "$SOURCE/geaflow-ai/src/main/resources/temporal/example-events.jsonl"` (use `.;$app` as the classpath separator on Windows). Supplying the optional second argument runs real Local Mode and may commit via Oracle fallback; inspect the result's `method` field to confirm which path committed.

### Results and explanations

| Type | Public result |
| --- | --- |
| `ReplayResult` | `getSnapshot()`, `getDecisionTraces()`, `getStatistics()`, `getMethod()`, and `getFallbackStatus()` (facade fallback status is `NOT_APPLICABLE`) |
| `QueryResult` | `getVersions()` and `getTrace()` |
| `CandidateResult` | `toJson()` containing visible fact and evidence candidates, overall ranking, per-channel scores, and provenance |
| `ValidationResult` | `isValid()` and `getViolations()` |
| `TemporalBatchResult` | Snapshot, decision traces, revision number, method and fallback status, and `toJson()` execution report |

Facade traces can be retrieved via `getTrace(eventId)`, `getDecisionTraces()`, `getQueryTraces()`, and `getQueryTrace(queryId)`. On the coordinator, use `trace(id)`, `getLastAttempt()`, and `getCommittedExecution()`; diagnostics from rejected attempts remain separate from committed semantic traces.

A `DecisionTrace` records input identity, payload hash, processing order, validation outcome, target resolution, applied rule and candidate details, read/closed/generated/omitted/discarded version IDs, and relation updates. A `QueryTrace` captures query coordinates, matching versions, evidence and source links, and explanations for empty results. Attempt IDs, revision metadata, and wall-clock timings are execution diagnostics and are not part of canonical temporal truth.

### Persistence and errors

| Format | Owner and load API | Validation |
| --- | --- | --- |
| Facade run journal (`artifactVersion: 1`, `schemaVersion: 2`) | `TemporalRunStore.save/load` | Replays operations and verifies that the reconstructed snapshot and traces match the stored journal |
| Direct-session checkpoint (schema `1`) | `TemporalUdgaSession.save/load` | Validates Row checksums, full per-key timeline reconstruction, and snapshot invariants |
| Coordinated commit (schema `1`, kind `TEMPORAL_UDGA_COMMIT`) | `BatchCoordinator.save/load` or `checkpoint/restore` | Verifies the envelope digest alongside embedded state, result, and trace consistency |

Because `applyBatch` publishes state in memory, call `save` afterward to persist the revision, or use `applyBatchAndSave` to write the coordinated commit envelope before in-memory publication. Note that checksums detect data corruption or inconsistency rather than providing cryptographic authentication. In Java, validation failures throw `TemporalValidationException`, whose error code is accessible via `getCode()`. Stable error codes and strict input rules are documented in [INPUT_SCHEMA.md](INPUT_SCHEMA.md).

For a self-contained example that retrieves a generated version ID, rejects an invalid target, verifies that the full snapshot remains unchanged, and retries using the same event ID, run [TemporalTargetRetryExample.java](examples/TemporalTargetRetryExample.java) as shown in [EXAMPLES](EXAMPLES.md#relationship-and-target-retry). The [verification index](VERIFICATION.md) distinguishes compiled-source documentation checks from assembled-JAR regression runs.

## CLI formats and streams

The CLI entry point is `org.apache.geaflow.ai.temporal.cli.TemporalMemoryCli`, invoked via `java -Duser.timezone=UTC -cp "$APP" ...`. Standard output (`stdout`) receives structured JSON on success. Standard error (`stderr`) receives structured error JSON containing `schemaVersion`, `code`, and `message` (plus input path and line number for JSONL parsing errors), along with any UDGA runtime logs. Exit code `0` indicates success, `2` indicates rejected input, invalid arguments, or a malformed checkpoint, and `3` indicates an execution or I/O failure (or a failed unprefixed `validate` check). Any non-zero exit leaves the committed revision unchanged.

Input files use UTF-8 JSONL with one JSON object per line, as illustrated in the committed fixture [example-events.jsonl](../../src/main/resources/temporal/example-events.jsonl). [INPUT_SCHEMA.md](INPUT_SCHEMA.md) defines the full field and type contract. `CORRECT` and `RETRACT` operations require an explicit target version ID. Use exact version IDs resolved against the state at the event's canonical system-time position, which may include versions created by earlier events within the same batch. Treat these IDs as opaque identifiers. Command names and enum values are strictly case-sensitive (for example, use `CURRENT`, `HISTORICAL`, and `AS_OF` rather than lowercase or `as-of`).

## Unprefixed commands

| Command | Options |
| --- | --- |
| `replay` | Required: `--input file --output run.json`; optional: `--candidate-profile RULE_ONLY\|RULE_BM25\|RULE_MINHASH\|RULE_ALL --candidate-top-k positiveInt` |
| `query` | `--run file --mode CURRENT\|HISTORICAL\|AS_OF --subject id --predicate name --scope name --valid-at instant`; `--system-at instant` is required for `AS_OF` and forbidden otherwise; optional: `--output file` |
| `candidates` | Required: `--run`, temporal mode/key/coordinates as in `query`, and `--text`; optional: `--top-k` (default `20`) and `--profile` (default `BASELINE`) |
| `trace` | `--run file --id event-or-version-id` |
| `validate` | `--run file` |

Unprefixed `replay` writes the Java facade's run-journal format without launching UDGA. Specifying `--candidate-top-k` requires `--candidate-profile`. Unknown, duplicate, or malformed CLI options are rejected immediately. See [README.md](README.md) for a three-command quick-start sequence.

## Coordinated UDGA commands

Prefix coordinated commands with `udga`. `udga replay` requires `--input file --output commit.json`, while `udga apply-batch` requires `--input file --run commit.json` and updates the existing coordinated commit file in place. Both commands accept the following options:

| Option | Default / constraint |
| --- | --- |
| `--work-dir` | Per-run native working directory; provide an explicit path on a spacious disk for large workloads |
| `--profile` | `RULE_BM25`; must be one of the candidate strategy profiles |
| `--top-k` | `10` (must be a positive integer) |
| `--valid-at`, `--system-at` | Inferred from the combined accepted and submitted event list when omitted |
| `--active-ratio` | `0.2`; finite number in `[0, 1]` |
| `--iteration-limit` | `20`; positive integer less than `Integer.MAX_VALUE` |
| `--message-multiplier` | `10`; finite nonnegative number |
| `--local-iterations` | `64`; local propagation execution cap |

The read-only inspection commands are `udga query`, `udga candidates`, `udga trace`, and `udga validate`, where `--run` points to a coordinated commit file and follows the standard query coordinate rules. Because direct-session checkpoints, coordinated commits, and unprefixed facade journals use distinct JSON envelopes, they are not interchangeable.

Running `udga query` appends a diagnostic `QueryTrace` and re-saves the checkpoint at the same business revision; passing `--output` writes the query response to a separate file without replacing the checkpoint.

```bash
java -Duser.timezone=UTC -cp "$APP" org.apache.geaflow.ai.temporal.cli.TemporalMemoryCli \
  udga replay --input "$SOURCE/geaflow-ai/src/main/resources/temporal/example-events.jsonl" \
  --output "$RUN/udga.json" --work-dir "$RUN/local"
java -Duser.timezone=UTC -cp "$APP" org.apache.geaflow.ai.temporal.cli.TemporalMemoryCli \
  udga validate --run "$RUN/udga.json"
```

Mutation results report `UDGA_LOCAL` or `FULL_REPLAY_ORACLE` to indicate which path committed. Only classified fallback conditions, including work-limit violations and an undetermined affected range, trigger Oracle fallback. Invalid threshold arguments (such as `NaN`) are rejected prior to execution, leaving any existing checkpoint byte-identical, and corrupted commit files are rejected upon loading. The packaged integration gate verifies these failure modes across independent child JVMs.

## Workload and benchmark APIs

`SyntheticEventGenerator.generate(long seed,int scale)` produces an immutable event list accompanied by a defensive manifest for template scales of `1000`, `10000`, or `100000` attempts, and `Workload.write(path)` requires an empty target directory. `TemporalStressWorkload.generate(seed,scale,scenario)` produces separately versioned stress workloads; always consult each workload's generated manifest rather than assuming template proportions.

`FactGoldEvaluation.evaluateUdga(goldDirectory,outputDirectory)` runs the twelve hand-authored coordinator fixtures, while `TemporalWorkloadVerifier.run(workload,batchSize,output)` executes the audited-window verifier. An overload accepting an arbitrary event list supports bounded smoke runs or failure-prefix inspection, labeling any Oracle-generated references accordingly.

`TemporalBenchmarkCli` provides `ablation-plan output formal|smoke`, `stress scenario scale output`, `verify config method scale batch unused output`, `measure config method scale batch reference output`, and `recompute measuredDirectory`. Methods use enum names such as `UDGA` and `FULL_REPLAY_ORACLE`, and supported batch sizes are `1`, `100`, and `1000`. Note that `smoke`, `pilot`, and `matrix` actively execute benchmark workloads rather than merely emitting plans; their resource budgets and formal protocols are detailed in [BENCHMARK.md](BENCHMARK.md).
