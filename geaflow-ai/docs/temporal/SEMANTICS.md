# Temporal semantics and persistence contract

This document defines the normalized temporal contract reviewed on 2026-12-08. Both the Java integrator and the UDGA execution paths enforce identical identity, ordering, and query rules, while `FullReplayOracle` serves as an independent state-transition implementation. External wire fields are specified in [INPUT_SCHEMA.md](INPUT_SCHEMA.md), and differences from the original proposal are summarized in [FEATURES.md](FEATURES.md).

## Time and identity

Because `FactKey = (subjectId,predicate,scope)` excludes the fact value, distinct values can coexist under a single key. The `factId` field identifies the supplied fact object and does not replace `FactKey` as the normalized integration boundary. Identity text and values are normalized to Unicode NFC without retrieval-style lowercasing, and query lookups normalize keys identically to write operations. Canonical evidence ordering and SHA-256 payload hashes ensure that JSON field order and whitespace do not affect event identity.

Version IDs follow the format `eventId:version:v2:<sha256>`, derived from the event and fact content, version status, valid interval, and source-version context. Always use the returned version IDs as operation targets; never construct them from fragment numbers or parse them to infer generating events. Snapshots maintain explicit generation mappings.

A `FactKey` comprises `subjectId`, `predicate`, and `scope`, all three of which participate in graph identity. Its vertex ID consists of the `fact:` prefix followed by the URL-safe Base64 encoding of the fixed-order UTF-8 key JSON. Event vertex IDs use a separate `event:` prefix followed by the encoded event ID. Both vertex types expose `payload`, `seed`, and `control` string properties. The `control` property holds batch-local propagation settings and remains separate from canonical history. Event payloads store normalized event JSON, whereas `FactKey` payloads store key JSON with the committed state encoded in `seed`.

Valid and system intervals are half-open, representing an open end as `null` at the JSON boundary. UTC ISO-8601 strings preserve full nanosecond `Instant` precision. Events are processed in ascending `(recordedAt,eventId)` order. The watermark tracks the maximum accepted order key while still allowing events with earlier recorded times to arrive in subsequent batches.

An event with an older valid interval but a newer `recordedAt` updates system knowledge from that system time onward while leaving earlier As-of views intact. By contrast, an event whose recorded-time order key precedes the watermark triggers an ordered replay of the affected key. These two cases are distinct: an older valid date alone does not mean an event arrived out of system-time order. While legal out-of-order arrival is supported, any invalidated target dependency causes the proposed transaction to be rejected.

The external operations are `ASSERT`, `CORRECT`, and `RETRACT` (where `ASSERT` maps to the internal `ADD` operation). Both `CORRECT` and `RETRACT` require an explicit target version under the same `FactKey` with an overlapping valid interval; they leave unaffected interval fragments and independent concurrent versions intact. Retraction produces a tombstone over the targeted segment. Same-value evidence updates preserve historical system-time evidence through versioning, while overlapping distinct values coexist via canonical conflict relations. Queries evaluate the standard Current, Historical, and As-of predicates.

## State transitions and invariants

| Input | State change | Audit behavior |
| --- | --- | --- |
| `ASSERT` without an equal overlapping value | Create an `ACTIVE` version | Preserve provenance; link independent overlapping distinct values as conflicts |
| `ASSERT` with an equal overlapping value | Merge the complete same-value overlap closure and evidence into a new system-time version | Close prior knowledge and record `DUPLICATE_OF` history |
| `CORRECT` | Replace only the valid-time intersection with the explicit target | Preserve nonempty residual fragments, other conflict branches, and `SUPERSEDES` history |
| `RETRACT` | Retract the valid-time intersection with the target | Preserve residual fragments and record a `RETRACTED` tombstone |
| Identical accepted event | `DUPLICATE_NOOP` | Create no additional accepted event, version, or relation |
| Accepted ID with a modified payload | Reject the entire batch | Preserve existing business state and ledger |

Targets must exist and be `ACTIVE` at the event's position in canonical history. Adjacent intervals do not overlap. Similarity scores and source names never automatically select a winning value. Because the conflict rule treats each predicate as an exclusive slot, applications modeling naturally multi-valued predicates must account for this boundary.

Publication requires legal nonempty intervals, consistent global event IDs, complete generating-event mappings, valid `Evidence` and `Source` references, and relations free of dangling endpoints. Same-time intermediate versions whose system intervals become empty are omitted from the canonical snapshot but remain explainable in decision traces. Repeated replay must never duplicate business objects. These invariants are enforced via `validateInvariants()`, snapshot comparisons, and checked graph round trips.

## Batch semantics

Callers submit a finite batch to `applyBatch`. The global ledger verifies event IDs and canonical payload hashes across all keys and scopes: an identical accepted event becomes a no-op, whereas a modified payload under an already committed event ID rejects the entire batch. When a batch is rejected, its new event IDs remain unconsumed and available for a corrected retry.

The complete proposed timeline is validated atomically as a batch. Because same-timestamp events and late arrivals can alter intermediate version identities, validity is evaluated across the full proposed history. If multiple keys contain errors, global event ordering and the event-ID precheck guarantee a deterministic error report.

Within UDGA, each accepted event is staged as an Event vertex connected by an `APPLIES_TO` edge to its `FactKey` vertex. Dynamic edge iteration dispatches event JSON to the target key, which processes the complete per-key message set in the subsequent iteration. `CANDIDATE` edges carry same-scope explanation invalidations across the union of old and new candidate dependencies, without ever authorizing mutations to the recipient's business timeline. See [DESIGN](DESIGN.md#propagation-convergence-and-counters) for details on fixed-slice planning, token convergence, and work counters.

## FactKeyState Row

| Index | Field | Type and meaning |
| --- | --- | --- |
| 0 | `schemaVersion` | Integer `1` |
| 1 | `watermarkRecordedAt` | Exact UTC `Instant` string; empty for an empty timeline |
| 2 | `watermarkEventId` | Final event ID in canonical order; empty for an empty timeline |
| 3 | `timelinePayload` | Fixed-order JSON containing the full key and canonical accepted events |
| 4 | `digest` | SHA-256 of the canonical key JSON followed by the canonical snapshot JSON |
| 5 | `dirtyFlag` | Boolean `false` for a complete, recoverable timeline |

Each Row stores enough information to deterministically reconstruct historical versions, evidence, sources, relations, and generating-event mappings. Recovery re-executes the Java per-key state transitions, allowing ephemeral Java collections to be rebuilt directly from the Row.

During decoding, the verifier checks the schema version, key, watermark, canonical payload, and reconstructed snapshot digest. It rejects any Row assigned to a mismatched scope, bearing an altered digest, or marked incomplete. Native graph properties use GeaFlow `BinaryString` values, while persisted `ObjectRow` state stores standard Java strings, integers, and booleans.

Although a complete Row may be written inside a staging job before the external session publishes the transaction, its staging directory and session publication state govern whether subsequent transactions may read it. The `dirtyFlag` indicates timeline completeness.

## Session checkpoint and publication

A session checkpoint is a schema-version-1 JSON object containing sorted encoded Rows alongside a SHA-256 digest of the full Row array. Upon restoration, every Row is validated, global event-ID consistency and graph references are verified, and the reconstructed canonical checkpoint is compared against the stored representation. Deleting a committed key while keeping the old checksum causes restoration to fail.

The session state map and snapshot are published only after notification delivery converges and candidate-view acknowledgements, Local Mode outputs, key identities, graph round-trip checks, and preflight comparisons all succeed. If a job fails, its native window checkpoint stays isolated within that attempt's staging directory, and subsequent attempts resume from the last committed session checkpoint.

Native multi-window checkpointing and application-level checkpoint loading exercise distinct code paths. Linux tests verify real RocksDB archiving and recovery, the discarding of unarchived modifications, and continued updates. Session tests verify save/load cycles and retries following rejected batches or post-execution graph-publication errors.

[Use and architecture](README.md) | [Verification scope](VERIFICATION.md#committed-source-regression-and-ci)

During Week 10 propagation, runtime Rows append a seventh field holding the batch-local set of seen invalidation tokens. Canonical `FactKeyState` encodings and session checkpoints retain only the six persistent fields listed above, and each fresh attempt resets the derived token set. Candidate views and attempt traces are recomputed diagnostics rather than persisted temporal facts.

## Coordinated fallback commits (week 11)

The optional `BatchCoordinator` path enforces strict default work bounds: active vertices exceeding 20% of the fixed staged graph, active rounds exceeding 20, or total sent messages exceeding ten times the staged vertex count. Global counters are evaluated prior to publication, and the kernel emits an iteration signal on the first round that exceeds the policy limit. Incomplete message receipts and unclassified execution failures are treated as errors rather than triggering fallback. Legal late or same-time events are replayed across the complete per-key timeline, while invalid targets preserve their specific rejection codes.

When a classified `FallbackRequired` condition occurs, the coordinator discards the private local session and replays the validated accepted timeline through `FullReplayOracle` outside UDGA. The resulting Oracle snapshot is partitioned directly into recoverable business Rows, while candidate views, semantic and execution traces, and the accepted ledger are prepared for the new revision. To ensure durability, a coordinated commit writes a single checksummed `TEMPORAL_UDGA_COMMIT` envelope before updating the coordinator's in-memory commit reference. Failed trials never consume event IDs or alter committed state. See [API persistence and errors](API.md#persistence-and-errors) and [DESIGN transaction path](DESIGN.md#transaction-path) for persistence and publication details. Diagnostics from rejected attempts remain separate from committed semantic traces and can be inspected via `getLastAttempt()`.

## Week 12 synthetic workload contract

The synthetic generator uses master seed `261450009` and supports exact attempt counts of `1000`, `10000`, and `100000`. Each workload comprises 10% duplicate deliveries and 90% unique events. Among unique events, `ASSERT`, `CORRECT`, and `RETRACT` operations account for 60%, 25%, and 15%, respectively. Valid-time-late events, deliberate conflicting assertions, and permuted-arrival events represent 20%, 10%, and 20% of unique events (these categories may overlap). Because all supported scales are exact multiples of the template block size, no rounding is needed; derived seeds and exact counts are recorded in the workload manifest.

Each independent key follows a 20-event template history: three initial distinct concurrent assertions, nine same-value evidence assertions on the first branch, five corrections along that branch, and three explicit retractions that close all branches. The second and third initial assertions serve as the two deliberate conflict injections. Because subsequent operations also interact with existing conflicts, the conflict-injection count is smaller than the total number of conflict relations. Operation targets are bound before arrival permutation without invoking either executor; because branches share an unchanged valid interval, target IDs do not depend on subsequent interval fragmentation.

Exactly 20% of complete blocks have valid intervals that start before their recorded timestamps, while the remaining blocks start after all of their recorded timestamps. A separate derived seed selects 20% of blocks and cyclically rotates their arrival order without altering any event's `recordedAt` timestamp. This metric counts displaced unique events rather than the fraction arriving below the global recorded-time watermark. Key histories remain internally ordered so that every target exists at every supported batch boundary. Duplicate deliveries immediately follow their originals (including across batch boundaries), while the accepted ledger records each unique event ID exactly once.

Verification queries probe the valid interval start, one nanosecond before it, the exclusive valid end, a system-time boundary, and one nanosecond before that boundary. The verifier expands system-time coordinates across all observed per-key event boundaries. Independent template Gold requires 20 unique events, zero currently active versions, and three open tombstones per completed key. Full snapshot and delta references generated by `FullReplayOracle` are explicitly labeled `ORACLE_REFERENCE` to distinguish them from independent Gold.

## Query predicates

Every query mode requires the version's valid interval to contain `validAt`. Results preserve coexisting conflicts and follow a deterministic version ordering, with `scope` participating in key identity.

| Mode | Additional predicate |
| --- | --- |
| `CURRENT` | `ACTIVE` version with an open system-interval end |
| `HISTORICAL` | All audit versions covering `validAt`, including closed versions and tombstones |
| `AS_OF` | `ACTIVE` version whose half-open system interval contains `systemAt` |

`CURRENT` reflects the latest accepted system knowledge at the requested `validAt`, independent of the wall-clock time. `HISTORICAL` may return multiple audit versions for the same value. The `systemAt` parameter is required for `AS_OF` and must be omitted for other facade and CLI query modes. Exclusive `validTo` and `systemTo` endpoints are never matched. Empty query results are valid and include a no-match explanation in their trace.

## Legacy API compatibility

The legacy raw `MemoryEvent` replay entry points do not resolve normalized targets. Both the incremental and full-replay legacy APIs reject targeted `CORRECT` and `RETRACT` events before consuming event IDs or mutating state. For targeted operations, normalize events with `EventNormalizer` or `TemporalJsonCodec` and use the normalized facade or coordinator entry points. See [TemporalLegacyTargetIntegrationTest.java](../../src/test/java/org/apache/geaflow/ai/temporal/integration/TemporalLegacyTargetIntegrationTest.java) for the corresponding regression tests.

## Week 14 compatibility and stress inputs

The supported candidate strategies are `RULE_ONLY`, `RULE_BM25`, `RULE_MINHASH`, and `RULE_ALL`. The active-ratio ablation evaluates `5%`, `20%`, and `50%` while holding other policy parameters constant. These settings influence candidate work and fallback behavior without altering business temporal truth. Reaching a policy threshold exactly is permitted; fallback triggers only when a metric strictly exceeds its limit. Nonfinite threshold values are rejected as invalid input.

While the template contract above remains unchanged, the `HOT_KEY`, `SAME_KEY_DISORDER`, `DENSE_CANDIDATES`, and sensitive `CANDIDATE_PERSISTENT` / `THRESHOLD_BACKGROUND` stress workloads carry their own manifests and hashes. Template proportions, short-history assumptions, and completed-key template Gold do not apply to these stress workloads. See [BENCHMARK.md](BENCHMARK.md) for the measured coverage across these inputs.

Streaming digests and reference exports preserve canonical ordering and byte-level identity. Normal-path JSON tree copying retains the full audit trail while keeping the legacy `FallbackRequired` serialized string format readable, and shared shuffle buffering preserves exact record bytes and boundaries. These optimizations refine internal execution without relaxing the state, query, or checkpoint contracts; full histories and audit outputs still carry scale-dependent costs.
