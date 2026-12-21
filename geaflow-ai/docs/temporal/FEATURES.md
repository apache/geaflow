# Functional specification and requirement mapping

The package ingests structured memory events and produces a deterministic, auditable bitemporal state. Its functional contract aligns with the core deliverables of OSPP project 261450009, implemented under the package name `org.apache.geaflow.ai.temporal`.

## Functional requirements

| ID | Capability | Implemented behavior and entry point | Validation status and evidence |
| --- | --- | --- | --- |
| F01 | Unified model | Entities, facts, keys, versions, events, and provenance in `model` | FUNCTIONAL: model and graph tests in the [committed-source regression](VERIFICATION.md#committed-source-regression-and-ci) |
| F02 | Time and identity | Nanosecond `Instant`s, half-open intervals, NFC normalization, payload hashes, and canonical ordering | FUNCTIONAL: normalizer, interval, and snapshot tests; contract defined in [SEMANTICS](SEMANTICS.md) |
| F03 | Event integration | Assertions, targeted changes, residual intervals, duplicates, ID-reuse rejection, and late-batch validation | FUNCTIONAL: state, Gold, and late-batch tests plus the four legacy-target regressions; see [verification](VERIFICATION.md) |
| F04 | Temporal queries | Current, Historical, and As-of modes, scope filtering, stable ordering, and `QueryTrace` | FUNCTIONAL: query tests and exact [walkthrough answers](EXAMPLES.md#compare-temporal-views) |
| F05 | Reference and baselines | Independent Oracle, LWW, and single-timestamp methods | FUNCTIONAL: replay and baseline tests; reduced baseline capabilities remain explicit in [BENCHMARK](BENCHMARK.md) |
| F06 | Candidate generation | Mandatory rules, BM25, MinHash/Jaccard, and stable rank fusion | FUNCTIONAL: candidate and index tests; approximate recall limits noted in [DESIGN](DESIGN.md#candidate-generation-and-decisions) |
| F07 | Conflict and provenance | Evidence integration, replacement, tombstones, and coexisting version relations | FUNCTIONAL: manual Gold fixtures, conflict/provenance tests, and [example](EXAMPLES.md) |
| F08 | Real UDGA execution | Event and FactKey vertices, message delivery, recoverable Rows, and Local Mode | FUNCTIONAL: default integration and recovery tests plus packaged continuation; the documentation-only gate does not rerun native recovery |
| F09 | Affected work and fallback | Dependency invalidation, convergence, work counters, external Oracle fallback, and atomic publication | FUNCTIONAL: coordinator, propagation, and threshold tests; scale limits described in [LIMITATIONS](LIMITATIONS.md) |
| F10 | Explanation | Decision traces, target/rule/candidate details, version changes, provenance, and execution diagnostics | FUNCTIONAL: trace, query, and candidate tests; [API result contract](API.md#results-and-explanations) |
| F11 | Graph and interfaces | Checked `MemoryGraph` round trip, facade/coordinator APIs, and CLI | FUNCTIONAL: adapter, API, CLI, and packaged process tests; see [API](API.md) and [EXAMPLES](EXAMPLES.md) |
| F12 | Reproducible data | Pinned Evidence subset and seeded synthetic/stress streams with manifests | GENERATED/TESTED at recorded scopes; Evidence Gold differs from temporal Gold, and data redistribution is not cleared by code licensing |
| F13 | Four methods and two ablations | Benchmark runner, frozen configurations, four candidate strategies, and 5%/20%/50% active thresholds | EXPERIMENTALLY INCOMPLETE: Week 13 completed 22/36 formal cells; Week 14 segments remain separately attributed in [BENCHMARK](BENCHMARK.md#week-14-ablations-and-observed-coverage) |
| F14 | Metrics and raw records | Correctness, conflict F1, latency, affected work, fallback, memory, and CSV recomputation | IMPLEMENTED; evidence covers completed cells only. No inferred N100000/dense completion or pooled cross-artifact result; see [LIMITATIONS](LIMITATIONS.md) |
| F15 | Layered regression | Model/state tests, twelve manual Gold fixtures, fixed-seed differential checks, Local Mode, and API/CLI tests | FUNCTIONAL at the [514-default + 1-packaged committed gate](VERIFICATION.md#committed-source-regression-and-ci); other historical gates retain their source identities |
| F16 | English docs and reproducible report | Functional guides plus design, semantics, API, benchmark, reproduction, and limitations | DOCUMENTATION gate and historical reporting maintain separate identities in [VERIFICATION](VERIFICATION.md); fresh-cache bootstrap and the full performance matrix are not certified by that gate |

Here, `FUNCTIONAL` denotes passing the recorded functional gate rather than certifying every scale, platform, or production readiness. Selected committed test entry points are listed in [VERIFICATION](VERIFICATION.md#test-entry-points), and historical candidate counts do not certify subsequent checkouts. Requirement 17 (`DynamicGraphState`, `RevisableState`, or Paimon integration) is optional and is not implemented as a core adapter. This table records the observed scope and does not imply mentor approval of differences from the proposal.

## Observable acceptance behavior

| Scenario | Required result |
| --- | --- |
| Repeat an accepted event with the same canonical payload | Create no additional business event or version; report `DUPLICATE_NOOP` |
| Reuse an accepted ID with a different payload | Reject the transaction with `REJECT_EVENT_ID_REUSE` |
| Correct or retract part of a target interval | Modify only the intersection, preserve nonempty residual intervals, and retain audit history |
| Assert an overlapping, different value under the same key | Retain both values and record a conflict relation; Current queries may return multiple versions |
| Query what the system knew before a correction | As-of returns the earlier system-time state alongside its original evidence |
| Receive a valid event with an earlier recorded time | Validate the complete proposed timeline and deterministically replay affected keys |
| Exceed a classified coordinator work limit | Discard the private local attempt, execute the independent Oracle, and publish one atomic commit |
| Reject input, lose message receipts, or fail publication | Preserve committed business state and leave unaccepted event IDs available for retry |
| Reload a modified or inconsistent checkpoint | Reject restoration rather than accepting unchecked or partial state |

Manual Gold fixtures, Oracle differential comparisons, and packaged process tests verify complementary aspects of this contract (see [DESIGN.md](DESIGN.md#independent-validation)). A historical passing test count does not automatically certify later working trees.

## Implementation differences from the proposal

This documentation describes the delivered behavior. The following divergences from the original proposal reflect explicit implementation choices or scope boundaries; listing them here does not imply separate mentor approval.

| Proposal description | Current implementation |
| --- | --- |
| Package `org.apache.geaflow.ai.memory.temporal` | Package `org.apache.geaflow.ai.temporal` |
| Epoch milliseconds and `Long.MAX_VALUE` open end | Nanosecond-precision `Instant`; UTC ISO-8601 JSON strings and `null` open ends |
| Resolve a missing raw target when unique | Normalized Java/JSONL input requires an explicit target version ID; no implicit target guessing |
| `eventId` or numbered fragment version IDs | Deterministic `eventId:version:v2:<sha256>` identity; callers must use returned IDs |
| Source priority can select a replacement winner | `Source` carries an ID and name without automatic priority resolution; explicit changes and conflict coexistence determine state |
| Candidate messages trigger conflict recomputation | Candidate messages invalidate explanations; only events addressed to a key can mutate its temporal truth |
| Point state described as a current summary | Recoverable Rows preserve the complete accepted per-key timeline and a canonical digest |
| `List<MemoryEvent>` facade and named query methods | Facade accepts `List<NormalizedMemoryEvent>` and exposes `query(QueryMode,FactKey,Instant,Instant)`; raw events can be normalized beforehand |
| Conceptual graph edge names | Concrete labels are `subject`, `object`, `generates`, `supported_by`, `from_source`, `supersedes`, `conflicts_with`, and `duplicate_of` |
| No runtime implementation changes | A shared shuffle `ShardWriter` buffering fix is included in the later implementation (build shuffle before AI assembly); public state interfaces and an online service were not added |

Refer to [SEMANTICS.md](SEMANTICS.md) for the event contract, [INPUT_SCHEMA.md](INPUT_SCHEMA.md) for wire-format fields, and [API.md](API.md) for exact method signatures and compatibility details.
