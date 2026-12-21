# Temporal memory design

`BatchCoordinator` serves as the experimental production mutation entry point for coordinated UDGA execution. It validates an entire proposed transaction, executes a real GeaFlow Local Mode job, evaluates classified work limits, and publishes a single atomic commit. `FullReplayOracle` implements state transitions independently and also provides classified fallback outside UDGA. The lower-level `TemporalUdgaSession` remains available for direct Local Mode execution, while `TemporalMemoryFacade` offers a separate non-UDGA Java facade.

## Component responsibilities

All package names below are relative to `org.apache.geaflow.ai.temporal`.

| Package | Responsibility |
| --- | --- |
| `model` | Immutable entities, facts, values, versions, intervals, provenance, and relations |
| `semantics`, `codec` | Normalization, identity ledger, canonical snapshots, comparisons, and strict schema-v2 JSON encoding |
| `oracle`, `baseline` | Independent full replay and deliberately simplified baseline comparison methods |
| `integration` | Per-key temporal transitions, deterministic conflict resolution, and aggregate integration |
| `candidate` | Visibility filtering, mandatory candidates, BM25, MinHash, and stable rank fusion |
| `adapter` | `MemoryGraph` projection and validated reverse reconstruction |
| `query`, `trace`, `api` | Temporal views, explanations, and the staged Java facade |
| `udga` | Business execution graph, recoverable Rows, message propagation, Local Mode, and coordinated commits |
| `cli`, `benchmark` | File-based interfaces, reproducible inputs, and separately configured evaluation runners |

Although the Oracle and incremental integrator share data models, normalization logic, version identity rules, and output contracts, their state-transition implementations remain independent so differential testing can detect algorithmic discrepancies. The Java facade stages state updates alongside graph and explanation outputs, without invoking UDGA simply because it returns a graph-backed snapshot.

## Two graph representations

`MemoryGraphAdapter.toGraph(snapshot)` projects the complete audit snapshot into a `MemoryGraph`, while `fromGraph(graph)` validates and reconstructs the snapshot. The projection uses five vertex labels: `entity`, `fact_version`, `memory_event`, `evidence`, and `source`.

| Concrete edge label | Direction | Purpose |
| --- | --- | --- |
| `subject` | `fact_version` to `entity` | Fact subject |
| `object` | `fact_version` to `entity` | Relationship object; literal values remain in version properties |
| `generates` | `memory_event` to `fact_version` | Generating event |
| `supported_by` | `fact_version` to `evidence` | Version provenance |
| `from_source` | `evidence` to `source` | Evidence origin |
| `supersedes` | `fact_version` to `fact_version` | Replacement history |
| `conflicts_with` | `fact_version` to `fact_version` | Canonical conflict relation |
| `duplicate_of` | `fact_version` to `fact_version` | Same-value integration history |

These lowercase identifiers are the exact case-sensitive adapter labels, replacing the conceptual uppercase names from the original proposal. Reverse conversion validates schema versions, references, version-to-event consistency, and relation endpoints, while projection preserves occurrence details whenever logical provenance or relations share graph endpoints.

The UDGA execution graph is distinct from the audit graph. `FactKey` state vertices use `fact:` followed by URL-safe Base64 key JSON, and event vertices use `event:` followed by the encoded event ID. `APPLIES_TO` edges deliver events to their target keys, while `CANDIDATE` edges propagate explanation invalidations. Runtime vertices carry `payload`, `seed`, and `control` properties dedicated to execution rather than replacing the five-label audit projection.

## Candidate generation and decisions

Temporal retrieval filters by the requested query mode, scope, and visible versions before constructing its retrieval corpus, collecting evidence exclusively from those visible versions. This prevents both future evidence leakage and future corpus shifts from distorting historical BM25 statistics. Mandatory same-key candidates are always retained in full, even when their count exceeds TopK.

| Strategy | Channels |
| --- | --- |
| `RULE_ONLY` | Mandatory rules |
| `RULE_BM25` | Rules and BM25 |
| `RULE_MINHASH` | Rules and MinHash/Jaccard |
| `RULE_ALL` | Rules, BM25, and MinHash/Jaccard |

BM25 runs on Lucene 8.11.2 with `k1=1.2`, `b=0.75`, and equal weights across subject, predicate, object, and evidence fields. The `BASELINE` profile uses `StandardAnalyzer`, whereas the four `RULE_*` strategies use `EnglishAnalyzer`; keep these analyzer profiles distinct when comparing historical results.

MinHash uses three-word shingles, 128 hash functions, 32 bands of four rows, seed `0x6a09e667f3bcc909`, and an exact Jaccard threshold of `>= 0.5` following LSH recall. Texts that are empty or contain fewer than three tokens produce no shingles. Because LSH is approximate and performs no full-corpus rescue scan, it may miss borderline matches; however, this approximation never drops mandatory semantic candidates.

Rank fusion deduplicates candidates by stable ID while preserving per-channel scores and ranks. Candidate strategies combine rankings via reciprocal rank fusion (`sum(1/(60+channelRank))`), placing mandatory candidates first and breaking ties by stable ID. TopK caps only optional candidates. Downstream, the deterministic resolver applies explicit target semantics for targeted operations, merges equal overlapping values, and retains distinct overlapping values as coexisting conflicts. Neither ranking scores nor `Source` names determine temporal truth.

## Transaction path

1. Restore the accepted event ledger and committed Rows. Validate event-ID reuse, global references, and the complete proposed timeline before launching workers. This preflight check uses the Java incremental integrator and is included in the current end-to-end execution cost.
2. Plan candidates at a fixed valid/system time slice. Stage `FactKey` seeds, Event vertices, `APPLIES_TO` edges, and the union of old and new `CANDIDATE` dependencies. Because BM25 corpus statistics can shift globally, candidate views are rebuilt conservatively.
3. `TemporalLocalRunner` executes [temporal_business.sql](../../src/main/resources/temporal/temporal_business.sql). Events deliver business updates to their corresponding keys, while candidate neighbors receive stable explanation-invalidation tokens that never alter the recipient's business timeline.
4. Verify complete reconciliation of sent and received messages, propagation convergence, candidate acknowledgements, unique key outputs, and a valid graph round trip. Both the business Rows and the reconstructed canonical snapshot must match the preflight validation state.
5. If a classified `FallbackRequired` signal occurs, discard the private local session and run the independent Oracle over the accepted timeline outside UDGA. Unclassified failures, incomplete message receipts, and rejected inputs remain hard errors rather than triggering fallback.
6. Assemble the ledger, Rows, candidate views, semantic and execution traces, and batch result for the new revision. `applyBatchAndSave` writes the checksummed commit envelope to disk before updating the in-memory commit reference. Any failed attempt leaves the prior committed state intact and keeps new event IDs available for retry.

Because the underlying GeaFlow runtime relies on process-wide managers, Local Mode jobs execute serially. Each finite attempt runs in an isolated native directory seeded solely with committed Rows. Scoped runtime, Hadoop, and RPC resource cleanup is handled inside the update API, leaving unrelated preexisting resources untouched.

## State, queries and recovery

A canonical snapshot encapsulates accepted events, temporal versions, evidence, sources, version relations, and generation mappings, with `MemoryGraphAdapter` providing graph projection and verified round-trip reconstruction. Query explanations are built by the chosen API and contribute to its measured latency. [SEMANTICS.md](SEMANTICS.md) specifies the exact query predicates and persistence schema.

While six-field canonical `FactKey` Rows store the complete per-key history, runtime Rows append a derived seventh field to track seen invalidation tokens during the active attempt (resetting between attempts). Native RocksDB window archiving/recovery and JSON session/coordinator checkpoint recovery exercise separate code paths, both of which are covered by integration tests.

The Week 14 optimizations preserve canonical byte representations and full audit content while streaming digests and reference exports and avoiding repeated large JSON string allocations along normal checkpoint and fallback paths. `FallbackRequired` maintains backward compatibility with its legacy serialized string field, and shared `ShardWriter` bulk writes enforce buffering at record boundaries. When reproducing builds, compile the updated shuffle module before assembling `geaflow-ai` so that a stale cached shuffle JAR is not packaged.

## Propagation, convergence and counters

Candidate planning compares previous and updated candidate views at identical As-of coordinates. Because global BM25 corpus statistics can alter rankings for otherwise untouched keys, the current planner conservatively rebuilds all candidate views. Taking the union of old and new dependencies ensures that both newly linked and newly unlinked neighbors are notified, whereas the published view retains only the new dependencies.

A modified business digest emits a `STATE_CHANGED` token, while a modified candidate view emits a `VIEW_CHANGED` token. Each token is uniquely identified by `(origin,reason,digest)`. Every vertex tracks the tokens it has already seen and forwards each distinct token at most once, even across cycles. Because digests are computed over canonical content rather than recursively hashing neighbor digests, the finite set of tokens and edges is guaranteed to drain once all pending messages are delivered. Only events addressed directly to a `FactKey` can mutate its business timeline.

| Statistic | Counting boundary |
| --- | --- |
| `graphVertices` | Fixed staged `FactKey` vertices plus newly accepted event vertices |
| `activeVertices`, `activeVertexRatio` | Distinct event and key vertices performing seed, view-change, or message work; the ratio divides this count by total staged vertices |
| `activeFactKeyRatio` | Active `FactKey` vertices divided by total staged `FactKey` vertices |
| `activeEdges` | Distinct directed edges that actually carried messages |
| `sentMessages`, `receivedMessages` | Total message occurrences reconciled by route, payload, and arrival round |
| `iterations` | Maximum active processing round (not an event count) |
| `candidateQueryEvaluations` | Candidate-planning evaluations performed outside UDGA propagation |

The coordinator's fallback policy evaluates `activeVertexRatio` rather than `activeFactKeyRatio`. The policy iteration limit (default `20`) and the runtime propagation cap (default `64`) serve distinct roles: strictly exceeding a configured policy bound requests fallback, whereas incomplete message receipts or unclassified errors abort publication. A classified range or propagation-limit signal also requests fallback. Note that runtime startup, Java preflight, candidate planning, validation, explanation building, and resource cleanup incur overhead even when few business keys change.

## Independent validation

| Gate | Actual path and reference |
| --- | --- |
| Hand-authored Gold | Twelve fixtures execute real coordinator transactions: accepted prefixes match the Oracle, rejected transactions leave state unchanged, and final versions, relations, and queries match independently authored Gold |
| Random model | Four fixed seeds across multiple batch sizes and legal arrival permutations compare incremental full snapshots against independent Oracle replay; failures record the exact seed, route, batch, and prefix |
| Audited dynamic windows | Real persisted Rows emit all-key window-state digests alongside touched-key full snapshots and deltas; read-only audit pulses are verified independently of business messages |
| Packaged processes | Fresh child JVMs run against the assembled production JAR to save and restore sessions and coordinator commits, compare full snapshots and queries, and verify that CLI errors do not publish state |

The audited-window verifier is a correctness harness rather than a coordinator throughput benchmark, as its all-key probes and three audit rounds introduce extra verification work. References generated by the Oracle are labeled `ORACLE_REFERENCE` and do not replace hand-authored Gold. Likewise, candidate/Evidence retrieval Gold and temporal fact-conflict Gold use separate labels and evaluation metrics.

## Resource and claim boundaries

The current execution kernel still restores and replays complete key histories, performs full Java preflight checks, rebuilds candidate views conservatively, and launches finite Local Mode jobs. Passing recovery tests or bounded regressions does not establish scalable memory bounds or an incremental speedup, and formal benchmarks reflect these full operational costs. Review [BENCHMARK.md](BENCHMARK.md), [LIMITATIONS.md](LIMITATIONS.md), and the versioned evidence index before interpreting performance numbers.
