/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.geaflow.ai.temporal.udga;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonNull;
import com.google.gson.JsonObject;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.geaflow.ai.temporal.adapter.MemoryGraphAdapter;
import org.apache.geaflow.ai.temporal.api.CandidateResult;
import org.apache.geaflow.ai.temporal.api.QueryMode;
import org.apache.geaflow.ai.temporal.api.QueryResult;
import org.apache.geaflow.ai.temporal.candidate.RetrievalProfile;
import org.apache.geaflow.ai.temporal.candidate.TemporalCandidateService;
import org.apache.geaflow.ai.temporal.codec.TemporalJsonCodec;
import org.apache.geaflow.ai.temporal.model.FactKey;
import org.apache.geaflow.ai.temporal.model.MemoryFactVersion;
import org.apache.geaflow.ai.temporal.oracle.FullReplayOracle;
import org.apache.geaflow.ai.temporal.query.TemporalQueryService;
import org.apache.geaflow.ai.temporal.semantics.CanonicalSnapshot;
import org.apache.geaflow.ai.temporal.semantics.EventNormalizer;
import org.apache.geaflow.ai.temporal.semantics.NormalizedMemoryEvent;
import org.apache.geaflow.ai.temporal.semantics.TemporalErrorCode;
import org.apache.geaflow.ai.temporal.semantics.TemporalValidationException;
import org.apache.geaflow.ai.temporal.trace.DecisionTrace;
import org.apache.geaflow.ai.temporal.trace.QueryTrace;
import org.apache.geaflow.ai.temporal.trace.TraceBuilder;

/** Publishes one complete local or externally replayed commit, optionally to one atomic file. */
public final class BatchCoordinator {

    enum Stage { BEFORE_LOCAL, AFTER_LOCAL, BEFORE_FALLBACK, AFTER_FALLBACK, BEFORE_PUBLISH }

    interface FaultInjector {
        void at(Stage stage) throws Exception;
    }

    interface ReplayFunction {
        CanonicalSnapshot replay(List<NormalizedMemoryEvent> events) throws Exception;
    }

    private static final TemporalJsonCodec CODEC = new TemporalJsonCodec();
    private final Path directory;
    private final FaultInjector faults;
    private final ReplayFunction oracle;
    private Commit committed;
    private JsonObject lastAttempt = new JsonObject();
    private JsonObject lastProfile = new JsonObject();

    public BatchCoordinator(Path directory) {
        this(directory, stage -> { }, events -> new FullReplayOracle().replayToSnapshot(events));
    }

    BatchCoordinator(Path directory, FaultInjector faults, ReplayFunction oracle) {
        this.directory = java.util.Objects.requireNonNull(directory, "directory");
        this.faults = java.util.Objects.requireNonNull(faults, "faults");
        this.oracle = java.util.Objects.requireNonNull(oracle, "oracle");
        committed = new Commit(new TemporalUdgaSession(directory), 0, null, Collections.emptyList());
    }

    public synchronized TemporalBatchResult applyBatch(List<NormalizedMemoryEvent> events) throws Exception {
        return applyBatch(events, null, FallbackPolicy.defaults());
    }

    public synchronized TemporalBatchResult applyBatch(List<NormalizedMemoryEvent> events,
                                                       TemporalPropagation propagation, FallbackPolicy policy)
        throws Exception {
        return commit(events, propagation, policy, null);
    }

    public synchronized TemporalBatchResult applyBatchAndSave(List<NormalizedMemoryEvent> events,
                                                              TemporalPropagation propagation,
                                                              FallbackPolicy policy, Path checkpoint)
        throws Exception {
        return commit(events, propagation, policy, java.util.Objects.requireNonNull(checkpoint, "checkpoint"));
    }

    private TemporalBatchResult commit(List<NormalizedMemoryEvent> events, TemporalPropagation propagation,
                                       FallbackPolicy policy, Path checkpoint) throws Exception {
        final long started = System.nanoTime();
        TemporalExecutionProfile profile = new TemporalExecutionProfile();
        lastProfile = profile.json();
        final JsonObject timings = new JsonObject();
        JsonObject attempt = new JsonObject();
        attempt.addProperty("revision", committed.revision);
        attempt.addProperty("published", false);
        attempt.addProperty("method", "UDGA_LOCAL");
        FallbackRequired fallback = null;
        try {
            if (events == null || events.stream().anyMatch(java.util.Objects::isNull) || policy == null) {
                throw new TemporalValidationException(TemporalErrorCode.REJECT_INPUT,
                    "events and fallback policy are required");
            }
            JsonArray submitted = new JsonArray();
            events.forEach(event -> submitted.add(new com.google.gson.JsonPrimitive(event.getEventId())));
            attempt.add("submittedEventIds", submitted);
            attempt.addProperty("submittedCount", events.size());
            List<NormalizedMemoryEvent> ordered = new ArrayList<>(events);
            ordered.sort(Comparator.comparing(NormalizedMemoryEvent::getRecordedAt)
                .thenComparing(NormalizedMemoryEvent::getEventId));
            TemporalUdgaSession staged = TemporalUdgaSession.restore(directory, committed.session.checkpoint());
            profile.lap("restoreWallNanos");
            CanonicalSnapshot result;
            JsonObject statistics;
            faults.at(Stage.BEFORE_LOCAL);
            final long localStarted = System.nanoTime();
            try {
                result = staged.applyBatch(ordered, propagation, policy);
                if (Boolean.getBoolean("temporal.benchmark.profile")) {
                    lastProfile.add("session", staged.getLastProfile());
                }
                timings.addProperty("localAttemptNanos", System.nanoTime() - localStarted);
                statistics = staged.getLastExecution().toJson();
                attempt.add("statistics", statistics);
                faults.at(Stage.AFTER_LOCAL);
            } catch (FallbackRequired required) {
                fallback = required;
                if (Boolean.getBoolean("temporal.benchmark.profile")) {
                    lastProfile.add("session", staged.getLastProfile());
                }
                timings.addProperty("localAttemptNanos", System.nanoTime() - localStarted);
                statistics = staged.getLastExecution().toJson();
                attempt.add("statistics", statistics);
                attempt.add("fallback", required.toJson());
                faults.at(Stage.AFTER_LOCAL);
                attempt.addProperty("method", "FULL_REPLAY_ORACLE");
                faults.at(Stage.BEFORE_FALLBACK);
                final long replayStarted = System.nanoTime();
                result = java.util.Objects.requireNonNull(oracle.replay(required.getTimeline()), "Oracle result");
                timings.addProperty("fallbackReplayNanos", System.nanoTime() - replayStarted);
                if (!result.getEvents().equals(required.getTimeline())) {
                    throw new IOException("Oracle returned a different accepted event ledger");
                }
                MemoryGraphAdapter adapter = new MemoryGraphAdapter();
                result = adapter.fromGraph(adapter.toGraph(result));
                staged = TemporalUdgaSession.fromSnapshot(directory, result, staged.getLastExecution());
                TemporalPropagationPlan published = TemporalPropagationPlan.build(committed.session.getSnapshot(),
                    result, Collections.emptyList(), required.getPropagation());
                statistics.add("candidateViews", published.getViews());
                statistics.add("fallbackCandidateQueryEvaluations", published.describe().get("candidateQueryEvaluations"));
                faults.at(Stage.AFTER_FALLBACK);
            }
            statistics.addProperty("published", true);
            profile.lap("localAndFallbackWallNanos");
            statistics.add("policy", policy.toJson());
            statistics.addProperty("decisionAt", "POST_LOCAL_PRE_PUBLICATION");
            String method = fallback == null ? "UDGA_LOCAL" : "FULL_REPLAY_ORACLE";
            String status = fallback == null ? "NOT_REQUIRED" : "COMPLETED";
            int revision = Math.addExact(committed.revision, 1);
            final long tracesStarted = System.nanoTime();
            Map<String, JsonObject> semantics = TraceBuilder.replay(result.getEvents());
            List<DecisionTrace> canonicalTraces = new ArrayList<>();
            for (NormalizedMemoryEvent event : result.getEvents()) {
                canonicalTraces.add(decision(event, semantics.get(event.getEventId()),
                    "commit-" + revision + "-" + event.getEventId(), revision, "REPLAY", "ACCEPTED", method, status));
            }
            Set<String> previous = new HashSet<>();
            committed.session.getSnapshot().getEvents().forEach(event -> previous.add(event.getEventId()));
            int accepted = 0;
            List<DecisionTrace> inputs = new ArrayList<>();
            for (NormalizedMemoryEvent event : ordered) {
                boolean changed = previous.add(event.getEventId());
                accepted += changed ? 1 : 0;
                inputs.add(decision(event, changed ? semantics.get(event.getEventId()) : null,
                    "commit-" + revision + "-input-" + (inputs.size() + 1), revision, "INPUT",
                    changed ? "ACCEPTED" : "DUPLICATE_NOOP", method, status));
            }
            timings.addProperty("semanticTraceNanos", System.nanoTime() - tracesStarted);
            profile.lap("traceWallNanos");
            timings.addProperty("prePublicationNanos", System.nanoTime() - started);
            JsonObject report = new JsonObject();
            report.addProperty("schemaVersion", NormalizedMemoryEvent.SCHEMA_VERSION);
            report.addProperty("revision", revision);
            report.addProperty("method", method);
            report.addProperty("fallbackStatus", status);
            report.add("fallback", fallback == null ? JsonNull.INSTANCE : attempt.get("fallback"));
            report.addProperty("submittedCount", ordered.size());
            report.addProperty("acceptedCount", accepted);
            report.addProperty("duplicateCount", ordered.size() - accepted);
            report.addProperty("stateEventCount", result.getEvents().size());
            report.addProperty("versionCount", result.getState().getVersions().size());
            report.addProperty("relationCount", result.getState().getRelations().size());
            report.addProperty("fallbackReplayEventCount", fallback == null ? 0 : result.getEvents().size());
            report.add("timingsNanos", timings);
            report.add("statistics", statistics);
            TemporalBatchResult batch = new TemporalBatchResult(result, report, inputs);
            Commit next = new Commit(staged, revision, batch, canonicalTraces);
            JsonObject successful = batch.toJson();
            successful.addProperty("status", "COMMITTED");
            successful.addProperty("published", true);
            faults.at(Stage.BEFORE_PUBLISH);
            if (checkpoint != null) {
                TemporalUdgaSession.writeAtomic(checkpoint, encode(next));
            }
            committed = next;
            lastAttempt = successful;
            profile.lap("publicationWallNanos");
            return batch;
        } catch (Exception failure) {
            attempt.addProperty("status", failure instanceof TemporalValidationException ? "REJECTED" : "FAILED");
            attempt.addProperty("code", failure instanceof TemporalValidationException
                ? ((TemporalValidationException) failure).getCode().name() : "REJECT_EXECUTION");
            attempt.addProperty("message", failure.getMessage());
            attempt.addProperty("fallbackStatus", fallback == null ? "NOT_REQUIRED" : "FAILED");
            if (attempt.has("statistics")) {
                attempt.getAsJsonObject("statistics").addProperty("published", false);
            }
            lastAttempt = CODEC.copyObject(attempt);
            if (failure instanceof TemporalValidationException || failure instanceof IOException) {
                throw failure;
            }
            throw new IOException("UDGA batch execution failed: " + failure.getMessage(), failure);
        }
    }

    private static DecisionTrace decision(NormalizedMemoryEvent event, JsonObject semantic, String id,
                                            int revision, String type, String code, String method, String fallback) {
        JsonObject value = TraceBuilder.decision(event, semantic, id, revision, type, code, code, null).toJson();
        value.addProperty("executionMethod", method);
        value.addProperty("fallbackStatus", fallback);
        return new DecisionTrace(value);
    }

    public synchronized CanonicalSnapshot getSnapshot() {
        return committed.session.getSnapshot();
    }

    public synchronized int getRevision() {
        return committed.revision;
    }

    public synchronized JsonObject getLastAttempt() {
        return CODEC.copyObject(lastAttempt);
    }

    public synchronized JsonObject getLastProfile() {
        return CODEC.parseObject(lastProfile.toString());
    }

    public synchronized JsonObject getCommittedExecution() {
        return committed.result == null ? committed.session.getLastExecution().toJson()
            : committed.result.toJson().getAsJsonObject("statistics");
    }

    public synchronized List<DecisionTrace> getDecisionTraces() {
        return committed.semantics;
    }

    public synchronized QueryResult query(QueryMode mode, FactKey key, Instant validAt, Instant systemAt) {
        validateQuery(mode, key, validAt, systemAt);
        key = EventNormalizer.normalizeFactKey(key);
        List<MemoryFactVersion> versions = matches(mode, key, validAt, systemAt);
        QueryTrace trace = TraceBuilder.query("udga-query-" + committed.revision + "-" + (committed.queries.size() + 1),
            committed.revision, mode, key, validAt, systemAt, versions, getSnapshot().getState());
        committed.queries.add(trace);
        return new QueryResult(versions, trace);
    }

    private List<MemoryFactVersion> matches(QueryMode mode, FactKey key, Instant validAt, Instant systemAt) {
        TemporalQueryService service = new TemporalQueryService();
        return mode == QueryMode.CURRENT ? service.current(getSnapshot().getState(), key, validAt)
            : mode == QueryMode.HISTORICAL ? service.historical(getSnapshot().getState(), key, validAt)
            : service.asOf(getSnapshot().getState(), key, validAt, systemAt);
    }

    public synchronized CandidateResult candidates(QueryMode mode, FactKey key, String text, Instant validAt,
                                                    Instant systemAt, int topK, RetrievalProfile profile)
        throws IOException {
        validateQuery(mode, key, validAt, systemAt);
        if (text == null || topK <= 0 || profile == null) {
            throw new TemporalValidationException(TemporalErrorCode.REJECT_INPUT, "Invalid candidate options");
        }
        FactKey normalized = EventNormalizer.normalizeFactKey(key);
        TemporalCandidateService service = new TemporalCandidateService(profile);
        return new CandidateResult(mode, normalized, text, validAt, systemAt, topK,
            service.facts(getSnapshot(), mode, normalized, validAt, systemAt, text, topK),
            service.evidence(getSnapshot(), mode, normalized, validAt, systemAt, text, topK),
            getSnapshot().getGeneratingEventIds(), profile);
    }

    private static void validateQuery(QueryMode mode, FactKey key, Instant validAt, Instant systemAt) {
        if (mode == null || key == null || validAt == null || (mode == QueryMode.AS_OF) != (systemAt != null)) {
            throw new TemporalValidationException(TemporalErrorCode.REJECT_INPUT, "Invalid temporal query coordinates");
        }
    }

    public synchronized JsonObject trace(String id) {
        JsonObject result = new JsonObject();
        result.addProperty("schemaVersion", NormalizedMemoryEvent.SCHEMA_VERSION);
        result.addProperty("revision", committed.revision);
        JsonArray decisions = new JsonArray();
        List<DecisionTrace> available = new ArrayList<>(committed.semantics);
        if (committed.result != null) {
            available.addAll(committed.result.getDecisionTraces());
        }
        available.stream().filter(trace -> id == null || id.equals(trace.getId()) || id.equals(trace.getEventId()))
            .forEach(trace -> decisions.add(trace.toJson()));
        result.add("decisionTraces", decisions);
        JsonArray queries = new JsonArray();
        committed.queries.stream().filter(trace -> id == null || id.equals(trace.getId()))
            .forEach(trace -> queries.add(trace.toJson()));
        result.add("queryTraces", queries);
        result.add("execution", getCommittedExecution());
        return result;
    }

    public synchronized String checkpoint() {
        return encode(committed);
    }

    private static String encode(Commit commit) {
        JsonObject value = new JsonObject();
        value.addProperty("schemaVersion", 1);
        value.addProperty("kind", "TEMPORAL_UDGA_COMMIT");
        value.addProperty("revision", commit.revision);
        value.add("session", CODEC.parseObject(commit.session.checkpoint()));
        value.add("result", commit.result == null ? JsonNull.INSTANCE : commit.result.toJson());
        JsonArray semantics = new JsonArray();
        commit.semantics.forEach(trace -> semantics.add(trace.toJson()));
        value.add("semanticTraces", semantics);
        JsonArray queries = new JsonArray();
        commit.queries.forEach(trace -> queries.add(trace.toJson()));
        value.add("queryTraces", queries);
        value.addProperty("digest", CODEC.digestJson(value));
        return value.toString();
    }

    public synchronized void save(Path path) throws IOException {
        TemporalUdgaSession.writeAtomic(path, checkpoint());
    }

    public static BatchCoordinator load(Path directory, Path checkpoint) throws IOException {
        return restore(directory, new String(Files.readAllBytes(checkpoint), StandardCharsets.UTF_8));
    }

    public static BatchCoordinator restore(Path directory, String checkpoint) {
        try {
            return restoreVerified(directory, checkpoint);
        } catch (IllegalArgumentException failure) {
            throw failure;
        } catch (RuntimeException failure) {
            throw new IllegalArgumentException("Malformed UDGA commit checkpoint", failure);
        }
    }

    private static BatchCoordinator restoreVerified(Path directory, String checkpoint) {
        JsonObject value = CODEC.parseObject(checkpoint);
        JsonObject content = CODEC.parseObject(checkpoint);
        JsonElement checksum = content.remove("digest");
        if (checksum == null || !checksum.getAsString().equals(CODEC.digestJson(content))
            || value.get("schemaVersion").getAsBigDecimal().intValueExact() != 1
            || !"TEMPORAL_UDGA_COMMIT".equals(value.get("kind").getAsString())) {
            throw new IllegalArgumentException("Invalid UDGA commit checkpoint");
        }
        final BatchCoordinator coordinator = new BatchCoordinator(directory);
        TemporalUdgaSession session = TemporalUdgaSession.restore(directory, value.get("session").toString());
        int revision = value.get("revision").getAsBigDecimal().intValueExact();
        if (revision < 0 || (revision == 0) != value.get("result").isJsonNull()) {
            throw new IllegalArgumentException("Invalid commit revision");
        }
        List<DecisionTrace> semantics = new ArrayList<>();
        value.getAsJsonArray("semanticTraces").forEach(trace -> semantics.add(new DecisionTrace(trace.getAsJsonObject())));
        TemporalBatchResult result = null;
        if (revision > 0) {
            JsonObject report = value.getAsJsonObject("result");
            List<DecisionTrace> inputs = new ArrayList<>();
            report.getAsJsonArray("decisionTraces").forEach(trace -> inputs.add(new DecisionTrace(trace.getAsJsonObject())));
            result = new TemporalBatchResult(session.getSnapshot(), report, inputs);
            String method = result.getMethod();
            String fallback = result.getFallbackStatus();
            if (result.getRevision() != revision || !("UDGA_LOCAL".equals(method) && "NOT_REQUIRED".equals(fallback)
                || "FULL_REPLAY_ORACLE".equals(method) && "COMPLETED".equals(fallback))
                || !report.getAsJsonObject("statistics").get("published").getAsBoolean()) {
                throw new IllegalArgumentException("Invalid committed execution metadata");
            }
            Map<String, JsonObject> replay = TraceBuilder.replay(session.getSnapshot().getEvents());
            List<DecisionTrace> expected = new ArrayList<>();
            for (NormalizedMemoryEvent event : session.getSnapshot().getEvents()) {
                expected.add(decision(event, replay.get(event.getEventId()), "commit-" + revision + "-" + event.getEventId(),
                    revision, "REPLAY", "ACCEPTED", method, fallback));
            }
            if (!traces(expected).equals(traces(semantics))) {
                throw new IllegalArgumentException("Committed semantic traces do not reproduce");
            }
            JsonObject stats = report.getAsJsonObject("statistics");
            TemporalPropagation options = new TemporalPropagation(RetrievalProfile.valueOf(stats.get("profile").getAsString()),
                Instant.parse(stats.get("validAt").getAsString()), Instant.parse(stats.get("systemAt").getAsString()),
                stats.get("topK").getAsInt(), stats.get("maxIterations").getAsInt());
            try {
                if (!TemporalPropagationPlan.build(session.getSnapshot(), session.getSnapshot(), Collections.emptyList(),
                    options).getViews().equals(stats.get("candidateViews"))) {
                    throw new IllegalArgumentException("Committed candidate views do not reproduce");
                }
            } catch (IOException failure) {
                throw new IllegalArgumentException("Cannot restore candidate views", failure);
            }
        } else if (!session.getSnapshot().getEvents().isEmpty() || !semantics.isEmpty()) {
            throw new IllegalArgumentException("Initial commit must be empty");
        }
        coordinator.committed = new Commit(session, revision, result, semantics);
        for (JsonElement element : value.getAsJsonArray("queryTraces")) {
            JsonObject query = element.getAsJsonObject();
            QueryMode mode = QueryMode.valueOf(query.get("mode").getAsString());
            FactKey key = FactKeyState.key(query.getAsJsonObject("factKey"));
            Instant validAt = Instant.parse(query.get("validAt").getAsString());
            Instant systemAt = query.get("systemAt").isJsonNull() ? null : Instant.parse(query.get("systemAt").getAsString());
            QueryResult reproduced = coordinator.query(mode, key, validAt, systemAt);
            if (!reproduced.getTrace().toJson().equals(query)) {
                throw new IllegalArgumentException("Committed query trace does not reproduce");
            }
        }
        if (!CODEC.parseObject(coordinator.checkpoint()).equals(value)) {
            throw new IllegalArgumentException("Noncanonical UDGA commit checkpoint");
        }
        return coordinator;
    }

    private static JsonArray traces(List<DecisionTrace> traces) {
        JsonArray values = new JsonArray();
        traces.forEach(trace -> values.add(trace.toJson()));
        return values;
    }

    private static final class Commit {
        private final TemporalUdgaSession session;
        private final int revision;
        private final TemporalBatchResult result;
        private final List<DecisionTrace> semantics;
        private final List<QueryTrace> queries = new ArrayList<>();

        private Commit(TemporalUdgaSession session, int revision, TemporalBatchResult result, List<DecisionTrace> semantics) {
            this.session = session;
            this.revision = revision;
            this.result = result;
            this.semantics = Collections.unmodifiableList(new ArrayList<>(semantics));
        }
    }
}
