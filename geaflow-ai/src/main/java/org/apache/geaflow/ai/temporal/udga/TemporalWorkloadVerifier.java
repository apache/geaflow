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
import com.google.gson.JsonObject;
import com.google.gson.JsonPrimitive;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import org.apache.geaflow.ai.temporal.codec.TemporalJsonCodec;
import org.apache.geaflow.ai.temporal.model.FactKey;
import org.apache.geaflow.ai.temporal.model.MemoryFactVersion;
import org.apache.geaflow.ai.temporal.model.MemoryFactVersionStatus;
import org.apache.geaflow.ai.temporal.model.VersionRelation;
import org.apache.geaflow.ai.temporal.oracle.FullReplayOracle;
import org.apache.geaflow.ai.temporal.query.TemporalQueryService;
import org.apache.geaflow.ai.temporal.semantics.CanonicalSnapshot;
import org.apache.geaflow.ai.temporal.semantics.DiffReport;
import org.apache.geaflow.ai.temporal.semantics.NormalizedMemoryEvent;
import org.apache.geaflow.ai.temporal.semantics.SnapshotComparator;
import org.apache.geaflow.ai.temporal.semantics.TemporalState;

/** Audits real dynamic windows against independent per-key Oracle prefixes and query predicates. */
public final class TemporalWorkloadVerifier {

    private static final TemporalJsonCodec CODEC = new TemporalJsonCodec();

    private TemporalWorkloadVerifier() {
    }

    public static JsonObject run(org.apache.geaflow.ai.temporal.benchmark.SyntheticEventGenerator.Workload workload,
                                  int batchSize, Path output) throws Exception {
        Files.createDirectories(output);
        try (java.util.stream.Stream<Path> paths = Files.list(output)) {
            if (paths.findAny().isPresent()) {
                throw new IllegalArgumentException("Workload output must be empty");
            }
        }
        Files.write(output.resolve("input-manifest.json"), (workload.getManifest() + "\n").getBytes(StandardCharsets.UTF_8));
        return run(workload.getEvents(), batchSize, output);
    }

    public static JsonObject run(List<NormalizedMemoryEvent> events, int batchSize, Path output) throws Exception {
        if (events.isEmpty() || batchSize <= 0 || Files.exists(output.resolve("local"))) {
            throw new IllegalArgumentException("Nonempty events and positive batch size required");
        }
        Map<FactKey, FactKeyState> states = new TreeMap<>();
        events.forEach(event -> states.put(event.getFactKey(), FactKeyState.empty(event.getFactKey())));
        List<String> rows = TemporalLocalRunner.runAudited(output.resolve("local"), states, events, batchSize);
        return verifyOutput(events, batchSize, rows, output);
    }

    public static JsonObject verifyOutput(List<NormalizedMemoryEvent> events, int batchSize,
                                          List<String> rows, Path output) throws Exception {
        if (events.isEmpty() || batchSize <= 0 || Files.exists(output.resolve("success.json"))) {
            throw new IllegalArgumentException("Require nonempty input, positive batch size and a fresh result");
        }
        Files.createDirectories(output);
        final Map<Integer, Map<FactKey, JsonObject>> windows = new TreeMap<>();
        final Map<Integer, Map<FactKey, String>> windowStates = new TreeMap<>();
        final Map<FactKey, String> expectedDigests = new TreeMap<>();
        final CanonicalSnapshot empty = new FullReplayOracle().replayToSnapshot(Collections.emptyList());
        events.forEach(event -> expectedDigests.put(event.getFactKey(), FactKeyState.digest(
            CODEC.factKeyToJson(event.getFactKey()).toString() + CODEC.snapshotToJson(empty))));
        final Map<String, String> finalRows = new TreeMap<>();
        final List<String> audits = new ArrayList<>();
        final List<String> stateAudits = new ArrayList<>();
        final List<String> csv = new ArrayList<>();
        csv.add("batch,endExclusive,touchedKeys,uniqueEvents,snapshotChecks,queryChecks,semanticChecks");
        final Map<FactKey, List<NormalizedMemoryEvent>> history = new TreeMap<>();
        final Map<FactKey, CanonicalSnapshot> actual = new TreeMap<>();
        int batch = 1;
        int end = Math.min(batchSize, events.size());
        String field = "auditRows";
        boolean comparing = false;
        JsonObject context = new JsonObject();
        try {
            for (String row : rows) {
                String[] parts = row.split(",", -1);
                if (parts.length != 3) {
                    throw new IllegalStateException("Malformed Local Mode output");
                }
                if ("RESULT".equals(parts[2])) {
                    finalRows.put(parts[0], parts[1]);
                } else if ("WINDOW_STATE".equals(parts[2])) {
                    JsonObject state = CODEC.parseObject(TemporalGraphSchema.decode(parts[1]));
                    FactKey key = FactKeyState.key(state.getAsJsonObject("key"));
                    int number = state.get("batch").getAsInt();
                    if (number < 1 || number > (events.size() + batchSize - 1) / batchSize
                        || !TemporalGraphSchema.factId(key).equals(parts[0])
                        || windowStates.computeIfAbsent(number, ignored -> new TreeMap<>()).put(
                            key, state.get("digest").getAsString()) != null) {
                        throw new IllegalStateException("Duplicate, foreign or invalid complete-window state");
                    }
                    stateAudits.add(state.toString());
                } else if ("WINDOW_RESULT".equals(parts[2])) {
                    JsonObject audit = CODEC.parseObject(TemporalGraphSchema.decode(parts[1]));
                    FactKey key = FactKeyState.decode(audit.get("row").getAsString()).getKey();
                    int number = audit.get("batch").getAsInt();
                    if (number < 1 || number > (events.size() + batchSize - 1) / batchSize
                        || !TemporalGraphSchema.factId(key).equals(parts[0])
                        || windows.computeIfAbsent(number, ignored -> new TreeMap<>()).put(key, audit) != null) {
                        throw new IllegalStateException("Duplicate, foreign or invalid window audit");
                    }
                    audits.add(audit.toString());
                }
            }
            Files.write(output.resolve("window-traces.jsonl"), audits, StandardCharsets.UTF_8);
            Files.write(output.resolve("window-states.jsonl"), stateAudits, StandardCharsets.UTF_8);
            comparing = true;
            final Map<String, NormalizedMemoryEvent> ledger = new HashMap<>();
            for (int start = 0; start < events.size(); start = end, batch++) {
                end = Math.min(start + batchSize, events.size());
                Set<FactKey> touched = new TreeSet<>();
                for (NormalizedMemoryEvent event : events.subList(start, end)) {
                    touched.add(event.getFactKey());
                    NormalizedMemoryEvent prior = ledger.putIfAbsent(event.getEventId(), event);
                    if (prior != null && !prior.equals(event)) {
                        throw new IllegalStateException("Changed duplicate payload");
                    }
                    if (prior == null) {
                        history.computeIfAbsent(event.getFactKey(), ignored -> new ArrayList<>()).add(event);
                    }
                }
                final Map<FactKey, JsonObject> observed = windows.getOrDefault(batch, Collections.emptyMap());
                field = "audit.touchedKeys";
                require(touched.equals(observed.keySet()), "Missing or unexpected key audit");
                int queries = 0;
                int semantics = 0;
                for (FactKey key : touched) {
                    final JsonObject audit = observed.get(key);
                    final Set<String> expectedDeliveries = new TreeSet<>();
                    for (int index = start; index < end; index++) {
                        if (key.equals(events.get(index).getFactKey())) {
                            expectedDeliveries.add(TemporalGraphSchema.eventId(events.get(index).getEventId())
                                + ":attempt:" + index);
                        }
                    }
                    final Set<String> deliveries = new TreeSet<>();
                    int pulseCount = 0;
                    for (JsonElement message : audit.getAsJsonObject("execution").getAsJsonArray("received")) {
                        JsonObject delivery = message.getAsJsonObject();
                        field = "audit.deliveries";
                        require(("audit:" + batch).equals(delivery.get("batchId").getAsString()), "Foreign delivery");
                        if ("AUDIT_PULSE".equals(delivery.get("reason").getAsString())) {
                            require(("audit-pulse:" + TemporalGraphSchema.factId(key))
                                .equals(delivery.get("source").getAsString()), "Foreign audit pulse");
                            pulseCount++;
                        } else {
                            require(deliveries.add(delivery.get("source").getAsString()), "Repeated delivery");
                        }
                    }
                    require(pulseCount == 1 && deliveries.equals(expectedDeliveries), "Missing pulse, duplicate attempt or event delivery");
                    final CanonicalSnapshot snapshot = FactKeyState.decode(audit.get("row").getAsString()).getSnapshot();
                    final CanonicalSnapshot reference = new FullReplayOracle().replayToSnapshot(history.get(key));
                    context = new JsonObject();
                    context.add("key", CODEC.factKeyToJson(key));
                    context.add("expectedSnapshot", CODEC.snapshotToJson(reference));
                    context.add("actualSnapshot", CODEC.snapshotToJson(snapshot));
                    context.add("trace", audit);
                    DiffReport difference = new SnapshotComparator().compare(reference, snapshot);
                    field = difference.getFieldPath().orElse("snapshot");
                    require(difference.isEquivalent(), difference.getExpectedValue().orElse("") + " != "
                        + difference.getActualValue().orElse(""));
                    actual.put(key, snapshot);
                    expectedDigests.put(key, FactKeyState.digest(CODEC.factKeyToJson(key).toString()
                        + CODEC.snapshotToJson(reference)));
                    for (NormalizedMemoryEvent event : reference.getEvents()) {
                        JsonObject expected = oracleDecision(reference.getEvents(), event);
                        JsonObject decision = audit.getAsJsonObject("decisions").getAsJsonObject(event.getEventId());
                        field = "decisions." + event.getEventId();
                        require(decision != null, "Missing semantic decision");
                        for (Map.Entry<String, JsonElement> value : expected.entrySet()) {
                            field = "decisions." + event.getEventId() + "." + value.getKey();
                            require(value.getValue().isJsonArray()
                                ? normalized(value.getValue()).equals(normalized(decision.get(value.getKey())))
                                : value.getValue().equals(decision.get(value.getKey())),
                                "Oracle semantic reference differs: " + value.getValue() + " != " + decision.get(value.getKey()));
                            semantics++;
                        }
                    }
                    field = "queries";
                    queries += checkQueries(reference, snapshot, key);
                }
                field = "completeWindowSnapshot.keys";
                Map<FactKey, String> fullWindow = windowStates.getOrDefault(batch, Collections.emptyMap());
                require(fullWindow.keySet().equals(expectedDigests.keySet()), "Missing full-window key state");
                for (Map.Entry<FactKey, String> entry : expectedDigests.entrySet()) {
                    field = "completeWindowSnapshot.digest";
                    context.add("key", CODEC.factKeyToJson(entry.getKey()));
                    context.addProperty("expectedDigest", entry.getValue());
                    context.addProperty("actualDigest", fullWindow.get(entry.getKey()));
                    require(entry.getValue().equals(fullWindow.get(entry.getKey())), "Untouched or touched key state differs");
                }
                csv.add(batch + "," + end + "," + touched.size() + "," + ledger.size() + ","
                    + expectedDigests.size() + "," + queries + "," + semantics);
            }
            field = "independentTemplateGold";
            if (Files.exists(output.resolve("input-manifest.json"))) {
                for (CanonicalSnapshot snapshot : actual.values()) {
                    require(snapshot.getEvents().size() == 20, "Template unique count differs");
                    long current = snapshot.getState().getVersions().stream().filter(version ->
                        !version.getTransactionTime().getEnd().isPresent()
                            && version.getStatus() == MemoryFactVersionStatus.ACTIVE).count();
                    long tombstones = snapshot.getState().getVersions().stream().filter(version ->
                        !version.getTransactionTime().getEnd().isPresent()
                            && version.getStatus() == MemoryFactVersionStatus.RETRACTED).count();
                    require(current == 0 && tombstones == 3, "Template final truth differs");
                }
            }
            field = "finalRows";
            require(finalRows.size() == actual.size(), "Final Row key count differs");
            for (Map.Entry<FactKey, CanonicalSnapshot> entry : actual.entrySet()) {
                String encoded = finalRows.get(TemporalGraphSchema.factId(entry.getKey()));
                require(encoded != null && new SnapshotComparator().compare(entry.getValue(),
                    FactKeyState.decode(encoded).getSnapshot()).isEquivalent(), "Persisted Row differs from last audit");
            }
        } catch (Exception error) {
            JsonObject failure = context;
            int lastBatch = (events.size() + batchSize - 1) / batchSize;
            if (!comparing) {
                end = events.size();
            }
            failure.addProperty("firstFailedBatch", comparing ? Math.min(batch, lastBatch) : null);
            failure.addProperty("phase", comparing ? "DIFFERENTIAL" : "OUTPUT_PROTOCOL");
            failure.addProperty("endExclusive", end);
            failure.addProperty("batchSize", batchSize);
            failure.addProperty("field", field);
            failure.addProperty("error", error.toString());
            failure.addProperty("prefixRule", "Earliest failing complete batch prefix; no atomic batch is split");
            failure.addProperty("inputSha256", sha(events));
            if (Files.exists(output.resolve("input-manifest.json"))) {
                failure.add("workload", CODEC.parseObject(new String(Files.readAllBytes(
                    output.resolve("input-manifest.json")), StandardCharsets.UTF_8)));
            }
            Files.write(output.resolve("failure.json"), (failure + "\n").getBytes(StandardCharsets.UTF_8));
            List<String> prefix = new ArrayList<>();
            events.subList(0, end).forEach(event -> prefix.add(CODEC.eventToJson(event).toString()));
            Files.write(output.resolve("minimal-prefix.jsonl"), prefix, StandardCharsets.UTF_8);
            Files.write(output.resolve("batches.csv"), csv, StandardCharsets.UTF_8);
            throw new IllegalStateException("Differential failure at batch " + batch + ", field " + field, error);
        }
        Files.write(output.resolve("batches.csv"), csv, StandardCharsets.UTF_8);
        JsonObject report = new JsonObject();
        report.addProperty("passed", true);
        report.addProperty("executor", "GEAFLOW_LOCAL_DYNAMIC_WINDOWS_RULE_ONLY");
        report.addProperty("referenceKind", "ORACLE_REFERENCE_PER_FACT_KEY; query predicates independently scanned");
        report.addProperty("batchSize", batchSize);
        report.addProperty("batchCount", batch - 1);
        report.addProperty("attemptCount", events.size());
        report.addProperty("inputSha256", sha(events));
        report.addProperty("auditRowCount", audits.size());
        report.addProperty("auditPulseVertexCount", expectedDigests.size());
        report.addProperty("maxLocalIterations", 3);
        report.addProperty("completeWindowKeyChecks", (batch - 1) * expectedDigests.size());
        Files.write(output.resolve("success.json"), (report + "\n").getBytes(StandardCharsets.UTF_8));
        return report;
    }

    private static JsonObject oracleDecision(List<NormalizedMemoryEvent> events, NormalizedMemoryEvent event) {
        List<NormalizedMemoryEvent> ordered = new ArrayList<>(events);
        ordered.sort(Comparator.comparing(NormalizedMemoryEvent::getRecordedAt)
            .thenComparing(NormalizedMemoryEvent::getEventId));
        int index = ordered.indexOf(event);
        TemporalState before = new FullReplayOracle().replayToSnapshot(ordered.subList(0, index)).getState();
        TemporalState after = new FullReplayOracle().replayToSnapshot(ordered.subList(0, index + 1)).getState();
        Map<String, MemoryFactVersion> old = byId(before);
        Map<String, MemoryFactVersion> next = byId(after);
        final Set<String> materialized = byId(new FullReplayOracle().replayToSnapshot(ordered).getState()).keySet();
        final Set<String> generated = new TreeSet<>();
        final Set<String> omitted = new TreeSet<>();
        final Set<String> closed = new TreeSet<>();
        final Set<String> discarded = new TreeSet<>(old.keySet());
        discarded.removeAll(next.keySet());
        for (MemoryFactVersion version : next.values()) {
            if (!old.containsKey(version.getId())) {
                (materialized.contains(version.getId()) ? generated : omitted).add(version.getId());
            } else if (!old.get(version.getId()).getTransactionTime().equals(version.getTransactionTime())) {
                closed.add(version.getId());
            }
        }
        Set<String> candidates = new TreeSet<>();
        boolean equal = false;
        boolean conflict = false;
        for (MemoryFactVersion version : old.values()) {
            if (version.getStatus() == MemoryFactVersionStatus.ACTIVE
                && !version.getTransactionTime().getEnd().isPresent()
                && version.getValidTime().overlaps(event.getValidTime())) {
                candidates.add(version.getId());
                if (event.getEvent().getFact().isPresent()) {
                    boolean same = version.getFact().getLiteralValue().equals(event.getEvent().getFact().get().getLiteralValue())
                        && version.getFact().getTarget().map(value -> value.getId()).equals(
                            event.getEvent().getFact().get().getTarget().map(value -> value.getId()));
                    equal |= same;
                    conflict |= !same;
                }
            }
        }
        Set<String> rules = new TreeSet<>();
        String operation = event.getOperation().name();
        if ("ADD".equals(operation)) {
            rules.add(equal ? "MERGE_EQUAL_VALUE" : "ASSERT_NEW");
            if (conflict) {
                rules.add("COEXIST_CONFLICT");
            }
        } else {
            rules.add("CORRECT".equals(operation) ? "CORRECT_TARGET" : "RETRACT_TARGET");
        }
        JsonObject result = new JsonObject();
        result.addProperty("eventId", event.getEventId());
        result.addProperty("payloadHash", event.getPayloadHash());
        result.addProperty("recordedAt", event.getRecordedAt().toString());
        result.addProperty("operation", "ADD".equals(operation) ? "ASSERT" : operation);
        result.add("factKey", CODEC.factKeyToJson(event.getFactKey()));
        result.addProperty("targetVersionId", event.getTargetVersionId().orElse(null));
        result.addProperty("targetResolution", "ADD".equals(operation) ? "NOT_REQUIRED" : "RESOLVED");
        result.add("generatedVersionIds", strings(generated));
        result.add("omittedVersionIds", strings(omitted));
        result.add("closedVersionIds", strings(closed));
        result.add("discardedVersionIds", strings(discarded));
        result.add("candidateVersionIds", strings(candidates));
        result.add("readVersionIds", strings("ADD".equals(operation) ? candidates
            : candidates.contains(event.getTargetVersionId().orElse(""))
                ? Collections.singleton(event.getTargetVersionId().get()) : Collections.emptySet()));
        result.add("rules", strings(rules));
        result.add("addedRelations", relations(after, before));
        result.add("removedRelations", relations(before, after));
        return result;
    }

    private static int checkQueries(CanonicalSnapshot reference, CanonicalSnapshot actual, FactKey key) {
        TemporalQueryService service = new TemporalQueryService();
        Set<Instant> validPoints = new TreeSet<>();
        Set<Instant> systemPoints = new TreeSet<>();
        for (NormalizedMemoryEvent event : reference.getEvents()) {
            validPoints.add(event.getValidTime().getStart().minusNanos(1));
            validPoints.add(event.getValidTime().getStart());
            event.getValidTime().getEnd().ifPresent(validPoints::add);
            systemPoints.add(event.getRecordedAt().minusNanos(1));
            systemPoints.add(event.getRecordedAt());
        }
        int count = 0;
        for (Instant valid : validPoints) {
            checkQuery(reference, actual, key, valid, null, org.apache.geaflow.ai.temporal.api.QueryMode.CURRENT,
                service.current(actual.getState(), key, valid));
            checkQuery(reference, actual, key, valid, null, org.apache.geaflow.ai.temporal.api.QueryMode.HISTORICAL,
                service.historical(actual.getState(), key, valid));
            count += 2;
            for (Instant system : systemPoints) {
                checkQuery(reference, actual, key, valid, system, org.apache.geaflow.ai.temporal.api.QueryMode.AS_OF,
                    service.asOf(actual.getState(), key, valid, system));
                count++;
            }
        }
        return count;
    }

    private static void checkQuery(CanonicalSnapshot reference, CanonicalSnapshot actual, FactKey key,
                                   Instant valid, Instant system, org.apache.geaflow.ai.temporal.api.QueryMode mode,
                                   List<MemoryFactVersion> hits) {
        boolean historical = mode == org.apache.geaflow.ai.temporal.api.QueryMode.HISTORICAL;
        Set<String> expected = scan(reference, valid, system, historical);
        require(ids(hits).equals(expected), "Query hits differ at " + mode + "/" + valid + "/" + system);
        JsonObject explanation = org.apache.geaflow.ai.temporal.trace.TraceBuilder.query("audit", 0,
            mode, key, valid, system, hits, actual.getState()).toJson();
        final Set<String> tombstones = new TreeSet<>();
        final Set<String> sources = new TreeSet<>();
        for (MemoryFactVersion version : reference.getState().getVersions()) {
            if (version.getStatus() == MemoryFactVersionStatus.RETRACTED && version.getValidTime().contains(valid)
                && (historical || (system == null ? !version.getTransactionTime().getEnd().isPresent()
                    : version.getTransactionTime().contains(system)))) {
                tombstones.add(new JsonPrimitive(version.getId()).toString());
            }
            if (expected.contains(version.getId())) {
                for (org.apache.geaflow.ai.temporal.model.Evidence evidence : version.getEvidence()) {
                    JsonObject source = new JsonObject();
                    source.addProperty("versionId", version.getId());
                    source.addProperty("evidenceId", evidence.getId());
                    source.addProperty("sourceId", evidence.getSource().getId());
                    source.addProperty("sourceName", evidence.getSource().getName());
                    sources.add(source.toString());
                }
            }
        }
        require(tombstones.equals(normalized(explanation.get("tombstoneVersionIds"))), "Query tombstone explanation differs");
        require(sources.equals(normalized(explanation.get("evidenceSources"))), "Query evidence explanation differs");
        String reason = !expected.isEmpty() ? "MATCHED" : !tombstones.isEmpty() ? "RETRACTED" : "OUTSIDE_INTERVALS";
        require(reason.equals(explanation.get("reason").getAsString()), "Query reason differs");
    }

    private static Set<String> scan(CanonicalSnapshot reference, Instant valid, Instant system, boolean history) {
        Set<String> result = new TreeSet<>();
        for (MemoryFactVersion version : reference.getState().getVersions()) {
            boolean validHit = !valid.isBefore(version.getValidTime().getStart())
                && (!version.getValidTime().getEnd().isPresent() || valid.isBefore(version.getValidTime().getEnd().get()));
            boolean systemHit = system == null ? !version.getTransactionTime().getEnd().isPresent()
                : !system.isBefore(version.getTransactionTime().getStart())
                    && (!version.getTransactionTime().getEnd().isPresent()
                        || system.isBefore(version.getTransactionTime().getEnd().get()));
            if (validHit && (history || version.getStatus() == MemoryFactVersionStatus.ACTIVE && systemHit)) {
                result.add(version.getId());
            }
        }
        return result;
    }

    private static Map<String, MemoryFactVersion> byId(TemporalState state) {
        Map<String, MemoryFactVersion> result = new TreeMap<>();
        state.getVersions().forEach(version -> result.put(version.getId(), version));
        return result;
    }

    private static Set<String> ids(List<MemoryFactVersion> versions) {
        Set<String> result = new TreeSet<>();
        versions.forEach(version -> result.add(version.getId()));
        return result;
    }

    private static JsonArray strings(Iterable<String> values) {
        JsonArray result = new JsonArray();
        values.forEach(value -> result.add(new JsonPrimitive(value)));
        return result;
    }

    private static JsonArray relations(TemporalState left, TemporalState right) {
        JsonArray result = new JsonArray();
        for (VersionRelation relation : left.getRelations()) {
            if (!right.getRelations().contains(relation)) {
                result.add(CODEC.relationToJson(relation));
            }
        }
        return result;
    }

    private static Set<String> normalized(JsonElement array) {
        Set<String> values = new TreeSet<>();
        if (array == null || !array.isJsonArray()) {
            throw new IllegalStateException("Expected semantic array");
        }
        for (JsonElement item : array.getAsJsonArray()) {
            require(values.add(item.toString()), "Duplicate semantic member");
        }
        return values;
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalStateException(message);
        }
    }

    private static String sha(List<NormalizedMemoryEvent> events) throws Exception {
        java.security.MessageDigest digest = java.security.MessageDigest.getInstance("SHA-256");
        for (NormalizedMemoryEvent event : events) {
            digest.update((CODEC.eventToJson(event) + "\n").getBytes(StandardCharsets.UTF_8));
        }
        StringBuilder value = new StringBuilder();
        for (byte item : digest.digest()) {
            value.append(String.format(java.util.Locale.ROOT, "%02x", item & 0xff));
        }
        return value.toString();
    }
}
