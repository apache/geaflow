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
import com.google.gson.JsonObject;
import java.io.BufferedReader;
import java.io.File;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.lang.management.ManagementFactory;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;
import org.apache.geaflow.ai.temporal.candidate.RetrievalProfile;
import org.apache.geaflow.ai.temporal.codec.TemporalJsonCodec;
import org.apache.geaflow.ai.temporal.model.FactKey;
import org.apache.geaflow.ai.temporal.model.MemoryFactVersion;
import org.apache.geaflow.ai.temporal.oracle.FullReplayOracle;
import org.apache.geaflow.ai.temporal.query.TemporalQueryService;
import org.apache.geaflow.ai.temporal.semantics.CanonicalSnapshot;
import org.apache.geaflow.ai.temporal.semantics.NormalizedMemoryEvent;
import org.apache.geaflow.common.config.Configuration;
import org.apache.geaflow.common.config.keys.ExecutionConfigKeys;
import org.apache.geaflow.dsl.common.data.Row;
import org.apache.geaflow.file.FileConfigKeys;
import org.apache.geaflow.state.KeyValueState;
import org.apache.geaflow.state.StateFactory;
import org.apache.geaflow.state.StoreType;
import org.apache.geaflow.state.descriptor.KeyValueStateDescriptor;
import org.apache.geaflow.utils.keygroup.DefaultKeyGroupAssigner;
import org.apache.geaflow.utils.keygroup.KeyGroup;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.CleanupMode;
import org.junit.jupiter.api.io.TempDir;

/** Single-file acceptance for business windows, committed recovery and the delivered JAR. */
public class TemporalUdgaIntegrationTest {

    @TempDir(cleanup = CleanupMode.ON_SUCCESS)
    Path directory;

    @Test
    public void businessWindowsAndTransactionsPreserveHistoryAndRollback() throws Exception {
        List<NormalizedMemoryEvent> events = ChildProcess.events();
        FactKey key = events.get(0).getFactKey();
        List<String> rows = TemporalLocalRunner.run(directory.resolve("windows"),
            Collections.singletonMap(key, FactKeyState.empty(key)), events, 1);
        int previousRows = 0;
        int results = 0;
        for (String row : rows) {
            String[] fields = row.split(",", -1);
            Assertions.assertEquals(3, fields.length);
            if ("PREVIOUS_ROW".equals(fields[2])) {
                previousRows++;
            } else if ("RESULT".equals(fields[2])) {
                FactKeyState state = FactKeyState.decode(fields[1]);
                results++;
                assertSnapshot(new FullReplayOracle().replayToSnapshot(events.subList(0,
                    state.getSnapshot().getEvents().size())), state.getSnapshot());
            }
        }
        Assertions.assertEquals(5, results);
        Assertions.assertEquals(4, previousRows);

        TemporalUdgaSession session = new TemporalUdgaSession(directory.resolve("session"));
        session.applyBatch(events.subList(0, 2));
        Path checkpoint = directory.resolve("committed.json");
        session.save(checkpoint);
        session = TemporalUdgaSession.load(directory.resolve("resumed"), checkpoint);
        String before = session.checkpoint();
        JsonObject invalid = editable(events.get(2));
        invalid.addProperty("target", "missing-version");
        NormalizedMemoryEvent rejected = new TemporalJsonCodec().decodeEvent(invalid);
        TemporalUdgaSession resumed = session;
        Assertions.assertThrows(IllegalArgumentException.class,
            () -> resumed.applyBatch(Arrays.asList(events.get(3), rejected)));
        Assertions.assertEquals(before, session.checkpoint());
        session.applyBatch(events.subList(2, 5));
        CanonicalSnapshot expected = new FullReplayOracle().replayToSnapshot(events);
        assertSnapshot(expected, session.getSnapshot());
        Assertions.assertEquals(ChildProcess.queries(expected),
            ChildProcess.queries(session.getSnapshot()));

        String committed = session.checkpoint();
        session.applyBatch(events);
        Assertions.assertEquals(committed, session.checkpoint());
        JsonObject account = editable(events.get(0));
        account.addProperty("scope", "account");
        NormalizedMemoryEvent reused = new TemporalJsonCodec().decodeEvent(account);
        Assertions.assertThrows(IllegalArgumentException.class,
            () -> resumed.applyBatch(Collections.singletonList(reused)));
        Assertions.assertEquals(committed, session.checkpoint());
        account.addProperty("id", "account-assert");
        JsonObject conflicting = new TemporalJsonCodec().parseObject(account.toString());
        conflicting.getAsJsonArray("evidence").get(0).getAsJsonObject()
            .addProperty("content", "Conflicting content under the existing evidence ID");
        NormalizedMemoryEvent conflictingEvidence =
            new TemporalJsonCodec().decodeEvent(conflicting);
        Assertions.assertThrows(IllegalArgumentException.class,
            () -> resumed.applyBatch(Collections.singletonList(conflictingEvidence)));
        Assertions.assertEquals(committed, session.checkpoint(),
            "Graph publication failure must discard the executed account Row");
        NormalizedMemoryEvent separate = new TemporalJsonCodec().decodeEvent(account);
        session.applyBatch(Collections.singletonList(separate));
        List<NormalizedMemoryEvent> accepted = new ArrayList<>(events);
        accepted.add(separate);
        expected = new FullReplayOracle().replayToSnapshot(accepted);
        session.save(checkpoint);
        TemporalUdgaSession restored = TemporalUdgaSession.load(directory, checkpoint);
        assertSnapshot(expected, restored.getSnapshot());
        Assertions.assertEquals(ChildProcess.queries(expected),
            ChildProcess.queries(restored.getSnapshot()));
        JsonObject corrupt = new TemporalJsonCodec().parseObject(session.checkpoint());
        corrupt.add("rows", new JsonArray());
        Assertions.assertThrows(IllegalArgumentException.class,
            () -> TemporalUdgaSession.restore(directory, corrupt.toString()));
    }

    @Test
    public void candidatePropagationReplacesEdgesWithoutChangingNeighborTruth() throws Exception {
        TemporalPropagation propagation = propagationOptions(32);
        List<NormalizedMemoryEvent> events = new ArrayList<>(Arrays.asList(
            propagationEvent("a1", "a", "s", "amber", "ASSERT", null, 1),
            propagationEvent("b1", "b", "s", "amber", "ASSERT", null, 1),
            propagationEvent("d1", "d", "s", "violet", "ASSERT", null, 1),
            propagationEvent("c1", "c", "other", "amber", "ASSERT", null, 1)));
        TemporalUdgaSession session = new TemporalUdgaSession(directory.resolve("propagation"));
        session.applyBatch(events, propagation);
        assertSnapshot(new FullReplayOracle().replayToSnapshot(events), session.getSnapshot());
        FactKey a = events.get(0).getFactKey();
        FactKey b = events.get(1).getFactKey();
        FactKey d = events.get(2).getFactKey();
        FactKey c = events.get(3).getFactKey();
        CanonicalSnapshot before = session.getSnapshot();
        NormalizedMemoryEvent correction = propagationEvent("a2", "a", "s", "violet",
            "CORRECT", before.getState().getVersionsByFactKey().get(a).get(0).getId(), 2);
        events.add(correction);
        session.applyBatch(Collections.singletonList(correction), propagation);
        CanonicalSnapshot expected = new FullReplayOracle().replayToSnapshot(events);
        assertSnapshot(expected, session.getSnapshot());
        assertPropagationQueries(expected, session.getSnapshot());
        for (FactKey neighbor : Arrays.asList(b, c, d)) {
            Assertions.assertEquals(before.getState().getVersionsByFactKey().get(neighbor),
                session.getSnapshot().getState().getVersionsByFactKey().get(neighbor));
        }
        JsonObject trace = session.getLastExecution().toJson();
        Assertions.assertTrue(session.getLastExecution().isConverged(), trace.toString());
        Assertions.assertEquals(1, trace.get("activeEvents").getAsInt());
        Assertions.assertEquals(3, trace.get("activeFactKeys").getAsInt());
        Assertions.assertEquals(1, trace.get("updatedFactKeys").getAsInt());
        Assertions.assertEquals(5, trace.get("graphVertices").getAsInt());
        Assertions.assertEquals(trace.get("sentMessages"), trace.get("receivedMessages"));
        String oldEdge = TemporalGraphSchema.factId(a) + "," + TemporalGraphSchema.factId(b);
        String newEdge = TemporalGraphSchema.factId(a) + "," + TemporalGraphSchema.factId(d);
        Assertions.assertTrue(trace.getAsJsonArray("removedCandidateEdges").toString().contains(oldEdge));
        Assertions.assertTrue(trace.getAsJsonArray("addedCandidateEdges").toString().contains(newEdge));
        Assertions.assertFalse(trace.getAsJsonArray("activeFactKeyIds").toString()
            .contains(TemporalGraphSchema.factId(c)));
        String committed = session.checkpoint();
        session.applyBatch(events, propagation);
        Assertions.assertEquals(committed, session.checkpoint());
        Assertions.assertEquals(0, session.getLastExecution().toJson().get("sentMessages").getAsInt());
        Path checkpoint = directory.resolve("propagation.json");
        session.save(checkpoint);
        session = TemporalUdgaSession.load(directory.resolve("propagation-recovered"), checkpoint);
        NormalizedMemoryEvent evidence = propagationEvent("a3", "a", "s", "violet",
            "ASSERT", null, 3);
        events.add(evidence);
        session.applyBatch(Collections.singletonList(evidence), propagation);
        assertSnapshot(new FullReplayOracle().replayToSnapshot(events), session.getSnapshot());
        Assertions.assertTrue(session.getLastExecution().toJson().get("sentMessages").getAsInt() > 1,
            "same literal with new evidence must propagate its changed provenance");
    }

    @Test
    public void twoWayCandidateCycleMatchesHandCountedLocalModeWork() throws Exception {
        List<NormalizedMemoryEvent> events = new ArrayList<>(Arrays.asList(
            propagationEvent("cycle-a1", "a", "s", "amber", "ASSERT", null, 1),
            propagationEvent("cycle-b1", "b", "s", "amber", "ASSERT", null, 1)));
        TemporalUdgaSession session = new TemporalUdgaSession(directory.resolve("cycle"));
        session.applyBatch(events, propagationOptions(32));
        NormalizedMemoryEvent evidence = propagationEvent("cycle-a2", "a", "s", "amber",
            "ASSERT", null, 2);
        events.add(evidence);
        session.applyBatch(Collections.singletonList(evidence), propagationOptions(32));
        JsonObject stats = session.getLastExecution().toJson();
        Assertions.assertEquals("CONVERGED", stats.get("stopReason").getAsString());
        Assertions.assertEquals(7, stats.get("sentMessages").getAsInt(), stats.toString());
        Assertions.assertEquals(7, stats.get("receivedMessages").getAsInt());
        Assertions.assertEquals(3, stats.get("activeEdges").getAsInt());
        Assertions.assertEquals(4, stats.get("iterations").getAsInt());
        Assertions.assertEquals(2, stats.get("activeFactKeys").getAsInt());
        Assertions.assertEquals(1, stats.get("updatedFactKeys").getAsInt());
        Assertions.assertEquals(2, stats.get("replayedEvents").getAsInt());
        CanonicalSnapshot expected = new FullReplayOracle().replayToSnapshot(events);
        assertSnapshot(expected, session.getSnapshot());
        assertPropagationQueries(expected, session.getSnapshot());
    }

    @Test
    public void coordinatorFallbackPublishesRecoverableRowsAndThenContinuesLocally() throws Exception {
        List<NormalizedMemoryEvent> events = ChildProcess.events();
        Path checkpoint = directory.resolve("coordinator.json");
        BatchCoordinator coordinator = new BatchCoordinator(directory.resolve("coordinator"));
        TemporalBatchResult fallback = coordinator.applyBatchAndSave(events.subList(0, 2),
            propagationOptions(64), FallbackPolicy.defaults(), checkpoint);
        Assertions.assertEquals("FULL_REPLAY_ORACLE", fallback.getMethod());
        Assertions.assertEquals("COMPLETED", fallback.getFallbackStatus());
        Assertions.assertEquals(2, fallback.toJson().get("fallbackReplayEventCount").getAsInt());
        Assertions.assertTrue(fallback.toJson().getAsJsonObject("fallback").toString().contains("ACTIVE_VERTICES"));
        assertSnapshot(new FullReplayOracle().replayToSnapshot(events.subList(0, 2)), coordinator.getSnapshot());
        coordinator = BatchCoordinator.load(directory.resolve("coordinator-restored"), checkpoint);
        TemporalBatchResult local = coordinator.applyBatchAndSave(events.subList(2, 5),
            propagationOptions(64), new FallbackPolicy(1.0, 20, 1000), checkpoint);
        Assertions.assertEquals("UDGA_LOCAL", local.getMethod());
        Assertions.assertEquals("NOT_REQUIRED", local.getFallbackStatus());
        Assertions.assertEquals(0, local.toJson().get("fallbackReplayEventCount").getAsInt());
        Assertions.assertTrue(local.toJson().getAsJsonObject("timingsNanos").get("prePublicationNanos").getAsLong()
            >= local.toJson().getAsJsonObject("timingsNanos").get("localAttemptNanos").getAsLong());
        CanonicalSnapshot expected = new FullReplayOracle().replayToSnapshot(events);
        assertSnapshot(expected, coordinator.getSnapshot());
        assertPropagationQueries(expected, coordinator.getSnapshot());
        Assertions.assertEquals(ChildProcess.queries(expected), ChildProcess.queries(coordinator.getSnapshot()));
        JsonObject committedExecution = coordinator.getCommittedExecution();
        Assertions.assertTrue(committedExecution.get("published").getAsBoolean());
        Assertions.assertFalse(coordinator.getDecisionTraces().isEmpty());
        TemporalBatchResult duplicate = coordinator.applyBatch(events, propagationOptions(64), FallbackPolicy.defaults());
        Assertions.assertEquals(0, duplicate.toJson().getAsJsonObject("statistics").get("sentMessages").getAsInt());
        Assertions.assertEquals(5, duplicate.toJson().get("duplicateCount").getAsInt());
        assertSnapshot(expected, coordinator.getSnapshot());
        coordinator.save(checkpoint);
        BatchCoordinator restored = BatchCoordinator.load(directory.resolve("coordinator-again"), checkpoint);
        Assertions.assertEquals(coordinator.checkpoint(), restored.checkpoint());
        JsonObject corrupt = new TemporalJsonCodec().parseObject(coordinator.checkpoint());
        corrupt.addProperty("revision", 999);
        Assertions.assertThrows(IllegalArgumentException.class,
            () -> BatchCoordinator.restore(directory, corrupt.toString()));
    }

    @Test
    public void coordinatorUsesActualThresholdsAndSignalsTheFirstExceededIteration() throws Exception {
        NormalizedMemoryEvent event = propagationEvent("threshold", "a", "s", "amber", "ASSERT", null, 1);
        List<NormalizedMemoryEvent> input = Collections.singletonList(event);
        BatchCoordinator equality = new BatchCoordinator(directory.resolve("equal"));
        TemporalBatchResult local = equality.applyBatch(input, propagationOptions(64),
            new FallbackPolicy(1.0, 2, 0.5));
        Assertions.assertEquals("UDGA_LOCAL", local.getMethod());
        for (FallbackPolicy policy : Arrays.asList(new FallbackPolicy(0.99, 20, 1000),
            new FallbackPolicy(1.0, 20, 0.49), new FallbackPolicy(1.0, 1, 1000))) {
            BatchCoordinator coordinator = new BatchCoordinator(directory.resolve("threshold-" + policy.getMaxIterations() + "-"
                + policy.toJson().get("maxActiveRatio").getAsString() + "-"
                + policy.toJson().get("messageMultiplier").getAsString()));
            TemporalBatchResult result = coordinator.applyBatch(input, propagationOptions(64), policy);
            Assertions.assertEquals("FULL_REPLAY_ORACLE", result.getMethod());
            assertSnapshot(new FullReplayOracle().replayToSnapshot(input), coordinator.getSnapshot());
            assertPropagationQueries(new FullReplayOracle().replayToSnapshot(input), coordinator.getSnapshot());
            JsonObject stats = result.toJson().getAsJsonObject("statistics");
            Assertions.assertEquals(2, stats.get("graphVertices").getAsInt());
            if (policy.getMaxIterations() == 1) {
                Assertions.assertEquals(2, stats.get("iterations").getAsInt());
                Assertions.assertEquals("FALLBACK_REQUIRED", stats.get("stopReason").getAsString());
                Assertions.assertTrue(result.toJson().getAsJsonObject("fallback").toString().contains("ITERATIONS"));
            }
        }
    }

    @Test
    public void coordinatorFailuresNeverPublishAndRejectedIdsCanBeRetried() throws Exception {
        List<NormalizedMemoryEvent> events = ChildProcess.events();
        FallbackPolicy relaxed = new FallbackPolicy(1.0, 20, 1000);
        for (BatchCoordinator.Stage point : Arrays.asList(BatchCoordinator.Stage.AFTER_LOCAL,
            BatchCoordinator.Stage.BEFORE_FALLBACK, BatchCoordinator.Stage.AFTER_FALLBACK,
            BatchCoordinator.Stage.BEFORE_PUBLISH)) {
            java.util.concurrent.atomic.AtomicReference<BatchCoordinator.Stage> failure =
                new java.util.concurrent.atomic.AtomicReference<>();
            BatchCoordinator coordinator = new BatchCoordinator(directory.resolve(point.name()), stage -> {
                if (stage == failure.get()) {
                    throw new java.io.IOException("injected " + stage);
                }
            }, accepted -> new FullReplayOracle().replayToSnapshot(accepted));
            Path checkpoint = directory.resolve(point.name() + ".json");
            coordinator.applyBatchAndSave(events.subList(0, 2), propagationOptions(64), relaxed, checkpoint);
            String before = coordinator.checkpoint();
            byte[] durable = Files.readAllBytes(checkpoint);
            failure.set(point);
            Assertions.assertThrows(java.io.IOException.class, () -> coordinator.applyBatchAndSave(
                events.subList(2, 5), propagationOptions(64), FallbackPolicy.defaults(), checkpoint));
            Assertions.assertEquals(before, coordinator.checkpoint());
            Assertions.assertArrayEquals(durable, Files.readAllBytes(checkpoint));
            Assertions.assertEquals("FAILED", coordinator.getLastAttempt().get("status").getAsString());
            failure.set(null);
            coordinator.applyBatchAndSave(events.subList(2, 5), propagationOptions(64), relaxed, checkpoint);
            assertSnapshot(new FullReplayOracle().replayToSnapshot(events), coordinator.getSnapshot());
        }
        java.util.concurrent.atomic.AtomicBoolean failOracle = new java.util.concurrent.atomic.AtomicBoolean(true);
        java.util.concurrent.atomic.AtomicInteger calls = new java.util.concurrent.atomic.AtomicInteger();
        BatchCoordinator coordinator = new BatchCoordinator(directory.resolve("oracle-failure"), stage -> { }, accepted -> {
            calls.incrementAndGet();
            if (failOracle.get()) {
                throw new java.io.IOException("injected Oracle failure");
            }
            return new FullReplayOracle().replayToSnapshot(accepted);
        });
        coordinator.applyBatch(events.subList(0, 2), propagationOptions(64), relaxed);
        String before = coordinator.checkpoint();
        JsonObject invalid = editable(events.get(2));
        invalid.addProperty("target", "missing-target");
        Assertions.assertThrows(IllegalArgumentException.class, () -> coordinator.applyBatch(
            Arrays.asList(events.get(3), new TemporalJsonCodec().decodeEvent(invalid)),
            propagationOptions(64), FallbackPolicy.defaults()));
        Assertions.assertEquals(0, calls.get(), "invalid inputs cannot be hidden by Oracle fallback");
        Assertions.assertEquals(before, coordinator.checkpoint());
        Assertions.assertEquals("REJECTED", coordinator.getLastAttempt().get("status").getAsString());
        Assertions.assertThrows(java.io.IOException.class, () -> coordinator.applyBatch(events.subList(2, 5),
            propagationOptions(64), FallbackPolicy.defaults()));
        Assertions.assertEquals(before, coordinator.checkpoint());
        failOracle.set(false);
        coordinator.applyBatch(events.subList(2, 5), propagationOptions(64), FallbackPolicy.defaults());
        assertSnapshot(new FullReplayOracle().replayToSnapshot(events), coordinator.getSnapshot());
    }

    @Test
    public void coordinatorLocallyReplaysLateAndSameTimeEventsAndRevalidatesOldTargets() throws Exception {
        FallbackPolicy relaxed = new FallbackPolicy(1.0, 20, 1000);
        List<NormalizedMemoryEvent> events = new ArrayList<>();
        events.add(propagationEvent("z-first", "a", "s", "amber", "ASSERT", null, 3));
        BatchCoordinator coordinator = new BatchCoordinator(directory.resolve("late"));
        coordinator.applyBatch(events, propagationOptions(64), relaxed);
        for (NormalizedMemoryEvent event : Arrays.asList(
            propagationEvent("a-late", "a", "s", "amber", "ASSERT", null, 1),
            propagationEvent("b-same-time", "a", "s", "violet", "ASSERT", null, 3))) {
            events.add(event);
            Assertions.assertEquals("UDGA_LOCAL", coordinator.applyBatch(Collections.singletonList(event),
                propagationOptions(64), relaxed).getMethod());
            CanonicalSnapshot expected = new FullReplayOracle().replayToSnapshot(events);
            assertSnapshot(expected, coordinator.getSnapshot());
            assertPropagationQueries(expected, coordinator.getSnapshot());
        }
        BatchCoordinator references = new BatchCoordinator(directory.resolve("target-recheck"));
        NormalizedMemoryEvent source = propagationEvent("source", "b", "s", "amber", "ASSERT", null, 1);
        references.applyBatch(Collections.singletonList(source), propagationOptions(64), relaxed);
        String target = references.getSnapshot().getState().getVersions().get(0).getId();
        NormalizedMemoryEvent correction = propagationEvent("correction", "b", "s", "green", "CORRECT", target, 4);
        references.applyBatch(Collections.singletonList(correction), propagationOptions(64), relaxed);
        String before = references.checkpoint();
        NormalizedMemoryEvent invalidating = propagationEvent("late-proof", "b", "s", "amber", "ASSERT", null, 2);
        Assertions.assertThrows(IllegalArgumentException.class, () -> references.applyBatch(
            Collections.singletonList(invalidating), propagationOptions(64), FallbackPolicy.defaults()));
        Assertions.assertEquals(before, references.checkpoint());
        NormalizedMemoryEvent retry = propagationEvent("late-proof", "b", "s", "violet", "ASSERT", null, 2);
        references.applyBatch(Collections.singletonList(retry), propagationOptions(64), relaxed);
        CanonicalSnapshot expected = new FullReplayOracle().replayToSnapshot(Arrays.asList(source, retry, correction));
        assertSnapshot(expected, references.getSnapshot());
        assertPropagationQueries(expected, references.getSnapshot());
    }

    @Test
    public void coordinatorRejectsUnknownLocalFaultsAndFailedDurablePublication() throws Exception {
        java.util.concurrent.atomic.AtomicInteger oracleCalls = new java.util.concurrent.atomic.AtomicInteger();
        BatchCoordinator failing = new BatchCoordinator(directory.resolve("local-fault"), stage -> {
            if (stage == BatchCoordinator.Stage.BEFORE_LOCAL) {
                throw new IllegalStateException("unknown local fault");
            }
        }, events -> {
            oracleCalls.incrementAndGet();
            return new FullReplayOracle().replayToSnapshot(events);
        });
        List<NormalizedMemoryEvent> events = ChildProcess.events();
        String empty = failing.checkpoint();
        Assertions.assertThrows(java.io.IOException.class, () -> failing.applyBatch(events,
            propagationOptions(64), FallbackPolicy.defaults()));
        Assertions.assertEquals(0, oracleCalls.get());
        Assertions.assertEquals(empty, failing.checkpoint());
        BatchCoordinator coordinator = new BatchCoordinator(directory.resolve("durable-fault"));
        FallbackPolicy relaxed = new FallbackPolicy(1.0, 20, 1000);
        Path checkpoint = directory.resolve("durable-fault.json");
        coordinator.applyBatchAndSave(events.subList(0, 2), propagationOptions(64), relaxed, checkpoint);
        String before = coordinator.checkpoint();
        byte[] durable = Files.readAllBytes(checkpoint);
        Path invalidOutput = Files.createDirectory(directory.resolve("directory-output"));
        Assertions.assertThrows(java.io.IOException.class, () -> coordinator.applyBatchAndSave(events.subList(2, 5),
            propagationOptions(64), relaxed, invalidOutput));
        Assertions.assertEquals(before, coordinator.checkpoint());
        Assertions.assertArrayEquals(durable, Files.readAllBytes(checkpoint));
        coordinator.applyBatchAndSave(events.subList(2, 5), propagationOptions(64), relaxed, checkpoint);
        assertSnapshot(new FullReplayOracle().replayToSnapshot(events), coordinator.getSnapshot());
    }

    @Test
    public void experimentalCliPersistsLocalFallbackQueriesAndInputRejection() throws Exception {
        List<NormalizedMemoryEvent> events = ChildProcess.events();
        Path first = eventFile("cli-first.jsonl", events.subList(0, 2));
        Path next = eventFile("cli-next.jsonl", events.subList(2, 5));
        Path run = directory.resolve("cli-run.json");
        JsonObject local = udgaCli("udga", "replay", "--input", first.toString(), "--output", run.toString(),
            "--active-ratio", "1", "--message-multiplier", "1000");
        Assertions.assertEquals("UDGA_LOCAL", local.get("method").getAsString());
        JsonObject fallback = udgaCli("udga", "apply-batch", "--input", next.toString(), "--run", run.toString());
        Assertions.assertEquals("FULL_REPLAY_ORACLE", fallback.get("method").getAsString());
        Assertions.assertEquals("COMPLETED", fallback.get("fallbackStatus").getAsString());
        JsonObject query = udgaCli("udga", "query", "--run", run.toString(), "--mode", "AS_OF", "--subject",
            "alice", "--predicate", "city", "--scope", "profile", "--valid-at", "2024-01-15T00:00:00Z",
            "--system-at", "2024-03-04T00:00:00Z");
        Assertions.assertTrue(query.getAsJsonArray("versions").size() > 0);
        Assertions.assertEquals(2, query.get("revision").getAsInt());
        JsonObject trace = udgaCli("udga", "trace", "--run", run.toString(), "--id", query.get("queryId").getAsString());
        Assertions.assertEquals(1, trace.getAsJsonArray("queryTraces").size());
        Assertions.assertTrue(udgaCli("udga", "validate", "--run", run.toString()).get("valid").getAsBoolean());
        udgaCli("udga", "candidates", "--run", run.toString(), "--mode", "CURRENT", "--subject", "alice",
            "--predicate", "city", "--scope", "profile", "--valid-at", "2024-01-15T00:00:00Z", "--text", "Beijing");
        CanonicalSnapshot expected = new FullReplayOracle().replayToSnapshot(events);
        assertSnapshot(expected, BatchCoordinator.load(directory.resolve("cli-assert"), run).getSnapshot());
        byte[] before = Files.readAllBytes(run);
        JsonObject invalid = editable(events.get(2));
        invalid.addProperty("id", "retry-after-cli-rejection");
        invalid.addProperty("target", "missing-target");
        Path rejected = eventFile("cli-reject.jsonl", Collections.singletonList(new TemporalJsonCodec().decodeEvent(invalid)));
        java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();
        java.io.ByteArrayOutputStream err = new java.io.ByteArrayOutputStream();
        int code = new org.apache.geaflow.ai.temporal.cli.TemporalMemoryCli().run(new String[] {"udga", "apply-batch",
            "--input", rejected.toString(), "--run", run.toString()}, new java.io.PrintStream(out), new java.io.PrintStream(err));
        Assertions.assertEquals(2, code, err.toString("UTF-8"));
        JsonObject error = new TemporalJsonCodec().parseObject(err.toString("UTF-8"));
        Assertions.assertEquals("REJECT_TARGET_NOT_FOUND", error.get("code").getAsString());
        Assertions.assertEquals("REJECTED", error.getAsJsonObject("attempt").get("status").getAsString());
        Assertions.assertArrayEquals(before, Files.readAllBytes(run));
        NormalizedMemoryEvent retry = propagationEvent("retry-after-cli-rejection", "retry-user", "s", "amber",
            "ASSERT", null, 6);
        Path retryInput = eventFile("cli-retry.jsonl", Collections.singletonList(retry));
        udgaCli("udga", "apply-batch", "--input", retryInput.toString(), "--run", run.toString());
        List<NormalizedMemoryEvent> all = new ArrayList<>(events);
        all.add(retry);
        expected = new FullReplayOracle().replayToSnapshot(all);
        assertSnapshot(expected, BatchCoordinator.load(directory.resolve("cli-final"), run).getSnapshot());
    }

    private Path eventFile(String name, List<NormalizedMemoryEvent> events) throws Exception {
        List<String> lines = new ArrayList<>();
        events.forEach(event -> lines.add(new TemporalJsonCodec().eventToJson(event).toString()));
        return Files.write(directory.resolve(name), lines, StandardCharsets.UTF_8);
    }

    private JsonObject udgaCli(String... args) throws Exception {
        java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();
        java.io.ByteArrayOutputStream err = new java.io.ByteArrayOutputStream();
        int code = new org.apache.geaflow.ai.temporal.cli.TemporalMemoryCli().run(args,
            new java.io.PrintStream(out), new java.io.PrintStream(err));
        Assertions.assertEquals(0, code, err.toString("UTF-8"));
        return new TemporalJsonCodec().parseObject(out.toString("UTF-8"));
    }

    @Test
    public void coordinatorRejectsGlobalEvidenceConflictsBeforeStartingLocalWork() throws Exception {
        JsonObject first = editable(ChildProcess.events().get(0));
        JsonObject other = new TemporalJsonCodec().parseObject(first.toString());
        other.addProperty("id", "conflicting-evidence-scope");
        other.addProperty("scope", "other");
        other.getAsJsonArray("evidence").get(0).getAsJsonObject().addProperty("content", "different evidence payload");
        Path work = directory.resolve("invalid-global-graph");
        java.util.concurrent.atomic.AtomicInteger calls = new java.util.concurrent.atomic.AtomicInteger();
        BatchCoordinator coordinator = new BatchCoordinator(work, stage -> { }, events -> {
            calls.incrementAndGet();
            return new FullReplayOracle().replayToSnapshot(events);
        });
        String before = coordinator.checkpoint();
        org.apache.geaflow.ai.temporal.semantics.TemporalValidationException failure = Assertions.assertThrows(
            org.apache.geaflow.ai.temporal.semantics.TemporalValidationException.class,
            () -> coordinator.applyBatch(Arrays.asList(new TemporalJsonCodec().decodeEvent(first),
                new TemporalJsonCodec().decodeEvent(other)), propagationOptions(64), FallbackPolicy.defaults()));
        Assertions.assertEquals(org.apache.geaflow.ai.temporal.semantics.TemporalErrorCode.REJECT_REFERENCE_INTEGRITY,
            failure.getCode());
        Assertions.assertFalse(Files.exists(work), "illegal global references must be rejected before a local job");
        Assertions.assertEquals(0, calls.get());
        Assertions.assertEquals(before, coordinator.checkpoint());
    }

    private static TemporalPropagation propagationOptions(int limit) {
        return new TemporalPropagation(RetrievalProfile.RULE_BM25,
            Instant.parse("2024-01-15T00:00:00Z"), Instant.parse("2024-04-01T00:00:00Z"), 1, limit);
    }

    private static NormalizedMemoryEvent propagationEvent(String id, String subject, String scope,
                                                          String value, String operation,
                                                          String target, int day) throws Exception {
        JsonObject json = editable(ChildProcess.events().get(0));
        json.addProperty("id", id);
        json.getAsJsonObject("subject").addProperty("id", subject);
        json.addProperty("predicate", "predicate-" + subject);
        json.addProperty("scope", scope);
        json.addProperty("factId", "fact-" + subject + "-" + value);
        json.addProperty("operation", operation);
        json.addProperty("target", target);
        json.getAsJsonObject("value").addProperty("value", value);
        json.addProperty("recordedAt", String.format(java.util.Locale.ROOT,
            "2024-03-%02dT00:00:00Z", day));
        JsonObject evidence = json.getAsJsonArray("evidence").get(0).getAsJsonObject();
        evidence.addProperty("id", "evidence-" + id);
        evidence.addProperty("content", value);
        return new TemporalJsonCodec().decodeEvent(json);
    }

    private static void assertPropagationQueries(CanonicalSnapshot expected, CanonicalSnapshot actual) {
        TemporalQueryService query = new TemporalQueryService();
        for (FactKey key : expected.getState().getVersionsByFactKey().keySet()) {
            for (String valid : Arrays.asList("2024-01-01T00:00:00Z", "2024-01-15T00:00:00Z",
                "2024-02-01T00:00:00Z")) {
                for (int nanos = -1; nanos <= 1; nanos++) {
                    Instant validAt = Instant.parse(valid).plusNanos(nanos);
                    Assertions.assertEquals(query.current(expected.getState(), key, validAt),
                        query.current(actual.getState(), key, validAt));
                    Assertions.assertEquals(query.historical(expected.getState(), key, validAt),
                        query.historical(actual.getState(), key, validAt));
                    for (String system : Arrays.asList("2024-03-01T00:00:00Z", "2024-03-02T00:00:00Z",
                        "2024-03-03T00:00:00Z", "2024-04-01T00:00:00Z")) {
                        for (int offset = -1; offset <= 1; offset++) {
                            Instant systemAt = Instant.parse(system).plusNanos(offset);
                            Assertions.assertEquals(query.asOf(expected.getState(), key, validAt, systemAt),
                                query.asOf(actual.getState(), key, validAt, systemAt));
                        }
                    }
                }
            }
        }
    }

    @Test
    public void exhaustedPropagationDiscardsRowsAndCanRetryTheSameEvent() throws Exception {
        TemporalUdgaSession session = new TemporalUdgaSession(directory.resolve("limit"));
        NormalizedMemoryEvent event = propagationEvent("limit-1", "a", "s", "amber",
            "ASSERT", null, 1);
        String before = session.checkpoint();
        Assertions.assertThrows(IllegalStateException.class,
            () -> session.applyBatch(Collections.singletonList(event), propagationOptions(1)));
        Assertions.assertEquals(before, session.checkpoint());
        Assertions.assertEquals("ITERATION_LIMIT",
            session.getLastExecution().toJson().get("stopReason").getAsString());
        session.applyBatch(Collections.singletonList(event), propagationOptions(32));
        assertSnapshot(new FullReplayOracle().replayToSnapshot(Collections.singletonList(event)),
            session.getSnapshot());
        Assertions.assertTrue(session.getLastExecution().isConverged());
    }

    @Test
    @DisabledOnOs(value = OS.WINDOWS,
        disabledReason = "GeaFlow LOCAL persistence requires Hadoop winutils.exe")
    public void archivedBusinessRowSurvivesStoreReopenAndDiscardsUncommittedUpdates()
        throws Exception {
        List<NormalizedMemoryEvent> events = ChildProcess.events();
        FactKey key = events.get(0).getFactKey();
        FactKeyState first = FactKeyState.fromSnapshot(key, new FullReplayOracle().replayToSnapshot(events.subList(0, 2)));
        Map<String, String> config = new HashMap<>();
        config.put(ExecutionConfigKeys.JOB_APP_NAME.getKey(), "TemporalBusinessRecovery");
        config.put(ExecutionConfigKeys.JOB_WORK_PATH.getKey(), directory.resolve("work").toString());
        config.put(FileConfigKeys.PERSISTENT_TYPE.getKey(), "LOCAL");
        config.put(FileConfigKeys.ROOT.getKey(), directory.resolve("checkpoints").toString());
        KeyValueStateDescriptor<String, Row> descriptor =
            KeyValueStateDescriptor.build("business-row", StoreType.ROCKSDB.name());
        descriptor.withKeyGroup(new KeyGroup(0, 0))
            .withKeyGroupAssigner(new DefaultKeyGroupAssigner(1));
        KeyValueState<String, Row> store = StateFactory.buildKeyValueState(
            descriptor, new Configuration(config));
        try {
            store.manage().operate().setCheckpointId(1L);
            store.put("alice", first.toRow());
            store.manage().operate().finish();
            store.manage().operate().archive();
            store.put("alice", first.applyBatch(events.subList(2, 5)).toRow());
        } finally {
            store.manage().operate().close();
            store.manage().operate().drop();
        }
        KeyValueState<String, Row> recovered = StateFactory.buildKeyValueState(
            descriptor, new Configuration(config));
        try {
            recovered.manage().operate().setCheckpointId(1L);
            recovered.manage().operate().recover();
            FactKeyState restored = FactKeyState.fromRow(key, recovered.get("alice"));
            Assertions.assertEquals(first.getDigest(), restored.getDigest());
            CanonicalSnapshot continued = restored.applyBatch(events.subList(2, 5)).getSnapshot();
            CanonicalSnapshot expected = new FullReplayOracle().replayToSnapshot(events);
            assertSnapshot(expected, continued);
            Assertions.assertEquals(ChildProcess.queries(expected), ChildProcess.queries(continued));
        } finally {
            recovered.manage().operate().close();
            recovered.manage().operate().drop();
        }
    }

    @Test
    @Tag("udga-packaged")
    public void packagedApplicationContinuesCommittedStateInIndependentJvms() throws Exception {
        Path application = Paths.get(System.getProperty("temporal.udga.jar")).toRealPath();
        Assertions.assertTrue(Files.size(application) > 0);
        Path helper = helperJar();
        Path checkpoint = directory.resolve("committed.json");
        JsonObject first = child("write", application, helper, checkpoint);
        JsonObject second = child("resume", application, helper, checkpoint);
        Assertions.assertNotEquals(first.get("processId"), second.get("processId"));
        Assertions.assertEquals(application,
            Paths.get(URI.create(first.get("codeSource").getAsString())).toRealPath());
        Assertions.assertEquals(application,
            Paths.get(URI.create(second.get("codeSource").getAsString())).toRealPath());
        List<NormalizedMemoryEvent> events = ChildProcess.events();
        checkReport(first, new FullReplayOracle().replayToSnapshot(events.subList(0, 2)));
        checkReport(second, new FullReplayOracle().replayToSnapshot(events));
        CanonicalSnapshot restored = TemporalUdgaSession.load(directory, checkpoint).getSnapshot();
        Assertions.assertEquals(second.get("snapshot"),
            new TemporalJsonCodec().snapshotToJson(restored));
        Assertions.assertEquals(second.get("queries"), ChildProcess.queries(restored));
        Path coordinated = directory.resolve("coordinated.json");
        JsonObject coordinatedFirst = child("write-coordinated", application, helper, coordinated);
        JsonObject coordinatedSecond = child("resume-coordinated", application, helper, coordinated);
        Assertions.assertNotEquals(coordinatedFirst.get("processId"), coordinatedSecond.get("processId"));
        Assertions.assertEquals(application, Paths.get(URI.create(coordinatedFirst.get("codeSource").getAsString())).toRealPath());
        Assertions.assertEquals(application, Paths.get(URI.create(coordinatedSecond.get("codeSource").getAsString())).toRealPath());
        Assertions.assertEquals("FULL_REPLAY_ORACLE", coordinatedFirst.get("method").getAsString());
        Assertions.assertEquals("UDGA_LOCAL", coordinatedSecond.get("method").getAsString());
        checkReport(coordinatedFirst, new FullReplayOracle().replayToSnapshot(events.subList(0, 2)));
        checkReport(coordinatedSecond, new FullReplayOracle().replayToSnapshot(events));
        assertSnapshot(new FullReplayOracle().replayToSnapshot(events),
            BatchCoordinator.load(directory.resolve("packaged-coordinator-check"), coordinated).getSnapshot());
        Path cliInput = eventFile("packaged-cli-input.jsonl", events);
        Path cliRun = directory.resolve("packaged-cli-run.json");
        Path stdout = directory.resolve("packaged-cli-stdout.json");
        Path stderr = directory.resolve("packaged-cli-stderr.log");
        String executable = System.getProperty("os.name").startsWith("Windows") ? "java.exe" : "java";
        Process cli = new ProcessBuilder(Paths.get(System.getProperty("java.home"), "bin", executable).toString(),
            "-Duser.timezone=UTC", "-cp", application.toString(),
            "org.apache.geaflow.ai.temporal.cli.TemporalMemoryCli", "udga", "replay", "--input", cliInput.toString(),
            "--output", cliRun.toString()).redirectOutput(stdout.toFile()).redirectError(stderr.toFile()).start();
        try {
            Assertions.assertTrue(cli.waitFor(120, TimeUnit.SECONDS), "CLI timed out: " + stderr);
            Assertions.assertEquals(0, cli.exitValue(), "Packaged CLI failed: " + stderr);
            JsonObject report = new TemporalJsonCodec().parseObject(
                new String(Files.readAllBytes(stdout), StandardCharsets.UTF_8));
            Assertions.assertEquals("FULL_REPLAY_ORACLE", report.get("method").getAsString());
            assertSnapshot(new FullReplayOracle().replayToSnapshot(events),
                BatchCoordinator.load(directory.resolve("packaged-cli-check"), cliRun).getSnapshot());
        } finally {
            if (cli.isAlive()) {
                cli.destroyForcibly().waitFor(10, TimeUnit.SECONDS);
            }
        }
    }

    private static JsonObject editable(NormalizedMemoryEvent event) {
        JsonObject value = new TemporalJsonCodec().eventToJson(event);
        value.remove("payloadHash");
        return value;
    }

    private static void assertSnapshot(CanonicalSnapshot expected, CanonicalSnapshot actual) {
        TemporalJsonCodec codec = new TemporalJsonCodec();
        Assertions.assertEquals(codec.snapshotToJson(expected), codec.snapshotToJson(actual));
    }

    private static void checkReport(JsonObject actual, CanonicalSnapshot expected) {
        Assertions.assertEquals(new TemporalJsonCodec().snapshotToJson(expected),
            actual.get("snapshot"), "Packaged snapshot must retain history and provenance");
        Assertions.assertEquals(816, actual.getAsJsonArray("queries").size());
        Assertions.assertEquals(ChildProcess.queries(expected), actual.get("queries"));
    }

    private JsonObject child(String mode, Path application, Path helper, Path checkpoint)
        throws Exception {
        String executable = System.getProperty("os.name").startsWith("Windows") ? "java.exe" : "java";
        Path java = Paths.get(System.getProperty("java.home"), "bin", executable);
        Path output = directory.resolve(mode + ".json");
        Path log = directory.resolve(mode + ".log");
        Process process = new ProcessBuilder(java.toString(), "-Duser.timezone=UTC", "-cp",
            helper + File.pathSeparator + application, ChildProcess.class.getName(),
            mode, checkpoint.toString(), directory.resolve(mode + "-work").toString(),
            output.toString()).directory(directory.toFile()).redirectErrorStream(true)
            .redirectOutput(log.toFile()).start();
        try {
            Assertions.assertTrue(process.waitFor(120, TimeUnit.SECONDS),
                "Child JVM exceeded two minutes, log at " + log);
            Assertions.assertEquals(0, process.exitValue(), "Child JVM failed, log at " + log);
            return new TemporalJsonCodec().parseObject(new String(Files.readAllBytes(output),
                StandardCharsets.UTF_8));
        } finally {
            if (process.isAlive()) {
                process.destroyForcibly().waitFor(10, TimeUnit.SECONDS);
            }
        }
    }

    private Path helperJar() throws Exception {
        Path jar = directory.resolve("child-helper.jar");
        String resource = ChildProcess.class.getName().replace('.', '/') + ".class";
        try (InputStream input = getClass().getClassLoader().getResourceAsStream(resource);
             JarOutputStream output = new JarOutputStream(Files.newOutputStream(jar))) {
            Assertions.assertNotNull(input);
            output.putNextEntry(new JarEntry(resource));
            byte[] buffer = new byte[8192];
            int count;
            while ((count = input.read(buffer)) != -1) {
                output.write(buffer, 0, count);
            }
            output.closeEntry();
        }
        return jar;
    }

    /** JUnit-free helper bytecode extracted from this file for the two child JVMs. */
    public static final class ChildProcess {

        private ChildProcess() {
        }

        static List<NormalizedMemoryEvent> events() throws Exception {
            List<NormalizedMemoryEvent> events = new ArrayList<>();
            try (BufferedReader reader = new BufferedReader(new InputStreamReader(
                TemporalUdgaSession.class.getResourceAsStream("/temporal/example-events.jsonl"),
                StandardCharsets.UTF_8))) {
                String line;
                while ((line = reader.readLine()) != null) {
                    events.add(new TemporalJsonCodec().decodeEvent(line));
                }
            }
            return events;
        }

        public static void main(String[] arguments) throws Exception {
            Path checkpoint = Paths.get(arguments[1]);
            Path work = Paths.get(arguments[2]);
            List<NormalizedMemoryEvent> events = events();
            if (arguments[0].endsWith("-coordinated")) {
                BatchCoordinator coordinator = "write-coordinated".equals(arguments[0])
                    ? new BatchCoordinator(work) : BatchCoordinator.load(work, checkpoint);
                TemporalBatchResult batch = "write-coordinated".equals(arguments[0])
                    ? coordinator.applyBatchAndSave(events.subList(0, 2), null, FallbackPolicy.defaults(), checkpoint)
                    : coordinator.applyBatchAndSave(events.subList(2, events.size()), null,
                        new FallbackPolicy(1.0, 20, 1000), checkpoint);
                JsonObject result = new JsonObject();
                result.addProperty("processId", ManagementFactory.getRuntimeMXBean().getName());
                result.addProperty("codeSource", BatchCoordinator.class.getProtectionDomain()
                    .getCodeSource().getLocation().toURI().toString());
                result.addProperty("method", batch.getMethod());
                result.add("snapshot", new TemporalJsonCodec().snapshotToJson(coordinator.getSnapshot()));
                result.add("queries", queries(coordinator.getSnapshot()));
                Files.write(Paths.get(arguments[3]), result.toString().getBytes(StandardCharsets.UTF_8));
                return;
            }
            TemporalUdgaSession session;
            if ("write".equals(arguments[0])) {
                session = new TemporalUdgaSession(work);
                session.applyBatch(events.subList(0, 2));
            } else if ("resume".equals(arguments[0])) {
                session = TemporalUdgaSession.load(work, checkpoint);
                session.applyBatch(events.subList(2, events.size()));
            } else {
                throw new IllegalArgumentException("Unknown child mode");
            }
            session.save(checkpoint);
            JsonObject result = new JsonObject();
            result.addProperty("processId", ManagementFactory.getRuntimeMXBean().getName());
            result.addProperty("codeSource", TemporalUdgaSession.class.getProtectionDomain()
                .getCodeSource().getLocation().toURI().toString());
            result.add("snapshot", new TemporalJsonCodec().snapshotToJson(session.getSnapshot()));
            result.add("queries", queries(session.getSnapshot()));
            Files.write(Paths.get(arguments[3]), result.toString().getBytes(StandardCharsets.UTF_8));
        }

        static JsonArray queries(CanonicalSnapshot snapshot) {
            TemporalQueryService query = new TemporalQueryService();
            JsonArray results = new JsonArray();
            String[] validDates = {"2024-01-01", "2024-01-10", "2024-01-12", "2024-01-15",
                "2024-01-20", "2024-01-22", "2024-01-25", "2024-02-01"};
            String[] systemDays = {"01", "02", "03", "04", "05"};
            for (String scope : new String[] {"profile", "account"}) {
                FactKey key = new FactKey("alice", "city", scope);
                for (String date : validDates) {
                    Instant boundary = Instant.parse(date + "T00:00:00Z");
                    for (long offset : new long[] {-1, 0, 1}) {
                        Instant validAt = boundary.plusNanos(offset);
                        results.add(versions(snapshot,
                            query.current(snapshot.getState(), key, validAt)));
                        results.add(versions(snapshot,
                            query.historical(snapshot.getState(), key, validAt)));
                        for (String day : systemDays) {
                            Instant system = Instant.parse("2024-03-" + day + "T00:00:00Z");
                            for (long systemOffset : new long[] {-1, 0, 1}) {
                                results.add(versions(snapshot, query.asOf(snapshot.getState(), key,
                                    validAt, system.plusNanos(systemOffset))));
                            }
                        }
                    }
                }
            }
            return results;
        }

        private static JsonArray versions(CanonicalSnapshot snapshot,
                                          List<MemoryFactVersion> versions) {
            JsonArray result = new JsonArray();
            TemporalJsonCodec codec = new TemporalJsonCodec();
            for (MemoryFactVersion version : versions) {
                FactKey key = snapshot.getEvents().stream().filter(event -> event.getEventId()
                    .equals(snapshot.getGeneratingEventIds().get(version.getId())))
                    .findFirst().get().getFactKey();
                result.add(codec.versionToJson(key, version,
                    snapshot.getGeneratingEventIds().get(version.getId())));
            }
            return result;
        }
    }
}
