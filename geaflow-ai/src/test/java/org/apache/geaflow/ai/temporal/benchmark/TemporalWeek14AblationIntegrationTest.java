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

package org.apache.geaflow.ai.temporal.benchmark;

import com.google.gson.JsonObject;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.apache.geaflow.ai.temporal.benchmark.TemporalBenchmarkMethods.Method;
import org.apache.geaflow.ai.temporal.benchmark.TemporalBenchmarkMethods.Session;
import org.apache.geaflow.ai.temporal.benchmark.TemporalBenchmarkMethods.Update;
import org.apache.geaflow.ai.temporal.candidate.RetrievalProfile;
import org.apache.geaflow.ai.temporal.codec.TemporalJsonCodec;
import org.apache.geaflow.ai.temporal.oracle.FullReplayOracle;
import org.apache.geaflow.ai.temporal.semantics.NormalizedMemoryEvent;
import org.apache.geaflow.ai.temporal.udga.FactKeyState;
import org.apache.geaflow.ai.temporal.udga.FallbackPolicy;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.CleanupMode;
import org.junit.jupiter.api.io.TempDir;

/** Complete submission test; uses no helpers from local-only unit tests. */
public class TemporalWeek14AblationIntegrationTest {
    @TempDir(cleanup = CleanupMode.ON_SUCCESS)
    Path directory;

    @Test
    public void fallbackRequestKeepsFullAuditIsolationAndLegacySerialization() throws Exception {
        JsonObject statistics = new JsonObject();
        statistics.addProperty("graphVertices", 100);
        statistics.addProperty("activeVertices", 100);
        statistics.addProperty("iterations", 1);
        statistics.addProperty("sentMessages", 0);
        statistics.addProperty("stopReason", "CONVERGED");
        org.apache.geaflow.ai.temporal.udga.FallbackRequired small =
            FallbackPolicy.defaults().evaluate(statistics).get();
        JsonObject expected = small.toJson();
        java.io.ByteArrayOutputStream bytes = new java.io.ByteArrayOutputStream();
        try (java.io.ObjectOutputStream output = new java.io.ObjectOutputStream(bytes)) {
            output.writeObject(small);
        }
        try (java.io.ObjectInputStream input = new java.io.ObjectInputStream(
            new java.io.ByteArrayInputStream(bytes.toByteArray()))) {
            Assertions.assertEquals(expected,
                ((org.apache.geaflow.ai.temporal.udga.FallbackRequired) input.readObject()).toJson());
        }
        char[] characters = new char[3 * 1024 * 1024];
        Arrays.fill(characters, '\u6587');
        String content = new String(characters);
        com.google.gson.JsonArray steps = new com.google.gson.JsonArray();
        for (int index = 0; index < 24; index++) {
            JsonObject step = new JsonObject();
            step.addProperty("index", index);
            step.addProperty("content", content);
            steps.add(step);
        }
        statistics.add("steps", steps);
        org.apache.geaflow.ai.temporal.udga.FallbackRequired request =
            FallbackPolicy.defaults().evaluate(statistics).get();
        steps.get(0).getAsJsonObject().addProperty("index", -1);
        statistics.addProperty("activeVertices", 0);
        JsonObject exposed = request.toJson();
        Assertions.assertEquals(100, exposed.getAsJsonObject("statistics").get("activeVertices").getAsInt());
        com.google.gson.JsonArray retained = exposed.getAsJsonObject("statistics").getAsJsonArray("steps");
        Assertions.assertEquals(24, retained.size());
        for (int index = 0; index < retained.size(); index++) {
            Assertions.assertEquals(index, retained.get(index).getAsJsonObject().get("index").getAsInt());
            Assertions.assertEquals(content, retained.get(index).getAsJsonObject().get("content").getAsString());
        }
        retained.get(0).getAsJsonObject().addProperty("content", "response mutation");
        Assertions.assertEquals(content, request.toJson().getAsJsonObject("statistics")
            .getAsJsonArray("steps").get(0).getAsJsonObject().get("content").getAsString());
    }

    @Test
    public void bulkShuffleOutputFlushesAtRecordBoundariesAndKeepsEveryByte() throws Exception {
        class RecordingWriter extends org.apache.geaflow.shuffle.api.writer.ShardWriter<byte[], Void> {
            final List<Integer> sizes = new java.util.ArrayList<>();
            final List<Long> counts = new java.util.ArrayList<>();
            final List<Long> windows = new java.util.ArrayList<>();
            final java.io.ByteArrayOutputStream bytes = new java.io.ByteArrayOutputStream();

            RecordingWriter() {
                maxBufferSize = 8;
                buffers = new org.apache.geaflow.shuffle.pipeline.buffer.OutBuffer.BufferBuilder[] {
                    new org.apache.geaflow.shuffle.pipeline.buffer.HeapBuffer.HeapBufferBuilder()};
                recordSerializer = (value, retract, buffer) -> {
                    try {
                        buffer.getOutputStream().write(value);
                    } catch (java.io.IOException exception) {
                        throw new java.io.UncheckedIOException(exception);
                    }
                    buffer.increaseRecordCount();
                };
            }

            @Override
            protected org.apache.geaflow.shuffle.pipeline.slice.IPipelineSlice newSlice(String name,
                org.apache.geaflow.shuffle.message.SliceId id) {
                throw new UnsupportedOperationException();
            }

            @Override
            public java.util.Optional<Void> doFinish(long window) {
                return java.util.Optional.empty();
            }

            @Override
            protected void sendBuffer(int channel,
                org.apache.geaflow.shuffle.pipeline.buffer.OutBuffer.BufferBuilder buffer, long window) {
                sizes.add(buffer.getBufferSize());
                counts.add(buffer.getRecordCount());
                windows.add(window);
                org.apache.geaflow.shuffle.pipeline.buffer.OutBuffer data = buffer.build();
                try {
                    data.write(bytes);
                } catch (java.io.IOException exception) {
                    throw new java.io.UncheckedIOException(exception);
                } finally {
                    data.release();
                }
            }
        }
        RecordingWriter writer = new RecordingWriter();
        writer.emit(7L, java.util.Collections.emptyList(), 0);
        Assertions.assertTrue(writer.sizes.isEmpty());
        writer.emit(7L, Arrays.asList(new byte[] {1, 2, 3}, new byte[] {4, 5, 6, 7, 8},
            new byte[] {9}, new byte[] {10, 11, 12, 13, 14, 15, 16, 17, 18}, new byte[] {19, 20}), 0);
        // A single record may exceed the limit; an entire caller batch must not accumulate.
        Assertions.assertEquals(Arrays.asList(8, 10), writer.sizes);
        Assertions.assertEquals(Arrays.asList(2L, 2L), writer.counts);
        writer.emit(7L, java.util.Collections.singletonList(new byte[] {21, 22, 23, 24, 25, 26}), 0);
        Assertions.assertEquals(Arrays.asList(8, 10, 8), writer.sizes);
        Assertions.assertEquals(Arrays.asList(2L, 2L, 2L), writer.counts);
        Assertions.assertEquals(Arrays.asList(7L, 7L, 7L), writer.windows);
        byte[] expected = new byte[26];
        for (int index = 0; index < expected.length; index++) {
            expected[index] = (byte) (index + 1);
        }
        Assertions.assertArrayEquals(expected, writer.bytes.toByteArray());
    }

    @Test
    public void sixFrozenCellsAndStrictThresholdBoundariesKeepOtherVariablesFixed() {
        TemporalBenchmarkConfig base = TemporalBenchmarkConfig.formal(3600, 86400);
        Assertions.assertEquals("f1b1bd77039bec25edf83c4df0a3623168b953ff7be9175333c358c8aebc89f9", base.sha256());
        Set<String> hashes = new HashSet<>();
        for (RetrievalProfile profile : profiles()) {
            TemporalBenchmarkConfig config = base.ablation(profile, 0.2, "TEMPLATE_V1");
            Assertions.assertTrue(hashes.add(config.sha256()));
            Assertions.assertEquals(config.toJson(), TemporalBenchmarkConfig.fromJson(config.toJson()).toJson());
            Assertions.assertEquals(profile, config.propagation().getProfile());
            Assertions.assertEquals(64, config.propagation().getMaxIterations());
            Assertions.assertEquals(10, config.propagation().getTopK());
        }
        for (double ratio : new double[] {0.05, 0.2, 0.5}) {
            TemporalBenchmarkConfig config = base.ablation(RetrievalProfile.RULE_ONLY, ratio, "TEMPLATE_V1");
            hashes.add(config.sha256());
            FallbackPolicy policy = config.fallbackPolicy();
            JsonObject stats = new JsonObject();
            stats.addProperty("graphVertices", 100);
            stats.addProperty("activeVertices", (int) (ratio * 100));
            stats.addProperty("iterations", 20);
            stats.addProperty("sentMessages", 1000);
            stats.addProperty("stopReason", "CONVERGED");
            Assertions.assertFalse(policy.evaluate(stats).isPresent());
            stats.addProperty("activeVertices", (int) (ratio * 100) + 1);
            Assertions.assertTrue(policy.evaluate(stats).isPresent());
        }
        Assertions.assertEquals(6, hashes.size());
        Assertions.assertThrows(IllegalArgumentException.class,
            () -> base.ablation(RetrievalProfile.BASELINE, 0.2, "TEMPLATE_V1"));
        Assertions.assertThrows(IllegalArgumentException.class,
            () -> base.ablation(RetrievalProfile.RULE_ONLY, Double.NaN, "TEMPLATE_V1"));
    }

    @Test
    public void stressInputsAreRebuildableAndRealUdgaMatchesEveryOraclePrefix() throws Exception {
        for (String scenario : new String[] {"HOT_KEY", "SAME_KEY_DISORDER", "DENSE_CANDIDATES"}) {
            SyntheticEventGenerator.Workload first = TemporalStressWorkload.generate(261450009, 12, scenario);
            SyntheticEventGenerator.Workload second = TemporalStressWorkload.generate(261450009, 12, scenario);
            Assertions.assertEquals(first.getManifest(), second.getManifest());
            Assertions.assertEquals("temporal-stress-v1", first.getManifest().get("generatorVersion").getAsString());
            first.write(directory.resolve(scenario + "-input"));
            Assertions.assertEquals(first.getManifest().getAsJsonObject("sha256").get("events.jsonl").getAsString(),
                ClimateFeverDataset.sha256(Files.readAllBytes(directory.resolve(scenario + "-input/events.jsonl"))));
            List<NormalizedMemoryEvent> events = first.getEvents();
            if ("SAME_KEY_DISORDER".equals(scenario)) {
                boolean inverted = false;
                for (int index = 1; index < events.size(); index++) {
                    inverted |= events.get(index).getRecordedAt().isBefore(events.get(index - 1).getRecordedAt());
                }
                Assertions.assertTrue(inverted);
            }
            TemporalBenchmarkConfig config = new TemporalBenchmarkConfig(false, 0, 1, 12, 12, 120, 900)
                .ablation(RetrievalProfile.RULE_ALL, 0.2, scenario);
            try (Session session = TemporalBenchmarkMethods.open(Method.UDGA, directory.resolve(scenario), config)) {
                for (int start = 0; start < events.size(); start += 6) {
                    int end = start + 6;
                    Update update = session.apply(events.subList(start, end));
                    Assertions.assertEquals(new FullReplayOracle().replayToSnapshot(events.subList(0, end)), update.snapshot);
                    for (TemporalBenchmarkQueries.Query query : TemporalBenchmarkQueries.generate(events.subList(0, end), 12, 261450009)) {
                        Assertions.assertEquals(TemporalBenchmarkMethods.select(update.snapshot, query), session.query(query));
                    }
                }
            }
        }
    }

    @Test
    public void candidateProfilesReachRealPlanningAndProduceDifferentEdgesWithoutTruthChanges() throws Exception {
        List<NormalizedMemoryEvent> events = TemporalStressWorkload.generate(261450009, 12, "DENSE_CANDIDATES").getEvents();
        for (RetrievalProfile profile : profiles()) {
            TemporalBenchmarkConfig config = TemporalBenchmarkConfig.smoke().ablation(profile, 0.2, "DENSE_CANDIDATES");
            try (Session session = TemporalBenchmarkMethods.open(Method.UDGA, directory.resolve(profile.name()), config)) {
                Update update = session.apply(events.subList(0, 6));
                JsonObject stats = update.details().getAsJsonObject("statistics");
                Assertions.assertEquals(profile.name(), stats.get("profile").getAsString());
                Assertions.assertEquals(new FullReplayOracle().replayToSnapshot(events.subList(0, 6)), update.snapshot);
                Assertions.assertEquals(profile != RetrievalProfile.RULE_ONLY,
                    stats.getAsJsonArray("addedCandidateEdges").size() > 0);
                Assertions.assertTrue(stats.get("sentMessages").getAsLong() >= 6);
            }
        }
    }

    @Test
    public void configuredActiveRatioChangesRealFallbackAtTheSameCommitBoundary() throws Exception {
        List<NormalizedMemoryEvent> events = TemporalStressWorkload.generate(261450009, 12, "DENSE_CANDIDATES").getEvents();
        for (double ratio : new double[] {0.05, 0.2, 0.5}) {
            TemporalBenchmarkConfig config = TemporalBenchmarkConfig.smoke().ablation(RetrievalProfile.RULE_ONLY,
                ratio, "DENSE_CANDIDATES");
            try (Session session = TemporalBenchmarkMethods.open(Method.UDGA, directory.resolve("ratio-" + ratio), config)) {
                session.apply(events.subList(0, 6));
                Update update = session.apply(events.subList(6, 7));
                Assertions.assertEquals(new FullReplayOracle().replayToSnapshot(events.subList(0, 7)), update.snapshot);
                Assertions.assertEquals(ratio < 0.5 ? "ORACLE_FALLBACK" : "UDGA_LOCAL", update.path());
            }
        }
    }

    @Test
    public void verifySeparatesMethodAndReferenceCostsAndMeasurementRecomputesFromRawCsv() throws Exception {
        TemporalBenchmarkConfig config = new TemporalBenchmarkConfig(false, 1, 2, 12, 4, 120, 900)
            .ablation(RetrievalProfile.RULE_ONLY, 0.05, "TEMPLATE_V1");
        Path verify = directory.resolve("verify");
        TemporalBenchmarkRunner.verify(config, Method.LWW, 1000, 1, verify);
        List<String> timings = Files.readAllLines(verify.resolve("verify-timings.csv"), StandardCharsets.UTF_8);
        Assertions.assertEquals("end,stage,wall_ns", timings.get(0));
        for (String stage : Arrays.asList("METHOD_UPDATE", "ORACLE_REFERENCE", "SNAPSHOT_COMPARE", "REFERENCE_DIGEST", "QUERY_COMPARE", "REFERENCE_EXPORT")) {
            Assertions.assertEquals(4, timings.stream().filter(line -> line.contains("," + stage + ",")).count());
        }
        Assertions.assertFalse(Files.exists(verify.resolve("reference.partial.json")));
        JsonObject completeReference = TemporalBenchmarkRunner.read(verify.resolve("reference.json"));
        Assertions.assertEquals(12, completeReference.getAsJsonArray("queries").size());
        Assertions.assertTrue(completeReference.getAsJsonArray("queries").get(0).getAsJsonObject().get("answer").isJsonPrimitive());
        Assertions.assertEquals(completeReference.toString() + "\n",
            new String(Files.readAllBytes(verify.resolve("reference.json")), StandardCharsets.UTF_8));
        Path measured = directory.resolve("measure");
        TemporalBenchmarkRunner.measure(config, Method.LWW, 1000, 1, verify.resolve("reference.json"), measured);
        JsonObject result = TemporalBenchmarkRunner.summarize(measured);
        Assertions.assertEquals("COMPLETED", result.get("status").getAsString());
        Assertions.assertFalse(result.get("formalComparable").getAsBoolean());
        Assertions.assertEquals(8, result.get("submittedAttempts").getAsInt());
        Assertions.assertEquals(1, result.get("warmupTrials").getAsInt());
        Assertions.assertEquals(2, result.get("measuredTrials").getAsInt());
        Assertions.assertEquals(24, result.get("queryRequests").getAsInt());
        Assertions.assertArrayEquals(Files.readAllBytes(verify.resolve("reference.json")), Files.readAllBytes(measured.resolve("reference.json")));
        Assertions.assertThrows(IllegalArgumentException.class, () -> TemporalBenchmarkRunner.measure(
            config.ablation(RetrievalProfile.RULE_ONLY, 0.5, "TEMPLATE_V1"), Method.LWW, 1000, 1,
            verify.resolve("reference.json"), directory.resolve("wrong-config")));
        Files.delete(measured.resolve("result.json"));
        Assertions.assertEquals("INSUFFICIENT_REPETITIONS", TemporalBenchmarkRunner.summarize(measured).get("status").getAsString());
        Path exact = directory.resolve("exact-verify");
        TemporalBenchmarkRunner.verify(config, Method.FULL_REPLAY_ORACLE, 1000, 1, exact);
        JsonObject corrupted = TemporalBenchmarkRunner.read(exact.resolve("reference.json"));
        JsonObject first = corrupted.getAsJsonArray("queries").get(0).getAsJsonObject();
        first.addProperty("answer", first.get("answer").getAsString() + " changed");
        Path corruptedPath = directory.resolve("corrupted-reference.json");
        TemporalBenchmarkRunner.write(corruptedPath, corrupted);
        Path rejected = directory.resolve("rejected-answer");
        Assertions.assertThrows(IllegalStateException.class, () -> TemporalBenchmarkRunner.measure(
            config, Method.FULL_REPLAY_ORACLE, 1000, 1, corruptedPath, rejected));
        Assertions.assertEquals("FAILED", TemporalBenchmarkRunner.read(rejected.resolve("result.json")).get("status").getAsString());
        Assertions.assertTrue(Files.exists(rejected.resolve("query-diff.json")));
    }

    @Test
    @Tag("udga-packaged")
    public void packagedCliBuildsSixCellsAndRunsTheRealAblationPath() throws Exception {
        Path jar = java.nio.file.Paths.get(System.getProperty("temporal.udga.jar"));
        Assertions.assertTrue(Files.isRegularFile(jar));
        runJar(jar, "ablation-plan", directory.resolve("plan").toString(), "formal");
        JsonObject plan = TemporalBenchmarkRunner.read(directory.resolve("plan/plan.json"));
        Assertions.assertEquals(6, plan.getAsJsonArray("cells").size());
        TemporalBenchmarkConfig config = new TemporalBenchmarkConfig(false, 0, 1, 12, 6, 120, 900)
            .ablation(RetrievalProfile.RULE_BM25, 0.5, "DENSE_CANDIDATES");
        Path configPath = directory.resolve("config.json");
        TemporalBenchmarkRunner.write(configPath, config.toJson());
        Path verify = directory.resolve("packaged-verify");
        runJar(jar, "verify", configPath.toString(), "UDGA", "1000", "100", "unused", verify.toString());
        Path measure = directory.resolve("packaged-measure");
        runJar(jar, "measure", configPath.toString(), "UDGA", "1000", "100",
            verify.resolve("reference.json").toString(), measure.toString());
        JsonObject summary = TemporalBenchmarkRunner.summarize(measure);
        Assertions.assertEquals("COMPLETED", summary.get("status").getAsString());
        Assertions.assertEquals(12, summary.get("correctQueries").getAsInt());
        Assertions.assertFalse(summary.get("formalComparable").getAsBoolean());
    }

    @Test
    public void auditResponsesAreIsolatedAndRejectedBatchKeepsTheLastCommit() throws Exception {
        List<NormalizedMemoryEvent> events = TemporalStressWorkload.generate(261450009, 12, "DENSE_CANDIDATES").getEvents();
        TemporalBenchmarkConfig config = TemporalBenchmarkConfig.smoke().ablation(RetrievalProfile.RULE_ALL, 0.2, "DENSE_CANDIDATES");
        org.apache.geaflow.ai.temporal.udga.BatchCoordinator coordinator = new org.apache.geaflow.ai.temporal.udga.BatchCoordinator(directory);
        org.apache.geaflow.ai.temporal.udga.TemporalBatchResult result = coordinator.applyBatch(events.subList(0, 6),
            config.propagation(), config.fallbackPolicy());
        JsonObject expected = result.toJson();
        JsonObject exposed = result.toJson();
        exposed.getAsJsonObject("statistics").getAsJsonArray("steps").get(0).getAsJsonObject().addProperty("active", false);
        exposed.getAsJsonObject("fallback").getAsJsonObject("statistics").addProperty("sentMessages", -1);
        coordinator.getLastAttempt().getAsJsonObject("statistics").addProperty("sentMessages", -1);
        Assertions.assertEquals(expected, result.toJson());
        Assertions.assertEquals(expected.get("statistics"), coordinator.getCommittedExecution());
        TemporalJsonCodec codec = new TemporalJsonCodec();
        String rawCheckpoint = coordinator.checkpoint();
        JsonObject checkpoint = codec.parseObject(rawCheckpoint);
        String checksum = checkpoint.remove("digest").getAsString();
        Assertions.assertEquals(ClimateFeverDataset.sha256(checkpoint.toString().getBytes(StandardCharsets.UTF_8)), checksum);
        JsonObject sessionCheckpoint = checkpoint.getAsJsonObject("session");
        Assertions.assertEquals(ClimateFeverDataset.sha256(sessionCheckpoint.get("rows").toString().getBytes(StandardCharsets.UTF_8)),
            sessionCheckpoint.get("digest").getAsString());
        org.apache.geaflow.ai.temporal.udga.TemporalUdgaSession restoredSession =
            org.apache.geaflow.ai.temporal.udga.TemporalUdgaSession.restore(directory.resolve("session-restored"), sessionCheckpoint.toString());
        Assertions.assertEquals(sessionCheckpoint.toString(), restoredSession.checkpoint());
        JsonObject noncanonical = codec.copyObject(sessionCheckpoint);
        noncanonical.addProperty("unexpected", true);
        Assertions.assertThrows(IllegalArgumentException.class, () ->
            org.apache.geaflow.ai.temporal.udga.TemporalUdgaSession.restore(directory.resolve("noncanonical"), noncanonical.toString()));
        Assertions.assertEquals(coordinator.getSnapshot(), org.apache.geaflow.ai.temporal.udga.BatchCoordinator.restore(
            directory.resolve("legacy-restored"), rawCheckpoint).getSnapshot());
        JsonObject illegal = codec.eventToJson(events.get(0));
        illegal.remove("payloadHash");
        illegal.getAsJsonObject("value").addProperty("value", "reused ID with different payload");
        Assertions.assertThrows(org.apache.geaflow.ai.temporal.semantics.TemporalValidationException.class, () -> coordinator.applyBatch(
            java.util.Collections.singletonList(codec.decodeEvent(illegal)), config.propagation(), config.fallbackPolicy()));
        Assertions.assertEquals(result.getSnapshot(), coordinator.getSnapshot());
        Assertions.assertEquals(1, coordinator.getRevision());
        Assertions.assertEquals("REJECTED", coordinator.getLastAttempt().get("status").getAsString());
        Assertions.assertEquals(expected.get("statistics"), coordinator.getCommittedExecution());
    }

    @Test
    public void queryTraceCopiesKeepCompleteEvidenceAndIsolateBothMutationDirections() {
        List<NormalizedMemoryEvent> events = TemporalStressWorkload.generate(261450009, 12, "HOT_KEY").getEvents();
        org.apache.geaflow.ai.temporal.semantics.CanonicalSnapshot snapshot = new FullReplayOracle().replayToSnapshot(events);
        java.time.Instant validAt = java.time.Instant.parse("2024-06-02T00:00:00Z");
        List<org.apache.geaflow.ai.temporal.model.MemoryFactVersion> versions =
            new org.apache.geaflow.ai.temporal.query.TemporalQueryService().historical(snapshot.getState(), events.get(0).getFactKey(), validAt);
        JsonObject input = org.apache.geaflow.ai.temporal.trace.TraceBuilder.query("isolated-query", 1,
            org.apache.geaflow.ai.temporal.api.QueryMode.HISTORICAL, events.get(0).getFactKey(), validAt,
            null, versions, snapshot.getState()).toJson();
        String expected = input.toString();
        org.apache.geaflow.ai.temporal.trace.QueryTrace trace = new org.apache.geaflow.ai.temporal.trace.QueryTrace(input);
        TemporalBenchmarkQueries.Query query = new TemporalBenchmarkQueries.Query(0,
            org.apache.geaflow.ai.temporal.api.QueryMode.HISTORICAL, events.get(0).getFactKey(), validAt, null, 12);
        java.util.Set<String> legacyAnswers = new java.util.TreeSet<>();
        TemporalJsonCodec codec = new TemporalJsonCodec();
        versions.forEach(version -> legacyAnswers.add(codec.versionToJson(query.key, version,
            snapshot.getGeneratingEventIds().get(version.getId())).toString()));
        java.util.List<org.apache.geaflow.ai.temporal.model.MemoryFactVersion> reordered = new java.util.ArrayList<>(versions);
        reordered.addAll(versions);
        java.util.Collections.reverse(reordered);
        Assertions.assertEquals(legacyAnswers.toString(), TemporalBenchmarkMetrics.answer(snapshot, query, reordered));
        Assertions.assertEquals("[]", TemporalBenchmarkMetrics.answer(snapshot, query, java.util.Collections.emptyList()));
        Assertions.assertEquals("UNSUPPORTED", TemporalBenchmarkMetrics.answer(snapshot, query, null));
        Assertions.assertEquals(versions.stream().mapToInt(v -> v.getEvidence().size()).sum(),
            trace.toJson().getAsJsonArray("evidenceSources").size());
        Assertions.assertTrue(input.getAsJsonArray("evidenceSources").size() > 0);
        input.getAsJsonArray("evidenceSources").get(0).getAsJsonObject().addProperty("content", "input mutation");
        Assertions.assertEquals(expected, trace.toJson().toString());
        JsonObject exposed = trace.toJson();
        exposed.getAsJsonArray("evidenceSources").get(0).getAsJsonObject().addProperty("content", "response mutation");
        Assertions.assertEquals(expected, trace.toJson().toString());
    }

    @Test
    @Tag("udga-packaged")
    public void denseCandidateReportReturnsAndRetainsEveryMessageWithinTwoGiB() throws Exception {
        Path jar = java.nio.file.Paths.get(System.getProperty("temporal.udga.jar"));
        TemporalBenchmarkConfig config = new TemporalBenchmarkConfig(false, 0, 1, 900, 100, 120, 300)
            .ablation(RetrievalProfile.RULE_ALL, 0.2, "DENSE_CANDIDATES");
        Path configPath = directory.resolve("dense-config.json");
        TemporalBenchmarkRunner.write(configPath, config.toJson());
        Path output = directory.resolve("dense-verify");
        runJar(jar, "verify", configPath.toString(), "UDGA", "1000", "100", "unused", output.toString());
        JsonObject reference = TemporalBenchmarkRunner.read(output.resolve("reference.json"));
        Assertions.assertEquals("PASSED", reference.get("status").getAsString());
        Assertions.assertEquals(100, reference.get("actualAttempts").getAsInt());
        Assertions.assertEquals(900, reference.get("verifiedQueries").getAsInt());
        long[] counts = new long[2];
        try (com.google.gson.stream.JsonReader reader = new com.google.gson.stream.JsonReader(
            Files.newBufferedReader(output.resolve("verify-profiles.jsonl"), StandardCharsets.UTF_8))) {
            readAudit(reader, counts);
            Assertions.assertEquals(com.google.gson.stream.JsonToken.END_DOCUMENT, reader.peek());
        }
        // Local and fallback statistics both retain the complete send/receive audit.
        Assertions.assertArrayEquals(new long[] {145800, 145800}, counts);
    }

    @Test
    @Tag("udga-packaged")
    public void persistentCandidateWorkloadSeparatesActualEdgesAndMessages() throws Exception {
        SyntheticEventGenerator.Workload work = TemporalStressWorkload.generate(261450009, 1000, "CANDIDATE_PERSISTENT");
        Assertions.assertEquals(work.getManifest(), TemporalStressWorkload.generate(261450009, 1000, "CANDIDATE_PERSISTENT").getManifest());
        work.write(directory.resolve("candidate-inputs"));
        Assertions.assertEquals(work.getManifest().getAsJsonObject("sha256").get("events.jsonl").getAsString(),
            ClimateFeverDataset.sha256(Files.readAllBytes(directory.resolve("candidate-inputs/events.jsonl"))));
        java.util.Map<RetrievalProfile, Long> edges = new java.util.EnumMap<>(RetrievalProfile.class);
        java.util.Map<RetrievalProfile, Long> messages = new java.util.EnumMap<>(RetrievalProfile.class);
        List<NormalizedMemoryEvent> events = work.getEvents();
        for (RetrievalProfile profile : profiles()) {
            TemporalBenchmarkConfig config = TemporalBenchmarkConfig.smoke().ablation(profile, 0.2, "CANDIDATE_PERSISTENT");
            try (Session session = TemporalBenchmarkMethods.open(Method.UDGA, directory.resolve(profile.name()), config)) {
                for (int start = 0; start < 200; start += 100) {
                    Update update = session.apply(events.subList(start, start + 100));
                    Assertions.assertEquals(new FullReplayOracle().replayToSnapshot(events.subList(0, start + 100)), update.snapshot);
                    JsonObject stats = update.details().getAsJsonObject("statistics");
                    edges.put(profile, stats.get("candidateEdges").getAsLong());
                    messages.put(profile, stats.get("sentMessages").getAsLong());
                    for (TemporalBenchmarkQueries.Query query : TemporalBenchmarkQueries.generate(events.subList(0, start + 100), 12, 261450009)) {
                        Assertions.assertEquals(TemporalBenchmarkMethods.select(update.snapshot, query), session.query(query));
                    }
                }
            }
        }
        Assertions.assertEquals(0, edges.get(RetrievalProfile.RULE_ONLY).longValue());
        Assertions.assertTrue(edges.get(RetrievalProfile.RULE_MINHASH) > 0);
        Assertions.assertTrue(edges.get(RetrievalProfile.RULE_BM25) > edges.get(RetrievalProfile.RULE_MINHASH));
        Assertions.assertTrue(messages.get(RetrievalProfile.RULE_MINHASH) > messages.get(RetrievalProfile.RULE_ONLY));
        Assertions.assertTrue(messages.get(RetrievalProfile.RULE_BM25) > messages.get(RetrievalProfile.RULE_MINHASH));
    }

    @Test
    @Tag("udga-packaged")
    public void backgroundWorkloadSeparatesThresholdPathsAtIdenticalPrefixes() throws Exception {
        List<NormalizedMemoryEvent> events = TemporalStressWorkload.generate(261450009, 1000, "THRESHOLD_BACKGROUND").getEvents();
        for (double ratio : new double[] {0.05, 0.2, 0.5}) {
            TemporalBenchmarkConfig config = TemporalBenchmarkConfig.smoke().ablation(RetrievalProfile.RULE_ONLY, ratio, "THRESHOLD_BACKGROUND");
            try (Session session = TemporalBenchmarkMethods.open(Method.UDGA, directory.resolve("background-" + ratio), config)) {
                for (int start = 0; start < 700; start += 100) {
                    Update update = session.apply(events.subList(start, start + 100));
                    Assertions.assertEquals(new FullReplayOracle().replayToSnapshot(events.subList(0, start + 100)), update.snapshot);
                    if (start >= 500) {
                        JsonObject stats = update.details().getAsJsonObject("statistics");
                        int active = start == 500 ? 105 : 200;
                        Assertions.assertEquals(600, stats.get("graphVertices").getAsInt());
                        Assertions.assertEquals(active, stats.get("activeVertices").getAsInt());
                        Assertions.assertEquals(0, stats.get("candidateEdges").getAsInt());
                        Assertions.assertEquals((double) active / 600 > ratio ? "ORACLE_FALLBACK" : "UDGA_LOCAL", update.path());
                    }
                }
            }
        }
    }

    @Test
    public void stateDigestAndRealPlanningBatchIdPreserveLegacyUtf8Bytes() throws Exception {
        TemporalJsonCodec codec = new TemporalJsonCodec();
        List<NormalizedMemoryEvent> events = TemporalStressWorkload.generate(261450009, 12, "HOT_KEY").getEvents();
        JsonObject unicode = codec.eventToJson(events.get(0));
        unicode.remove("payloadHash");
        unicode.getAsJsonArray("evidence").get(0).getAsJsonObject()
            .addProperty("content", "雪😀<&>'\"\\\n\u2028\u2029");
        for (List<NormalizedMemoryEvent> history : Arrays.asList(events,
            java.util.Collections.singletonList(codec.decodeEvent(unicode)))) {
            FactKeyState state = FactKeyState.empty(history.get(0).getFactKey()).applyBatch(history);
            String legacy = ClimateFeverDataset.sha256((codec.factKeyToJson(state.getKey()).toString()
                + codec.snapshotToJson(state.getSnapshot())).getBytes(StandardCharsets.UTF_8));
            Assertions.assertEquals(legacy, state.getDigest());
            Assertions.assertEquals(legacy, FactKeyState.decode(state.encode()).getDigest());
            Assertions.assertEquals(legacy, FactKeyState.fromRow(state.getKey(), state.toRow()).getDigest());
            java.time.Instant validAt = java.time.Instant.parse("2024-06-02T00:00:00Z");
            List<org.apache.geaflow.ai.temporal.model.MemoryFactVersion> versions =
                new org.apache.geaflow.ai.temporal.query.TemporalQueryService().historical(state.getSnapshot().getState(), state.getKey(), validAt);
            final com.google.gson.JsonArray payloads = new com.google.gson.JsonArray();
            versions.forEach(version -> payloads.add(codec.versionToJson(state.getKey(), version, null)));
            String expected = ClimateFeverDataset.sha256(codec.toJson(payloads).getBytes(StandardCharsets.UTF_8));
            Assertions.assertEquals(expected, codec.digestJson(payloads));
            JsonObject trace = org.apache.geaflow.ai.temporal.trace.TraceBuilder.query("legacy-query", 1,
                org.apache.geaflow.ai.temporal.api.QueryMode.HISTORICAL, state.getKey(), validAt, null,
                versions, state.getSnapshot().getState()).toJson();
            Assertions.assertEquals(expected, trace.get("resultDigest").getAsString());
            Assertions.assertEquals(versions.stream().mapToInt(version -> version.getEvidence().size()).sum(),
                trace.getAsJsonArray("evidenceSources").size());
        }
        TemporalBenchmarkConfig config = TemporalBenchmarkConfig.smoke().ablation(RetrievalProfile.RULE_ONLY, 0.2, "HOT_KEY");
        com.google.gson.JsonArray batch = new com.google.gson.JsonArray();
        events.subList(0, 6).forEach(event -> batch.add(codec.eventToJson(event)));
        String original = codec.snapshotToJson(new FullReplayOracle().replayToSnapshot(java.util.Collections.emptyList()))
            + batch.toString() + config.candidateProfile + config.propagation().getValidAt().toString()
            + config.propagation().getSystemAt() + ":" + config.propagation().getTopK();
        try (Session session = TemporalBenchmarkMethods.open(Method.UDGA, directory.resolve("legacy-batch"), config)) {
            Update update = session.apply(events.subList(0, 6));
            Assertions.assertEquals(ClimateFeverDataset.sha256(original.getBytes(StandardCharsets.UTF_8)),
                update.details().getAsJsonObject("statistics").get("batchId").getAsString());
            Assertions.assertEquals(new FullReplayOracle().replayToSnapshot(events.subList(0, 6)), update.snapshot);
        }
    }

    @Test
    public void streamedFileReadsKeepStrictJsonAndLegacyUtf8Replacement() throws Exception {
        Path source = directory.resolve("streamed-json.json");
        Files.write(source, "{\"text\":\"雪😀<&>\",\"items\":[1,null,true],\"decimal\":1.2300}".getBytes(StandardCharsets.UTF_8));
        JsonObject decoded = TemporalBenchmarkRunner.read(source);
        Assertions.assertEquals("雪😀<&>", decoded.get("text").getAsString());
        Assertions.assertTrue(decoded.getAsJsonArray("items").get(1).isJsonNull());
        Assertions.assertEquals(new java.math.BigDecimal("1.2300"), decoded.get("decimal").getAsBigDecimal());
        Files.write(source, "{\"queries\":[{\"query_id\":0,\"answer\":\"完整雪😀\\n答案\"}]}".getBytes(StandardCharsets.UTF_8));
        Assertions.assertEquals("完整雪😀\n答案", TemporalBenchmarkRunner.read(source)
            .getAsJsonArray("queries").get(0).getAsJsonObject().get("answer").getAsString());
        Assertions.assertTrue(TemporalBenchmarkRunner.readReferenceMetadata(source)
            .getAsJsonArray("queries").get(0).getAsJsonObject().get("answer").isJsonNull());
        for (String invalid : Arrays.asList("{\"x\":True}", "{\"x\":\"\\q\"}", "{\"x\":\"raw\ncontrol\"}",
            "{\"x\":1,\"x\":2}", "{}{}")) {
            Files.write(source, invalid.getBytes(StandardCharsets.UTF_8));
            Assertions.assertThrows(org.apache.geaflow.ai.temporal.semantics.TemporalValidationException.class,
                () -> TemporalBenchmarkRunner.read(source));
        }
        Files.write(source, new byte[] {'{', '"', 'x', '"', ':', '"', (byte) 0xc3, '(', '"', '}'});
        Assertions.assertEquals("\ufffd(", TemporalBenchmarkRunner.read(source).get("x").getAsString());
    }

    @Test
    @Tag("udga-packaged")
    @EnabledOnOs(OS.LINUX)
    public void denseCandidateCompletesOriginalTwoBatchOutputOomCaseWithinTwoGiB() throws Exception {
        assertPackagedCapacity("DENSE_CANDIDATES", 200, 100, 600,
            "18a2a67d0da394f7cc2a66d53effc771ef8baa28d7e4aefddeaa3857405e329c", RetrievalProfile.RULE_ALL);
        long[] counts = new long[2];
        try (com.google.gson.stream.JsonReader reader = new com.google.gson.stream.JsonReader(
            Files.newBufferedReader(directory.resolve("capacity-verify/verify-profiles.jsonl"), StandardCharsets.UTF_8))) {
            reader.setLenient(true);
            int records = 0;
            while (reader.peek() != com.google.gson.stream.JsonToken.END_DOCUMENT) {
                Assertions.assertEquals(com.google.gson.stream.JsonToken.BEGIN_OBJECT, reader.peek());
                readAudit(reader, counts);
                records++;
            }
            Assertions.assertEquals(2, records);
        }
        // Both complete local attempts also occur in the retained fallback reports.
        Assertions.assertArrayEquals(new long[] {324000, 324000}, counts);
    }

    @Test
    @Tag("udga-packaged")
    @EnabledOnOs(OS.LINUX)
    public void sameKeyDisorderCompletesOriginalThousandAttemptOomCaseWithinTwoGiB() throws Exception {
        assertPackagedCapacity("SAME_KEY_DISORDER", 1000, 100, 600,
            "457864e43921d4f461f42cb387dbcbd8529aafdc46d7885bfcd6666f294728f8");
    }

    @Test
    @Tag("udga-packaged")
    @EnabledOnOs(OS.LINUX)
    public void hotKeyCheckpointCompletesOriginalTenThousandAttemptOomCaseWithinTwoGiB() throws Exception {
        assertPackagedCapacity("HOT_KEY", 10000, 1000, 900,
            "1d79bce360e480d52256244ce66dbf92cb4a0a35c82b7ed0963dd4a476007d12");
    }

    private void assertPackagedCapacity(String scenario, int scale, int batchSize, int seconds, String expectedConfig) throws Exception {
        assertPackagedCapacity(scenario, scale, batchSize, seconds, expectedConfig, RetrievalProfile.RULE_ONLY);
    }

    private void assertPackagedCapacity(String scenario, int scale, int batchSize, int seconds,
                                       String expectedConfig, RetrievalProfile candidate) throws Exception {
        Path jar = java.nio.file.Paths.get(System.getProperty("temporal.udga.jar"));
        TemporalBenchmarkConfig config = new TemporalBenchmarkConfig(false, 0, 1, 900, 0, seconds, 36000)
            .ablation(candidate, 0.2, scenario);
        Assertions.assertEquals(expectedConfig, config.sha256());
        Path configPath = directory.resolve("capacity-config.json");
        TemporalBenchmarkRunner.write(configPath, config.toJson());
        Path verify = directory.resolve("capacity-verify");
        runJar(jar, seconds + 60, "verify", configPath.toString(), "UDGA", String.valueOf(scale),
            String.valueOf(batchSize), "unused", verify.toString());
        JsonObject reference = new JsonObject();
        try (com.google.gson.stream.JsonReader reader = new com.google.gson.stream.JsonReader(
            Files.newBufferedReader(verify.resolve("reference.json"), StandardCharsets.UTF_8))) {
            reader.beginObject();
            while (reader.hasNext()) {
                String name = reader.nextName();
                if (Arrays.asList("status", "actualAttempts", "verifiedBatches", "verifiedQueries", "configSha256").contains(name)) {
                    reference.addProperty(name, reader.nextString());
                } else {
                    reader.skipValue();
                }
            }
            reader.endObject();
            Assertions.assertEquals(com.google.gson.stream.JsonToken.END_DOCUMENT, reader.peek());
        }
        Assertions.assertEquals("PASSED", reference.get("status").getAsString());
        Assertions.assertEquals(expectedConfig, reference.get("configSha256").getAsString());
        Assertions.assertEquals(scale, reference.get("actualAttempts").getAsInt());
        Assertions.assertEquals(scale / batchSize, reference.get("verifiedBatches").getAsInt());
        Assertions.assertEquals(900, reference.get("verifiedQueries").getAsInt());
        Path measured = directory.resolve("capacity-measure");
        runJar(jar, seconds + 60, "measure", configPath.toString(), "UDGA", String.valueOf(scale),
            String.valueOf(batchSize), verify.resolve("reference.json").toString(), measured.toString());
        runJar(jar, seconds + 60, "recompute", measured.toString());
        JsonObject summary = TemporalBenchmarkRunner.read(directory.resolve("child-recompute.log"));
        Assertions.assertEquals(TemporalBenchmarkRunner.read(measured.resolve("summary.json")), summary);
        Assertions.assertEquals("COMPLETED", summary.get("status").getAsString());
        Assertions.assertFalse(summary.get("formalComparable").getAsBoolean());
        Assertions.assertEquals(900, summary.get("correctQueries").getAsInt());
        Assertions.assertEquals(scale, summary.get("submittedAttempts").getAsInt());
    }

    private static void readAudit(com.google.gson.stream.JsonReader reader, long[] counts) throws Exception {
        switch (reader.peek()) {
            case BEGIN_OBJECT:
                reader.beginObject();
                while (reader.hasNext()) {
                    String name = reader.nextName();
                    if (("sent".equals(name) || "received".equals(name))
                        && reader.peek() == com.google.gson.stream.JsonToken.BEGIN_ARRAY) {
                        reader.beginArray();
                        while (reader.hasNext()) {
                            reader.skipValue();
                            counts["sent".equals(name) ? 0 : 1]++;
                        }
                        reader.endArray();
                    } else {
                        readAudit(reader, counts);
                    }
                }
                reader.endObject();
                break;
            case BEGIN_ARRAY:
                reader.beginArray();
                while (reader.hasNext()) {
                    readAudit(reader, counts);
                }
                reader.endArray();
                break;
            default:
                reader.skipValue();
        }
    }

    private void runJar(Path jar, String... arguments) throws Exception {
        runJar(jar, 120, arguments);
    }

    private void runJar(Path jar, int timeoutSeconds, String... arguments) throws Exception {
        java.util.ArrayList<String> command = new java.util.ArrayList<>();
        command.add(java.nio.file.Paths.get(System.getProperty("java.home"), "bin", "java").toString());
        java.util.Collections.addAll(command, "-Xms2g", "-Xmx2g", "-XX:+UseG1GC", "-Duser.timezone=UTC",
            "-Dtemporal.benchmark.profile=true", "-Djava.io.tmpdir=" + directory.toAbsolutePath(),
            "-cp", jar.toAbsolutePath().toString(), TemporalBenchmarkCli.class.getName());
        java.util.Collections.addAll(command, arguments);
        Path log = directory.resolve("child-" + arguments[0] + ".log");
        Process child = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(log.toFile()).start();
        try {
            Assertions.assertTrue(child.waitFor(timeoutSeconds, java.util.concurrent.TimeUnit.SECONDS), log.toString());
            Assertions.assertEquals(0, child.exitValue(), log + "\n" + new String(Files.readAllBytes(log), StandardCharsets.UTF_8));
        } finally {
            child.destroyForcibly();
            child.waitFor();
        }
    }

    private static RetrievalProfile[] profiles() {
        return new RetrievalProfile[] {RetrievalProfile.RULE_ONLY, RetrievalProfile.RULE_BM25,
            RetrievalProfile.RULE_MINHASH, RetrievalProfile.RULE_ALL};
    }
}
