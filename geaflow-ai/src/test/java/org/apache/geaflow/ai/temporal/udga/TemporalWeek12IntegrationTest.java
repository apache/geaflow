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

import com.google.gson.JsonObject;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeMap;
import org.apache.geaflow.ai.temporal.benchmark.FactGoldEvaluation;
import org.apache.geaflow.ai.temporal.benchmark.SyntheticEventGenerator;
import org.apache.geaflow.ai.temporal.codec.TemporalJsonCodec;
import org.apache.geaflow.ai.temporal.model.FactKey;
import org.apache.geaflow.ai.temporal.semantics.NormalizedMemoryEvent;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Self-contained acceptance tests; no dependency on local-only unit test helpers. */
public class TemporalWeek12IntegrationTest {

    @TempDir
    Path temporary;

    @Test
    void actualWindowsHandleDuplicateVerticesAndDetectSemanticMismatch() throws Exception {
        List<NormalizedMemoryEvent> events = new ArrayList<>(SyntheticEventGenerator
            .generate(261450009L, 1000).getEvents().subList(0, 24));
        java.util.Map<FactKey, FactKeyState> states = new TreeMap<>();
        events.forEach(event -> states.put(event.getFactKey(), FactKeyState.empty(event.getFactKey())));
        List<String> rows = TemporalLocalRunner.runAudited(temporary.resolve("local"), states, events, 1);
        Assertions.assertEquals(events.size() + states.size(), Files.readAllLines(
            temporary.resolve("local/events.csv"), StandardCharsets.UTF_8).size());
        Assertions.assertEquals(24L * states.size(), rows.stream().filter(row -> row.endsWith(",WINDOW_STATE")).count());
        Assertions.assertEquals(24, TemporalWorkloadVerifier.verifyOutput(events, 1, rows,
            temporary.resolve("pass")).get("batchCount").getAsInt());
        List<String> incomplete = new ArrayList<>(rows);
        for (int index = 0; index < incomplete.size(); index++) {
            String[] fields = incomplete.get(index).split(",", -1);
            if ("WINDOW_STATE".equals(fields[2]) && new TemporalJsonCodec().parseObject(
                TemporalGraphSchema.decode(fields[1])).get("batch").getAsInt() == 2) {
                incomplete.remove(index);
                break;
            }
        }
        Assertions.assertThrows(IllegalStateException.class, () -> TemporalWorkloadVerifier.verifyOutput(
            events, 1, incomplete, temporary.resolve("missing-state")));
        JsonObject missing = new TemporalJsonCodec().parseObject(new String(Files.readAllBytes(
            temporary.resolve("missing-state/failure.json")), StandardCharsets.UTF_8));
        Assertions.assertEquals(2, missing.get("firstFailedBatch").getAsInt());
        Assertions.assertEquals("completeWindowSnapshot.keys", missing.get("field").getAsString());
        List<String> corrupted = new ArrayList<>(rows);
        for (int index = 0; index < corrupted.size(); index++) {
            String[] fields = corrupted.get(index).split(",", -1);
            if (fields.length == 3 && "WINDOW_RESULT".equals(fields[2])) {
                JsonObject audit = new TemporalJsonCodec().parseObject(TemporalGraphSchema.decode(fields[1]));
                if (audit.get("batch").getAsInt() == 1) {
                    audit.getAsJsonObject("decisions").entrySet().iterator().next()
                        .getValue().getAsJsonObject().add("rules", new com.google.gson.JsonArray());
                    corrupted.set(index, fields[0] + "," + TemporalGraphSchema.encode(audit.toString())
                        + ",WINDOW_RESULT");
                    break;
                }
            }
        }
        Assertions.assertThrows(IllegalStateException.class, () -> TemporalWorkloadVerifier.verifyOutput(
            events, 1, corrupted, temporary.resolve("failure")));
        JsonObject failure = new TemporalJsonCodec().parseObject(new String(Files.readAllBytes(
            temporary.resolve("failure/failure.json")), StandardCharsets.UTF_8));
        Assertions.assertEquals(1, failure.get("firstFailedBatch").getAsInt());
        Assertions.assertTrue(failure.get("field").getAsString().contains("rules"));
        Assertions.assertEquals(1, Files.readAllLines(temporary.resolve("failure/minimal-prefix.jsonl")).size());
        Assertions.assertFalse(Files.exists(temporary.resolve("failure/success.json")));
    }

    @Test
    void allManualGoldUsesRealCoordinator() throws Exception {
        JsonObject report = FactGoldEvaluation.evaluateUdga(Paths.get("src/test/resources/temporal/gold"),
            temporary.resolve("gold"));
        Assertions.assertEquals(12, report.get("passedCaseCount").getAsInt(), report.toString());
    }

    @Test
    void generatedArtifactsReproduceWithoutUnitTestHelpers() throws Exception {
        SyntheticEventGenerator.Workload first = SyntheticEventGenerator.generate(261450009L, 1000);
        SyntheticEventGenerator.Workload second = SyntheticEventGenerator.generate(261450009L, 1000);
        first.write(temporary.resolve("first"));
        second.write(temporary.resolve("second"));
        for (String name : new String[] {"events.jsonl", "queries.jsonl", "template-gold.jsonl",
            "batches-1.jsonl", "batches-100.jsonl", "batches-1000.jsonl", "manifest.json"}) {
            Assertions.assertArrayEquals(Files.readAllBytes(temporary.resolve("first").resolve(name)),
                Files.readAllBytes(temporary.resolve("second").resolve(name)), name);
        }
        Assertions.assertEquals(900, new org.apache.geaflow.ai.temporal.oracle.FullReplayOracle()
            .replayToSnapshot(first.getEvents()).getEvents().size());
    }

    @Test
    void missingAuditNeverPasses() throws Exception {
        List<NormalizedMemoryEvent> events = SyntheticEventGenerator.generate(261450009L, 1000)
            .getEvents().subList(0, 1);
        Assertions.assertThrows(IllegalStateException.class, () -> TemporalWorkloadVerifier.verifyOutput(
            events, 1, java.util.Collections.emptyList(), temporary.resolve("missing")));
    }

    @Test
    @Tag("week12-acceptance")
    void fixedThousandAllBatchSizes() throws Exception {
        SyntheticEventGenerator.Workload workload = SyntheticEventGenerator.generate(261450009L, 1000);
        for (int size : new int[] {1, 100, 1000}) {
            JsonObject report = TemporalWorkloadVerifier.run(workload, size, temporary.resolve("batch-" + size));
            Assertions.assertEquals((1000 + size - 1) / size, report.get("batchCount").getAsInt());
        }
    }
}
