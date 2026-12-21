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

import com.google.gson.JsonArray;
import com.google.gson.JsonNull;
import com.google.gson.JsonObject;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import org.apache.geaflow.ai.temporal.codec.TemporalJsonCodec;
import org.apache.geaflow.ai.temporal.model.MemoryFactVersionStatus;
import org.apache.geaflow.ai.temporal.semantics.NormalizedMemoryEvent;
import org.apache.geaflow.ai.temporal.semantics.VersionIdentity;

/** Reproducible legal histories; template construction never calls either executor. */
public final class SyntheticEventGenerator {

    public static final long MASTER_SEED = 261450009L;
    private static final TemporalJsonCodec CODEC = new TemporalJsonCodec();

    private SyntheticEventGenerator() {
    }

    public static Workload generate(long seed, int scale) {
        if (scale != 1000 && scale != 10000 && scale != 100000) {
            throw new IllegalArgumentException("Scale must be 1000, 10000 or 100000");
        }
        final int unique = scale * 9 / 10;
        final int blockCount = unique / 20;
        List<Integer> selection = new ArrayList<>();
        for (int index = 0; index < blockCount; index++) {
            selection.add(index);
        }
        Collections.shuffle(selection, new Random(seed ^ 0x1a7eL));
        final List<Integer> late = new ArrayList<>(selection.subList(0, blockCount / 5));
        Collections.shuffle(selection, new Random(seed ^ 0xa771L));
        final List<Integer> moved = new ArrayList<>(selection.subList(0, blockCount / 5));
        final List<List<NormalizedMemoryEvent>> blocks = new ArrayList<>();
        final List<String> queries = new ArrayList<>();
        final List<String> gold = new ArrayList<>();
        final Random values = new Random(seed ^ 0xfa17L);
        for (int block = 0; block < blockCount; block++) {
            final Instant recorded = Instant.parse("2024-06-01T00:00:00Z").plusSeconds(block * 20L);
            final Instant valid = recorded.plusSeconds(late.contains(block) ? -86400L : 86400L);
            final String[] targets = new String[3];
            final String[] factIds = new String[3];
            final String[] literals = new String[3];
            final List<NormalizedMemoryEvent> history = new ArrayList<>();
            for (int offset = 0; offset < 20; offset++) {
                int branch = offset < 3 ? offset : offset >= 17 ? offset - 17 : 0;
                String operation = offset < 12 ? "ASSERT" : offset < 17 ? "CORRECT" : "RETRACT";
                String id = "synthetic-" + block + "-" + offset;
                if (offset < 3 || "CORRECT".equals(operation)) {
                    factIds[branch] = "fact-" + id;
                    literals[branch] = "value-" + branch + "-" + Long.toHexString(values.nextLong());
                }
                JsonObject event = new JsonObject();
                event.addProperty("schemaVersion", 2);
                event.addProperty("id", id);
                event.addProperty("operation", operation);
                JsonObject subject = new JsonObject();
                subject.addProperty("id", "subject-" + block);
                subject.addProperty("label", "synthetic");
                event.add("subject", subject);
                event.addProperty("predicate", "state");
                event.addProperty("scope", "scope-" + block % 3);
                event.addProperty("factId", factIds[branch]);
                JsonObject value = new JsonObject();
                value.addProperty("kind", "LITERAL");
                value.addProperty("value", literals[branch]);
                event.add("value", "RETRACT".equals(operation) ? JsonNull.INSTANCE : value);
                event.addProperty("validFrom", valid.toString());
                event.addProperty("validTo", valid.plusSeconds(604800).toString());
                event.addProperty("recordedAt", recorded.plusSeconds(offset).toString());
                final JsonArray evidence = new JsonArray();
                JsonObject item = new JsonObject();
                item.addProperty("id", "evidence-" + id);
                JsonObject source = new JsonObject();
                source.addProperty("id", "synthetic-source");
                source.addProperty("name", "Generated fixture");
                item.add("source", source);
                item.addProperty("content", "Synthetic evidence " + id);
                evidence.add(item);
                event.add("evidence", evidence);
                event.addProperty("target", "ASSERT".equals(operation) ? null : targets[branch]);
                NormalizedMemoryEvent normalized = CODEC.decodeEvent(event);
                history.add(normalized);
                if (!"RETRACT".equals(operation)) {
                    targets[branch] = VersionIdentity.create(normalized,
                        normalized.getEvent().getFact().get(), MemoryFactVersionStatus.ACTIVE,
                        normalized.getValidTime(), "ASSERT".equals(operation) ? null : targets[branch]);
                }
            }
            blocks.add(history);
            JsonObject query = new JsonObject();
            query.add("key", CODEC.factKeyToJson(history.get(0).getFactKey()));
            query.addProperty("validAt", valid.toString());
            query.addProperty("validBefore", valid.minusNanos(1).toString());
            query.addProperty("validEnd", valid.plusSeconds(604800).toString());
            query.addProperty("systemAt", recorded.plusSeconds(12).toString());
            query.addProperty("systemBefore", recorded.minusNanos(1).toString());
            queries.add(query.toString());
            JsonObject expected = new JsonObject();
            expected.addProperty("referenceKind", "INDEPENDENT_TEMPLATE_GOLD");
            expected.add("key", query.get("key"));
            expected.addProperty("finalCurrentCount", 0);
            expected.addProperty("finalOpenTombstoneCount", 3);
            expected.addProperty("uniqueEventCount", 20);
            gold.add(expected.toString());
        }
        // Permute complete independent histories, preserving every target dependency.
        for (int index = 0; index < moved.size(); index++) {
            blocks.set(moved.get(index), new ArrayList<>(blocks.get(moved.get(index))));
        }
        final List<List<NormalizedMemoryEvent>> original = new ArrayList<>(blocks);
        for (int index = 0; index < moved.size(); index++) {
            blocks.set(moved.get(index), original.get(moved.get((index + 1) % moved.size())));
        }
        final List<NormalizedMemoryEvent> arrivals = new ArrayList<>();
        for (List<NormalizedMemoryEvent> block : blocks) {
            arrivals.addAll(block);
        }
        List<Integer> duplicatePositions = new ArrayList<>();
        for (int index = 0; index < unique; index++) {
            duplicatePositions.add(index);
        }
        Collections.shuffle(duplicatePositions, new Random(seed ^ 0xd00fL));
        final java.util.Set<Integer> duplicateSet = new java.util.HashSet<>(
            duplicatePositions.subList(0, scale / 10));
        final List<NormalizedMemoryEvent> attempts = new ArrayList<>();
        for (int index = 0; index < arrivals.size(); index++) {
            attempts.add(arrivals.get(index));
            if (duplicateSet.contains(index)) {
                attempts.add(arrivals.get(index));
            }
        }
        JsonObject manifest = new JsonObject();
        manifest.addProperty("schemaVersion", 1);
        manifest.addProperty("generatorVersion", "temporal-template-v1");
        manifest.addProperty("seed", seed);
        manifest.addProperty("scale", scale);
        manifest.addProperty("uniqueCount", unique);
        manifest.addProperty("duplicateCount", scale / 10);
        manifest.addProperty("assertCount", unique * 12 / 20);
        manifest.addProperty("correctCount", unique * 5 / 20);
        manifest.addProperty("retractCount", unique * 3 / 20);
        manifest.addProperty("validTimeLateCount", unique / 5);
        manifest.addProperty("movedUniqueCount", unique / 5);
        manifest.addProperty("conflictInjectionCount", unique / 10);
        manifest.addProperty("denominators", "scale includes duplicate attempts; operations/late/conflict/moved use unique events; injections may overlap");
        manifest.addProperty("arrivalRule", "20% of independent 20-event blocks rotate; recordedAt remains unchanged; duplicates immediately follow originals");
        manifest.addProperty("referenceKind", "INDEPENDENT_TEMPLATE_GOLD for final counts; full snapshots and deltas are ORACLE_REFERENCE");
        JsonObject seeds = new JsonObject();
        seeds.addProperty("values", seed ^ 0xfa17L);
        seeds.addProperty("lateBlocks", seed ^ 0x1a7eL);
        seeds.addProperty("arrivalBlocks", seed ^ 0xa771L);
        seeds.addProperty("duplicates", seed ^ 0xd00fL);
        manifest.add("derivedSeeds", seeds);
        return new Workload(attempts, queries, gold, manifest);
    }

    public static final class Workload {

        private final List<NormalizedMemoryEvent> events;
        private final java.util.Map<String, String> artifacts = new java.util.LinkedHashMap<>();
        private final JsonObject manifest;

        Workload(List<NormalizedMemoryEvent> events, List<String> queries,
                         List<String> gold, JsonObject manifest) {
            this.events = Collections.unmodifiableList(new ArrayList<>(events));
            this.manifest = manifest;
            List<String> lines = new ArrayList<>();
            events.forEach(event -> lines.add(CODEC.eventToJson(event).toString()));
            artifacts.put("events.jsonl", String.join("\n", lines) + "\n");
            artifacts.put("queries.jsonl", String.join("\n", queries) + "\n");
            artifacts.put("template-gold.jsonl", String.join("\n", gold) + "\n");
            for (int size : new int[] {1, 100, 1000}) {
                lines.clear();
                for (int start = 0; start < events.size(); start += size) {
                    JsonObject batch = new JsonObject();
                    batch.addProperty("batch", start / size + 1);
                    batch.addProperty("startInclusive", start);
                    batch.addProperty("endExclusive", Math.min(start + size, events.size()));
                    lines.add(batch.toString());
                }
                artifacts.put("batches-" + size + ".jsonl", String.join("\n", lines) + "\n");
            }
            JsonObject hashes = new JsonObject();
            artifacts.forEach((name, content) -> hashes.addProperty(name,
                ClimateFeverDataset.sha256(content.getBytes(StandardCharsets.UTF_8))));
            manifest.add("sha256", hashes);
        }

        public List<NormalizedMemoryEvent> getEvents() {
            return events;
        }

        public JsonObject getManifest() {
            return CODEC.parseObject(manifest.toString());
        }

        public void write(Path directory) throws IOException {
            Files.createDirectories(directory);
            try (java.util.stream.Stream<Path> paths = Files.list(directory)) {
                if (paths.findAny().isPresent()) {
                    throw new IllegalArgumentException("Output directory must be empty");
                }
            }
            for (java.util.Map.Entry<String, String> item : artifacts.entrySet()) {
                Files.write(directory.resolve(item.getKey()), item.getValue().getBytes(StandardCharsets.UTF_8));
            }
            Files.write(directory.resolve("manifest.json"), (manifest + "\n").getBytes(StandardCharsets.UTF_8));
        }
    }
}

