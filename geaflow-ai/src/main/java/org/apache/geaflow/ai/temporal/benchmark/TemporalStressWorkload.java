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
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import org.apache.geaflow.ai.temporal.codec.TemporalJsonCodec;
import org.apache.geaflow.ai.temporal.model.MemoryFactVersionStatus;
import org.apache.geaflow.ai.temporal.semantics.NormalizedMemoryEvent;
import org.apache.geaflow.ai.temporal.semantics.VersionIdentity;

/** Independent stress families; these deliberately do not claim the template's operation ratios. */
public final class TemporalStressWorkload {
    public static final String VERSION = "temporal-stress-v1";

    public static final String SENSITIVE_VERSION = "temporal-sensitive-v1";

    public enum Scenario { TEMPLATE_V1, HOT_KEY, SAME_KEY_DISORDER, DENSE_CANDIDATES,
        CANDIDATE_PERSISTENT, THRESHOLD_BACKGROUND }

    public static String version(String name) {
        Scenario scenario = Scenario.valueOf(name);
        return scenario == Scenario.TEMPLATE_V1 ? "temporal-template-v1"
            : scenario == Scenario.CANDIDATE_PERSISTENT || scenario == Scenario.THRESHOLD_BACKGROUND ? SENSITIVE_VERSION : VERSION;
    }

    private TemporalStressWorkload() {
    }

    private static SyntheticEventGenerator.Workload sensitive(long seed, int scale, Scenario scenario) {
        if (scale != 1000) {
            throw new IllegalArgumentException("Sensitive workloads currently require 1000 attempts");
        }
        boolean candidates = scenario == Scenario.CANDIDATE_PERSISTENT;
        int keys = candidates ? 24 : 500;
        long orderSeed = seed ^ 0x14caL;
        List<Integer> order = new ArrayList<>();
        for (int key = 0; key < keys; key++) {
            order.add(key);
        }
        Collections.shuffle(order, new Random(orderSeed));
        TemporalJsonCodec codec = new TemporalJsonCodec();
        JsonObject template = codec.eventToJson(SyntheticEventGenerator.generate(seed, 1000).getEvents().get(0));
        template.remove("payloadHash");
        List<NormalizedMemoryEvent> events = new ArrayList<>();
        String[] targets = new String[keys];
        int[] revisions = new int[keys];
        for (int index = 0; index < scale; index++) {
            boolean assertion = index < keys;
            int key;
            if (assertion) {
                key = order.get(index);
            } else if (candidates) {
                key = 4 * ((index - keys) % 6);
            } else {
                int update = index - keys;
                int batch = update / 100;
                int position = batch % 2 == 0 ? update % 5 : 100 + (batch / 2) * 100 + update % 100;
                key = order.get(position);
            }
            if (!assertion) {
                revisions[key]++;
            }
            final String text = candidates ? candidateText(key % 4) : "background observed stable fact state";
            String id = SENSITIVE_VERSION + "-" + scenario.name() + "-" + seed + "-" + index;
            JsonObject event = codec.copyObject(template);
            event.addProperty("id", id);
            event.addProperty("operation", assertion ? "ASSERT" : "CORRECT");
            event.getAsJsonObject("subject").addProperty("id", "sensitive-subject-" + key);
            event.addProperty("scope", candidates ? "candidate-group-" + key / 4 : "background-key-" + key);
            event.addProperty("factId", "fact-" + id);
            event.getAsJsonObject("value").addProperty("value", text + " revision " + revisions[key]);
            event.addProperty("validFrom", "2024-06-01T00:00:00Z");
            event.addProperty("validTo", "2024-07-01T00:00:00Z");
            event.addProperty("recordedAt", Instant.parse("2024-06-01T00:00:00Z").plusSeconds(index).toString());
            event.addProperty("target", assertion ? null : targets[key]);
            JsonObject evidence = event.getAsJsonArray("evidence").get(0).getAsJsonObject();
            evidence.addProperty("id", "evidence-" + id);
            evidence.addProperty("content", text);
            NormalizedMemoryEvent normalized = codec.decodeEvent(event);
            events.add(normalized);
            targets[key] = VersionIdentity.create(normalized, normalized.getEvent().getFact().get(),
                MemoryFactVersionStatus.ACTIVE, normalized.getValidTime(), assertion ? null : targets[key]);
        }
        JsonObject manifest = new JsonObject();
        manifest.addProperty("schemaVersion", 1);
        manifest.addProperty("generatorVersion", SENSITIVE_VERSION);
        manifest.addProperty("scenario", scenario.name());
        manifest.addProperty("seed", seed);
        manifest.addProperty("keyOrderSeed", orderSeed);
        manifest.addProperty("scale", scale);
        manifest.addProperty("uniqueCount", scale);
        manifest.addProperty("duplicateCount", 0);
        manifest.addProperty("factKeyCount", keys);
        manifest.addProperty("assertCount", keys);
        manifest.addProperty("correctCount", scale - keys);
        manifest.addProperty("retractCount", 0);
        manifest.addProperty("bootstrapAttempts", keys);
        manifest.addProperty("arrivalRule", "seeded key bootstrap then recordedAt-ordered legal corrections; no duplicate injections");
        manifest.addProperty("updateRule", candidates ? "one primary key per scope in round-robin; six scopes of four persistent keys"
            : "after bootstrap, B100 alternates five hot keys and 100 distinct keys; one scope per key");
        manifest.addProperty("queryPlan", TemporalBenchmarkQueries.VERSION);
        manifest.addProperty("queryCount", 900);
        manifest.addProperty("referenceKind", "ORACLE_REFERENCE; no independent template Gold");
        List<String> queries = new ArrayList<>();
        TemporalBenchmarkQueries.generate(events, 900, seed).forEach(query -> queries.add(query.toJson().toString()));
        return new SyntheticEventGenerator.Workload(events, queries, Collections.emptyList(), manifest);
    }

    private static String candidateText(int kind) {
        String near = "climate warming carbon dioxide ocean temperature global scientific evidence atmospheric change energy balance observations state";
        if (kind < 2) {
            return near;
        }
        return kind == 2 ? "state observations balance energy change atmospheric evidence scientific global temperature ocean dioxide carbon warming climate"
            : "railway station platform freight timetable cargo carriage locomotive terminal passenger journey route state";
    }

    public static SyntheticEventGenerator.Workload generate(long seed, int scale, String name) {
        Scenario scenario = Scenario.valueOf(name);
        if (scenario == Scenario.TEMPLATE_V1) {
            return SyntheticEventGenerator.generate(seed, scale);
        }
        if (scenario == Scenario.CANDIDATE_PERSISTENT || scenario == Scenario.THRESHOLD_BACKGROUND) {
            return sensitive(seed, scale, scenario);
        }
        if (scale < 2 || scale > 100000) {
            throw new IllegalArgumentException("Stress scale must be between 2 and 100000");
        }
        TemporalJsonCodec codec = new TemporalJsonCodec();
        JsonObject template = codec.eventToJson(SyntheticEventGenerator.generate(seed, 1000).getEvents().get(0));
        template.remove("payloadHash");
        List<NormalizedMemoryEvent> events = new ArrayList<>();
        String target = null;
        int keys = scenario == Scenario.DENSE_CANDIDATES ? Math.min(50, scale / 2) : 1;
        for (int index = 0; index < scale; index++) {
            JsonObject event = codec.parseObject(template.toString());
            String id = VERSION + "-" + name + "-" + seed + "-" + index;
            boolean correction = scenario == Scenario.HOT_KEY && index > 0;
            event.addProperty("id", id);
            event.addProperty("operation", correction ? "CORRECT" : "ASSERT");
            event.getAsJsonObject("subject").addProperty("id", "stress-subject-" + index % keys);
            event.addProperty("scope", "stress-scope");
            event.addProperty("factId", "stress-fact-" + (scenario == Scenario.SAME_KEY_DISORDER ? index % 4 : index));
            event.getAsJsonObject("value").addProperty("value", scenario == Scenario.DENSE_CANDIDATES
                ? "climate warming shared evidence state " + index / keys
                : "stress value " + (scenario == Scenario.SAME_KEY_DISORDER ? index % 4 : index));
            event.addProperty("validFrom", "2024-06-01T00:00:00Z");
            event.addProperty("validTo", "2024-07-01T00:00:00Z");
            event.addProperty("recordedAt", Instant.parse("2024-06-01T00:00:00Z").plusSeconds(index).toString());
            event.addProperty("target", correction ? target : null);
            JsonObject evidence = event.getAsJsonArray("evidence").get(0).getAsJsonObject();
            evidence.addProperty("id", "evidence-" + id);
            evidence.addProperty("content", "climate warming shared evidence state");
            NormalizedMemoryEvent normalized = codec.decodeEvent(event);
            events.add(normalized);
            if (scenario == Scenario.HOT_KEY) {
                target = VersionIdentity.create(normalized, normalized.getEvent().getFact().get(),
                    MemoryFactVersionStatus.ACTIVE, normalized.getValidTime(), correction ? target : null);
            }
        }
        if (scenario == Scenario.SAME_KEY_DISORDER) {
            Collections.shuffle(events, new Random(seed ^ 0x14d15L));
        }
        JsonObject manifest = new JsonObject();
        manifest.addProperty("schemaVersion", 1);
        manifest.addProperty("generatorVersion", VERSION);
        manifest.addProperty("scenario", name);
        manifest.addProperty("seed", seed);
        manifest.addProperty("scale", scale);
        manifest.addProperty("uniqueCount", scale);
        manifest.addProperty("duplicateCount", 0);
        manifest.addProperty("factKeyCount", keys);
        manifest.addProperty("assertCount", scenario == Scenario.HOT_KEY ? 1 : scale);
        manifest.addProperty("correctCount", scenario == Scenario.HOT_KEY ? scale - 1 : 0);
        manifest.addProperty("retractCount", 0);
        manifest.addProperty("arrivalRule", scenario == Scenario.SAME_KEY_DISORDER
            ? "seed xor 0x14d15 Fisher-Yates shuffle of independent same-key assertions; recordedAt unchanged"
            : "recordedAt order; hot-key targets form one chain; dense keys round-robin in one scope");
        manifest.addProperty("referenceKind", "ORACLE_REFERENCE; no independent template Gold");
        return new SyntheticEventGenerator.Workload(events, Collections.emptyList(), Collections.emptyList(), manifest);
    }
}
