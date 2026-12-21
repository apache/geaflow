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
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import org.apache.geaflow.ai.temporal.codec.TemporalJsonCodec;

/** Counts unique execution rows, distinct vertices/edges, and actual message occurrences. */
public final class AffectedTracker {

    private final JsonObject statistics;

    private AffectedTracker(JsonObject statistics) {
        this.statistics = statistics;
    }

    static AffectedTracker collect(List<String> rows, int graphVertices, int factKeys) {
        if (graphVertices < factKeys || factKeys < 0) {
            throw new IllegalArgumentException("Invalid graph size");
        }
        Map<String, JsonObject> steps = new TreeMap<>();
        for (String row : rows) {
            String[] fields = row.split(",", -1);
            if (fields.length != 3) {
                throw new IllegalArgumentException("Malformed execution row");
            }
            if ("TRACE".equals(fields[2])) {
                JsonObject step = new TemporalJsonCodec().parseObject(TemporalGraphSchema.decode(fields[1]));
                if (!fields[0].equals(step.get("vertex").getAsString())) {
                    throw new IllegalArgumentException("Trace vertex identity mismatch");
                }
                String id = String.format(java.util.Locale.ROOT, "%020d:", step.get("iteration").getAsLong())
                    + fields[0];
                JsonObject previous = steps.putIfAbsent(id, step);
                if (previous != null && !previous.equals(step)) {
                    throw new IllegalArgumentException("Conflicting duplicate execution row");
                }
            }
        }
        Set<String> events = new TreeSet<>();
        Set<String> facts = new TreeSet<>();
        Set<String> updated = new TreeSet<>();
        Set<String> views = new TreeSet<>();
        Set<String> edges = new TreeSet<>();
        Map<String, Integer> sent = new TreeMap<>();
        Map<String, Integer> received = new TreeMap<>();
        long replayedEvents = 0;
        long restoredEvents = 0;
        long iterations = 0;
        boolean limited = false;
        boolean fallback = false;
        JsonArray trace = new JsonArray();
        for (JsonObject step : steps.values()) {
            trace.add(step);
            String vertex = step.get("vertex").getAsString();
            long iteration = step.get("iteration").getAsLong();
            if (step.get("active").getAsBoolean()) {
                ("event".equals(step.get("kind").getAsString()) ? events : facts).add(vertex);
                iterations = Math.max(iterations, iteration);
            }
            if (step.get("businessChanged").getAsBoolean()) {
                updated.add(vertex);
            }
            if (step.get("viewChanged").getAsBoolean()) {
                views.add(vertex);
            }
            limited |= step.get("limitReached").getAsBoolean();
            fallback |= step.has("fallbackReason");
            replayedEvents += step.get("replayedEvents").getAsLong();
            restoredEvents += step.get("restoredEvents").getAsLong();
            messages(step.getAsJsonArray("sent"), iteration + 1, sent, edges);
            messages(step.getAsJsonArray("received"), iteration, received, null);
        }
        if (events.size() + facts.size() > graphVertices || facts.size() > factKeys) {
            throw new IllegalArgumentException("Active vertices exceed graph size");
        }
        long sentCount = sent.values().stream().mapToLong(Integer::longValue).sum();
        long receivedCount = received.values().stream().mapToLong(Integer::longValue).sum();
        JsonObject result = new JsonObject();
        result.addProperty("graphVertices", graphVertices);
        result.addProperty("graphFactKeys", factKeys);
        result.addProperty("activeEvents", events.size());
        result.addProperty("activeFactKeys", facts.size());
        result.addProperty("activeVertices", events.size() + facts.size());
        result.addProperty("activeVertexRatio", graphVertices == 0 ? 0.0
            : (double) (events.size() + facts.size()) / graphVertices);
        result.addProperty("activeFactKeyRatio", factKeys == 0 ? 0.0 : (double) facts.size() / factKeys);
        result.addProperty("activeEdges", edges.size());
        result.addProperty("sentMessages", sentCount);
        result.addProperty("receivedMessages", receivedCount);
        result.addProperty("iterations", iterations);
        result.addProperty("replayedEvents", replayedEvents);
        result.addProperty("restoredEvents", restoredEvents);
        result.addProperty("updatedFactKeys", updated.size());
        result.addProperty("viewChangedFactKeys", views.size());
        result.addProperty("messagesComplete", sent.equals(received));
        result.addProperty("stopReason", !sent.equals(received) ? "INCOMPLETE_MESSAGES"
            : fallback ? "FALLBACK_REQUIRED" : limited ? "ITERATION_LIMIT"
            : events.isEmpty() && facts.isEmpty() ? "NO_CHANGES" : "CONVERGED");
        result.add("activeEventIds", TemporalPropagationPlan.strings(events));
        result.add("activeFactKeyIds", TemporalPropagationPlan.strings(facts));
        result.add("visitedEdges", TemporalPropagationPlan.strings(edges));
        result.add("steps", trace);
        return new AffectedTracker(result);
    }

    private static void messages(JsonArray messages, long arrival, Map<String, Integer> counts,
                                 Set<String> edges) {
        for (JsonElement element : messages) {
            JsonObject message = element.getAsJsonObject();
            String source = message.get("source").getAsString();
            String target = message.get("target").getAsString();
            String identity = arrival + ":" + message.toString();
            counts.merge(identity, 1, Integer::sum);
            if (edges != null) {
                edges.add(source + "," + ("EVENT".equals(message.get("reason").getAsString())
                    ? "APPLIES_TO" : "CANDIDATE") + "," + target);
            }
        }
    }

    AffectedTracker withPlan(TemporalPropagationPlan plan) {
        JsonObject result = toJson();
        if (plan.getGraphVertices() > plan.getFactKeys()) {
            Map<String, JsonObject> initial = new TreeMap<>();
            for (JsonElement element : result.getAsJsonArray("steps")) {
                JsonObject step = element.getAsJsonObject();
                if (step.get("iteration").getAsLong() == 1L
                    && "fact_key".equals(step.get("kind").getAsString())) {
                    initial.put(step.get("vertex").getAsString(), step);
                }
            }
            JsonObject expected = plan.getViews();
            if (initial.size() != expected.entrySet().size()) {
                throw new IllegalArgumentException("Incomplete candidate view acknowledgements");
            }
            for (Map.Entry<String, JsonElement> view : expected.entrySet()) {
                JsonObject step = initial.get(view.getKey());
                if (step == null || !new TemporalJsonCodec().digestJson(view.getValue())
                    .equals(step.get("viewDigest").getAsString())) {
                    throw new IllegalArgumentException("Candidate view acknowledgement mismatch");
                }
            }
        }
        plan.describe().entrySet().forEach(entry -> result.add(entry.getKey(), entry.getValue()));
        return new AffectedTracker(result);
    }

    AffectedTracker withPublication(boolean published) {
        JsonObject result = toJson();
        result.addProperty("published", published);
        return new AffectedTracker(result);
    }

    public boolean isConverged() {
        String reason = statistics.get("stopReason").getAsString();
        return "CONVERGED".equals(reason) || "NO_CHANGES".equals(reason);
    }

    public JsonObject toJson() {
        return new TemporalJsonCodec().copyObject(statistics);
    }
}
