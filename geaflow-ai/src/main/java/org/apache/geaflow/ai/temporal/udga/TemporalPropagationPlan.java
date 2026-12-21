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
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import org.apache.geaflow.ai.temporal.api.QueryMode;
import org.apache.geaflow.ai.temporal.candidate.FactCandidate;
import org.apache.geaflow.ai.temporal.candidate.TemporalCandidateService;
import org.apache.geaflow.ai.temporal.codec.TemporalJsonCodec;
import org.apache.geaflow.ai.temporal.model.FactKey;
import org.apache.geaflow.ai.temporal.model.MemoryFact;
import org.apache.geaflow.ai.temporal.model.MemoryFactVersion;
import org.apache.geaflow.ai.temporal.query.TemporalQueryService;
import org.apache.geaflow.ai.temporal.semantics.CanonicalSnapshot;
import org.apache.geaflow.ai.temporal.semantics.NormalizedMemoryEvent;

/** Full candidate planning is conservative because BM25 corpus statistics are shared. */
final class TemporalPropagationPlan {

    private final TemporalPropagation options;
    private final Map<FactKey, JsonArray> before;
    private final Map<FactKey, JsonArray> after;
    private final Set<String> oldEdges;
    private final Set<String> newEdges;
    private final String batchId;
    private final int eventCount;
    private int fallbackIterationLimit;

    private TemporalPropagationPlan(CanonicalSnapshot previous, CanonicalSnapshot next,
                                    List<NormalizedMemoryEvent> events, TemporalPropagation options)
        throws IOException {
        this.options = java.util.Objects.requireNonNull(options, "options");
        Set<FactKey> keys = new TreeSet<>(previous.getState().getVersionsByFactKey().keySet());
        keys.addAll(next.getState().getVersionsByFactKey().keySet());
        before = views(previous, keys, options);
        after = views(next, keys, options);
        oldEdges = edges(before);
        newEdges = edges(after);
        JsonArray input = new JsonArray();
        for (NormalizedMemoryEvent event : events) {
            input.add(new TemporalJsonCodec().eventToJson(event));
        }
        batchId = FactKeyState.digestSnapshot("", previous, input,
            options.getProfile() + options.getValidAt().toString()
            + options.getSystemAt() + ":" + options.getTopK());
        eventCount = events.size();
    }

    static TemporalPropagationPlan build(CanonicalSnapshot previous, CanonicalSnapshot next,
                                         List<NormalizedMemoryEvent> events, TemporalPropagation options)
        throws IOException {
        return new TemporalPropagationPlan(previous, next, events, options);
    }

    TemporalPropagationPlan withFallbackIterationLimit(int limit) {
        fallbackIterationLimit = limit;
        return this;
    }

    private static Map<FactKey, JsonArray> views(CanonicalSnapshot snapshot, Set<FactKey> keys,
                                                TemporalPropagation options) throws IOException {
        Map<FactKey, JsonArray> result = new TreeMap<>();
        TemporalCandidateService service = new TemporalCandidateService(options.getProfile());
        TemporalJsonCodec codec = new TemporalJsonCodec();
        for (FactKey key : keys) {
            List<MemoryFactVersion> visible = new TemporalQueryService().asOf(snapshot.getState(),
                key, options.getValidAt(), options.getSystemAt());
            JsonArray view = new JsonArray();
            if (!visible.isEmpty()) {
                StringBuilder text = new StringBuilder();
                for (MemoryFactVersion version : visible) {
                    MemoryFact fact = version.getFact();
                    text.append(fact.isRelationship() ? fact.getTarget().get().getId()
                        : fact.getLiteralValue().get()).append(' ');
                    version.getEvidence().forEach(item -> text.append(item.getContent()).append(' '));
                }
                for (FactCandidate candidate : service.facts(snapshot, QueryMode.AS_OF, key,
                    options.getValidAt(), options.getSystemAt(), text.toString(), options.getTopK())) {
                    JsonObject item = new JsonObject();
                    item.addProperty("key", TemporalGraphSchema.factId(candidate.getFactKey()));
                    item.addProperty("mandatory", candidate.isMandatory());
                    item.addProperty("rank", candidate.getRank());
                    item.addProperty("score", candidate.getScore());
                    item.add("version", codec.versionToJson(candidate.getFactKey(), candidate.getVersion(),
                        snapshot.getGeneratingEventIds().get(candidate.getVersion().getId())));
                    JsonObject scores = new JsonObject();
                    candidate.getScores().forEach(scores::addProperty);
                    item.add("channelScores", scores);
                    JsonObject ranks = new JsonObject();
                    candidate.getChannelRanks().forEach(ranks::addProperty);
                    item.add("channelRanks", ranks);
                    view.add(item);
                }
            }
            result.put(key, view);
        }
        return result;
    }

    private static Set<String> edges(Map<FactKey, JsonArray> views) {
        Set<String> result = new TreeSet<>();
        for (Map.Entry<FactKey, JsonArray> entry : views.entrySet()) {
            String source = TemporalGraphSchema.factId(entry.getKey());
            for (JsonElement element : entry.getValue()) {
                JsonObject item = element.getAsJsonObject();
                if (!item.get("mandatory").getAsBoolean()) {
                    String target = item.get("key").getAsString();
                    // Either endpoint can invalidate the dependency. Both directions are explicit.
                    result.add(source + "," + target);
                    result.add(target + "," + source);
                }
            }
        }
        return result;
    }

    JsonObject control(FactKey key) {
        JsonObject value = new JsonObject();
        value.addProperty("batchId", batchId);
        value.addProperty("maxIterations", options.getMaxIterations());
        if (fallbackIterationLimit > 0) {
            value.addProperty("fallbackIterationLimit", fallbackIterationLimit);
        }
        value.addProperty("viewChanged", !before.get(key).equals(after.get(key)));
        value.addProperty("viewDigest", new TemporalJsonCodec().digestJson(after.get(key)));
        return value;
    }

    List<String> getEdges() {
        Set<String> result = new TreeSet<>(oldEdges);
        result.addAll(newEdges);
        return new ArrayList<>(result);
    }

    JsonObject getViews() {
        JsonObject result = new JsonObject();
        after.forEach((key, view) -> result.add(TemporalGraphSchema.factId(key), view));
        return result;
    }

    TemporalPropagation getOptions() {
        return options;
    }

    JsonObject describe() {
        JsonObject result = new JsonObject();
        result.addProperty("batchId", batchId);
        result.addProperty("profile", options.getProfile().name());
        result.addProperty("validAt", options.getValidAt().toString());
        result.addProperty("systemAt", options.getSystemAt().toString());
        result.addProperty("topK", options.getTopK());
        result.addProperty("maxIterations", options.getMaxIterations());
        result.addProperty("candidateQueryEvaluations", before.size() + after.size());
        result.addProperty("candidatePairs", after.values().stream().mapToInt(JsonArray::size).sum());
        result.addProperty("candidateEdges", newEdges.size());
        result.addProperty("planningMode", "FULL_CANDIDATE_REBUILD");
        result.addProperty("rangeComplete", true);
        result.add("candidateViews", getViews());
        Set<String> removed = new TreeSet<>(oldEdges);
        removed.removeAll(newEdges);
        Set<String> added = new TreeSet<>(newEdges);
        added.removeAll(oldEdges);
        result.add("removedCandidateEdges", strings(removed));
        result.add("addedCandidateEdges", strings(added));
        return result;
    }

    int getGraphVertices() {
        return after.size() + eventCount;
    }

    int getFactKeys() {
        return after.size();
    }

    static JsonArray strings(Iterable<String> values) {
        JsonArray result = new JsonArray();
        values.forEach(value -> result.add(new com.google.gson.JsonPrimitive(value)));
        return result;
    }
}
