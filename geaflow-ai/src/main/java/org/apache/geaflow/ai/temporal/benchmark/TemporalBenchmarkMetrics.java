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

import com.google.common.io.BaseEncoding;
import com.google.gson.JsonArray;
import com.google.gson.JsonNull;
import com.google.gson.JsonObject;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.security.DigestOutputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import org.apache.commons.io.output.NullOutputStream;
import org.apache.geaflow.ai.temporal.codec.TemporalJsonCodec;
import org.apache.geaflow.ai.temporal.model.FactKey;
import org.apache.geaflow.ai.temporal.model.MemoryFactVersion;
import org.apache.geaflow.ai.temporal.model.VersionRelation;
import org.apache.geaflow.ai.temporal.model.VersionRelationType;
import org.apache.geaflow.ai.temporal.semantics.CanonicalSnapshot;

/** Metrics use logical values for current answers, exact versions for temporal answers. */
public final class TemporalBenchmarkMetrics {

    private static final TemporalJsonCodec CODEC = new TemporalJsonCodec();

    private TemporalBenchmarkMetrics() {
    }

    public static Long quantile(List<Long> samples, double probability) {
        if (!(probability > 0 && probability <= 1)) {
            throw new IllegalArgumentException("Probability must be in (0, 1]");
        }
        if (samples.isEmpty()) {
            return null;
        }
        List<Long> sorted = new ArrayList<>(samples);
        Collections.sort(sorted);
        if (sorted.get(0) < 0) {
            throw new IllegalArgumentException("Negative duration");
        }
        return sorted.get((int) Math.ceil(probability * sorted.size()) - 1);
    }

    public static JsonObject conflictScore(long tp, long fp, long fn) {
        if (tp < 0 || fp < 0 || fn < 0) {
            throw new IllegalArgumentException("Negative conflict count");
        }
        JsonObject score = new JsonObject();
        score.addProperty("tp", tp);
        score.addProperty("fp", fp);
        score.addProperty("fn", fn);
        score.add("precision", tp + fp == 0 ? JsonNull.INSTANCE : new com.google.gson.JsonPrimitive((double) tp / (tp + fp)));
        score.add("recall", tp + fn == 0 ? JsonNull.INSTANCE : new com.google.gson.JsonPrimitive((double) tp / (tp + fn)));
        score.add("f1", 2 * tp + fp + fn == 0 ? JsonNull.INSTANCE
            : new com.google.gson.JsonPrimitive(2.0 * tp / (2 * tp + fp + fn)));
        return score;
    }

    public static String digest(CanonicalSnapshot snapshot) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            try (Writer output = new BufferedWriter(new OutputStreamWriter(
                new DigestOutputStream(NullOutputStream.NULL_OUTPUT_STREAM, digest), StandardCharsets.UTF_8))) {
                CODEC.writeSnapshot(snapshot, output);
            }
            return BaseEncoding.base16().lowerCase().encode(digest.digest());
        } catch (IOException | NoSuchAlgorithmException exception) {
            throw new IllegalStateException("Cannot digest canonical snapshot", exception);
        }
    }

    public static String answer(CanonicalSnapshot snapshot, TemporalBenchmarkQueries.Query query,
                                List<MemoryFactVersion> versions) {
        if (versions == null) {
            return "UNSUPPORTED";
        }
        TreeSet<String> values = new TreeSet<>();
        for (MemoryFactVersion version : versions) {
            values.add(query.mode == org.apache.geaflow.ai.temporal.api.QueryMode.CURRENT
                ? logical(query.key, version) : CODEC.versionToJson(query.key, version,
                    snapshot.getGeneratingEventIds().get(version.getId())).toString());
        }
        // Release sorted fragments while joining, before the final complete String copy.
        int length = 2;
        for (String value : values) {
            length = Math.addExact(length, Math.addExact(value.length(), 2));
        }
        StringBuilder answer = new StringBuilder(values.isEmpty() ? 2 : length - 2);
        answer.append('[');
        boolean first = true;
        while (!values.isEmpty()) {
            if (!first) {
                answer.append(", ");
            }
            answer.append(values.pollFirst());
            first = false;
        }
        return answer.append(']').toString();
    }

    public static Set<String> conflicts(CanonicalSnapshot snapshot, TemporalBenchmarkQueries.Query query) {
        Map<String, String> visible = new HashMap<>();
        for (MemoryFactVersion version : new org.apache.geaflow.ai.temporal.query.TemporalQueryService()
            .current(snapshot.getState(), query.key, query.validAt)) {
            visible.put(version.getId(), logical(query.key, version));
        }
        Set<String> pairs = new TreeSet<>();
        for (VersionRelation relation : snapshot.getState().getRelations()) {
            String left = visible.get(relation.getFromVersionId());
            String right = visible.get(relation.getToVersionId());
            if (relation.getType() == VersionRelationType.CONFLICTS_WITH && left != null && right != null
                && !left.equals(right)) {
                JsonArray pair = new JsonArray();
                pair.add(new com.google.gson.JsonPrimitive(left.compareTo(right) < 0 ? left : right));
                pair.add(new com.google.gson.JsonPrimitive(left.compareTo(right) < 0 ? right : left));
                pairs.add(pair.toString());
            }
        }
        return pairs;
    }

    public static long[] confusion(Set<String> expected, Set<String> actual) {
        Set<String> common = new HashSet<>(expected);
        common.retainAll(actual);
        return new long[] {common.size(), actual.size() - common.size(), expected.size() - common.size()};
    }

    private static String logical(FactKey key, MemoryFactVersion version) {
        JsonArray value = new JsonArray();
        value.add(CODEC.factKeyToJson(key));
        value.add(new com.google.gson.JsonPrimitive(version.getFact().getLiteralValue().isPresent() ? "LITERAL" : "ENTITY_REF"));
        value.add(new com.google.gson.JsonPrimitive(version.getFact().getLiteralValue()
            .orElseGet(() -> version.getFact().getTarget().get().getId())));
        return value.toString();
    }
}
