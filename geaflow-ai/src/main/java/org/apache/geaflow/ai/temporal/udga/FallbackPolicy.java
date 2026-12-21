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
import java.math.BigDecimal;
import java.util.Optional;

/** Strict publication-time bounds over actual local execution statistics. */
public final class FallbackPolicy {

    private final double maxActiveRatio;
    private final int maxIterations;
    private final double messageMultiplier;

    public FallbackPolicy(double maxActiveRatio, int maxIterations, double messageMultiplier) {
        if (!Double.isFinite(maxActiveRatio) || maxActiveRatio < 0 || maxActiveRatio > 1
            || maxIterations <= 0 || maxIterations == Integer.MAX_VALUE
            || !Double.isFinite(messageMultiplier) || messageMultiplier < 0) {
            throw new IllegalArgumentException("Invalid fallback thresholds");
        }
        this.maxActiveRatio = maxActiveRatio;
        this.maxIterations = maxIterations;
        this.messageMultiplier = messageMultiplier;
    }

    public static FallbackPolicy defaults() {
        return new FallbackPolicy(0.2, 20, 10);
    }

    public int getMaxIterations() {
        return maxIterations;
    }

    public JsonObject toJson() {
        JsonObject value = new JsonObject();
        value.addProperty("maxActiveRatio", maxActiveRatio);
        value.addProperty("maxIterations", maxIterations);
        value.addProperty("messageMultiplier", messageMultiplier);
        return value;
    }

    public Optional<FallbackRequired> evaluate(JsonObject statistics) {
        long vertices = statistics.get("graphVertices").getAsLong();
        long active = statistics.get("activeVertices").getAsLong();
        long iterations = statistics.get("iterations").getAsLong();
        long messages = statistics.get("sentMessages").getAsLong();
        if (vertices < 0 || active < 0 || active > vertices || iterations < 0 || messages < 0) {
            throw new IllegalArgumentException("Invalid execution counts");
        }
        String stop = statistics.get("stopReason").getAsString();
        if ("INCOMPLETE_MESSAGES".equals(stop)
            || statistics.has("messagesComplete") && !statistics.get("messagesComplete").getAsBoolean()) {
            throw new IllegalStateException("Local execution has incomplete message receipts");
        }
        JsonArray triggers = new JsonArray();
        exceed(triggers, "ACTIVE_VERTICES", active, BigDecimal.valueOf(vertices)
            .multiply(BigDecimal.valueOf(maxActiveRatio)), "POST_LOCAL");
        exceed(triggers, "ITERATIONS", iterations, BigDecimal.valueOf(maxIterations),
            "FALLBACK_REQUIRED".equals(stop) ? "KERNEL" : "POST_LOCAL");
        exceed(triggers, "MESSAGES", messages, BigDecimal.valueOf(vertices)
            .multiply(BigDecimal.valueOf(messageMultiplier)), "POST_LOCAL");
        if ("ITERATION_LIMIT".equals(stop)) {
            JsonObject trigger = new JsonObject();
            trigger.addProperty("reason", "LOCAL_ITERATION_LIMIT");
            trigger.addProperty("actual", iterations);
            trigger.addProperty("detectedAt", "KERNEL");
            if (statistics.has("maxIterations")) {
                trigger.add("limit", statistics.get("maxIterations"));
            }
            triggers.add(trigger);
        }
        if (statistics.has("rangeComplete") && !statistics.get("rangeComplete").getAsBoolean()) {
            JsonObject trigger = new JsonObject();
            trigger.addProperty("reason", "RANGE_UNDETERMINED");
            trigger.addProperty("detectedAt", "PLANNER");
            triggers.add(trigger);
        }
        if (triggers.size() == 0) {
            return Optional.empty();
        }
        JsonObject report = new JsonObject();
        report.addProperty("decisionAt", "POST_LOCAL_PRE_PUBLICATION");
        report.add("policy", toJson());
        report.add("statistics", statistics);
        report.add("triggers", triggers);
        return Optional.of(new FallbackRequired(report));
    }

    private static void exceed(JsonArray triggers, String reason, long actual, BigDecimal limit,
                               String detectedAt) {
        if (BigDecimal.valueOf(actual).compareTo(limit) > 0) {
            JsonObject trigger = new JsonObject();
            trigger.addProperty("reason", reason);
            trigger.addProperty("actual", actual);
            trigger.addProperty("limit", limit);
            trigger.addProperty("detectedAt", detectedAt);
            triggers.add(trigger);
        }
    }
}
