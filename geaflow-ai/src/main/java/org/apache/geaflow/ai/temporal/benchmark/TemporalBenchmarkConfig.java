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
import java.lang.management.ManagementFactory;
import java.util.List;
import org.apache.geaflow.ai.temporal.candidate.RetrievalProfile;
import org.apache.geaflow.ai.temporal.udga.FallbackPolicy;
import org.apache.geaflow.ai.temporal.udga.TemporalPropagation;

/** Frozen protocol shared by the parent and every isolated JVM. */
public final class TemporalBenchmarkConfig {

    public final RetrievalProfile candidateProfile;
    public final double activeRatio;
    public final String scenario;
    private final boolean ablation;
    public final boolean formal;
    public final int warmups;
    public final int measurements;
    public final int queryCount;
    public final int attemptLimit;
    public final long trialTimeoutSeconds;
    public final long budgetSeconds;

    public TemporalBenchmarkConfig(boolean formal, int warmups, int measurements, int queryCount,
                                   int attemptLimit, long trialTimeoutSeconds, long budgetSeconds) {
        this(formal, warmups, measurements, queryCount, attemptLimit, trialTimeoutSeconds, budgetSeconds,
            RetrievalProfile.RULE_ONLY, 0.2, "TEMPLATE_V1", false);
    }

    private TemporalBenchmarkConfig(boolean formal, int warmups, int measurements, int queryCount,
                                    int attemptLimit, long trialTimeoutSeconds, long budgetSeconds,
                                    RetrievalProfile profile, double activeRatio, String scenario, boolean ablation) {
        if (profile == null || !profile.isCandidateStrategy()) {
            throw new IllegalArgumentException("A candidate strategy is required");
        }
        new FallbackPolicy(activeRatio, 20, 10);
        TemporalStressWorkload.Scenario.valueOf(scenario);
        this.candidateProfile = profile;
        this.activeRatio = activeRatio;
        this.scenario = scenario;
        this.ablation = ablation;
        if (warmups < 0 || measurements < 1 || queryCount < 3 || queryCount % 3 != 0
            || attemptLimit < 0 || trialTimeoutSeconds < 1 || budgetSeconds < 1
            || trialTimeoutSeconds > 86400 || budgetSeconds > 604800) {
            throw new IllegalArgumentException("Invalid benchmark configuration");
        }
        if (formal && (warmups != 5 || measurements != 20 || queryCount != 900 || attemptLimit != 0)) {
            throw new IllegalArgumentException("Formal protocol requires 5+20, 900 queries and complete input");
        }
        this.formal = formal;
        this.warmups = warmups;
        this.measurements = measurements;
        this.queryCount = queryCount;
        this.attemptLimit = attemptLimit;
        this.trialTimeoutSeconds = trialTimeoutSeconds;
        this.budgetSeconds = budgetSeconds;
    }

    public static TemporalBenchmarkConfig formal(long trialTimeoutSeconds, long budgetSeconds) {
        return new TemporalBenchmarkConfig(true, 5, 20, 900, 0, trialTimeoutSeconds, budgetSeconds);
    }

    public static TemporalBenchmarkConfig smoke() {
        return new TemporalBenchmarkConfig(false, 1, 2, 72, 24, 120, 900);
    }

    public TemporalBenchmarkConfig ablation(RetrievalProfile profile, double ratio, String scenario) {
        return new TemporalBenchmarkConfig(formal, warmups, measurements, queryCount, attemptLimit,
            trialTimeoutSeconds, budgetSeconds, profile, ratio, scenario, true);
    }

    public TemporalPropagation propagation() {
        return new TemporalPropagation(candidateProfile, java.time.Instant.parse("2024-06-02T00:00:00Z"),
            java.time.Instant.parse("2025-01-01T00:00:00Z"), 10, 64);
    }

    public FallbackPolicy fallbackPolicy() {
        return new FallbackPolicy(activeRatio, 20, 10);
    }

    public JsonObject toJson() {
        JsonObject value = new JsonObject();
        value.addProperty("protocol", ablation ? "temporal-ablation-v1" : "temporal-four-method-v1");
        if (ablation) {
            value.addProperty("scenario", scenario);
            value.addProperty("generatorVersion", TemporalStressWorkload.version(scenario));
        }
        value.addProperty("baselineSemantics", "lossy-current-v2; legacy replay unchanged");
        value.addProperty("queryPlan", TemporalBenchmarkQueries.VERSION);
        value.addProperty("formal", formal);
        value.addProperty("warmups", warmups);
        value.addProperty("measurements", measurements);
        value.addProperty("queryCount", queryCount);
        value.addProperty("attemptLimit", attemptLimit);
        value.addProperty("trialTimeoutSeconds", trialTimeoutSeconds);
        value.addProperty("budgetSeconds", budgetSeconds);
        value.addProperty("seed", SyntheticEventGenerator.MASTER_SEED);
        value.addProperty("candidateProfile", candidateProfile.name());
        value.addProperty("topK", 10);
        value.addProperty("validAt", "2024-06-02T00:00:00Z");
        value.addProperty("systemAt", "2025-01-01T00:00:00Z");
        value.addProperty("activeRatioThresholdExclusive", activeRatio);
        value.addProperty("fallbackIterationsExclusive", 20);
        value.addProperty("messageMultiplierExclusive", 10);
        value.addProperty("applicationIterations", 64);
        value.addProperty("runtimeIterations", 65);
        value.addProperty("shards", 1);
        value.addProperty("dataParallelism", 1);
        value.addProperty("workers", 16);
        value.addProperty("heapSamplePeriodMillis", 20);
        value.addProperty("forks", 1);
        value.addProperty("loggingRootLevel", "WARN");
        value.addProperty("quantile", "nearest-rank ceil(p*n), 1-based; no mean of quantiles");
        value.addProperty("cpuCoverage", "driver thread and UDGA process callbacks separately; no total compute speedup");
        return value;
    }

    public static TemporalBenchmarkConfig fromJson(JsonObject value) {
        TemporalBenchmarkConfig config = new TemporalBenchmarkConfig(value.get("formal").getAsBoolean(),
            value.get("warmups").getAsInt(), value.get("measurements").getAsInt(),
            value.get("queryCount").getAsInt(), value.get("attemptLimit").getAsInt(),
            value.get("trialTimeoutSeconds").getAsLong(), value.get("budgetSeconds").getAsLong());
        if ("temporal-ablation-v1".equals(value.get("protocol").getAsString())) {
            config = config.ablation(RetrievalProfile.valueOf(value.get("candidateProfile").getAsString()),
                value.get("activeRatioThresholdExclusive").getAsDouble(), value.get("scenario").getAsString());
        }
        if (!config.toJson().equals(value)) {
            throw new IllegalArgumentException("Unsupported or modified frozen protocol");
        }
        return config;
    }

    public void requireEnvironment() {
        if (!formal) {
            return;
        }
        List<String> arguments = ManagementFactory.getRuntimeMXBean().getInputArguments();
        if (!System.getProperty("java.version").startsWith("1.8.")
            || !System.getProperty("os.name").toLowerCase(java.util.Locale.ROOT).contains("linux")
            || !"UTC".equals(java.util.TimeZone.getDefault().getID())
            || !arguments.contains("-Xms2g") || !arguments.contains("-Xmx2g")
            || !arguments.contains("-XX:+UseG1GC")) {
            throw new IllegalStateException("Formal benchmark requires Linux, Java 8, UTC, -Xms2g -Xmx2g -XX:+UseG1GC");
        }
    }

    public String sha256() {
        return ClimateFeverDataset.sha256(toJson().toString().getBytes(java.nio.charset.StandardCharsets.UTF_8));
    }
}
