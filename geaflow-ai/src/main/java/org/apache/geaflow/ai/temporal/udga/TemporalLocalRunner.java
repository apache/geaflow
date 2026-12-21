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

import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.apache.geaflow.ai.temporal.codec.TemporalJsonCodec;
import org.apache.geaflow.ai.temporal.model.FactKey;
import org.apache.geaflow.ai.temporal.semantics.NormalizedMemoryEvent;
import org.apache.geaflow.cluster.system.ClusterMetaStore;
import org.apache.geaflow.common.config.Configuration;
import org.apache.geaflow.common.config.keys.DSLConfigKeys;
import org.apache.geaflow.common.config.keys.ExecutionConfigKeys;
import org.apache.geaflow.dsl.connector.file.FileConstants;
import org.apache.geaflow.dsl.runtime.QueryClient;
import org.apache.geaflow.dsl.runtime.QueryContext;
import org.apache.geaflow.dsl.runtime.engine.GQLPipeLine;
import org.apache.geaflow.env.Environment;
import org.apache.geaflow.env.EnvironmentFactory;
import org.apache.geaflow.file.FileConfigKeys;
import org.apache.geaflow.runtime.core.scheduler.resource.ScheduledWorkerManagerFactory;

/** Isolates each attempted transaction in its own Local Mode job and checkpoint directory. */
final class TemporalLocalRunner {

    private TemporalLocalRunner() {
    }

    static synchronized List<String> run(Path directory, Map<FactKey, FactKeyState> states,
                                         List<NormalizedMemoryEvent> events, int windowSize)
        throws Exception {
        return run(directory, states, events, windowSize, null);
    }

    static synchronized List<String> run(Path directory, Map<FactKey, FactKeyState> states,
                                         List<NormalizedMemoryEvent> events, int windowSize,
                                         TemporalPropagationPlan plan) throws Exception {
        return run(directory, states, events, windowSize, plan, false);
    }

    static synchronized List<String> runAudited(Path directory, Map<FactKey, FactKeyState> states,
                                                List<NormalizedMemoryEvent> events, int windowSize)
        throws Exception {
        return run(directory, states, events, windowSize, null, true);
    }

    private static List<String> run(Path directory, Map<FactKey, FactKeyState> states,
                                    List<NormalizedMemoryEvent> events, int windowSize,
                                    TemporalPropagationPlan plan, boolean audit) throws Exception {
        Files.createDirectories(directory);
        List<String> facts = new ArrayList<>();
        for (FactKeyState state : states.values()) {
            facts.add(TemporalGraphSchema.factId(state.getKey()) + ","
                + TemporalGraphSchema.encode(new TemporalJsonCodec().factKeyToJson(
                    state.getKey()).toString()) + "," + state.encode() + ","
                + (audit ? "audit:state:" + ((events.size() + windowSize - 1) / windowSize)
                    : plan == null ? "-" : TemporalGraphSchema.encode(plan.control(state.getKey()).toString())));
        }
        List<String> vertices = new ArrayList<>();
        List<String> edges = new ArrayList<>();
        int arrival = 0;
        for (NormalizedMemoryEvent event : events) {
            String id = TemporalGraphSchema.eventId(event.getEventId())
                + (audit ? ":attempt:" + arrival : "");
            vertices.add(id + "," + TemporalGraphSchema.encode(
                new TemporalJsonCodec().eventToJson(event).toString()) + ",-,"
                + (audit ? "audit:" + (arrival / windowSize + 1)
                    : plan == null ? "-" : TemporalGraphSchema.encode(plan.control(event.getFactKey()).toString())));
            edges.add(id + "," + TemporalGraphSchema.factId(event.getFactKey()));
            arrival++;
        }
        if (audit) {
            // Read-only pulses expose every persisted Row, including keys with no business input.
            edges.clear();
            for (FactKey key : states.keySet()) {
                vertices.add("audit-pulse:" + TemporalGraphSchema.factId(key) + ",-,-,audit:pulse");
            }
            for (int start = 0; start < events.size(); start += windowSize) {
                for (int index = start; index < Math.min(start + windowSize, events.size()); index++) {
                    NormalizedMemoryEvent event = events.get(index);
                    edges.add(TemporalGraphSchema.eventId(event.getEventId()) + ":attempt:" + index
                        + "," + TemporalGraphSchema.factId(event.getFactKey()));
                }
                for (FactKey key : states.keySet()) {
                    String id = "audit-pulse:" + TemporalGraphSchema.factId(key);
                    edges.add(id + "," + TemporalGraphSchema.factId(key));
                }
            }
        }
        Files.write(directory.resolve("facts.csv"), facts, StandardCharsets.UTF_8);
        Files.write(directory.resolve("events.csv"), vertices, StandardCharsets.UTF_8);
        Files.write(directory.resolve("edges.csv"), edges, StandardCharsets.UTF_8);
        Files.write(directory.resolve("candidates.csv"), plan == null
            ? java.util.Collections.emptyList() : plan.getEdges(), StandardCharsets.UTF_8);
        Environment environment = null;
        try (LocalModeResources resources = new LocalModeResources()) {
            try {
                environment = EnvironmentFactory.onLocalEnvironment();
                Map<String, String> config = new HashMap<>();
                config.put(DSLConfigKeys.GEAFLOW_DSL_QUERY_PATH.getKey(),
                    FileConstants.PREFIX_JAVA_RESOURCE + "/temporal/temporal_business.sql");
                config.put(ExecutionConfigKeys.JOB_APP_NAME.getKey(), "TemporalBusinessUdga");
                config.put(ExecutionConfigKeys.JOB_WORK_PATH.getKey(), directory.resolve("work").toString());
                config.put(FileConfigKeys.ROOT.getKey(), directory.resolve("state").toString());
                if (Boolean.getBoolean("temporal.benchmark.profile")) {
                    config.put(DSLConfigKeys.GEAFLOW_DSL_TABLE_PARALLELISM.getKey(), "1");
                    config.put(DSLConfigKeys.GEAFLOW_DSL_SOURCE_PARALLELISM.getKey(), "1");
                    config.put(ExecutionConfigKeys.CONTAINER_WORKER_NUM.getKey(), "16");
                    com.google.gson.JsonObject applied = new com.google.gson.JsonObject();
                    new java.util.TreeMap<>(config).forEach(applied::addProperty);
                    Files.write(directory.resolve("applied-config.json"),
                        java.util.Collections.singletonList(applied.toString()), StandardCharsets.UTF_8);
                }
                if (audit) {
                    // Audited RULE_ONLY delivery is one hop; the third round verifies quiescence.
                    config.put(DSLConfigKeys.GEAFLOW_DSL_MAX_TRAVERSAL.getKey(), "3");
                } else if (plan != null) {
                    config.put(DSLConfigKeys.GEAFLOW_DSL_MAX_TRAVERSAL.getKey(),
                        String.valueOf(plan.getOptions().getMaxIterations() + 1L));
                }
                environment.getEnvironmentContext().withConfig(config);
                GQLPipeLine pipeline = new GQLPipeLine(environment, 0);
                pipeline.setPipelineHook(new Inputs(directory, audit ? windowSize + states.size() : windowSize));
                pipeline.execute();
                List<String> rows = new ArrayList<>();
                Map<String, String> finalAuditRows = new java.util.TreeMap<>();
                try (Stream<Path> paths = Files.walk(directory.resolve("results"))) {
                    for (Path path : (Iterable<Path>) paths.filter(Files::isRegularFile)::iterator) {
                        if (!path.getFileName().toString().startsWith(".")) {
                            if (audit) {
                                try (Stream<String> lines = Files.lines(path, StandardCharsets.UTF_8)) {
                                    lines.forEach(line -> {
                                        if (line.endsWith(",WINDOW_RESULT") || line.endsWith(",WINDOW_STATE")) {
                                            rows.add(line);
                                        } else if (line.endsWith(",RESULT")) {
                                            finalAuditRows.put(line.substring(0, line.indexOf(',')), line);
                                        }
                                    });
                                }
                            } else {
                                rows.addAll(Files.readAllLines(path, StandardCharsets.UTF_8));
                            }
                        }
                    }
                }
                rows.addAll(finalAuditRows.values());
                return rows;
            } finally {
                try {
                    if (environment != null) {
                        environment.shutdown();
                    }
                } finally {
                    ClusterMetaStore.close();
                    ScheduledWorkerManagerFactory.clear();
                }
            }
        }
    }

    private static final class Inputs implements GQLPipeLine.GQLPipelineHook, Serializable {

        private static final long serialVersionUID = 1L;
        private final String directory;
        private final int windowSize;

        private Inputs(Path directory, int windowSize) {
            this.directory = directory.toAbsolutePath().toString().replace('\\', '/');
            this.windowSize = windowSize;
        }

        @Override
        public String rewriteScript(String script, Configuration configuration) {
            return script.replace("${root}", directory)
                .replace("${windowSize}", Integer.toString(windowSize));
        }

        @Override
        public void beforeExecute(QueryClient client, QueryContext context) {
            if (Boolean.getBoolean("temporal.benchmark.profile")) {
                context.setTraversalParallelism(1);
                if (context.getTraversalParallelism() != 1) {
                    throw new IllegalStateException("Benchmark traversal parallelism was not applied");
                }
            }
        }

        @Override
        public void afterExecute(QueryClient client, QueryContext context) {
        }
    }
}
