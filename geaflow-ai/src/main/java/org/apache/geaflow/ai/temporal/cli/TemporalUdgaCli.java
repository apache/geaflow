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

package org.apache.geaflow.ai.temporal.cli;

import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import java.io.BufferedReader;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.geaflow.ai.temporal.api.QueryMode;
import org.apache.geaflow.ai.temporal.api.QueryResult;
import org.apache.geaflow.ai.temporal.candidate.RetrievalProfile;
import org.apache.geaflow.ai.temporal.codec.TemporalJsonCodec;
import org.apache.geaflow.ai.temporal.model.FactKey;
import org.apache.geaflow.ai.temporal.model.MemoryFactVersion;
import org.apache.geaflow.ai.temporal.semantics.EventNormalizer;
import org.apache.geaflow.ai.temporal.semantics.NormalizedMemoryEvent;
import org.apache.geaflow.ai.temporal.semantics.TemporalValidationException;
import org.apache.geaflow.ai.temporal.udga.BatchCoordinator;
import org.apache.geaflow.ai.temporal.udga.FallbackPolicy;
import org.apache.geaflow.ai.temporal.udga.TemporalBatchResult;
import org.apache.geaflow.ai.temporal.udga.TemporalPropagation;

/** Explicit experimental subcommands, dispatched by TemporalMemoryCli's udga prefix. */
public final class TemporalUdgaCli {

    private final TemporalJsonCodec codec = new TemporalJsonCodec();
    private BatchCoordinator coordinator;

    public int run(String[] args, PrintStream out, PrintStream err) {
        coordinator = null;
        try {
            if (args == null || args.length == 0) {
                throw TemporalMemoryCli.invalid("Expected udga replay, apply-batch, query, candidates, trace or validate");
            }
            JsonObject result;
            switch (args[0]) {
                case "replay":
                case "apply-batch":
                    result = mutate(args[0], TemporalMemoryCli.options(args, "input", "output", "run", "work-dir",
                        "profile", "top-k", "valid-at", "system-at", "active-ratio", "iteration-limit",
                        "message-multiplier", "local-iterations"));
                    break;
                case "query":
                    result = query(TemporalMemoryCli.options(args, "run", "mode", "subject", "predicate", "scope",
                        "valid-at", "system-at", "output"));
                    break;
                case "candidates":
                    result = candidates(TemporalMemoryCli.options(args, "run", "mode", "subject", "predicate", "scope",
                        "valid-at", "system-at", "text", "top-k", "profile"));
                    break;
                case "trace":
                    Map<String, String> trace = TemporalMemoryCli.options(args, "run", "id");
                    coordinator = load(trace);
                    result = coordinator.trace(trace.get("id"));
                    break;
                case "validate":
                    coordinator = load(TemporalMemoryCli.options(args, "run"));
                    result = TemporalMemoryCli.json();
                    result.addProperty("valid", true);
                    result.addProperty("revision", coordinator.getRevision());
                    result.add("violations", new JsonArray());
                    break;
                default:
                    throw TemporalMemoryCli.invalid("Unknown udga command: " + args[0]);
            }
            out.println(codec.toJson(result));
            return 0;
        } catch (InputFailure failure) {
            JsonObject error = TemporalMemoryCli.error(failure.code, failure.getCause().getMessage());
            error.addProperty("input", failure.input.toString());
            error.addProperty("line", failure.line);
            err.println(codec.toJson(error));
            return 2;
        } catch (TemporalValidationException failure) {
            err.println(codec.toJson(error(failure.getCode().name(), failure.getMessage())));
            return 2;
        } catch (IllegalArgumentException failure) {
            err.println(codec.toJson(error("REJECT_INPUT", failure.getMessage())));
            return 2;
        } catch (Exception failure) {
            err.println(codec.toJson(error("REJECT_EXECUTION", failure.getMessage())));
            return 3;
        }
    }

    private JsonObject error(String code, String message) {
        JsonObject error = TemporalMemoryCli.error(code, message);
        if (coordinator != null) {
            error.add("attempt", coordinator.getLastAttempt());
        }
        return error;
    }

    private JsonObject mutate(String command, Map<String, String> options) throws Exception {
        RetrievalProfile profile = RetrievalProfile.valueOf(options.getOrDefault("profile", "RULE_BM25"));
        int topK = Integer.parseInt(options.getOrDefault("top-k", "10"));
        int localIterations = Integer.parseInt(options.getOrDefault("local-iterations", "64"));
        final FallbackPolicy policy = new FallbackPolicy(Double.parseDouble(options.getOrDefault("active-ratio", "0.2")),
            Integer.parseInt(options.getOrDefault("iteration-limit", "20")),
            Double.parseDouble(options.getOrDefault("message-multiplier", "10")));
        Instant validAt = options.containsKey("valid-at")
            ? TemporalRunStore.parseTime(options.get("valid-at"), "valid-at") : null;
        Instant systemAt = options.containsKey("system-at")
            ? TemporalRunStore.parseTime(options.get("system-at"), "system-at") : null;
        // Validate before reading input or starting a runtime job.
        new TemporalPropagation(profile, validAt == null ? Instant.EPOCH : validAt,
            systemAt == null ? Instant.EPOCH : systemAt, topK, localIterations);
        boolean replay = "replay".equals(command);
        if (options.containsKey(replay ? "run" : "output")) {
            throw TemporalMemoryCli.invalid(replay ? "udga replay uses --output" : "udga apply-batch updates --run");
        }
        Path input = Paths.get(TemporalMemoryCli.required(options, "input"));
        Path run = Paths.get(TemporalMemoryCli.required(options, replay ? "output" : "run"));
        TemporalMemoryCli.distinct(input, run, "input and run must refer to different files");
        Path work = workDirectory(run, options.get("work-dir"));
        List<NormalizedMemoryEvent> events = read(input);
        coordinator = replay ? new BatchCoordinator(work) : BatchCoordinator.load(work, run);
        List<NormalizedMemoryEvent> all = new ArrayList<>(coordinator.getSnapshot().getEvents());
        all.addAll(events);
        if (validAt == null) {
            validAt = all.stream().map(event -> event.getValidTime().getStart()).max(Instant::compareTo)
                .orElse(Instant.EPOCH);
        }
        if (systemAt == null) {
            systemAt = all.stream().map(NormalizedMemoryEvent::getRecordedAt).max(Instant::compareTo)
                .orElse(Instant.EPOCH);
        }
        TemporalBatchResult committed = coordinator.applyBatchAndSave(events,
            new TemporalPropagation(profile, validAt, systemAt, topK, localIterations), policy, run);
        JsonObject result = committed.toJson();
        result.addProperty("run", run.toAbsolutePath().normalize().toString());
        return result;
    }

    private List<NormalizedMemoryEvent> read(Path input) throws Exception {
        List<NormalizedMemoryEvent> events = new ArrayList<>();
        try (BufferedReader reader = Files.newBufferedReader(input, StandardCharsets.UTF_8)) {
            String line;
            int number = 0;
            while ((line = reader.readLine()) != null) {
                number++;
                try {
                    events.add(codec.decodeEvent(line));
                } catch (RuntimeException failure) {
                    throw new InputFailure(input, number, failure);
                }
            }
        }
        return events;
    }

    private BatchCoordinator load(Map<String, String> options) throws Exception {
        Path run = Paths.get(TemporalMemoryCli.required(options, "run"));
        return BatchCoordinator.load(workDirectory(run, null), run);
    }

    private static Path workDirectory(Path run, String configured) {
        return configured == null ? run.toAbsolutePath().resolveSibling("." + run.getFileName() + ".udga-work")
            : Paths.get(configured);
    }

    private JsonObject query(Map<String, String> options) throws Exception {
        QueryMode mode = QueryMode.valueOf(TemporalMemoryCli.required(options, "mode"));
        final FactKey key = key(options);
        final Instant validAt = TemporalRunStore.parseTime(TemporalMemoryCli.required(options, "valid-at"), "valid-at");
        Instant systemAt = systemAt(options);
        if ((mode == QueryMode.AS_OF) != (systemAt != null)) {
            throw TemporalMemoryCli.invalid("system-at is required only for AS_OF");
        }
        Path run = Paths.get(TemporalMemoryCli.required(options, "run"));
        Path output = options.containsKey("output") ? Paths.get(options.get("output")) : null;
        if (output != null) {
            TemporalMemoryCli.distinct(run, output, "run and query output must refer to different files");
        }
        coordinator = load(options);
        QueryResult query = coordinator.query(mode, key, validAt, systemAt);
        JsonObject result = TemporalMemoryCli.json();
        result.addProperty("queryId", query.getTrace().getId());
        result.addProperty("mode", mode.name());
        result.addProperty("revision", coordinator.getRevision());
        JsonArray versions = new JsonArray();
        for (MemoryFactVersion version : query.getVersions()) {
            versions.add(codec.versionToJson(EventNormalizer.normalizeFactKey(key), version,
                coordinator.getSnapshot().getGeneratingEventIds().get(version.getId())));
        }
        result.add("versions", versions);
        result.add("trace", query.getTrace().toJson());
        coordinator.save(run);
        if (output != null) {
            TemporalRunStore.writeAtomic(output, codec.toJson(result));
        }
        return result;
    }

    private JsonObject candidates(Map<String, String> options) throws Exception {
        QueryMode mode = QueryMode.valueOf(TemporalMemoryCli.required(options, "mode"));
        final FactKey key = key(options);
        final Instant validAt = TemporalRunStore.parseTime(TemporalMemoryCli.required(options, "valid-at"), "valid-at");
        Instant systemAt = systemAt(options);
        if ((mode == QueryMode.AS_OF) != (systemAt != null)) {
            throw TemporalMemoryCli.invalid("system-at is required only for AS_OF");
        }
        int topK = Integer.parseInt(options.getOrDefault("top-k", "20"));
        if (topK <= 0) {
            throw TemporalMemoryCli.invalid("top-k must be positive");
        }
        RetrievalProfile profile = RetrievalProfile.valueOf(options.getOrDefault("profile", "BASELINE"));
        coordinator = load(options);
        return coordinator.candidates(mode, key, TemporalMemoryCli.required(options, "text"), validAt, systemAt,
            topK, profile).toJson();
    }

    private static FactKey key(Map<String, String> options) {
        return new FactKey(TemporalMemoryCli.required(options, "subject"), TemporalMemoryCli.required(options, "predicate"),
            TemporalMemoryCli.required(options, "scope"));
    }

    private static Instant systemAt(Map<String, String> options) {
        return options.containsKey("system-at") ? TemporalRunStore.parseTime(options.get("system-at"), "system-at") : null;
    }

    private static final class InputFailure extends RuntimeException {
        private final Path input;
        private final int line;
        private final String code;

        private InputFailure(Path input, int line, RuntimeException cause) {
            super(cause);
            this.input = input;
            this.line = line;
            this.code = cause instanceof TemporalValidationException
                ? ((TemporalValidationException) cause).getCode().name() : "REJECT_INPUT";
        }
    }
}
