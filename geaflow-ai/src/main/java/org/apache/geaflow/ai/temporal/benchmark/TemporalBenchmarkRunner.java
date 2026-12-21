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
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.google.gson.JsonPrimitive;
import com.google.gson.stream.JsonReader;
import com.google.gson.stream.JsonToken;
import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.Reader;
import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.TimeoutException;
import org.apache.geaflow.ai.temporal.api.QueryMode;
import org.apache.geaflow.ai.temporal.benchmark.TemporalBenchmarkMethods.Method;
import org.apache.geaflow.ai.temporal.benchmark.TemporalBenchmarkMethods.Session;
import org.apache.geaflow.ai.temporal.benchmark.TemporalBenchmarkMethods.Update;
import org.apache.geaflow.ai.temporal.benchmark.TemporalBenchmarkQueries.Query;
import org.apache.geaflow.ai.temporal.codec.TemporalJsonCodec;
import org.apache.geaflow.ai.temporal.semantics.CanonicalSnapshot;
import org.apache.geaflow.ai.temporal.semantics.NormalizedMemoryEvent;

/** Correctness runs precede a separate measurement JVM; external reference work is never timed. */
public final class TemporalBenchmarkRunner {

    private static final TemporalJsonCodec CODEC = new TemporalJsonCodec();
    private static final String TRIAL_HEADER = "phase,trial,submitted,accepted,duplicates,queries,supported,correct,"
        + "update_wall_ns,query_wall_ns,init_wall_ns,method_wall_ns,scenario_wall_ns,heap_sampled_peak_bytes,"
        + "heap_sample_count,gc_count,gc_ms,rss_hwm_process_bytes,tp,fp,fn,fallback_batches,new_batches";
    private static final String BATCH_HEADER = "phase,trial,batch,end,submitted,accepted,duplicates,lossy_noops,path,"
        + "wall_ns,driver_cpu_ns,heap_before_bytes,heap_after_bytes,active_vertices,graph_vertices,active_fact_keys,"
        + "graph_fact_keys,sent_messages,received_messages,iterations,replayed_events,restored_events,updated_fact_keys,"
        + "worker_process_cpu_ns,worker_process_calls";
    private static final String QUERY_HEADER = "phase,trial,query_id,mode,requested_after_attempt,executed_after_commit_end,"
        + "supported,correct,wall_ns,driver_cpu_ns,tp,fp,fn,true_negative";

    private TemporalBenchmarkRunner() {
    }

    public static void verify(TemporalBenchmarkConfig config, Method method, int scale, int batchSize,
                              Path output) throws Exception {
        config.requireEnvironment();
        emptyDirectory(output);
        List<NormalizedMemoryEvent> events = events(config, scale);
        List<Query> queries = TemporalBenchmarkQueries.generate(events, config.queryCount, SyntheticEventGenerator.MASTER_SEED);
        JsonObject reference = new JsonObject();
        JsonArray batches = new JsonArray();
        reference.add("batches", batches);
        reference.addProperty("configSha256", config.sha256());
        reference.addProperty("coverage", "FULL_PREFIX");
        reference.addProperty("method", method.name());
        reference.addProperty("scale", scale);
        reference.addProperty("actualAttempts", events.size());
        reference.addProperty("batchSize", batchSize);
        reference.addProperty("queryPlanSha256", querySha(queries));
        reference.addProperty("inputEventsSha256", eventSha(events));
        long started = System.nanoTime();
        heartbeat(output, "VERIFY", 0);
        int queryIndex = 0;
        Path partial = output.resolve("reference.partial.json");
        try (ReferenceWriter answers = new ReferenceWriter(partial);
             BufferedWriter timings = csv(output.resolve("verify-timings.csv"), "end,stage,wall_ns");
             BufferedWriter profiles = Files.newBufferedWriter(output.resolve("verify-profiles.jsonl"), StandardCharsets.UTF_8);
             Session actual = TemporalBenchmarkMethods.open(method, output.resolve("local"), config)) {
            for (int start = 0; start < events.size(); start += batchSize) {
                deadline(started, config);
                int end = Math.min(start + batchSize, events.size());
                markBatch(output, start, end);
                long phaseStarted = System.nanoTime();
                final Update update = actual.apply(events.subList(start, end));
                verifyTiming(timings, end, "METHOD_UPDATE", phaseStarted);
                phaseStarted = System.nanoTime();
                CanonicalSnapshot expected = new org.apache.geaflow.ai.temporal.oracle.FullReplayOracle()
                    .replayToSnapshot(events.subList(0, end));
                verifyTiming(timings, end, "ORACLE_REFERENCE", phaseStarted);
                phaseStarted = System.nanoTime();
                if (exact(method) && !expected.equals(update.snapshot)) {
                    write(output.resolve("expected.json"), CODEC.snapshotToJson(expected));
                    write(output.resolve("actual.json"), CODEC.snapshotToJson(update.snapshot));
                    writePrefix(output, events, end);
                    throw new IllegalStateException("Snapshot mismatch at prefix " + end);
                }
                verifyTiming(timings, end, "SNAPSHOT_COMPARE", phaseStarted);
                phaseStarted = System.nanoTime();
                JsonObject batch = new JsonObject();
                batch.addProperty("end", end);
                batch.addProperty("accepted", update.accepted);
                batch.addProperty("oracleDigest", TemporalBenchmarkMetrics.digest(expected));
                batches.add(batch);
                verifyTiming(timings, end, "REFERENCE_DIGEST", phaseStarted);
                phaseStarted = System.nanoTime();
                long exportNanos = 0;
                while (queryIndex < queries.size() && queries.get(queryIndex).afterAttempt <= end) {
                    Query query = queries.get(queryIndex++);
                    JsonObject answer = query.toJson();
                    answer.addProperty("executed_after_commit_end", end);
                    answer.addProperty("answer", TemporalBenchmarkMetrics.answer(expected, query,
                        TemporalBenchmarkMethods.select(expected, query)));
                    JsonArray conflicts = new JsonArray();
                    TemporalBenchmarkMetrics.conflicts(expected, query)
                        .forEach(pair -> conflicts.add(new com.google.gson.JsonPrimitive(pair)));
                    answer.add("conflicts", conflicts);
                    String observed = TemporalBenchmarkMetrics.answer(actual.snapshot(), query, actual.query(query));
                    if (exact(method) && !answer.get("answer").getAsString().equals(observed)) {
                        write(output.resolve("query-diff.json"), answer);
                        writePrefix(output, events, end);
                        throw new IllegalStateException("Query mismatch: " + query.id);
                    }
                    long exportStarted = System.nanoTime();
                    answers.add(answer);
                    exportNanos += System.nanoTime() - exportStarted;
                }
                long flushStarted = System.nanoTime();
                answers.flush();
                exportNanos += System.nanoTime() - flushStarted;
                phaseStarted += exportNanos;
                verifyTiming(timings, end, "QUERY_COMPARE", phaseStarted);
                row(timings, end, "REFERENCE_EXPORT", exportNanos);
                timings.flush();
                JsonObject observation = new JsonObject();
                observation.addProperty("end", end);
                observation.add("details", update.details());
                CODEC.writeJson(observation, profiles);
                profiles.write("\n");
                profiles.flush();
            }
            reference.addProperty("verifiedBatches", batches.size());
            reference.addProperty("verifiedQueries", queryIndex);
            reference.addProperty("finalOracleDigest", batches.get(batches.size() - 1)
                .getAsJsonObject().get("oracleDigest").getAsString());
            reference.addProperty("status", "PASSED");
            deadline(started, config);
            answers.finish(reference);
        }
        Files.move(partial, output.resolve("reference.json"));
    }

    public static void measure(TemporalBenchmarkConfig config, Method method, int scale, int batchSize,
                               Path referencePath, Path output) throws Exception {
        final long preparationStarted = System.nanoTime();
        config.requireEnvironment();
        emptyDirectory(output);
        write(output.resolve("config.json"), config.toJson());
        List<NormalizedMemoryEvent> events = events(config, scale);
        List<Query> queries = TemporalBenchmarkQueries.generate(events, config.queryCount, SyntheticEventGenerator.MASTER_SEED);
        Path copiedReference = output.resolve("reference.json");
        Files.copy(referencePath, copiedReference);
        JsonObject reference = readReferenceMetadata(copiedReference);
        if (!"PASSED".equals(reference.get("status").getAsString())
            || !config.sha256().equals(reference.get("configSha256").getAsString())
            || !method.name().equals(reference.get("method").getAsString())
            || scale != reference.get("scale").getAsInt() || batchSize != reference.get("batchSize").getAsInt()
            || !eventSha(events).equals(reference.get("inputEventsSha256").getAsString())
            || !querySha(queries).equals(reference.get("queryPlanSha256").getAsString())) {
            throw new IllegalArgumentException("Reference does not match frozen cell");
        }
        JsonObject preparation = new JsonObject();
        preparation.addProperty("inputAndReferencePreparationWallNanos", System.nanoTime() - preparationStarted);
        preparation.addProperty("jvmUptimeMillisAtEndOfPreparation", ManagementFactory.getRuntimeMXBean().getUptime());
        write(output.resolve("preparation.json"), preparation);
        JsonObject result = new JsonObject();
        try (BufferedWriter trials = csv(output.resolve("trials.csv"), TRIAL_HEADER);
             BufferedWriter batches = csv(output.resolve("batches.csv"), BATCH_HEADER);
             BufferedWriter queryRows = csv(output.resolve("queries.csv"), QUERY_HEADER);
             BufferedWriter profiles = Files.newBufferedWriter(output.resolve("profiles.jsonl"), StandardCharsets.UTF_8);
             ReferenceQueries expected = new ReferenceQueries(copiedReference)) {
            for (int trial = 0; trial < config.warmups + config.measurements; trial++) {
                String phase = trial < config.warmups ? "WARMUP" : "MEASURE";
                int index = trial < config.warmups ? trial : trial - config.warmups;
                heartbeat(output, phase, index);
                expected.reset();
                final long scenario = System.nanoTime();
                long gcCount = gc(false);
                long gcMillis = gc(true);
                long initStart = System.nanoTime();
                try (Session session = TemporalBenchmarkMethods.open(method, output.resolve("local/" + trial), config);
                     HeapSampler heap = new HeapSampler()) {
                    final long init = System.nanoTime() - initStart;
                    long updateTime = 0;
                    long queryTime = 0;
                    int accepted = 0;
                    int supported = 0;
                    int correct = 0;
                    int queryIndex = 0;
                    int batchIndex = 0;
                    int fallback = 0;
                    int newBatches = 0;
                    long[] confusion = new long[3];
                    for (int start = 0; start < events.size(); start += batchSize) {
                        deadline(scenario, config);
                        int end = Math.min(start + batchSize, events.size());
                        markBatch(output, start, end);
                        final long beforeHeap = usedHeap();
                        long beforeCpu = cpu();
                        long wallStart = System.nanoTime();
                        Update update = session.apply(events.subList(start, end));
                        long wall = System.nanoTime() - wallStart;
                        final Long updateCpu = difference(beforeCpu, cpu());
                        final long afterHeap = usedHeap();
                        updateTime += wall;
                        accepted += update.accepted;
                        fallback += "ORACLE_FALLBACK".equals(update.path()) ? 1 : 0;
                        newBatches += update.accepted > 0 ? 1 : 0;
                        JsonObject stats = update.details().has("statistics")
                            ? update.details().getAsJsonObject("statistics") : new JsonObject();
                        JsonObject profile = update.details().has("profile")
                            ? update.details().getAsJsonObject("profile") : new JsonObject();
                        JsonObject local = profile.has("session") ? profile.getAsJsonObject("session") : new JsonObject();
                        row(batches, phase, index, batchIndex, end, end - start, update.accepted, update.duplicates,
                            update.lossyNoops, update.path(), wall, updateCpu, beforeHeap, afterHeap,
                            number(stats, "activeVertices"), number(stats, "graphVertices"),
                            number(stats, "activeFactKeys"), number(stats, "graphFactKeys"),
                            number(stats, "sentMessages"), number(stats, "receivedMessages"), number(stats, "iterations"),
                            number(stats, "replayedEvents"), number(stats, "restoredEvents"), number(stats, "updatedFactKeys"),
                            number(local, "workerProcessCpuNanos"), number(local, "workerProcessCalls"));
                        JsonObject observation = new JsonObject();
                        observation.addProperty("phase", phase);
                        observation.addProperty("trial", index);
                        observation.addProperty("batch", batchIndex);
                        observation.add("coordinatorPhases", profile);
                        JsonObject candidateWork = new JsonObject();
                        for (String field : new String[] {"activeEdges", "candidatePairs", "candidateEdges", "candidateQueryEvaluations"}) {
                            candidateWork.add(field, stats.get(field));
                        }
                        observation.add("candidateWork", candidateWork);
                        if (update.details().has("fallback")) {
                            observation.add("fallback", update.details().get("fallback"));
                        }
                        if (update.details().has("timingsNanos")) {
                            observation.add("nestedCoordinatorTimings", update.details().get("timingsNanos"));
                        }
                        CODEC.writeJson(observation, profiles);
                        profiles.write("\n");
                        if (update.accepted != reference.getAsJsonArray("batches").get(batchIndex)
                            .getAsJsonObject().get("accepted").getAsInt()) {
                            throw new IllegalStateException("Accepted-event count changed between trials");
                        }
                        batchIndex++;
                        while (queryIndex < queries.size() && queries.get(queryIndex).afterAttempt <= end) {
                            final Query query = queries.get(queryIndex);
                            final JsonObject gold = expected.next();
                            queryIndex++;
                            beforeCpu = cpu();
                            wallStart = System.nanoTime();
                            List<org.apache.geaflow.ai.temporal.model.MemoryFactVersion> versions = session.query(query);
                            wall = System.nanoTime() - wallStart;
                            final Long queryCpu = difference(beforeCpu, cpu());
                            String answer = TemporalBenchmarkMetrics.answer(session.snapshot(), query, versions);
                            boolean available = versions != null;
                            boolean equal = available && gold.get("answer").getAsString().equals(answer);
                            supported += available ? 1 : 0;
                            correct += equal ? 1 : 0;
                            if (exact(method) && !equal) {
                                gold.addProperty("actualAnswer", answer);
                                gold.addProperty("actualSnapshotDigest", TemporalBenchmarkMetrics.digest(session.snapshot()));
                                write(output.resolve("query-diff.json"), gold);
                                throw new IllegalStateException("Measured query differs: " + query.id);
                            }
                            long[] counts = new long[3];
                            if (query.mode == QueryMode.CURRENT) {
                                Set<String> positive = new TreeSet<>();
                                gold.getAsJsonArray("conflicts").forEach(value -> positive.add(value.getAsString()));
                                counts = TemporalBenchmarkMetrics.confusion(positive,
                                    TemporalBenchmarkMetrics.conflicts(session.snapshot(), query));
                                for (int part = 0; part < 3; part++) {
                                    confusion[part] += counts[part];
                                }
                            }
                            queryTime += available ? wall : 0;
                            row(queryRows, phase, index, query.id, query.mode, query.afterAttempt, end,
                                available ? 1 : 0, equal ? 1 : 0, available ? wall : null,
                                available ? queryCpu : null, counts[0], counts[1], counts[2],
                                query.mode == QueryMode.CURRENT && counts[0] + counts[1] + counts[2] == 0 ? 1 : 0);
                        }
                        batches.flush();
                        queryRows.flush();
                        profiles.flush();
                    }
                    expected.requireEnd();
                    if (exact(method) && !TemporalBenchmarkMetrics.digest(session.snapshot())
                        .equals(reference.get("finalOracleDigest").getAsString())) {
                        throw new IllegalStateException("Measured final snapshot differs");
                    }
                    deadline(scenario, config);
                    heap.sample();
                    row(trials, phase, index, events.size(), accepted, events.size() - accepted,
                        queryIndex, supported, correct, updateTime, queryTime, init, init + updateTime + queryTime,
                        System.nanoTime() - scenario, heap.peak, heap.samples, gc(false) - gcCount,
                        gc(true) - gcMillis, rssHighWater(), confusion[0], confusion[1], confusion[2], fallback, newBatches);
                    trials.flush();
                }
            }
            result.addProperty("status", "COMPLETED");
        } catch (Exception | OutOfMemoryError error) {
            result.addProperty("status", error instanceof TimeoutException ? "TIMEOUT"
                : error instanceof OutOfMemoryError ? "OOM" : "FAILED");
            result.addProperty("error", error.toString());
            write(output.resolve("result.json"), result);
            if (!(error instanceof OutOfMemoryError)) {
                writePrefix(output, events, read(output.resolve("progress.json")).get("attemptedEnd").getAsInt());
            }
            throw error;
        }
        reference = null;
        write(output.resolve("result.json"), result);
        write(output.resolve("summary.json"), summarize(output));
    }

    /** Recomputes summaries from CSV, refusing partial trials or missing query/batch records. */
    public static JsonObject summarize(Path output) throws IOException {
        TemporalBenchmarkConfig config = TemporalBenchmarkConfig.fromJson(read(output.resolve("config.json")));
        final List<Map<String, String>> trials = records(output.resolve("trials.csv"), TRIAL_HEADER);
        final JsonObject reference = readReferenceMetadata(output.resolve("reference.json"));
        if (!"PASSED".equals(reference.get("status").getAsString())
            || !config.sha256().equals(reference.get("configSha256").getAsString())
            || !"FULL_PREFIX".equals(reference.get("coverage").getAsString())
            || reference.getAsJsonArray("queries").size() != config.queryCount
            || reference.get("verifiedQueries").getAsInt() != config.queryCount
            || reference.get("verifiedBatches").getAsInt() != reference.getAsJsonArray("batches").size()) {
            throw new IOException("Reference gate does not match frozen configuration");
        }
        final Map<String, RawTrial> raw = new HashMap<>();
        final List<Long> batchTimes = new ArrayList<>();
        final Map<String, List<Long>> queryTimes = new HashMap<>();
        streamRecords(output.resolve("batches.csv"), BATCH_HEADER, record -> {
            RawTrial trial = raw.computeIfAbsent(record.get("phase") + ":" + record.get("trial"), key -> new RawTrial());
            if (trial.batches >= reference.getAsJsonArray("batches").size()) {
                throw new IOException("Extra batch records");
            }
            JsonObject expected = reference.getAsJsonArray("batches").get(trial.batches).getAsJsonObject();
            long end = positive(record, "end");
            long submitted = positive(record, "submitted");
            long accepted = positive(record, "accepted");
            long duplicates = positive(record, "duplicates");
            if (positive(record, "batch") != trial.batches || end != expected.get("end").getAsLong()
                || accepted != expected.get("accepted").getAsLong() || submitted != end - trial.end
                || accepted + duplicates != submitted) {
                throw new IOException("Batch records do not match verified prefixes");
            }
            trial.end = end;
            trial.batches++;
            trial.accepted += accepted;
            trial.submitted += submitted;
            trial.duplicates += duplicates;
            long wall = positive(record, "wall_ns");
            trial.updateWall += wall;
            trial.fallback += "ORACLE_FALLBACK".equals(record.get("path")) ? 1 : 0;
            trial.newBatches += accepted > 0 ? 1 : 0;
            if ("MEASURE".equals(record.get("phase"))) {
                batchTimes.add(wall);
            }
        });
        streamRecords(output.resolve("queries.csv"), QUERY_HEADER, record -> {
            RawTrial trial = raw.computeIfAbsent(record.get("phase") + ":" + record.get("trial"), key -> new RawTrial());
            if (trial.queries >= config.queryCount) {
                throw new IOException("Extra query records");
            }
            JsonObject expected = reference.getAsJsonArray("queries").get(trial.queries).getAsJsonObject();
            for (String field : new String[] {"query_id", "mode", "requested_after_attempt", "executed_after_commit_end"}) {
                if (!expected.get(field).getAsString().equals(record.get(field))) {
                    throw new IOException("Query records do not match frozen plan: " + field);
                }
            }
            long supported = positive(record, "supported");
            long correct = positive(record, "correct");
            if (supported > 1 || correct > supported) {
                throw new IOException("Invalid query availability/accuracy");
            }
            trial.queries++;
            trial.supported += supported;
            trial.correct += correct;
            trial.tp += positive(record, "tp");
            trial.fp += positive(record, "fp");
            trial.fn += positive(record, "fn");
            if (supported == 1) {
                long wall = positive(record, "wall_ns");
                trial.queryWall += wall;
                if ("MEASURE".equals(record.get("phase"))) {
                    queryTimes.computeIfAbsent(record.get("mode"), key -> new ArrayList<>()).add(wall);
                }
            } else if (!"NA".equals(record.get("wall_ns")) || !"NA".equals(record.get("driver_cpu_ns"))) {
                throw new IOException("Unsupported query latency must be NA");
            }
        });
        final JsonObject summary = new JsonObject();
        boolean complete = Files.isRegularFile(output.resolve("result.json"))
            && "COMPLETED".equals(read(output.resolve("result.json")).get("status").getAsString());
        Set<String> trialIds = new TreeSet<>();
        int warmups = 0;
        int measurements = 0;
        List<Long> update = new ArrayList<>();
        List<Long> scenario = new ArrayList<>();
        long attempts = 0;
        long unique = 0;
        long supported = 0;
        long correct = 0;
        long queryCount = 0;
        long fallback = 0;
        long newBatches = 0;
        long heapPeak = 0;
        long tp = 0;
        long fp = 0;
        long fn = 0;
        for (Map<String, String> trial : trials) {
            String id = trial.get("phase") + ":" + trial.get("trial");
            if (!trialIds.add(id)) {
                throw new IOException("Duplicate trial: " + id);
            }
            RawTrial observations = raw.get(id);
            if (observations == null || observations.batches != reference.getAsJsonArray("batches").size()
                || observations.queries != config.queryCount) {
                throw new IOException("Incomplete raw records for " + id);
            }
            Map<String, Long> totals = new HashMap<>();
            totals.put("submitted", observations.submitted);
            totals.put("accepted", observations.accepted);
            totals.put("duplicates", observations.duplicates);
            totals.put("queries", (long) observations.queries);
            totals.put("supported", observations.supported);
            totals.put("correct", observations.correct);
            totals.put("update_wall_ns", observations.updateWall);
            totals.put("query_wall_ns", observations.queryWall);
            totals.put("tp", observations.tp);
            totals.put("fp", observations.fp);
            totals.put("fn", observations.fn);
            totals.put("fallback_batches", observations.fallback);
            totals.put("new_batches", observations.newBatches);
            for (Map.Entry<String, Long> total : totals.entrySet()) {
                if (positive(trial, total.getKey()) != total.getValue()) {
                    throw new IOException("Trial totals disagree with raw data: " + id + " " + total.getKey());
                }
            }
            long trialIndex = positive(trial, "trial");
            if (trialIndex >= ("WARMUP".equals(trial.get("phase")) ? config.warmups : config.measurements)) {
                throw new IOException("Trial index is outside frozen protocol");
            }
            if ("WARMUP".equals(trial.get("phase"))) {
                warmups++;
                continue;
            }
            if (!"MEASURE".equals(trial.get("phase"))) {
                throw new IOException("Unknown trial phase");
            }
            measurements++;
            update.add(Long.parseLong(trial.get("update_wall_ns")));
            scenario.add(Long.parseLong(trial.get("method_wall_ns")));
            attempts += Long.parseLong(trial.get("submitted"));
            unique += Long.parseLong(trial.get("accepted"));
            supported += Long.parseLong(trial.get("supported"));
            correct += Long.parseLong(trial.get("correct"));
            queryCount += Long.parseLong(trial.get("queries"));
            fallback += Long.parseLong(trial.get("fallback_batches"));
            newBatches += Long.parseLong(trial.get("new_batches"));
            heapPeak = Math.max(heapPeak, Long.parseLong(trial.get("heap_sampled_peak_bytes")));
            tp += Long.parseLong(trial.get("tp"));
            fp += Long.parseLong(trial.get("fp"));
            fn += Long.parseLong(trial.get("fn"));
        }
        complete &= warmups == config.warmups && measurements == config.measurements && trialIds.equals(raw.keySet());
        // Partial-trial samples remain in CSV but cannot enter complete-cell distributions.
        if (!complete) {
            batchTimes.clear();
            queryTimes.clear();
        }
        summary.addProperty("status", complete ? "COMPLETED" : "INSUFFICIENT_REPETITIONS");
        summary.addProperty("formalComparable", complete && config.formal);
        summary.addProperty("configSha256", config.sha256());
        summary.addProperty("method", reference.get("method").getAsString());
        summary.addProperty("scale", reference.get("scale").getAsInt());
        summary.addProperty("actualAttemptsPerTrial", reference.get("actualAttempts").getAsInt());
        summary.addProperty("batchSize", reference.get("batchSize").getAsInt());
        summary.addProperty("inputEventsSha256", reference.get("inputEventsSha256").getAsString());
        summary.addProperty("queryPlanSha256", reference.get("queryPlanSha256").getAsString());
        summary.addProperty("warmupTrials", warmups);
        summary.addProperty("measuredTrials", measurements);
        summary.addProperty("submittedAttempts", attempts);
        summary.addProperty("uniqueEvents", unique);
        summary.addProperty("queryRequests", queryCount);
        summary.addProperty("supportedQueries", supported);
        summary.addProperty("correctQueries", correct);
        summary.addProperty("queryCoverage", queryCount == 0 ? null : (double) supported / queryCount);
        summary.addProperty("fullTaskAccuracy", queryCount == 0 ? null : (double) correct / queryCount);
        summary.addProperty("supportedAccuracy", supported == 0 ? null : (double) correct / supported);
        summary.add("conflictMicro", TemporalBenchmarkMetrics.conflictScore(tp, fp, fn));
        summary.addProperty("heapSampledPeakBytes", heapPeak);
        summary.addProperty("fallbackBatches", fallback);
        summary.addProperty("newEventBatches", newBatches);
        summary.addProperty("fallbackRateAllBatches", batchTimes.isEmpty() ? null : (double) fallback / batchTimes.size());
        summary.addProperty("fallbackRateNewEventBatches", newBatches == 0 ? null : (double) fallback / newBatches);
        summary.add("batchE2eWallNanos", distribution(complete ? batchTimes : java.util.Collections.emptyList()));
        summary.add("sequenceUpdateWallNanos", distribution(complete ? update : java.util.Collections.emptyList()));
        summary.add("sequenceMethodWallNanos", distribution(complete ? scenario : java.util.Collections.emptyList()));
        JsonObject latency = new JsonObject();
        for (QueryMode mode : QueryMode.values()) {
            latency.add(mode.name(), distribution(complete ? queryTimes.getOrDefault(mode.name(),
                java.util.Collections.emptyList()) : java.util.Collections.emptyList()));
        }
        summary.add("queryE2eWallNanos", latency);
        long totalUpdate = update.stream().mapToLong(Long::longValue).sum();
        summary.addProperty("attemptsPerSecond", complete && totalUpdate > 0 ? attempts * 1e9 / totalUpdate : null);
        summary.addProperty("uniqueEventsPerSecond", complete && totalUpdate > 0 ? unique * 1e9 / totalUpdate : null);
        summary.addProperty("computeComparison", "UNAVAILABLE: driver CPU and worker process callback CPU have different coverage");
        return summary;
    }

    private static JsonObject distribution(List<Long> values) {
        JsonObject result = new JsonObject();
        result.addProperty("samples", values.size());
        result.addProperty("p50", TemporalBenchmarkMetrics.quantile(values, 0.5));
        result.addProperty("p95", TemporalBenchmarkMetrics.quantile(values, 0.95));
        return result;
    }

    static List<NormalizedMemoryEvent> events(TemporalBenchmarkConfig config, int scale) {
        List<NormalizedMemoryEvent> events = TemporalStressWorkload.generate(SyntheticEventGenerator.MASTER_SEED, scale, config.scenario).getEvents();
        return config.attemptLimit == 0 ? events : events.subList(0, Math.min(config.attemptLimit, events.size()));
    }

    private static void verifyTiming(BufferedWriter writer, int end, String stage, long started) throws IOException {
        row(writer, end, stage, System.nanoTime() - started);
        writer.flush();
    }

    private static boolean exact(Method method) {
        return method == Method.UDGA || method == Method.FULL_REPLAY_ORACLE;
    }

    private static String querySha(List<Query> queries) {
        StringBuilder text = new StringBuilder();
        queries.forEach(query -> text.append(query.toJson()).append('\n'));
        return ClimateFeverDataset.sha256(text.toString().getBytes(StandardCharsets.UTF_8));
    }

    private static String eventSha(List<NormalizedMemoryEvent> events) {
        StringBuilder text = new StringBuilder();
        events.forEach(event -> text.append(CODEC.eventToJson(event)).append('\n'));
        return ClimateFeverDataset.sha256(text.toString().getBytes(StandardCharsets.UTF_8));
    }

    private static Number number(JsonObject value, String name) {
        return value.has(name) && !value.get(name).isJsonNull() ? value.get(name).getAsNumber() : null;
    }

    private static void deadline(long started, TemporalBenchmarkConfig config) throws TimeoutException {
        if (System.nanoTime() - started > java.util.concurrent.TimeUnit.SECONDS.toNanos(config.trialTimeoutSeconds)) {
            throw new TimeoutException("Complete sequence exceeded frozen trial deadline");
        }
    }

    static void heartbeat(Path output, String phase, int trial) throws IOException {
        JsonObject state = new JsonObject();
        state.addProperty("phase", phase);
        state.addProperty("trial", trial);
        state.addProperty("startedEpochMillis", System.currentTimeMillis());
        write(output.resolve("progress.json"), state);
    }

    private static void markBatch(Path output, int start, int end) throws IOException {
        JsonObject state = read(output.resolve("progress.json"));
        state.addProperty("attemptedStart", start);
        state.addProperty("attemptedEnd", end);
        write(output.resolve("progress.json"), state);
    }

    static void write(Path path, JsonElement value) throws IOException {
        try (BufferedWriter writer = Files.newBufferedWriter(path, StandardCharsets.UTF_8)) {
            CODEC.writeJson(value, writer);
            writer.write("\n");
        }
    }

    static JsonObject read(Path path) throws IOException {
        // Match the legacy UTF-8 replacement behavior without retaining whole-file byte/char buffers.
        try (Reader input = new BufferedReader(new InputStreamReader(Files.newInputStream(path), StandardCharsets.UTF_8))) {
            return CODEC.readObject(input);
        }
    }

    static JsonObject readReferenceMetadata(Path path) throws IOException {
        try (Reader input = new BufferedReader(new InputStreamReader(Files.newInputStream(path), StandardCharsets.UTF_8))) {
            return CODEC.readObject(input, Collections.singleton("answer"));
        }
    }

    private static final class ReferenceWriter implements AutoCloseable {
        private final BufferedWriter writer;
        private boolean first = true;

        private ReferenceWriter(Path partial) throws IOException {
            writer = Files.newBufferedWriter(partial, StandardCharsets.UTF_8);
            writer.write("{\"queries\":[");
        }

        private void add(JsonObject answer) throws IOException {
            if (!first) {
                writer.write(',');
            }
            CODEC.writeJson(answer, writer);
            first = false;
        }

        private void flush() throws IOException {
            writer.flush();
        }

        private void finish(JsonObject metadata) throws IOException {
            writer.write(']');
            for (Map.Entry<String, JsonElement> field : metadata.entrySet()) {
                writer.write(',');
                CODEC.writeJson(new JsonPrimitive(field.getKey()), writer);
                writer.write(':');
                CODEC.writeJson(field.getValue(), writer);
            }
            writer.write("}\n");
        }

        @Override
        public void close() throws IOException {
            writer.close();
        }
    }

    private static final class ReferenceQueries implements AutoCloseable {
        private final Path path;
        private JsonReader reader;

        private ReferenceQueries(Path path) {
            this.path = path;
        }

        private void reset() throws IOException {
            close();
            reader = new JsonReader(new BufferedReader(new InputStreamReader(Files.newInputStream(path), StandardCharsets.UTF_8)));
            reader.setLenient(false);
            reader.beginObject();
            while (reader.hasNext()) {
                if ("queries".equals(reader.nextName())) {
                    reader.beginArray();
                    return;
                }
                reader.skipValue();
            }
            throw new IOException("Missing reference queries");
        }

        private JsonObject next() throws IOException {
            if (!reader.hasNext()) {
                throw new IOException("Missing reference query");
            }
            // The owned reference copy was strictly validated before this sequential pass.
            return new JsonParser().parse(reader).getAsJsonObject();
        }

        private void requireEnd() throws IOException {
            if (reader.hasNext()) {
                throw new IOException("Extra reference queries");
            }
            reader.endArray();
            while (reader.hasNext()) {
                reader.nextName();
                reader.skipValue();
            }
            reader.endObject();
            if (reader.peek() != JsonToken.END_DOCUMENT) {
                throw new IOException("Trailing reference content");
            }
        }

        @Override
        public void close() throws IOException {
            if (reader != null) {
                reader.close();
                reader = null;
            }
        }
    }

    static void emptyDirectory(Path directory) throws IOException {
        Files.createDirectories(directory);
        try (java.util.stream.Stream<Path> files = Files.list(directory)) {
            if (files.findAny().isPresent()) {
                throw new IllegalArgumentException("Output must be empty: " + directory);
            }
        }
    }

    private static void writePrefix(Path output, List<NormalizedMemoryEvent> events, int end) throws IOException {
        try (BufferedWriter writer = Files.newBufferedWriter(output.resolve("failure-prefix.jsonl"), StandardCharsets.UTF_8)) {
            for (NormalizedMemoryEvent event : events.subList(0, end)) {
                writer.write(CODEC.eventToJson(event) + "\n");
            }
        }
    }

    private static BufferedWriter csv(Path path, String header) throws IOException {
        BufferedWriter writer = Files.newBufferedWriter(path, StandardCharsets.UTF_8);
        writer.write(header + "\n");
        writer.flush();
        return writer;
    }

    private static void row(BufferedWriter writer, Object... fields) throws IOException {
        List<String> cells = new ArrayList<>();
        for (Object field : fields) {
            String text = field == null ? "NA" : field.toString();
            if (text.contains(",") || text.contains("\n") || text.contains("\r")) {
                throw new IOException("Non-scalar CSV cell");
            }
            cells.add(text);
        }
        writer.write(String.join(",", cells) + "\n");
    }

    private static List<Map<String, String>> records(Path path, String header) throws IOException {
        List<Map<String, String>> result = new ArrayList<>();
        if (!Files.exists(path)) {
            return result;
        }
        List<String> lines = Files.readAllLines(path, StandardCharsets.UTF_8);
        if (lines.isEmpty() || !header.equals(lines.get(0))) {
            throw new IOException("Unexpected CSV header: " + path);
        }
        String[] columns = header.split(",");
        for (String line : lines.subList(1, lines.size())) {
            String[] cells = line.split(",", -1);
            if (cells.length != columns.length) {
                throw new IOException("Truncated CSV row: " + path);
            }
            Map<String, String> record = new HashMap<>();
            for (int index = 0; index < columns.length; index++) {
                record.put(columns[index], cells[index]);
            }
            result.add(record);
        }
        return result;
    }

    private interface RecordConsumer {
        void accept(Map<String, String> row) throws IOException;
    }

    private static void streamRecords(Path path, String header, RecordConsumer consumer) throws IOException {
        if (!Files.exists(path)) {
            return;
        }
        try (java.io.BufferedReader reader = Files.newBufferedReader(path, StandardCharsets.UTF_8)) {
            if (!header.equals(reader.readLine())) {
                throw new IOException("Unexpected CSV header: " + path);
            }
            String[] columns = header.split(",");
            String line;
            while ((line = reader.readLine()) != null) {
                String[] cells = line.split(",", -1);
                if (cells.length != columns.length) {
                    throw new IOException("Truncated CSV row: " + path);
                }
                Map<String, String> row = new HashMap<>();
                for (int index = 0; index < columns.length; index++) {
                    row.put(columns[index], cells[index]);
                }
                consumer.accept(row);
            }
        }
    }

    private static long positive(Map<String, String> row, String field) throws IOException {
        try {
            long value = Long.parseLong(row.get(field));
            if (value < 0) {
                throw new NumberFormatException("Negative value");
            }
            return value;
        } catch (NumberFormatException error) {
            throw new IOException("Invalid numeric field " + field, error);
        }
    }

    private static final class RawTrial {
        private int batches;
        private int queries;
        private long end;
        private long accepted;
        private long submitted;
        private long duplicates;
        private long supported;
        private long correct;
        private long updateWall;
        private long queryWall;
        private long tp;
        private long fp;
        private long fn;
        private long fallback;
        private long newBatches;
    }

    private static long usedHeap() {
        return ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed();
    }

    private static long cpu() {
        java.lang.management.ThreadMXBean threads = ManagementFactory.getThreadMXBean();
        return threads.isCurrentThreadCpuTimeSupported() && threads.isThreadCpuTimeEnabled()
            ? threads.getCurrentThreadCpuTime() : -1;
    }

    private static Long difference(long before, long after) {
        return before < 0 || after < 0 ? null : after - before;
    }

    private static long gc(boolean millis) {
        return ManagementFactory.getGarbageCollectorMXBeans().stream()
            .mapToLong(bean -> millis ? bean.getCollectionTime() : bean.getCollectionCount())
            .filter(value -> value >= 0).sum();
    }

    private static Long rssHighWater() {
        try {
            for (String line : Files.readAllLines(java.nio.file.Paths.get("/proc/self/status"), StandardCharsets.UTF_8)) {
                if (line.startsWith("VmHWM:")) {
                    return Long.parseLong(line.substring(6).trim().split("\\s+")[0]) * 1024;
                }
            }
        } catch (IOException ignored) {
            return null;
        }
        return null;
    }

    private static final class HeapSampler implements AutoCloseable {
        private volatile boolean running = true;
        private volatile long peak;
        private volatile long samples;
        private final Thread thread;

        private HeapSampler() {
            sample();
            thread = new Thread(() -> {
                while (running) {
                    sample();
                    try {
                        Thread.sleep(20);
                    } catch (InterruptedException stopped) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                }
            }, "temporal-heap-sampler");
            thread.setDaemon(true);
            thread.start();
        }

        private synchronized void sample() {
            peak = Math.max(peak, usedHeap());
            samples++;
        }

        @Override
        public void close() throws InterruptedException {
            running = false;
            thread.interrupt();
            thread.join();
        }
    }
}
