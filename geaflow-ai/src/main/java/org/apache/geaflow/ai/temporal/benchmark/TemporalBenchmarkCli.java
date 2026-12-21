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
import com.google.gson.JsonObject;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import org.apache.geaflow.ai.temporal.benchmark.TemporalBenchmarkMethods.Method;

/** Explicit isolated benchmark command; daily tests never trigger the formal matrix. */
public final class TemporalBenchmarkCli {

    private TemporalBenchmarkCli() {
    }

    public static void main(String[] args) throws Exception {
        if (args.length == 4 && "stress".equals(args[0])) {
            TemporalStressWorkload.generate(SyntheticEventGenerator.MASTER_SEED, Integer.parseInt(args[2]), args[1])
                .write(Paths.get(args[3]));
            return;
        }
        if (args.length == 3 && "ablation-plan".equals(args[0])) {
            if (!"formal".equals(args[2]) && !"smoke".equals(args[2])) {
                throw new IllegalArgumentException("Plan mode must be formal or smoke");
            }
            ablationPlan(Paths.get(args[1]), "formal".equals(args[2]));
            return;
        }
        if (args.length == 2 && "recompute".equals(args[0])) {
            System.out.println(TemporalBenchmarkRunner.summarize(Paths.get(args[1])));
            return;
        }
        if (args.length == 7 && ("verify".equals(args[0]) || "measure".equals(args[0]))) {
            org.apache.logging.log4j.core.config.Configurator.setRootLevel(org.apache.logging.log4j.Level.WARN);
            org.apache.log4j.Logger.getRootLogger().setLevel(org.apache.log4j.Level.WARN);
            TemporalBenchmarkConfig config = TemporalBenchmarkConfig.fromJson(TemporalBenchmarkRunner.read(Paths.get(args[1])));
            Method method = Method.valueOf(args[2]);
            int scale = Integer.parseInt(args[3]);
            int batch = Integer.parseInt(args[4]);
            if (batch != 1 && batch != 100 && batch != 1000) {
                throw new IllegalArgumentException("Batch must be 1, 100 or 1000");
            }
            TemporalBenchmarkRunner.emptyDirectory(Paths.get(args[6]));
            try {
                if ("verify".equals(args[0])) {
                    TemporalBenchmarkRunner.verify(config, method, scale, batch, Paths.get(args[6]));
                } else {
                    TemporalBenchmarkRunner.measure(config, method, scale, batch, Paths.get(args[5]), Paths.get(args[6]));
                }
            } catch (Exception | OutOfMemoryError error) {
                JsonObject failure = new JsonObject();
                failure.addProperty("status", error instanceof OutOfMemoryError ? "OOM"
                    : error instanceof java.util.concurrent.TimeoutException ? "TIMEOUT" : "FAILED");
                failure.addProperty("error", error.toString());
                Path output = Paths.get(args[6]);
                Files.createDirectories(output);
                TemporalBenchmarkRunner.write(output.resolve("failure.json"), failure);
                throw error;
            }
            return;
        }
        if (args.length == 2 && "smoke".equals(args[0])) {
            if (!matrix(TemporalBenchmarkConfig.smoke(), Paths.get(args[1]))) {
                throw new IllegalStateException("Smoke matrix failed; inspect matrix.csv");
            }
            return;
        }
        if (args.length == 3 && "pilot".equals(args[0])) {
            int batch = Integer.parseInt(args[2]);
            if (batch != 1 && batch != 100 && batch != 1000) {
                throw new IllegalArgumentException("Pilot batch must be 1, 100 or 1000");
            }
            if (!matrix(new TemporalBenchmarkConfig(false, 0, 1, 900, 0, 1800, 7200),
                Paths.get(args[1]), new int[] {1000}, new int[] {batch})) {
                System.exit(2);
            }
            return;
        }
        if ((args.length == 2 || args.length == 4) && "matrix".equals(args[0])) {
            long budget = args.length == 4 ? Long.parseLong(args[2]) : 86400;
            long timeout = args.length == 4 ? Long.parseLong(args[3]) : 1800;
            if (!matrix(TemporalBenchmarkConfig.formal(timeout, budget), Paths.get(args[1]))) {
                System.err.println("Matrix is incomplete; statuses and partial raw samples are retained.");
                System.exit(2);
            }
            return;
        }
        throw new IllegalArgumentException("Usage: TemporalBenchmarkCli ablation-plan output formal|smoke | stress scenario scale output"
            + " | smoke output | pilot output batchSize | matrix output [budgetSeconds trialTimeoutSeconds] | recompute measured-cell");
    }

    public static void ablationPlan(Path output, boolean formal) throws Exception {
        TemporalBenchmarkRunner.emptyDirectory(output);
        TemporalBenchmarkConfig base = formal ? TemporalBenchmarkConfig.formal(600, 7200) : TemporalBenchmarkConfig.smoke();
        JsonArray cells = new JsonArray();
        for (org.apache.geaflow.ai.temporal.candidate.RetrievalProfile profile
            : org.apache.geaflow.ai.temporal.candidate.RetrievalProfile.values()) {
            if (!profile.isCandidateStrategy()) {
                continue;
            }
            for (double ratio : profile == org.apache.geaflow.ai.temporal.candidate.RetrievalProfile.RULE_ONLY
                ? new double[] {0.05, 0.2, 0.5} : new double[] {0.2}) {
                TemporalBenchmarkConfig config = base.ablation(profile, ratio, "TEMPLATE_V1");
                String name = profile.name() + "-A" + (int) (ratio * 100);
                String file = name + ".json";
                TemporalBenchmarkRunner.write(output.resolve(file), config.toJson());
                JsonObject cell = new JsonObject();
                cell.addProperty("id", name);
                cell.addProperty("method", "UDGA");
                cell.addProperty("scale", 1000);
                cell.addProperty("batchSize", 100);
                cell.addProperty("config", file);
                cell.addProperty("configSha256", config.sha256());
                cell.addProperty("status", "NOT_RUN_BUDGET");
                cells.add(cell);
            }
        }
        JsonObject plan = new JsonObject();
        plan.addProperty("protocol", "temporal-ablation-plan-v1");
        plan.addProperty("formal", formal);
        plan.addProperty("budgetSeconds", base.budgetSeconds);
        plan.add("cells", cells);
        TemporalBenchmarkRunner.write(output.resolve("plan.json"), plan);
    }

    public static boolean matrix(TemporalBenchmarkConfig config, Path output) throws Exception {
        return matrix(config, output, config.formal ? new int[] {1000, 10000, 100000} : new int[] {1000},
            config.formal ? new int[] {1000, 100, 1} : new int[] {1000});
    }

    private static boolean matrix(TemporalBenchmarkConfig config, Path output, int[] scales, int[] batchSizes) throws Exception {
        config.requireEnvironment();
        TemporalBenchmarkRunner.emptyDirectory(output);
        Path absolute = output.toAbsolutePath();
        TemporalBenchmarkRunner.write(absolute.resolve("config.json"), config.toJson());
        TemporalBenchmarkRunner.write(absolute.resolve("manifest.json"), environment(config));
        final long started = System.nanoTime();
        List<JsonObject> cells = new ArrayList<>();
        Random order = new Random(SyntheticEventGenerator.MASTER_SEED ^ 0x13L);
        for (int scale : scales) {
            for (int batch : batchSizes) {
                List<Method> methods = new ArrayList<>(Arrays.asList(Method.values()));
                Collections.shuffle(methods, order);
                for (Method method : methods) {
                    JsonObject cell = new JsonObject();
                    cell.addProperty("method", method.name());
                    cell.addProperty("scale", scale);
                    cell.addProperty("batchSize", batch);
                    cell.addProperty("status", "NOT_RUN_BUDGET");
                    cell.addProperty("warmups", 0);
                    cell.addProperty("measurements", 0);
                    cells.add(cell);
                }
            }
        }
        writeMatrix(absolute, cells);
        boolean complete = true;
        java.util.Set<Integer> failedInputs = new java.util.HashSet<>();
        for (JsonObject cell : cells) {
            int scale = cell.get("scale").getAsInt();
            if (failedInputs.contains(scale)) {
                complete = false;
                continue;
            }
            if (System.nanoTime() - started >= TimeUnit.SECONDS.toNanos(config.budgetSeconds)) {
                complete = false;
                continue;
            }
            Path inputs = absolute.resolve("inputs-" + scale);
            if (!Files.exists(inputs)) {
                try {
                    SyntheticEventGenerator.Workload workload = TemporalStressWorkload.generate(SyntheticEventGenerator.MASTER_SEED, scale, config.scenario);
                    workload.write(inputs);
                    List<org.apache.geaflow.ai.temporal.semantics.NormalizedMemoryEvent> events = workload.getEvents();
                    if (config.attemptLimit > 0) {
                        events = events.subList(0, Math.min(config.attemptLimit, events.size()));
                    }
                    List<String> queryLines = new ArrayList<>();
                    TemporalBenchmarkQueries.generate(events, config.queryCount, SyntheticEventGenerator.MASTER_SEED)
                        .forEach(query -> queryLines.add(query.toJson().toString()));
                    Files.write(inputs.resolve("benchmark-queries.jsonl"), queryLines, StandardCharsets.UTF_8);
                } catch (Exception | OutOfMemoryError error) {
                    failedInputs.add(scale);
                    complete = false;
                    for (JsonObject affected : cells) {
                        if (affected.get("scale").getAsInt() == scale) {
                            affected.addProperty("status", error instanceof OutOfMemoryError ? "OOM" : "FAILED");
                            affected.addProperty("inputError", error.toString());
                        }
                    }
                    writeMatrix(absolute, cells);
                    continue;
                }
            }
            if (System.nanoTime() - started >= TimeUnit.SECONDS.toNanos(config.budgetSeconds)) {
                complete = false;
                continue;
            }
            String name = cell.get("method").getAsString() + "-" + cell.get("scale").getAsInt()
                + "-" + cell.get("batchSize").getAsInt();
            Path directory = absolute.resolve(name);
            Files.createDirectories(directory);
            cell.addProperty("status", "VERIFYING");
            writeMatrix(absolute, cells);
            System.err.println("VERIFY " + name);
            String status = child(config, absolute.resolve("config.json"), cell, "verify", directory.resolve("verify"),
                directory.resolve("unused"), directory.resolve("verify.log"), started);
            if ("COMPLETED".equals(status)) {
                cell.addProperty("status", "MEASURING");
                writeMatrix(absolute, cells);
                System.err.println("MEASURE " + name);
                status = child(config, absolute.resolve("config.json"), cell, "measure", directory.resolve("measure"),
                    directory.resolve("verify/reference.json"), directory.resolve("measure.log"), started);
            }
            Path measured = directory.resolve("measure");
            if (Files.isRegularFile(measured.resolve("config.json"))) {
                try {
                    JsonObject summary = TemporalBenchmarkRunner.summarize(measured);
                    TemporalBenchmarkRunner.write(measured.resolve("summary.json"), summary);
                    cell.addProperty("warmups", summary.get("warmupTrials").getAsInt());
                    cell.addProperty("measurements", summary.get("measuredTrials").getAsInt());
                    if ("COMPLETED".equals(status) && !"COMPLETED".equals(summary.get("status").getAsString())) {
                        status = "INSUFFICIENT_REPETITIONS";
                    }
                } catch (Exception invalid) {
                    if ("COMPLETED".equals(status)) {
                        status = "FAILED";
                    }
                    cell.addProperty("summaryError", invalid.toString());
                }
            }
            cell.addProperty("status", status);
            complete &= "COMPLETED".equals(status);
            writeMatrix(absolute, cells);
            System.err.println(status + " " + name);
        }
        JsonObject outcome = new JsonObject();
        outcome.addProperty("status", complete ? "COMPLETED" : "INCOMPLETE");
        outcome.addProperty("formal", config.formal);
        outcome.addProperty("elapsedNanos", System.nanoTime() - started);
        outcome.addProperty("requestedCells", cells.size());
        outcome.addProperty("completedCells", cells.stream().filter(cell -> "COMPLETED"
            .equals(cell.get("status").getAsString())).count());
        TemporalBenchmarkRunner.write(absolute.resolve("result.json"), outcome);
        return complete;
    }

    private static String child(TemporalBenchmarkConfig config, Path configPath, JsonObject cell, String operation,
                                 Path output, Path reference, Path log, long matrixStarted) throws Exception {
        List<String> command = new ArrayList<>();
        command.add(Paths.get(System.getProperty("java.home"), "bin", "java").toString());
        Collections.addAll(command, "-Xms2g", "-Xmx2g", "-XX:+UseG1GC", "-Duser.timezone=UTC",
            "-Dtemporal.benchmark.profile=true", "-cp", System.getProperty("java.class.path"),
            TemporalBenchmarkCli.class.getName(), operation, configPath.toString(), cell.get("method").getAsString(),
            cell.get("scale").getAsString(), cell.get("batchSize").getAsString(), reference.toString(), output.toString());
        final long processStarted = System.nanoTime();
        Process process = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(log.toFile()).start();
        long sequenceStarted = System.nanoTime();
        String progressIdentity = "";
        try {
            while (!process.waitFor(200, TimeUnit.MILLISECONDS)) {
                Path progress = output.resolve("progress.json");
                if (Files.isRegularFile(progress)) {
                    try {
                        JsonObject value = TemporalBenchmarkRunner.read(progress);
                        String identity = value.get("phase") + ":" + value.get("trial");
                        if (!identity.equals(progressIdentity)) {
                            progressIdentity = identity;
                            sequenceStarted = System.nanoTime();
                        }
                    } catch (RuntimeException writing) {
                        // A concurrent heartbeat write is retried on the next poll.
                    }
                }
                boolean budget = System.nanoTime() - matrixStarted >= TimeUnit.SECONDS.toNanos(config.budgetSeconds);
                if (budget || System.nanoTime() - sequenceStarted >= TimeUnit.SECONDS.toNanos(config.trialTimeoutSeconds)) {
                    process.destroyForcibly();
                    process.waitFor();
                    Files.createDirectories(output);
                    JsonObject failure = new JsonObject();
                    failure.addProperty("status", budget ? "BUDGET_EXHAUSTED" : "TIMEOUT");
                    failure.addProperty("exitCode", process.exitValue());
                    failure.addProperty("lastSequence", progressIdentity);
                    TemporalBenchmarkRunner.write(output.resolve("failure.json"), failure);
                    return failure.get("status").getAsString();
                }
            }
            Files.write(output.getParent().resolve(operation + "-exit-code.txt"),
                Collections.singletonList(Integer.toString(process.exitValue())), StandardCharsets.UTF_8);
            if (process.exitValue() == 0) {
                return "COMPLETED";
            }
            if (Files.isRegularFile(output.resolve("failure.json"))) {
                return TemporalBenchmarkRunner.read(output.resolve("failure.json")).get("status").getAsString();
            }
            try (java.util.stream.Stream<String> lines = Files.lines(log, StandardCharsets.UTF_8)) {
                if (lines.anyMatch(line -> line.contains("OutOfMemoryError"))) {
                    return "OOM";
                }
            }
            return "FAILED";
        } finally {
            if (process.isAlive()) {
                process.destroyForcibly();
                process.waitFor();
            }
            cell.addProperty(operation + "ProcessWallNanos", System.nanoTime() - processStarted);
        }
    }

    private static JsonObject environment(TemporalBenchmarkConfig config) throws Exception {
        JsonObject manifest = new JsonObject();
        manifest.add("config", config.toJson());
        manifest.addProperty("configSha256", config.sha256());
        manifest.addProperty("javaVersion", System.getProperty("java.version"));
        manifest.addProperty("javaVendor", System.getProperty("java.vendor"));
        manifest.addProperty("javaHome", System.getProperty("java.home"));
        manifest.addProperty("os", System.getProperty("os.name"));
        manifest.addProperty("osVersion", System.getProperty("os.version"));
        manifest.addProperty("arch", System.getProperty("os.arch"));
        manifest.addProperty("timezone", java.util.TimeZone.getDefault().getID());
        manifest.addProperty("processors", Runtime.getRuntime().availableProcessors());
        manifest.addProperty("maxHeapBytes", Runtime.getRuntime().maxMemory());
        manifest.addProperty("jvmArguments", java.lang.management.ManagementFactory.getRuntimeMXBean()
            .getInputArguments().toString());
        Path code = Paths.get(TemporalBenchmarkCli.class.getProtectionDomain().getCodeSource().getLocation().toURI());
        manifest.addProperty("artifact", code.toString());
        manifest.addProperty("artifactSha256", Files.isRegularFile(code)
            ? ClimateFeverDataset.sha256(Files.readAllBytes(code)) : "UNPACKAGED_CLASSES");
        String supplied = System.getProperty("temporal.benchmark.sourceFreeze");
        Path freeze = supplied == null ? null : Paths.get(supplied).toAbsolutePath();
        if (config.formal && (freeze == null || !Files.isRegularFile(freeze) || !Files.isRegularFile(code)
            || !Files.isRegularFile(freeze.getParent().resolve("base-commit.txt"))
            || !Files.isRegularFile(freeze.getParent().resolve("git-status.txt")))) {
            throw new IllegalStateException("Formal runs require a packaged JAR, frozen source hashes and Git metadata; use the launcher");
        }
        manifest.addProperty("sourceFreeze", supplied == null ? "NOT_SUPPLIED" : supplied);
        if (freeze != null && Files.isRegularFile(freeze)) {
            manifest.addProperty("sourceFreezeSha256", ClimateFeverDataset.sha256(Files.readAllBytes(freeze)));
            for (String name : new String[] {"base-commit.txt", "git-status.txt"}) {
                Path metadata = freeze.toAbsolutePath().getParent().resolve(name);
                if (Files.isRegularFile(metadata)) {
                    manifest.addProperty(name, new String(Files.readAllBytes(metadata), StandardCharsets.UTF_8));
                }
            }
        }
        for (String file : new String[] {"/proc/cpuinfo", "/proc/meminfo", "/proc/version"}) {
            if (Files.isRegularFile(Paths.get(file))) {
                manifest.addProperty(file, new String(Files.readAllBytes(Paths.get(file)), StandardCharsets.UTF_8));
            }
        }
        return manifest;
    }

    private static void writeMatrix(Path output, List<JsonObject> cells) throws Exception {
        List<String> lines = new ArrayList<>();
        lines.add("method,scale,batch_size,status,warmup_trials,measured_trials");
        JsonArray details = new JsonArray();
        for (JsonObject cell : cells) {
            lines.add(cell.get("method").getAsString() + "," + cell.get("scale").getAsString() + ","
                + cell.get("batchSize").getAsString() + "," + cell.get("status").getAsString() + ","
                + cell.get("warmups").getAsInt() + "," + cell.get("measurements").getAsInt());
            details.add(cell);
        }
        Files.write(output.resolve("matrix.csv"), lines, StandardCharsets.UTF_8);
        JsonObject value = new JsonObject();
        value.add("cells", details);
        TemporalBenchmarkRunner.write(output.resolve("matrix.json"), value);
    }
}
