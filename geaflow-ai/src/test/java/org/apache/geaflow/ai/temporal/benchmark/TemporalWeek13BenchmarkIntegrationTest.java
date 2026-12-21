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

import com.baidu.brpc.server.RpcServer;
import com.baidu.brpc.server.RpcServerOptions;
import com.google.gson.JsonObject;
import java.io.File;
import java.io.IOException;
import java.io.StringWriter;
import java.lang.reflect.Field;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.jar.Attributes;
import java.util.jar.JarOutputStream;
import java.util.jar.Manifest;
import org.apache.geaflow.ai.temporal.api.QueryMode;
import org.apache.geaflow.ai.temporal.benchmark.TemporalBenchmarkMethods.Method;
import org.apache.geaflow.ai.temporal.benchmark.TemporalBenchmarkMethods.Session;
import org.apache.geaflow.ai.temporal.codec.TemporalJsonCodec;
import org.apache.geaflow.ai.temporal.oracle.FullReplayOracle;
import org.apache.geaflow.ai.temporal.semantics.CanonicalSnapshot;
import org.apache.geaflow.ai.temporal.semantics.NormalizedMemoryEvent;
import org.apache.geaflow.ai.temporal.trace.TraceBuilder;
import org.apache.geaflow.ai.temporal.udga.BatchCoordinator;
import org.apache.geaflow.cluster.rpc.RpcEndpointRefFactory;
import org.apache.geaflow.common.utils.IdGenerator;
import org.apache.hadoop.fs.FileSystem;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.CleanupMode;
import org.junit.jupiter.api.io.TempDir;

/** Self-contained submission test: no helpers from unsubmitted unit-test sources. */
public class TemporalWeek13BenchmarkIntegrationTest {

    @TempDir(cleanup = CleanupMode.ON_SUCCESS)
    Path directory;

    @Test
    public void idGeneratorWaitsForClockRecoveryWithoutReusingIds() {
        long now = 1790000000000L;
        long[] clock = {now, now, now - 945, now - 178, now, now + 1};
        AtomicInteger reads = new AtomicInteger();
        IdGenerator generator = new IdGenerator(7) {
            @Override
            protected long currentTimeMillis() {
                return clock[Math.min(reads.getAndIncrement(), clock.length - 1)];
            }
        };
        long first = generator.nextId();
        long second = generator.nextId();
        long recovered = generator.nextId();
        Assertions.assertEquals(first + 1, second);
        Assertions.assertTrue(recovered > second);
        Assertions.assertEquals(7, (recovered >>> 6) & 65535);
        Assertions.assertEquals(0, recovered & 63);
        Assertions.assertTrue(reads.get() >= clock.length);
    }

    @Test
    public void interruptedSequenceOverflowDoesNotConsumeOrReuseAnId() throws Exception {
        AtomicLong clock = new AtomicLong(1790000000000L);
        AtomicInteger reads = new AtomicInteger();
        CountDownLatch waiting = new CountDownLatch(1);
        IdGenerator generator = new IdGenerator(7) {
            @Override
            protected long currentTimeMillis() {
                if (reads.incrementAndGet() > 64) {
                    waiting.countDown();
                }
                return clock.get();
            }
        };
        long last = -1;
        for (int index = 0; index < 64; index++) {
            long next = generator.nextId();
            Assertions.assertTrue(next > last);
            last = next;
        }
        AtomicBoolean retainedInterrupt = new AtomicBoolean();
        FutureTask<Long> task = new FutureTask<>(() -> {
            try {
                return generator.nextId();
            } catch (IllegalStateException failure) {
                retainedInterrupt.set(Thread.currentThread().isInterrupted());
                throw failure;
            }
        });
        Thread worker = new Thread(task, "id-sequence-overflow");
        try {
            worker.start();
            Assertions.assertTrue(waiting.await(2, TimeUnit.SECONDS));
            worker.interrupt();
            worker.join(2000);
            Assertions.assertFalse(worker.isAlive(), "Clock recovery must be interruptible");
            ExecutionException failure = Assertions.assertThrows(ExecutionException.class, task::get);
            Assertions.assertTrue(failure.getCause() instanceof IllegalStateException);
            Assertions.assertTrue(retainedInterrupt.get());
            Thread.currentThread().interrupt();
            try {
                Assertions.assertThrows(IllegalStateException.class, generator::nextId);
            } finally {
                Thread.interrupted();
            }
            clock.incrementAndGet();
            Assertions.assertTrue(generator.nextId() > last);
        } finally {
            clock.incrementAndGet();
            worker.interrupt();
            worker.join(2000);
        }
    }

    @Test
    public void streamedSnapshotPreservesCanonicalBytesAndDigest() throws Exception {
        TemporalJsonCodec codec = new TemporalJsonCodec();
        List<NormalizedMemoryEvent> events = SyntheticEventGenerator.generate(261450009L, 1000).getEvents();
        for (int count : new int[] {1, 24, 1000}) {
            CanonicalSnapshot snapshot = new FullReplayOracle().replayToSnapshot(events.subList(0, count));
            StringWriter streamed = new StringWriter();
            codec.writeSnapshot(snapshot, streamed);
            String legacy = codec.snapshotToJson(snapshot).toString();
            Assertions.assertEquals(legacy, streamed.toString());
            Assertions.assertEquals(ClimateFeverDataset.sha256(legacy.getBytes(StandardCharsets.UTF_8)),
                TemporalBenchmarkMetrics.digest(snapshot));
        }
        JsonObject special = codec.eventToJson(events.get(0));
        special.getAsJsonObject("value").addProperty("value", "<>&\"\\\n中文\uD83D\uDE00\u2028");
        special.remove("payloadHash");
        CanonicalSnapshot snapshot = new FullReplayOracle().replayToSnapshot(
            Collections.singletonList(codec.decodeEvent(special)));
        StringWriter streamed = new StringWriter();
        codec.writeSnapshot(snapshot, streamed);
        Assertions.assertEquals(codec.snapshotToJson(snapshot).toString(), streamed.toString());
        Assertions.assertEquals(ClimateFeverDataset.sha256(streamed.toString().getBytes(StandardCharsets.UTF_8)),
            TemporalBenchmarkMetrics.digest(snapshot));
    }

    @Test
    public void traceOptimizationPreservesPreviouslyFrozenExplanations() {
        String[] expected = {"225c6ebe78728774203cf7a97b980db91116e95a184a1752a58550781fcba887",
            "2ca3821c9939cbee7ffad2fd2a63e0ab26937eb9584f1867a123c04e3e6ddade",
            "1352ae88cb85f4ff2f226fce6aabfe9210bf805ed6494a9cf38cf512f7ee2f78"};
        int index = 0;
        for (int count : new int[] {24, 100, 1000}) {
            JsonObject traces = new JsonObject();
            new TreeMap<>(TraceBuilder.replay(SyntheticEventGenerator.generate(261450009L, 1000)
                .getEvents().subList(0, count))).forEach(traces::add);
            Assertions.assertEquals(expected[index++],
                ClimateFeverDataset.sha256(traces.toString().getBytes(StandardCharsets.UTF_8)));
        }
        List<NormalizedMemoryEvent> events = SyntheticEventGenerator.generate(261450009L, 1000).getEvents();
        JsonObject reused = new TemporalJsonCodec().eventToJson(events.get(0));
        reused.addProperty("scope", "another-key");
        reused.remove("payloadHash");
        Assertions.assertThrows(IllegalArgumentException.class, () -> TraceBuilder.replay(Arrays.asList(
            events.get(0), new TemporalJsonCodec().decodeEvent(reused))));
    }

    @Test
    public void snapshotDigestFitsBoundedHeap() throws Exception {
        runTestProbe("digest-memory", null);
    }

    private void runTestProbe(String operation, Path deliveredJar) throws Exception {
        Manifest manifest = new Manifest();
        manifest.getMainAttributes().put(Attributes.Name.MANIFEST_VERSION, "1.0");
        StringBuilder classpath = new StringBuilder();
        for (String entry : System.getProperty("surefire.test.class.path",
            System.getProperty("java.class.path")).split(java.util.regex.Pattern.quote(File.pathSeparator))) {
            classpath.append(Paths.get(entry).toAbsolutePath().toUri().toASCIIString()).append(' ');
        }
        manifest.getMainAttributes().put(Attributes.Name.CLASS_PATH, classpath.toString().trim());
        Path bootstrap = directory.resolve("digest-classpath.jar");
        try (JarOutputStream archive = new JarOutputStream(Files.newOutputStream(bootstrap), manifest)) {
            // A manifest avoids the Windows command-line length limit.
        }
        Path log = directory.resolve(operation + ".log");
        String probeClasspath = (deliveredJar == null ? "" : deliveredJar.toString() + File.pathSeparator) + bootstrap;
        Process child = new ProcessBuilder(Paths.get(System.getProperty("java.home"), "bin", "java").toString(),
            "-Xmx256m", "-cp", probeClasspath, getClass().getName(), operation)
            .redirectErrorStream(true).redirectOutput(log.toFile()).start();
        try {
            Assertions.assertTrue(child.waitFor(60, TimeUnit.SECONDS), "Digest probe timed out: " + log);
            Assertions.assertEquals(0, child.exitValue(), "See " + log);
        } finally {
            if (child.isAlive()) {
                child.destroyForcibly();
                child.waitFor();
            }
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length == 1 && "id-clock".equals(args[0])) {
            TemporalWeek13BenchmarkIntegrationTest test = new TemporalWeek13BenchmarkIntegrationTest();
            test.idGeneratorWaitsForClockRecoveryWithoutReusingIds();
            test.interruptedSequenceOverflowDoesNotConsumeOrReuseAnId();
            return;
        }
        if (args.length != 1 || !"digest-memory".equals(args[0])) {
            throw new IllegalArgumentException("Use digest-memory or id-clock");
        }
        CanonicalSnapshot snapshot = new FullReplayOracle().replayToSnapshot(
            SyntheticEventGenerator.generate(261450009L, 10000).getEvents());
        if (!"2ab7a21a690659b8a59a476fb7a87873094bd300bd8b9268a555a78aabed04a2".equals(
            TemporalBenchmarkMetrics.digest(snapshot))) {
            throw new AssertionError("Canonical digest changed");
        }
    }

    @Test
    public void lossyMethodsPreserveLedgerAndDeclareUnsupportedQueries() throws Exception {
        List<NormalizedMemoryEvent> events = SyntheticEventGenerator.generate(261450009L, 1000).getEvents();
        List<NormalizedMemoryEvent> block = new ArrayList<>();
        events.stream().filter(event -> event.getFactKey().equals(events.get(0).getFactKey())).forEach(block::add);
        for (Method method : Arrays.asList(Method.LWW, Method.SINGLE_TIMESTAMP)) {
            for (int round = 0; round < 2; round++) {
                try (Session session = TemporalBenchmarkMethods.open(method, directory)) {
                    int accepted = 0;
                    int duplicates = 0;
                    int lossy = 0;
                    for (NormalizedMemoryEvent event : block) {
                        TemporalBenchmarkMethods.Update update = session.apply(Collections.singletonList(event));
                        accepted += update.accepted;
                        duplicates += update.duplicates;
                        lossy += update.lossyNoops;
                    }
                    Assertions.assertEquals(20, accepted);
                    Assertions.assertEquals(block.size() - 20, duplicates);
                    Assertions.assertEquals(2, lossy);
                    Assertions.assertTrue(session.snapshot().getState().getVersions().isEmpty());
                    JsonObject late = new TemporalJsonCodec().eventToJson(block.get(0));
                    late.addProperty("id", "late-arrival");
                    session.apply(Collections.singletonList(new TemporalJsonCodec().decodeEvent(late)));
                    Assertions.assertTrue(session.snapshot().getState().getVersions().isEmpty());
                    Assertions.assertNull(session.query(new TemporalBenchmarkQueries.Query(0, QueryMode.HISTORICAL,
                        block.get(0).getFactKey(), block.get(0).getValidTime().getStart(), null, 1)));
                    String before = TemporalBenchmarkMetrics.digest(session.snapshot());
                    JsonObject reused = new TemporalJsonCodec().eventToJson(block.get(0));
                    reused.addProperty("scope", "reused-id");
                    reused.remove("payloadHash");
                    Assertions.assertThrows(IllegalArgumentException.class,
                        () -> session.apply(Arrays.asList(events.get(events.size() - 1),
                            new TemporalJsonCodec().decodeEvent(reused))));
                    Assertions.assertEquals(before, TemporalBenchmarkMetrics.digest(session.snapshot()));
                }
            }
        }
    }

    @Test
    public void runnerSeparatesWarmupResetsStateAndRecomputesFromRawCsv() throws Exception {
        TemporalBenchmarkConfig config = new TemporalBenchmarkConfig(false, 1, 2, 72, 24, 120, 900);
        Path verify = directory.resolve("verify");
        Path measured = directory.resolve("measure");
        TemporalBenchmarkRunner.verify(config, Method.SINGLE_TIMESTAMP, 1000, 1, verify);
        TemporalBenchmarkRunner.measure(config, Method.SINGLE_TIMESTAMP, 1000, 1,
            verify.resolve("reference.json"), measured);
        JsonObject summary = TemporalBenchmarkRunner.summarize(measured);
        Assertions.assertTrue(TemporalBenchmarkRunner.read(measured.resolve("preparation.json"))
            .get("inputAndReferencePreparationWallNanos").getAsLong() > 0);
        Assertions.assertEquals("COMPLETED", summary.get("status").getAsString());
        Assertions.assertFalse(summary.get("formalComparable").getAsBoolean());
        Assertions.assertEquals(1, summary.get("warmupTrials").getAsInt());
        Assertions.assertEquals(2, summary.get("measuredTrials").getAsInt());
        Assertions.assertEquals(48, summary.get("submittedAttempts").getAsInt());
        Assertions.assertEquals(144, summary.get("queryRequests").getAsInt());
        Assertions.assertEquals(48, summary.get("supportedQueries").getAsInt());
        Assertions.assertTrue(summary.getAsJsonObject("queryE2eWallNanos")
            .getAsJsonObject("HISTORICAL").get("p50").isJsonNull());
        Assertions.assertTrue(summary.get("fullTaskAccuracy").getAsDouble() < 1);
        Assertions.assertEquals(summary, TemporalBenchmarkRunner.read(measured.resolve("summary.json")));
        JsonObject reference = TemporalBenchmarkRunner.read(measured.resolve("reference.json"));
        JsonObject corrupted = new TemporalJsonCodec().parseObject(reference.toString());
        corrupted.addProperty("configSha256", "wrong");
        TemporalBenchmarkRunner.write(measured.resolve("reference.json"), corrupted);
        Assertions.assertThrows(IOException.class, () -> TemporalBenchmarkRunner.summarize(measured));
        TemporalBenchmarkRunner.write(measured.resolve("reference.json"), reference);
        List<String> trials = Files.readAllLines(measured.resolve("trials.csv"), StandardCharsets.UTF_8);
        Assertions.assertEquals(4, trials.size());
        Assertions.assertEquals(trials.get(1).split(",")[3], trials.get(2).split(",")[3]);
        Files.delete(measured.resolve("result.json"));
        JsonObject partial = TemporalBenchmarkRunner.summarize(measured);
        Assertions.assertEquals("INSUFFICIENT_REPETITIONS", partial.get("status").getAsString());
        Assertions.assertTrue(partial.getAsJsonObject("batchE2eWallNanos").get("p95").isJsonNull());
        List<String> queries = Files.readAllLines(measured.resolve("queries.csv"), StandardCharsets.UTF_8);
        List<String> duplicate = new ArrayList<>(queries);
        duplicate.set(duplicate.size() - 1, duplicate.get(duplicate.size() - 2));
        Files.write(measured.resolve("queries.csv"), duplicate, StandardCharsets.UTF_8);
        Assertions.assertThrows(IOException.class, () -> TemporalBenchmarkRunner.summarize(measured));
        Files.write(measured.resolve("queries.csv"), queries.subList(0, queries.size() - 1), StandardCharsets.UTF_8);
        Assertions.assertThrows(IOException.class, () -> TemporalBenchmarkRunner.summarize(measured));
        Assertions.assertThrows(IllegalArgumentException.class,
            () -> TemporalBenchmarkRunner.verify(config, Method.LWW, 1000, 1, verify));
    }

    @Test
    public void queryPlanAndMetricsPreserveBoundariesAndMissingValues() {
        List<NormalizedMemoryEvent> events = SyntheticEventGenerator.generate(261450009L, 1000).getEvents();
        List<TemporalBenchmarkQueries.Query> first = TemporalBenchmarkQueries.generate(events, 900, 261450009L);
        List<TemporalBenchmarkQueries.Query> second = TemporalBenchmarkQueries.generate(events, 900, 261450009L);
        Assertions.assertEquals(900, first.size());
        for (int index = 0; index < first.size(); index++) {
            Assertions.assertEquals(first.get(index).toJson(), second.get(index).toJson());
        }
        for (QueryMode mode : QueryMode.values()) {
            Assertions.assertEquals(300, first.stream().filter(query -> query.mode == mode).count());
        }
        Assertions.assertEquals(10L, TemporalBenchmarkMetrics.quantile(Arrays.asList(20L, 0L, 10L), 0.5));
        Assertions.assertEquals(20L, TemporalBenchmarkMetrics.quantile(Arrays.asList(20L, 0L, 10L), 0.95));
        Assertions.assertNull(TemporalBenchmarkMetrics.quantile(Collections.emptyList(), 0.95));
        Assertions.assertTrue(TemporalBenchmarkMetrics.conflictScore(0, 0, 0).get("f1").isJsonNull());
        Assertions.assertThrows(IllegalArgumentException.class,
            () -> new TemporalBenchmarkConfig(true, 0, 1, 900, 0, 120, 900));
        JsonObject modified = TemporalBenchmarkConfig.smoke().toJson();
        modified.addProperty("workers", 1);
        Assertions.assertThrows(IllegalArgumentException.class, () -> TemporalBenchmarkConfig.fromJson(modified));
    }

    @Test
    public void equalLogicalValuesAreCorrectDespiteDifferentVersionIds() throws Exception {
        NormalizedMemoryEvent event = SyntheticEventGenerator.generate(261450009L, 1000).getEvents().get(0);
        TemporalBenchmarkQueries.Query query = new TemporalBenchmarkQueries.Query(0, QueryMode.CURRENT,
            event.getFactKey(), event.getValidTime().getStart(), null, 1);
        try (Session lww = TemporalBenchmarkMethods.open(Method.LWW, directory);
             Session oracle = TemporalBenchmarkMethods.open(Method.FULL_REPLAY_ORACLE, directory)) {
            lww.apply(Collections.singletonList(event));
            oracle.apply(Collections.singletonList(event));
            Assertions.assertNotEquals(lww.snapshot().getState().getVersions().get(0).getId(),
                oracle.snapshot().getState().getVersions().get(0).getId());
            Assertions.assertEquals(TemporalBenchmarkMetrics.answer(oracle.snapshot(), query, oracle.query(query)),
                TemporalBenchmarkMetrics.answer(lww.snapshot(), query, lww.query(query)));
        }
    }

    @Test
    @DisabledOnOs(OS.WINDOWS)
    public void repeatedLocalJobsReleaseOnlyTheirOwnResources() throws Exception {
        FileSystem unrelated = FileSystem.newInstance(URI.create("file:///"),
            new org.apache.hadoop.conf.Configuration());
        Thread unrelatedHook = new Thread(() -> { }, "week13-unrelated-hook");
        Runtime.getRuntime().addShutdownHook(unrelatedHook);
        java.lang.reflect.Constructor<?> resourceScope = Class.forName(
            "org.apache.geaflow.ai.temporal.udga.LocalModeResources").getDeclaredConstructor();
        resourceScope.setAccessible(true);
        try (ServerSocket unrelatedServer = new ServerSocket(0);
             AutoCloseable fixtureResources = (AutoCloseable) resourceScope.newInstance()) {
            RpcServerOptions options = new RpcServerOptions();
            options.setGlobalThreadPoolSharing(true);
            RpcServer unrelatedRpc = new RpcServer(0, options);
            unrelatedRpc.start();
            Map<Object, Object> files = uniqueFileSystems();
            Map<Thread, Thread> hooks = localJobHooks();
            Map<Object, Object> refs = rpcRefs();
            Set<String> listeners = null;
            Map<String, NormalizedMemoryEvent> unique = new LinkedHashMap<>();
            for (NormalizedMemoryEvent event : SyntheticEventGenerator.generate(261450009L, 1000).getEvents()) {
                unique.putIfAbsent(event.getEventId(), event);
                if (unique.size() == 3) {
                    break;
                }
            }
            try (Session session = TemporalBenchmarkMethods.open(Method.UDGA, directory.resolve("resources"));
                 Session oracle = TemporalBenchmarkMethods.open(Method.FULL_REPLAY_ORACLE, directory)) {
                for (NormalizedMemoryEvent event : unique.values()) {
                    session.apply(Collections.singletonList(event));
                    oracle.apply(Collections.singletonList(event));
                    Assertions.assertEquals(oracle.snapshot(), session.snapshot());
                    Assertions.assertEquals(files, uniqueFileSystems(), "Completed jobs retain unique Hadoop instances");
                    Assertions.assertEquals(hooks, localJobHooks(), "Completed jobs retain shutdown hooks");
                    Assertions.assertEquals(refs, rpcRefs(), "Completed jobs retain RPC clients");
                    if (listeners == null) {
                        // ShuffleService initializes one shared listener on the first job.
                        listeners = listeningSockets();
                    } else {
                        Assertions.assertEquals(listeners, listeningSockets(), "Completed jobs retain listening sockets");
                    }
                    Assertions.assertFalse(unrelatedServer.isClosed());
                    try (Socket connection = new Socket("127.0.0.1", unrelatedRpc.getPort())) {
                        Assertions.assertTrue(connection.isConnected(), "Preexisting shared RPC listener was closed");
                    }
                    Assertions.assertTrue(allHooks().containsKey(unrelatedHook));
                    Assertions.assertTrue(uniqueFileSystems().containsValue(unrelated));
                }
            }
        } finally {
            Runtime.getRuntime().removeShutdownHook(unrelatedHook);
            unrelated.close();
        }
    }

    private static Object field(Object owner, Class<?> type, String name) throws Exception {
        Field field = type.getDeclaredField(name);
        field.setAccessible(true);
        return field.get(owner);
    }

    private static Set<String> listeningSockets() throws IOException {
        Set<String> inodes = new HashSet<>();
        try (java.util.stream.Stream<Path> files = Files.list(Paths.get("/proc/self/fd"))) {
            for (Path file : (Iterable<Path>) files::iterator) {
                try {
                    String target = Files.readSymbolicLink(file).toString();
                    if (target.startsWith("socket:[")) {
                        inodes.add(target.substring(8, target.length() - 1));
                    }
                } catch (java.nio.file.NoSuchFileException ignored) {
                    // Another thread may close an FD while it is being enumerated.
                }
            }
        }
        Set<String> listeners = new HashSet<>();
        for (String table : Arrays.asList("/proc/net/tcp", "/proc/net/tcp6")) {
            for (String line : Files.readAllLines(Paths.get(table), StandardCharsets.UTF_8)) {
                String[] columns = line.trim().split("\\s+");
                if (columns.length > 9 && "0A".equals(columns[3]) && inodes.contains(columns[9])) {
                    listeners.add(columns[1]);
                }
            }
        }
        return listeners;
    }

    private static Map<Object, Object> uniqueFileSystems() throws Exception {
        Object cache = field(null, FileSystem.class, "CACHE");
        Map<Object, Object> result = new HashMap<>();
        synchronized (cache) {
            for (Map.Entry<?, ?> entry : ((Map<?, ?>) field(cache, cache.getClass(), "map")).entrySet()) {
                if (((Number) field(entry.getKey(), entry.getKey().getClass(), "unique")).longValue() != 0) {
                    result.put(entry.getKey(), entry.getValue());
                }
            }
        }
        return result;
    }

    private static Map<Thread, Thread> allHooks() throws Exception {
        Class<?> type = Class.forName("java.lang.ApplicationShutdownHooks");
        synchronized (type) {
            return new IdentityHashMap<>((Map<Thread, Thread>) field(null, type, "hooks"));
        }
    }

    private static Map<Thread, Thread> localJobHooks() throws Exception {
        Map<Thread, Thread> result = new IdentityHashMap<>();
        for (Thread hook : allHooks().keySet()) {
            Object target = field(hook, Thread.class, "target");
            if (target != null && (target.getClass().getName().equals("com.baidu.brpc.server.CommunicationServer$1")
                || target.getClass().getName().startsWith("org.apache.geaflow.cluster.common.AbstractComponent$$Lambda"))) {
                result.put(hook, hook);
            }
        }
        return result;
    }

    private static Map<Object, Object> rpcRefs() throws Exception {
        Object factory = RpcEndpointRefFactory.getInstance();
        return factory == null ? Collections.emptyMap()
            : new HashMap<>((Map<?, ?>) field(factory, factory.getClass(), "endpointRefMap"));
    }

    @Test
    @DisabledOnOs(OS.WINDOWS)
    public void profilingDoesNotChangeTruthOrBusinessCounters() throws Exception {
        List<NormalizedMemoryEvent> events = SyntheticEventGenerator.generate(261450009L, 1000).getEvents().subList(0, 1);
        String previous = System.getProperty("temporal.benchmark.profile");
        try {
            System.clearProperty("temporal.benchmark.profile");
            BatchCoordinator plain = new BatchCoordinator(directory.resolve("plain"));
            plain.applyBatch(events);
            Assertions.assertEquals(new JsonObject(), plain.getLastProfile());
            System.setProperty("temporal.benchmark.profile", "true");
            BatchCoordinator observed = new BatchCoordinator(directory.resolve("observed"));
            observed.applyBatch(events);
            Assertions.assertEquals(plain.getSnapshot(), observed.getSnapshot());
            Assertions.assertEquals(plain.getCommittedExecution(), observed.getCommittedExecution());
            JsonObject worker = observed.getLastProfile().getAsJsonObject("session");
            Assertions.assertTrue(worker.get("workerProcessCalls").getAsLong() > 0);
            Assertions.assertEquals(worker.get("workerProcessCalls"), worker.get("workerCpuSupportedCalls"));
            Assertions.assertTrue(worker.get("workerProcessCpuNanos").getAsLong() >= 0);
            observed.applyBatch(events);
            JsonObject duplicate = observed.getLastProfile().getAsJsonObject("session");
            Assertions.assertEquals(0, duplicate.get("workerProcessCalls").getAsInt());
            Assertions.assertEquals(0, duplicate.get("workerProcessCpuNanos").getAsLong());
            Assertions.assertEquals(plain.getSnapshot(), observed.getSnapshot());
        } finally {
            if (previous == null) {
                System.clearProperty("temporal.benchmark.profile");
            } else {
                System.setProperty("temporal.benchmark.profile", previous);
            }
        }
    }

    @Test
    @Tag("udga-packaged")
    @DisabledOnOs(OS.WINDOWS)
    public void deliveredJarRunsAllFourMethodsInIsolatedJvms() throws Exception {
        Path jar = Paths.get(System.getProperty("temporal.udga.jar"));
        Assertions.assertTrue(Files.isRegularFile(jar));
        runTestProbe("id-clock", jar);
        Path output = directory.resolve("packaged-smoke");
        Path log = directory.resolve("packaged-smoke.log");
        Process child = new ProcessBuilder(Paths.get(System.getProperty("java.home"), "bin", "java").toString(),
            "-Xms2g", "-Xmx2g", "-XX:+UseG1GC", "-Duser.timezone=UTC", "-cp", jar.toAbsolutePath().toString(),
            TemporalBenchmarkCli.class.getName(), "smoke", output.toString())
            .redirectErrorStream(true).redirectOutput(log.toFile()).start();
        try {
            Assertions.assertTrue(child.waitFor(5, TimeUnit.MINUTES), "Packaged smoke timed out: " + log);
            Assertions.assertEquals(0, child.exitValue(), "See " + log);
        } finally {
            if (child.isAlive()) {
                child.destroyForcibly();
                child.waitFor();
            }
        }
        Assertions.assertEquals(4, TemporalBenchmarkRunner.read(output.resolve("result.json"))
            .get("completedCells").getAsInt());
        for (Method method : Method.values()) {
            String measuredLog = new String(Files.readAllBytes(output.resolve(method.name()
                + "-1000-1000/measure.log")), StandardCharsets.UTF_8);
            Assertions.assertFalse(measuredLog.contains(" INFO ") || measuredLog.contains(" DEBUG "),
                "Benchmark child did not apply WARN to its active logging backend");
            Path cell = output.resolve(method.name() + "-1000-1000/measure");
            JsonObject summary = TemporalBenchmarkRunner.summarize(cell);
            Assertions.assertEquals("COMPLETED", summary.get("status").getAsString());
            Assertions.assertEquals(2, summary.get("measuredTrials").getAsInt());
            Assertions.assertFalse(summary.get("formalComparable").getAsBoolean());
            if (method == Method.UDGA || method == Method.FULL_REPLAY_ORACLE) {
                Assertions.assertEquals(1.0, summary.get("fullTaskAccuracy").getAsDouble());
            }
        }
    }

    @Test
    @Tag("udga-packaged")
    @DisabledOnOs(OS.WINDOWS)
    public void exhaustedBudgetKeepsEveryCellAndCannotPublishSuccess() throws Exception {
        Path output = directory.resolve("budget");
        Assertions.assertFalse(TemporalBenchmarkCli.matrix(
            new TemporalBenchmarkConfig(false, 1, 2, 72, 24, 120, 1), output));
        JsonObject result = TemporalBenchmarkRunner.read(output.resolve("result.json"));
        Assertions.assertEquals("INCOMPLETE", result.get("status").getAsString());
        Assertions.assertTrue(result.get("completedCells").getAsInt() < 4);
        List<String> matrix = Files.readAllLines(output.resolve("matrix.csv"), StandardCharsets.UTF_8);
        Assertions.assertEquals(5, matrix.size());
        Assertions.assertTrue(matrix.stream().anyMatch(line -> line.contains("NOT_RUN_BUDGET")));
        Assertions.assertFalse(matrix.stream().anyMatch(line -> line.contains("VERIFYING") || line.contains("MEASURING")));
        String original = new String(Files.readAllBytes(output.resolve("result.json")), StandardCharsets.UTF_8);
        Assertions.assertThrows(IllegalArgumentException.class,
            () -> TemporalBenchmarkCli.matrix(TemporalBenchmarkConfig.smoke(), output));
        Assertions.assertEquals(original, new String(Files.readAllBytes(output.resolve("result.json")), StandardCharsets.UTF_8));
    }
}
