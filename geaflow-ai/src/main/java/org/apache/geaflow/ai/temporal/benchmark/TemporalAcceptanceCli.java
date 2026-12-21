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
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import javax.xml.parsers.DocumentBuilderFactory;
import org.apache.geaflow.ai.temporal.udga.TemporalWorkloadVerifier;
import org.w3c.dom.Element;
import org.w3c.dom.NodeList;

/** One-command correctness acceptance; never publishes a success marker for skipped gates. */
public final class TemporalAcceptanceCli {

    private TemporalAcceptanceCli() {
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 4) {
            throw new IllegalArgumentException("Usage: TemporalAcceptanceCli output gold-directory climate-raw surefire-reports");
        }
        final PrintStream resultOutput = System.out;
        System.setOut(System.err);
        final Path output = Paths.get(args[0]);
        Files.createDirectories(output);
        try (java.util.stream.Stream<Path> paths = Files.list(output)) {
            if (paths.findAny().isPresent()) {
                throw new IllegalArgumentException("Acceptance output directory must be empty");
            }
        }
        final JsonObject report = new JsonObject();
        report.addProperty("schemaVersion", 1);
        report.addProperty("seed", SyntheticEventGenerator.MASTER_SEED);
        report.addProperty("javaVersion", System.getProperty("java.version"));
        report.addProperty("javaVendor", System.getProperty("java.vendor"));
        report.addProperty("processors", Runtime.getRuntime().availableProcessors());
        report.addProperty("timezone", java.util.TimeZone.getDefault().getID());
        report.addProperty("os", System.getProperty("os.name"));
        report.addProperty("arch", System.getProperty("os.arch"));
        report.addProperty("maxHeapBytes", Runtime.getRuntime().maxMemory());
        report.addProperty("performanceMatrix", "NOT_RUN: phase 4; no speed claim");
        final JsonArray scales = new JsonArray();
        report.add("scales", scales);
        try {
            report.add("prerequisiteTests", requireRecoveryTests(Paths.get(args[3])));
            final JsonObject climate = ClimateFeverDataset.load(Paths.get(args[2]),
                ClimateFeverDataset.RELEASE_SHA256).getManifest();
            if (!climate.equals(ClimateFeverDataset.load(Paths.get(args[2]),
                ClimateFeverDataset.RELEASE_SHA256).getManifest())) {
                throw new IllegalStateException("Pinned retrieval manifest cannot be reproduced");
            }
            climate.addProperty("licenseReviewedOn", "2026-11-28");
            climate.addProperty("distributionPolicy", "METADATA_AND_PROCESSING_ONLY; raw and derived source text excluded pending confirmed permission");
            write(output.resolve("climate-manifest.json"), climate);
            for (int scale : new int[] {1000, 10000, 100000}) {
                final long started = System.nanoTime();
                SyntheticEventGenerator.Workload workload = SyntheticEventGenerator.generate(
                    SyntheticEventGenerator.MASTER_SEED, scale);
                workload.write(output.resolve("inputs-" + scale));
                if (!workload.getManifest().equals(SyntheticEventGenerator.generate(
                    SyntheticEventGenerator.MASTER_SEED, scale).getManifest())) {
                    throw new IllegalStateException("Generation hashes are not reproducible at scale " + scale);
                }
                JsonObject coverage = new JsonObject();
                coverage.addProperty("scale", scale);
                coverage.addProperty("generation", "PASSED");
                coverage.addProperty("reproducibility", "PASSED_TWO_GENERATIONS");
                coverage.addProperty("generationNanos", System.nanoTime() - started);
                coverage.addProperty("differential", scale == 1000 ? "PENDING" : "NOT_RUN_RESOURCE_BOUNDARY");
                coverage.add("manifest", workload.getManifest());
                scales.add(coverage);
            }
            final JsonObject gold = FactGoldEvaluation.evaluateUdga(Paths.get(args[1]), output.resolve("gold"));
            report.add("gold", gold);
            if (!gold.get("passed").getAsBoolean()) {
                throw new IllegalStateException("Manual Gold gate failed");
            }
            final JsonArray runs = new JsonArray();
            report.add("differentialRuns", runs);
            for (int batchSize : new int[] {1, 100, 1000}) {
                runs.add(TemporalWorkloadVerifier.run(SyntheticEventGenerator.generate(
                    SyntheticEventGenerator.MASTER_SEED, 1000), batchSize,
                    output.resolve("differential-" + batchSize)));
            }
            scales.get(0).getAsJsonObject().addProperty("differential", "PASSED_ALL_THREE_BATCH_SIZES");
            report.addProperty("passed", true);
            write(output.resolve("report.json"), report);
            write(output.resolve("success.json"), report);
            resultOutput.println(report);
        } catch (Exception error) {
            report.addProperty("passed", false);
            report.addProperty("error", error.toString());
            write(output.resolve("report.json"), report);
            throw error;
        }
    }

    private static JsonObject requireRecoveryTests(Path directory) throws Exception {
        Path path = directory.resolve("TEST-org.apache.geaflow.ai.temporal.udga.TemporalUdgaIntegrationTest.xml");
        DocumentBuilderFactory factory = DocumentBuilderFactory.newInstance();
        factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
        factory.setFeature("http://xml.org/sax/features/external-general-entities", false);
        factory.setFeature("http://xml.org/sax/features/external-parameter-entities", false);
        final Element suite = factory.newDocumentBuilder().parse(path.toFile()).getDocumentElement();
        if (!"0".equals(suite.getAttribute("failures")) || !"0".equals(suite.getAttribute("errors"))) {
            throw new IllegalStateException("Prerequisite integration suite failed");
        }
        List<String> required = new ArrayList<>(java.util.Arrays.asList(
            "archivedBusinessRowSurvivesStoreReopenAndDiscardsUncommittedUpdates",
            "coordinatorFallbackPublishesRecoverableRowsAndThenContinuesLocally",
            "coordinatorFailuresNeverPublishAndRejectedIdsCanBeRetried",
            "coordinatorUsesActualThresholdsAndSignalsTheFirstExceededIteration",
            "candidatePropagationReplacesEdgesWithoutChangingNeighborTruth"));
        NodeList tests = suite.getElementsByTagName("testcase");
        for (int index = 0; index < tests.getLength(); index++) {
            Element test = (Element) tests.item(index);
            if (test.getElementsByTagName("skipped").getLength() == 0
                && test.getElementsByTagName("failure").getLength() == 0
                && test.getElementsByTagName("error").getLength() == 0) {
                required.remove(test.getAttribute("name"));
            }
        }
        if (!required.isEmpty()) {
            throw new IllegalStateException("Missing or skipped prerequisite gates: " + required);
        }
        JsonObject result = new JsonObject();
        result.addProperty("status", "PASSED");
        result.addProperty("report", path.toAbsolutePath().toString());
        result.addProperty("reportSha256", ClimateFeverDataset.sha256(Files.readAllBytes(path)));
        return result;
    }

    private static void write(Path path, JsonObject value) throws Exception {
        Files.write(path, (value + "\n").getBytes(StandardCharsets.UTF_8));
    }
}
