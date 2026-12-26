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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.geaflow.ai.retrieval.api;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import org.apache.geaflow.ai.retrieval.api.model.ExecutionMode;
import org.apache.geaflow.ai.retrieval.api.model.RetrievalBudget;
import org.apache.geaflow.ai.retrieval.api.model.RetrievalError;
import org.apache.geaflow.ai.retrieval.api.model.RetrievalErrorCode;
import org.apache.geaflow.ai.retrieval.api.model.RetrievalRequest;
import org.apache.geaflow.ai.retrieval.api.model.RetrievalResponse;
import org.apache.geaflow.ai.retrieval.api.model.RetrievalTrace;
import org.apache.geaflow.ai.retrieval.api.model.RetrievalMode;
import org.apache.geaflow.ai.retrieval.api.model.TraceStage;
import org.apache.geaflow.ai.retrieval.codec.RetrievalApiJson;
import org.apache.geaflow.ai.retrieval.execution.BudgetConstraint;
import org.apache.geaflow.ai.retrieval.execution.RecallStageStatus;
import org.apache.geaflow.ai.retrieval.execution.RecallStopReason;
import org.apache.geaflow.ai.retrieval.model.evidence.Evidence;
import org.apache.geaflow.ai.retrieval.model.evidence.EvidenceKind;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

/** JSON contract tests independent of Solon and HTTP. */
public class RetrievalApiJsonTest {

    @Test
    void hybridContractAcceptsValidVectorAndRejectsMalformedInput() {
        String valid = "{\"graphName\":\"graph\",\"query\":\"query\",\"mode\":\"HYBRID\",\"queryVector\":[1,0]}";
        org.apache.geaflow.ai.retrieval.service.RetrievalRequestValidator validator =
            new org.apache.geaflow.ai.retrieval.service.RetrievalRequestValidator(new org.apache.geaflow.ai.retrieval.config.RetrievalProperties());
        Assertions.assertEquals(org.apache.geaflow.ai.retrieval.api.model.RetrievalMode.HYBRID,
            validator.validate(RetrievalApiJson.parseRequest(valid)).getMode());
        for (String vector : new String[] {"[null]", "[\"1\"]", "{}", "[1e400]"}) {
            Assertions.assertThrows(com.google.gson.JsonParseException.class,
                () -> RetrievalApiJson.parseRequest(valid.replace("[1,0]", vector)));
        }
        for (String vector : new String[] {"[]", "[0,0]", "[1e100,0]"}) {
            org.apache.geaflow.ai.retrieval.api.model.RetrievalException error = Assertions.assertThrows(
                org.apache.geaflow.ai.retrieval.api.model.RetrievalException.class,
                () -> validator.validate(RetrievalApiJson.parseRequest(valid.replace("[1,0]", vector))));
            Assertions.assertEquals(org.apache.geaflow.ai.retrieval.api.model.RetrievalErrorCode.INVALID_REQUEST, error.getCode());
        }
    }

    @Test
    public void parsesMinimalAndFullRequests() {
        RetrievalRequest minimal = RetrievalApiJson.parseRequest(
            "{\"graphName\":\"graph\",\"query\":\"confucius\"}");
        Assertions.assertEquals("graph", minimal.getGraphName());
        Assertions.assertNull(minimal.getBudget());

        RetrievalRequest full = RetrievalApiJson.parseRequest(
            "{\"graphName\":\"graph\",\"query\":\"confucius\","
                + "\"queryVector\":[],\"mode\":\"KEYWORD\","
                + "\"executionMode\":\"SEQUENTIAL\","
                + "\"budget\":{\"topK\":10,\"timeoutMs\":3000,"
                + "\"maxCandidates\":100,\"tokenBudget\":4096},"
                + "\"futureField\":true}");
        Assertions.assertEquals("KEYWORD", full.getMode());
        Assertions.assertEquals(Integer.valueOf(100), full.getBudget().getMaxCandidates());
        Assertions.assertEquals(Collections.emptyList(), full.getQueryVector());
    }

    @Test
    public void parsesExactRankingFlag() {
        RetrievalRequest request = RetrievalApiJson.parseRequest(
            "{\"graphName\":\"graph\",\"query\":\"confucius\",\"exactRanking\":true}");
        Assertions.assertTrue(request.isExactRanking());
        org.apache.geaflow.ai.retrieval.api.model.RetrievalCommand command =
            new org.apache.geaflow.ai.retrieval.service.RetrievalRequestValidator(
                new org.apache.geaflow.ai.retrieval.config.RetrievalProperties()).validate(request);
        Assertions.assertTrue(command.isExactRanking());
        Assertions.assertThrows(com.google.gson.JsonParseException.class,
            () -> RetrievalApiJson.parseRequest("{\"graphName\":\"g\",\"query\":\"q\","
                + "\"exactRanking\":\"true\"}"));
    }

    @Test
    public void parsesLegacyPrimaryConstraintAliasesIntoCanonicalValues() {
        RetrievalBudget candidate = RetrievalApiJson.parseRequest(
            "{\"graphName\":\"graph\",\"query\":\"q\","
                + "\"budget\":{\"primaryConstraint\":\"CANDIDATE\"}}").getBudget();
        RetrievalBudget tokens = RetrievalApiJson.parseRequest(
            "{\"graphName\":\"graph\",\"query\":\"q\","
                + "\"budget\":{\"primaryConstraint\":\"TOKEN\"}}").getBudget();

        Assertions.assertEquals(BudgetConstraint.CANDIDATES, candidate.getPrimaryConstraint());
        Assertions.assertEquals(BudgetConstraint.TOKENS, tokens.getPrimaryConstraint());
    }

    @Test
    public void checkedInExamplesAreValidContractDocuments() throws IOException {
        RetrievalRequest request = RetrievalApiJson.parseRequest(read("retrieval/api/request-full.json"));
        RetrievalResponse response = RetrievalApiJson.parseResponse(
            read("retrieval/api/response-empty.json"));
        RetrievalError error = RetrievalApiJson.parseError(read("retrieval/api/error-index-not-ready.json"));

        Assertions.assertEquals("week1-keyword-graph", request.getGraphName());
        Assertions.assertTrue(response.getEvidence().isEmpty());
        Assertions.assertNull(response.getTrace().getRequestedMode());
        Assertions.assertEquals(0.0, response.getTrace().getCascadeMinProbeScoreGap());
        Assertions.assertEquals(0, response.getTrace().getCascadeMinProbeEvidence());
        Assertions.assertEquals(RetrievalErrorCode.INDEX_NOT_READY, error.getCode());
    }

    @Test
    public void rejectsWrongTypesMalformedJsonAndDuplicateFields() {
        Assertions.assertThrows(RuntimeException.class,
            () -> RetrievalApiJson.parseRequest("{\"graphName\":1,\"query\":\"x\"}"));
        Assertions.assertThrows(RuntimeException.class,
            () -> RetrievalApiJson.parseRequest("{\"graphName\":\"g\",\"query\":\"x\","
                + "\"budget\":{\"topK\":1.5}}"));
        Assertions.assertThrows(RuntimeException.class,
            () -> RetrievalApiJson.parseRequest("{\"graphName\":\"g\",\"query\":\"x\","
                + "\"budget\":1}"));
        Assertions.assertThrows(RuntimeException.class,
            () -> RetrievalApiJson.parseRequest("{\"graphName\":\"g\",\"query\":\"x\","
                + "\"queryVector\":[null]}"));
        Assertions.assertThrows(RuntimeException.class,
            () -> RetrievalApiJson.parseRequest("{\"graphName\":\"g\",\"query\":\"x\"} trailing"));
        Assertions.assertThrows(RuntimeException.class,
            () -> RetrievalApiJson.parseRequest("{\"graphName\":\"g\",\"graphName\":\"x\","
                + "\"query\":\"q\"}"));
        StringBuilder oversized = new StringBuilder("{\"graphName\":\"g\",\"query\":\"");
        for (int i = 0; i < 1024 * 1024; i++) {
            oversized.append('x');
        }
        oversized.append("\"}");
        Assertions.assertThrows(RuntimeException.class,
            () -> RetrievalApiJson.parseRequest(oversized.toString()));
        StringBuilder unicodeOversized = new StringBuilder("{\"graphName\":\"g\",\"query\":\"");
        for (int i = 0; i < 350 * 1024; i++) {
            unicodeOversized.append('\u4e2d');
        }
        unicodeOversized.append("\"}");
        Assertions.assertThrows(RuntimeException.class,
            () -> RetrievalApiJson.parseRequest(unicodeOversized.toString()));
    }

    @Test
    public void responseKeepsRequiredCollectionsAndRoundTrips() {
        RetrievalResponse response = new RetrievalResponse();
        response.setRequestId("req-1");
        response.setGraphName("graph");
        response.setGraphVersion("v1");
        response.setEvidence(Collections.singletonList(new Evidence("e-1", EvidenceKind.CHUNK,
            "text", null, null, null, null, null, null, 1, null,
            Evidence.CURRENT_SCHEMA_VERSION, null, null, null, null, null)));
        RetrievalTrace trace = new RetrievalTrace();
        trace.setTraceVersion("v1");
        trace.setRequestId("req-1");
        trace.setOriginalQuery("confucius");
        trace.setRequestedMode(RetrievalMode.FIXED_HYBRID);
        trace.setSelectedMode(RetrievalMode.HYBRID);
        trace.setExecutionMode(ExecutionMode.SEQUENTIAL);
        trace.setStages(Collections.singletonList(new TraceStage("keyword", "COMPLETED", null)));
        trace.setStopReason("COMPLETED");
        trace.setRequestId("req-1");
        trace.setGraphVersion("v1");
        trace.setVisibleGraphVersion("v1");
        trace.setActualVisibleGraphVersion("v1");
        trace.setDeltaDigest("delta-digest");
        trace.setStatisticsVersion("stats-v1");
        trace.setUniqueVertices(3);
        trace.setGraphTokensEstimated(7);
        trace.setGraphEvidenceYield(2);
        trace.setGraphGrowthRate(0.5);
        trace.setGraphMarginalYield(0.25);
        trace.setRawCandidatesScored(Collections.singletonMap("BM25", 9));
        trace.setStageElapsedNanos(Collections.singletonMap("BM25", 12L));
        trace.setUniqueEvidenceCandidates(4);
        trace.setTokensRetained(6L);
        trace.setTokenEstimatorVersion("chars4-v1");
        trace.setRerankerVersion("deterministic-reranker-v1");
        trace.setPrimaryConstraint("TOKENS");
        trace.setIndexVersion("v1");
        trace.setSelectedChannels(java.util.Arrays.asList("BM25", "VECTOR"));
        Map<String, Integer> channelBudgets = new HashMap<>();
        channelBudgets.put("BM25", 500);
        channelBudgets.put("VECTOR", 500);
        trace.setChannelBudgets(channelBudgets);
        Map<String, Integer> candidateCounts = new HashMap<>();
        candidateCounts.put("BM25", 2);
        candidateCounts.put("VECTOR", 2);
        trace.setCandidateCounts(candidateCounts);
        Map<String, Integer> evaluatedCounts = new HashMap<>();
        evaluatedCounts.put("BM25", 2);
        evaluatedCounts.put("VECTOR", 2);
        trace.setEvaluatedCounts(evaluatedCounts);
        Map<String, RecallStageStatus> channelStatuses = new HashMap<>();
        channelStatuses.put("BM25", RecallStageStatus.SUCCESS);
        channelStatuses.put("VECTOR", RecallStageStatus.SUCCESS);
        trace.setChannelStatuses(channelStatuses);
        Map<String, RecallStopReason> channelStopReasons = new HashMap<>();
        channelStopReasons.put("BM25", RecallStopReason.COMPLETED);
        channelStopReasons.put("VECTOR", RecallStopReason.COMPLETED);
        trace.setChannelStopReasons(channelStopReasons);
        trace.setEffectiveCandidateBudget(1000);
        trace.setEffectiveTopK(10);
        trace.setTotalCandidatesEvaluated(4);
        trace.setBm25Weight(1.0);
        trace.setVectorWeight(1.0);
        trace.setRrfRankConstant(60);
        response.setTrace(trace);
        response.setEffectiveBudget(new RetrievalBudget(10, 3000, 100, 4096, BudgetConstraint.TOKENS));

        String json = RetrievalApiJson.toJson(response);
        RetrievalResponse restored = RetrievalApiJson.parseResponse(json);

        Assertions.assertEquals("req-1", restored.getRequestId());
        Assertions.assertEquals(1, restored.getEvidence().size());
        Assertions.assertNotNull(restored.getSources());
        Assertions.assertNotNull(restored.getDegradedChannels());
        Assertions.assertEquals("v1", restored.getTrace().getTraceVersion());
        Assertions.assertEquals(RetrievalMode.FIXED_HYBRID, restored.getTrace().getRequestedMode());
        Assertions.assertEquals(RetrievalMode.HYBRID, restored.getTrace().getSelectedMode());
        Assertions.assertEquals("delta-digest", restored.getTrace().getDeltaDigest());
        Assertions.assertEquals("stats-v1", restored.getTrace().getStatisticsVersion());
        Assertions.assertEquals(3, restored.getTrace().getUniqueVertices());
        Assertions.assertEquals(7, restored.getTrace().getGraphTokensEstimated());
        Assertions.assertEquals(2, restored.getTrace().getGraphEvidenceYield());
        Assertions.assertEquals(0.5, restored.getTrace().getGraphGrowthRate(), 1.0e-9);
        Assertions.assertEquals(0.25, restored.getTrace().getGraphMarginalYield(), 1.0e-9);
        Assertions.assertEquals(Integer.valueOf(9), restored.getTrace().getRawCandidatesScored().get("BM25"));
        Assertions.assertEquals(Long.valueOf(12L), restored.getTrace().getStageElapsedNanos().get("BM25"));
        Assertions.assertEquals(4, restored.getTrace().getUniqueEvidenceCandidates());
        Assertions.assertEquals(6L, restored.getTrace().getTokensRetained());
        Assertions.assertEquals("chars4-v1", restored.getTrace().getTokenEstimatorVersion());
        Assertions.assertEquals("deterministic-reranker-v1", restored.getTrace().getRerankerVersion());
        Assertions.assertEquals("TOKENS", restored.getTrace().getPrimaryConstraint());
        Assertions.assertEquals("req-1", restored.getTrace().getRequestId());
        Assertions.assertEquals(4, restored.getTrace().getTotalCandidatesEvaluated());
        Assertions.assertEquals(java.util.Arrays.asList("BM25", "VECTOR"),
            restored.getTrace().getSelectedChannels());
        Assertions.assertEquals(Integer.valueOf(4096),
            restored.getEffectiveBudget().getTokenBudget());
        Assertions.assertEquals(BudgetConstraint.TOKENS,
            restored.getEffectiveBudget().getPrimaryConstraint());

        trace.setExecutionMode(ExecutionMode.CASCADED);
        trace.setCascadeDecision("RUN_GRAPH");
        trace.setCascadeProbeScoreGap(1.0);
        Assertions.assertThrows(RuntimeException.class, () -> RetrievalApiJson.toJson(response));
        trace.setExecutionMode(ExecutionMode.SEQUENTIAL);
        trace.setCascadeDecision(null);
        response.getTrace().setPrimaryConstraint("CANDIDATES");
        Assertions.assertThrows(RuntimeException.class,
            () -> RetrievalApiJson.toJson(response));
        response.getTrace().setPrimaryConstraint("TOKENS");
        response.getTrace().getCandidateCounts().put("BM25", 3);
        Assertions.assertThrows(RuntimeException.class, () -> RetrievalApiJson.toJson(response));
    }

    @Test
    public void rejectsIncompleteHybridTraceContract() {
        RetrievalResponse response = new RetrievalResponse();
        response.setRequestId("req-hybrid");
        response.setGraphName("graph");
        response.setGraphVersion("v1");
        response.setEffectiveBudget(new RetrievalBudget(1, 100, 2, 10));
        RetrievalTrace trace = new RetrievalTrace();
        trace.setTraceVersion("v1");
        trace.setRequestId("req-hybrid");
        trace.setOriginalQuery("q");
        trace.setSelectedMode(RetrievalMode.HYBRID);
        trace.setExecutionMode(ExecutionMode.SEQUENTIAL);
        trace.setGraphVersion("v1");
        trace.setIndexVersion("v1");
        trace.setSelectedChannels(java.util.Arrays.asList("BM25", "VECTOR"));
        trace.setChannelBudgets(Collections.singletonMap("BM25", 2));
        response.setTrace(trace);

        Assertions.assertThrows(RuntimeException.class,
            () -> RetrievalApiJson.toJson(response));
    }

    @Test
    public void rejectsMismatchedTraceRequestId() {
        String json = responseJson("KEYWORD", "SEQUENTIAL", 10, 3000, 100, 4096)
            .replace("\"stages\":[]", "\"requestId\":\"other\",\"stages\":[]");
        Assertions.assertThrows(RuntimeException.class, () -> RetrievalApiJson.parseResponse(json));
    }

    @Test
    public void emptyResponseUsesArraysInsteadOfNullCollections() {
        String json = "{\"requestId\":\"req-2\",\"graphName\":\"graph\","
            + "\"graphVersion\":\"v1\",\"evidence\":[],"
            + "\"sources\":[],\"degradedChannels\":[],"
            + "\"trace\":{\"traceVersion\":\"v1\","
            + "\"requestId\":\"req-2\","
            + "\"originalQuery\":\"none\",\"selectedMode\":\"KEYWORD\","
            + "\"executionMode\":\"SEQUENTIAL\",\"primaryConstraint\":\"CANDIDATES\","
            + "\"effectiveTopK\":10,\"effectiveCandidateBudget\":100,\"stages\":[]},"
            + "\"effectiveBudget\":{\"topK\":10,\"timeoutMs\":3000,"
            + "\"maxCandidates\":100,\"tokenBudget\":4096}}";
        RetrievalResponse response = RetrievalApiJson.parseResponse(json);

        Assertions.assertNotNull(response.getEvidence());
        Assertions.assertNotNull(response.getSources());
        Assertions.assertNotNull(response.getDegradedChannels());
        Assertions.assertTrue(response.getEvidence().isEmpty());
    }

    @Test
    public void rejectsResponseMissingRequiredSections() {
        Assertions.assertThrows(RuntimeException.class, () -> RetrievalApiJson.parseResponse(
            "{\"requestId\":\"r\",\"graphName\":\"g\",\"graphVersion\":\"v1\"}"));
    }

    @Test
    public void rejectsResponseTraceWithoutStages() {
        String json = "{\"requestId\":\"r\",\"graphName\":\"g\","
            + "\"graphVersion\":\"v1\",\"evidence\":[],\"paths\":[],"
            + "\"sources\":[],\"degradedChannels\":[],"
            + "\"trace\":{\"traceVersion\":\"v1\","
            + "\"originalQuery\":\"q\",\"selectedMode\":\"KEYWORD\","
            + "\"executionMode\":\"SEQUENTIAL\"},"
            + "\"effectiveBudget\":{\"topK\":1,\"timeoutMs\":1,"
            + "\"maxCandidates\":1,\"tokenBudget\":1}}";
        Assertions.assertThrows(RuntimeException.class, () -> RetrievalApiJson.parseResponse(json));
    }

    @Test
    public void rejectsUnsupportedTraceModesAndUnboundedEffectiveBudget() {
        String parallel = responseJson("KEYWORD", "PARALLEL", 10, 3000, 100, 4096);
        Assertions.assertEquals(ExecutionMode.PARALLEL,
            RetrievalApiJson.parseResponse(parallel).getTrace().getExecutionMode());

        String unsupportedMode = responseJson("UNKNOWN", "SEQUENTIAL", 10, 3000, 100, 4096);
        Assertions.assertThrows(RuntimeException.class,
            () -> RetrievalApiJson.parseResponse(unsupportedMode));

        String overLimit = responseJson("KEYWORD", "SEQUENTIAL", 101, 3000, 100, 4096);
        Assertions.assertThrows(RuntimeException.class,
            () -> RetrievalApiJson.parseResponse(overLimit));
    }

    @Test
    public void rejectsBlankRequiredResponseAndErrorFields() {
        String blankGraph = responseJson("KEYWORD", "SEQUENTIAL", 10, 3000, 100, 4096)
            .replace("\"graphName\":\"graph\"", "\"graphName\":\" \"");
        Assertions.assertThrows(RuntimeException.class,
            () -> RetrievalApiJson.parseResponse(blankGraph));
        Assertions.assertThrows(RuntimeException.class, () -> RetrievalApiJson.parseError(
            "{\"requestId\":\" \",\"code\":\"INTERNAL_ERROR\","
                + "\"message\":\"x\",\"retriable\":false}"));
    }

    @Test
    public void rejectsIncompleteResponseSerialization() {
        RetrievalResponse response = new RetrievalResponse();
        Assertions.assertThrows(RuntimeException.class, () -> RetrievalApiJson.toJson(response));
    }

    @Test
    public void errorCodeAndRetriableFlagAreStable() {
        RetrievalError error = new RetrievalError("req-3", RetrievalErrorCode.INDEX_NOT_READY,
            "not ready");
        RetrievalError restored = RetrievalApiJson.parseError(RetrievalApiJson.toJson(error));

        Assertions.assertEquals(RetrievalErrorCode.INDEX_NOT_READY, restored.getCode());
        Assertions.assertTrue(restored.isRetriable());
        Assertions.assertEquals(503, restored.getCode().getHttpStatus());
        Assertions.assertThrows(RuntimeException.class, () -> RetrievalApiJson.parseError(
            "{\"requestId\":\"r\",\"code\":\"INDEX_NOT_READY\","
                + "\"message\":\"x\",\"retriable\":false}"));
    }

    @Test
    public void documentsEveryErrorCodeMapping() {
        Map<RetrievalErrorCode, Integer> statuses = new HashMap<>();
        statuses.put(RetrievalErrorCode.INVALID_REQUEST, 400);
        statuses.put(RetrievalErrorCode.UNSUPPORTED_OPTION, 400);
        statuses.put(RetrievalErrorCode.AUTHENTICATION_REQUIRED, 401);
        statuses.put(RetrievalErrorCode.FORBIDDEN, 403);
        statuses.put(RetrievalErrorCode.GRAPH_NOT_FOUND, 404);
        statuses.put(RetrievalErrorCode.INDEX_NOT_READY, 503);
        statuses.put(RetrievalErrorCode.RETRIEVAL_TIMEOUT, 504);
        statuses.put(RetrievalErrorCode.INTERNAL_ERROR, 500);

        Assertions.assertEquals(RetrievalErrorCode.values().length, statuses.size());
        for (Map.Entry<RetrievalErrorCode, Integer> entry : statuses.entrySet()) {
            RetrievalErrorCode code = entry.getKey();
            Assertions.assertEquals(entry.getValue().intValue(), code.getHttpStatus());
            Assertions.assertEquals(code == RetrievalErrorCode.INDEX_NOT_READY
                || code == RetrievalErrorCode.RETRIEVAL_TIMEOUT, code.isRetriable());
            RetrievalError parsed = RetrievalApiJson.parseError(RetrievalApiJson.toJson(
                new RetrievalError("request", code, "message")));
            Assertions.assertEquals(code, parsed.getCode());
        }
    }

    @Test
    public void outputUsesDocumentedCamelCaseNames() {
        RetrievalRequest request = new RetrievalRequest();
        request.setGraphName("graph");
        request.setQuery("q");
        request.setBudget(new RetrievalBudget(1, 2, 3, 4));
        JsonObject json = new JsonParser().parse(RetrievalApiJson.toJson(request)).getAsJsonObject();

        Assertions.assertTrue(json.has("graphName"));
        Assertions.assertTrue(json.has("query"));
        Assertions.assertTrue(json.has("budget"));
        Assertions.assertTrue(json.getAsJsonObject("budget").has("maxCandidates"));
        Assertions.assertFalse(json.has("graph_name"));
    }

    private static String read(String resource) throws IOException {
        InputStream stream = RetrievalApiJsonTest.class.getClassLoader()
            .getResourceAsStream(resource);
        Assertions.assertNotNull(stream);
        try (Reader reader = new InputStreamReader(stream, StandardCharsets.UTF_8)) {
            StringBuilder result = new StringBuilder();
            char[] buffer = new char[1024];
            int count;
            while ((count = reader.read(buffer)) >= 0) {
                result.append(buffer, 0, count);
            }
            return result.toString();
        }
    }

    private static String responseJson(String mode, String executionMode, int topK,
                                       int timeoutMs, int maxCandidates, int tokenBudget) {
        return "{\"requestId\":\"r\",\"graphName\":\"graph\","
            + "\"graphVersion\":\"v1\",\"evidence\":[],\"paths\":[],"
            + "\"sources\":[],\"degradedChannels\":[],\"trace\":{"
            + "\"traceVersion\":\"v1\",\"requestId\":\"r\",\"originalQuery\":\"q\","
            + "\"selectedMode\":\"" + mode + "\",\"executionMode\":\""
            + executionMode + "\",\"primaryConstraint\":\"CANDIDATES\","
            + "\"effectiveTopK\":10,\"effectiveCandidateBudget\":100,\"stages\":[]},"
            + "\"effectiveBudget\":{"
            + "\"topK\":" + topK + ",\"timeoutMs\":" + timeoutMs
            + ",\"maxCandidates\":" + maxCandidates + ",\"tokenBudget\":"
            + tokenBudget + "}}";
    }
}
