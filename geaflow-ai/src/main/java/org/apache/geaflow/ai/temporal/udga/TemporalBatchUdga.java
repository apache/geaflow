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
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import org.apache.geaflow.ai.temporal.codec.TemporalJsonCodec;
import org.apache.geaflow.ai.temporal.model.FactKey;
import org.apache.geaflow.ai.temporal.semantics.NormalizedMemoryEvent;
import org.apache.geaflow.common.type.primitive.BinaryStringType;
import org.apache.geaflow.common.type.primitive.StringType;
import org.apache.geaflow.dsl.common.algo.AlgorithmRuntimeContext;
import org.apache.geaflow.dsl.common.algo.AlgorithmUserFunction;
import org.apache.geaflow.dsl.common.algo.IncrementalAlgorithmUserFunction;
import org.apache.geaflow.dsl.common.data.Row;
import org.apache.geaflow.dsl.common.data.RowEdge;
import org.apache.geaflow.dsl.common.data.RowVertex;
import org.apache.geaflow.dsl.common.data.impl.ObjectRow;
import org.apache.geaflow.dsl.common.types.GraphSchema;
import org.apache.geaflow.dsl.common.types.StructType;
import org.apache.geaflow.dsl.common.types.TableField;
import org.apache.geaflow.dsl.runtime.engine.GeaFlowAlgorithmDynamicRuntimeContext;
import org.apache.geaflow.model.graph.edge.EdgeDirection;

/** Event vertices dispatch a finite batch; FactKey vertices persist its complete timeline. */
public final class TemporalBatchUdga implements AlgorithmUserFunction<Object, TemporalMessage>,
    IncrementalAlgorithmUserFunction {

    private AlgorithmRuntimeContext<Object, TemporalMessage> context;

    @Override
    public void init(AlgorithmRuntimeContext<Object, TemporalMessage> context, Object[] params) {
        this.context = context;
    }

    @Override
    public void process(RowVertex vertex, Optional<Row> updatedValues,
                        Iterator<TemporalMessage> messages) {
        if (!Boolean.getBoolean("temporal.benchmark.profile")) {
            processBusiness(vertex, updatedValues, messages);
            return;
        }
        long cpu = TemporalExecutionProfile.cpu();
        long wall = System.nanoTime();
        try {
            processBusiness(vertex, updatedValues, messages);
        } finally {
            long elapsedCpu = TemporalExecutionProfile.cpu();
            JsonObject profile = new JsonObject();
            profile.addProperty("iteration", context.getCurrentIterationId());
            profile.addProperty("wallNanos", System.nanoTime() - wall);
            profile.addProperty("cpuNanos", cpu < 0 || elapsedCpu < 0 ? null : elapsedCpu - cpu);
            context.take(ObjectRow.create(vertex.getId(), TemporalGraphSchema.encode(profile.toString()), "PROFILE"));
        }
    }

    private void processBusiness(RowVertex vertex, Optional<Row> updatedValues,
                                 Iterator<TemporalMessage> messages) {
        String payload = vertex.getValue().getField(0, BinaryStringType.INSTANCE).toString();
        String encoded = vertex.getValue().getField(2, BinaryStringType.INSTANCE).toString();
        boolean audit = encoded.startsWith("audit:");
        JsonObject control = "-".equals(encoded) || audit ? null : new TemporalJsonCodec().parseObject(
            TemporalGraphSchema.decode(encoded));
        long iteration = context.getCurrentIterationId();
        String id = vertex.getId().toString();
        JsonObject step = step(id, vertex.getLabel(), iteration);
        if ("event".equals(vertex.getLabel())) {
            if (iteration == 1L) {
                for (RowEdge edge : context.loadDynamicEdges(EdgeDirection.OUT)) {
                    if ("applies_to".equals(edge.getLabel())) {
                        if (control == null) {
                            if ("audit:pulse".equals(encoded)) {
                                context.sendMessage(edge.getTargetId(), TemporalMessage.change(
                                    "audit:" + auditWindow(), id,
                                    edge.getTargetId().toString(), id, "", "AUDIT_PULSE"));
                            } else {
                                context.sendMessage(edge.getTargetId(),
                                    audit ? TemporalMessage.event(encoded, id, edge.getTargetId().toString(),
                                        TemporalGraphSchema.decode(payload))
                                        : new TemporalMessage(TemporalGraphSchema.decode(payload)));
                            }
                        } else {
                            send(edge.getTargetId(), TemporalMessage.event(control.get("batchId").getAsString(),
                                id, edge.getTargetId().toString(), TemporalGraphSchema.decode(payload)),
                                control, step);
                        }
                        step.addProperty("active", true);
                    }
                }
            }
            emitStep(control, step);
            return;
        }
        FactKey key = FactKeyState.key(new TemporalJsonCodec().parseObject(
            TemporalGraphSchema.decode(payload)));
        FactKeyState state;
        if (updatedValues.isPresent()) {
            state = FactKeyState.fromRow(key, updatedValues.get());
        } else {
            String seed = vertex.getValue().getField(1, BinaryStringType.INSTANCE).toString();
            state = "-".equals(seed) ? FactKeyState.empty(key) : FactKeyState.decode(seed);
            if (!key.equals(state.getKey())) {
                throw new IllegalArgumentException("Seed belongs to another FactKey");
            }
        }
        long auditWindow = audit ? auditWindow() : 0L;
        step.addProperty("restoredEvents", state.getSnapshot().getEvents().size());
        if (iteration == 1L && !audit) {
            context.take(ObjectRow.create(vertex.getId(), state.encode(),
                updatedValues.isPresent() ? "PREVIOUS_ROW" : "SEED_ROW"));
        }
        Set<String> seen = new TreeSet<>();
        if (control != null && iteration > 1L && updatedValues.isPresent()) {
            JsonArray saved = new TemporalJsonCodec().parseObject("{\"seen\":"
                + updatedValues.get().getField(6, StringType.INSTANCE) + "}").getAsJsonArray("seen");
            for (JsonElement item : saved) {
                seen.add(item.getAsString());
            }
        }
        List<NormalizedMemoryEvent> events = new ArrayList<>();
        String auditBatch = null;
        Map<String, TemporalMessage> changes = new TreeMap<>();
        while (messages.hasNext()) {
            TemporalMessage message = messages.next();
            if (control != null && (!control.get("batchId").getAsString().equals(message.getBatchId())
                || !id.equals(message.getTarget()))) {
                throw new IllegalArgumentException("Message belongs to another batch or recipient");
            }
            step.getAsJsonArray("received").add(message.toJson());
            if (message.getBatchId().startsWith("audit:")) {
                if (auditBatch != null && !auditBatch.equals(message.getBatchId())) {
                    throw new IllegalArgumentException("Mixed audit windows");
                }
                auditBatch = message.getBatchId();
            }
            if (message.getEventJson() != null) {
                events.add(new TemporalJsonCodec().decodeEvent(message.getEventJson()));
            } else {
                changes.put(message.token(), message);
            }
        }
        if (control != null && control.has("fallbackIterationLimit")
            && iteration > control.get("fallbackIterationLimit").getAsLong()) {
            step.addProperty("active", step.getAsJsonArray("received").size() > 0);
            step.addProperty("fallbackReason", "ITERATIONS");
            step.addProperty("businessDigest", state.getDigest());
            for (com.google.gson.JsonElement received : step.getAsJsonArray("received")) {
                step.getAsJsonArray("pending").add(received);
            }
            emitStep(control, step);
            return;
        }
        String previousDigest = state.getDigest();
        if (!events.isEmpty()) {
            state = state.applyBatch(events);
            step.addProperty("replayedEvents", state.getSnapshot().getEvents().size());
        }
        boolean businessChanged = !previousDigest.equals(state.getDigest());
        step.addProperty("businessChanged", businessChanged);
        if (control != null) {
            String batch = control.get("batchId").getAsString();
            boolean viewChanged = iteration == 1L && control.get("viewChanged").getAsBoolean();
            step.addProperty("viewChanged", viewChanged);
            if (viewChanged) {
                TemporalMessage change = TemporalMessage.change(batch, id, id, id,
                    control.get("viewDigest").getAsString(), "VIEW_CHANGED");
                changes.put(change.token(), change);
            }
            if (businessChanged) {
                TemporalMessage change = TemporalMessage.change(batch, id, id, id,
                    state.getDigest(), "STATE_CHANGED");
                changes.put(change.token(), change);
            }
            Map<String, Object> neighbors = new TreeMap<>();
            for (RowEdge edge : context.loadEdges(EdgeDirection.OUT)) {
                if ("candidate".equals(edge.getLabel())) {
                    neighbors.put(edge.getTargetId().toString(), edge.getTargetId());
                }
            }
            for (TemporalMessage change : changes.values()) {
                if (seen.add(change.token())) {
                    for (Map.Entry<String, Object> neighbor : neighbors.entrySet()) {
                        send(neighbor.getValue(), change.forward(id, neighbor.getKey()), control, step);
                    }
                }
            }
            step.addProperty("active", viewChanged || businessChanged
                || step.getAsJsonArray("received").size() > 0);
            step.addProperty("invalidationDigest", FactKeyState.digest(
                TemporalPropagationPlan.strings(seen).toString()));
            Object[] fields = Arrays.copyOf(((ObjectRow) state.toRow()).getFields(), 7);
            fields[6] = TemporalPropagationPlan.strings(seen).toString();
            context.updateVertexValue(ObjectRow.create(fields));
        } else {
            step.addProperty("active", !events.isEmpty());
            context.updateVertexValue(state.toRow());
        }
        step.addProperty("businessDigest", state.getDigest());
        if (auditBatch != null && !events.isEmpty()) {
            if (Integer.parseInt(auditBatch.substring(6)) != auditWindow) {
                throw new IllegalStateException("Audit Row did not advance through every window");
            }
            JsonObject result = new JsonObject();
            result.addProperty("batch", Integer.parseInt(auditBatch.substring(6)));
            result.addProperty("row", state.encode());
            JsonObject decisions = new JsonObject();
            org.apache.geaflow.ai.temporal.trace.TraceBuilder.replay(state.getSnapshot().getEvents())
                .forEach(decisions::add);
            result.add("decisions", decisions);
            result.add("execution", step);
            context.take(ObjectRow.create(id, TemporalGraphSchema.encode(result.toString()), "WINDOW_RESULT"));
        }
        emitStep(control, step);
    }

    private long auditWindow() {
        Object runtime = context;
        if (!(runtime instanceof GeaFlowAlgorithmDynamicRuntimeContext)) {
            throw new IllegalStateException("Window audit requires the real dynamic runtime context");
        }
        return ((GeaFlowAlgorithmDynamicRuntimeContext) runtime).getIncVCTraversalCtx()
            .getRuntimeContext().getWindowId();
    }

    private JsonObject step(String id, String kind, long iteration) {
        JsonObject value = new JsonObject();
        value.addProperty("vertex", id);
        value.addProperty("kind", kind);
        value.addProperty("iteration", iteration);
        value.addProperty("active", false);
        value.addProperty("businessChanged", false);
        value.addProperty("viewChanged", false);
        value.addProperty("limitReached", false);
        value.addProperty("replayedEvents", 0);
        value.addProperty("restoredEvents", 0);
        value.add("sent", new JsonArray());
        value.add("received", new JsonArray());
        value.add("pending", new JsonArray());
        return value;
    }

    private void send(Object target, TemporalMessage message, JsonObject control, JsonObject step) {
        if (context.getCurrentIterationId() >= control.get("maxIterations").getAsLong()) {
            step.addProperty("limitReached", true);
            step.getAsJsonArray("pending").add(message.toJson());
        } else {
            context.sendMessage(target, message);
            step.getAsJsonArray("sent").add(message.toJson());
        }
    }

    private void emitStep(JsonObject control, JsonObject step) {
        if (control != null) {
            step.addProperty("batchId", control.get("batchId").getAsString());
            if ("fact_key".equals(step.get("kind").getAsString())) {
                step.addProperty("viewDigest", control.get("viewDigest").getAsString());
            }
            Set<String> activation = new TreeSet<>();
            if (step.get("viewChanged").getAsBoolean()) {
                activation.add("VIEW_CHANGED");
            }
            for (JsonElement received : step.getAsJsonArray("received")) {
                activation.add(received.getAsJsonObject().get("reason").getAsString());
            }
            if ("event".equals(step.get("kind").getAsString()) && step.get("active").getAsBoolean()) {
                activation.add("SEED_EVENT");
            }
            JsonArray reasons = new JsonArray();
            activation.forEach(value -> reasons.add(new com.google.gson.JsonPrimitive(value)));
            step.add("activationReasons", reasons);
            step.addProperty("stopReason", step.has("fallbackReason") ? "FALLBACK_REQUIRED"
                : step.get("limitReached").getAsBoolean() ? "ITERATION_LIMIT"
                : step.getAsJsonArray("sent").size() > 0 ? "PROPAGATED"
                : step.get("active").getAsBoolean() ? "NO_NEW_OUTBOUND_TOKEN" : "NO_CHANGES");
            for (String field : new String[] {"received", "sent", "pending"}) {
                List<String> ordered = new ArrayList<>();
                for (JsonElement message : step.getAsJsonArray(field)) {
                    ordered.add(message.toString());
                }
                java.util.Collections.sort(ordered);
                JsonArray canonical = new JsonArray();
                ordered.forEach(value -> canonical.add(new TemporalJsonCodec().parseObject(value)));
                step.add(field, canonical);
            }
            context.take(ObjectRow.create(step.get("vertex").getAsString(),
                TemporalGraphSchema.encode(step.toString()), "TRACE"));
        }
    }

    @Override
    public void finish(RowVertex vertex, Optional<Row> updatedValues) {
        if ("fact_key".equals(vertex.getLabel()) && updatedValues.isPresent()) {
            String payload = vertex.getValue().getField(0, BinaryStringType.INSTANCE).toString();
            FactKey key = FactKeyState.key(new TemporalJsonCodec().parseObject(
                TemporalGraphSchema.decode(payload)));
            FactKeyState state = FactKeyState.fromRow(key, updatedValues.get());
            String control = vertex.getValue().getField(2, BinaryStringType.INSTANCE).toString();
            if (control.startsWith("audit:state:")) {
                long window = auditWindow();
                JsonObject summary = new JsonObject();
                summary.addProperty("batch", window);
                summary.add("key", new TemporalJsonCodec().factKeyToJson(key));
                summary.addProperty("digest", state.getDigest());
                context.take(ObjectRow.create(vertex.getId(), TemporalGraphSchema.encode(summary.toString()), "WINDOW_STATE"));
                if (window != Integer.parseInt(control.substring("audit:state:".length()))) {
                    return;
                }
            }
            context.take(ObjectRow.create(vertex.getId(), state.encode(), "RESULT"));
        }
    }

    @Override
    public StructType getOutputType(GraphSchema graphSchema) {
        return new StructType(new TableField("vertex_id", graphSchema.getIdType(), false),
            new TableField("state_payload", StringType.INSTANCE, false),
            new TableField("phase", StringType.INSTANCE, false));
    }
}
