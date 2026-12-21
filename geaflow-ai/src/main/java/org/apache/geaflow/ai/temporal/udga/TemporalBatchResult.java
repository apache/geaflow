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
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.apache.geaflow.ai.temporal.codec.TemporalJsonCodec;
import org.apache.geaflow.ai.temporal.semantics.CanonicalSnapshot;
import org.apache.geaflow.ai.temporal.trace.DecisionTrace;

/** One published commit, including its execution method and submitted-event decisions. */
public final class TemporalBatchResult {

    private final CanonicalSnapshot snapshot;
    private final JsonObject report;
    private final List<DecisionTrace> decisions;

    TemporalBatchResult(CanonicalSnapshot snapshot, JsonObject report, List<DecisionTrace> decisions) {
        this.snapshot = snapshot;
        this.decisions = Collections.unmodifiableList(new ArrayList<>(decisions));
        JsonObject copy = new TemporalJsonCodec().copyObject(report);
        JsonArray traces = new JsonArray();
        decisions.forEach(trace -> traces.add(trace.toJson()));
        copy.add("decisionTraces", traces);
        this.report = copy;
    }

    public CanonicalSnapshot getSnapshot() {
        return snapshot;
    }

    public String getMethod() {
        return report.get("method").getAsString();
    }

    public String getFallbackStatus() {
        return report.get("fallbackStatus").getAsString();
    }

    public int getRevision() {
        return report.get("revision").getAsInt();
    }

    public List<DecisionTrace> getDecisionTraces() {
        return decisions;
    }

    public JsonObject toJson() {
        return new TemporalJsonCodec().copyObject(report);
    }
}
