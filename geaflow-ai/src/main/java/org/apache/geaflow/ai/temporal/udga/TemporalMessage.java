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

import com.google.gson.JsonObject;
import java.io.Serializable;

/** Event delivery or a stable, finite candidate invalidation token. */
public final class TemporalMessage implements Serializable {

    private static final long serialVersionUID = 1L;
    private final String eventJson;
    private final String batchId;
    private final String source;
    private final String target;
    private final String origin;
    private final String digest;
    private final String reason;

    public TemporalMessage(String eventJson) {
        this("legacy", "", "", "", "", "EVENT", java.util.Objects.requireNonNull(eventJson));
    }

    private TemporalMessage(String batchId, String source, String target, String origin,
                            String digest, String reason, String eventJson) {
        this.batchId = batchId;
        this.source = source;
        this.target = target;
        this.origin = origin;
        this.digest = digest;
        this.reason = reason;
        this.eventJson = eventJson;
    }

    static TemporalMessage event(String batch, String source, String target, String json) {
        return new TemporalMessage(batch, source, target, source, FactKeyState.digest(json), "EVENT", json);
    }

    static TemporalMessage change(String batch, String source, String target, String origin,
                                  String digest, String reason) {
        return new TemporalMessage(batch, source, target, origin, digest, reason, null);
    }

    TemporalMessage forward(String sender, String receiver) {
        return change(batchId, sender, receiver, origin, digest, reason);
    }

    String token() {
        return origin + ":" + reason + ":" + digest;
    }

    String getBatchId() {
        return batchId;
    }

    String getTarget() {
        return target;
    }

    public String getEventJson() {
        return eventJson;
    }

    JsonObject toJson() {
        JsonObject value = new JsonObject();
        value.addProperty("batchId", batchId);
        value.addProperty("source", source);
        value.addProperty("target", target);
        value.addProperty("origin", origin);
        value.addProperty("digest", digest);
        value.addProperty("reason", reason);
        value.addProperty("token", token());
        return value;
    }
}
