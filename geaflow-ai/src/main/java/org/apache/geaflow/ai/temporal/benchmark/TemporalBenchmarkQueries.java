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

import com.google.gson.JsonObject;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Random;
import org.apache.geaflow.ai.temporal.api.QueryMode;
import org.apache.geaflow.ai.temporal.codec.TemporalJsonCodec;
import org.apache.geaflow.ai.temporal.model.FactKey;
import org.apache.geaflow.ai.temporal.semantics.NormalizedMemoryEvent;

/** Fixed request IDs survive mapping to coarser atomic batch boundaries. */
public final class TemporalBenchmarkQueries {

    public static final String VERSION = "temporal-queries-v1";

    public static final class Query {
        public final int id;
        public final QueryMode mode;
        public final FactKey key;
        public final Instant validAt;
        public final Instant systemAt;
        public final int afterAttempt;

        public Query(int id, QueryMode mode, FactKey key, Instant validAt, Instant systemAt, int afterAttempt) {
            this.id = id;
            this.mode = java.util.Objects.requireNonNull(mode, "mode");
            this.key = java.util.Objects.requireNonNull(key, "key");
            this.validAt = java.util.Objects.requireNonNull(validAt, "validAt");
            if (afterAttempt < 1 || (mode == QueryMode.AS_OF) != (systemAt != null)) {
                throw new IllegalArgumentException("Invalid query coordinates");
            }
            this.systemAt = systemAt;
            this.afterAttempt = afterAttempt;
        }

        public JsonObject toJson() {
            JsonObject value = new JsonObject();
            value.addProperty("query_id", id);
            value.addProperty("mode", mode.name());
            value.add("key", new TemporalJsonCodec().factKeyToJson(key));
            value.addProperty("validAt", validAt.toString());
            value.addProperty("systemAt", systemAt == null ? null : systemAt.toString());
            value.addProperty("requested_after_attempt", afterAttempt);
            return value;
        }
    }

    private TemporalBenchmarkQueries() {
    }

    public static List<Query> generate(List<NormalizedMemoryEvent> events, int count, long seed) {
        if (events.isEmpty() || count <= 0 || count % 3 != 0) {
            throw new IllegalArgumentException("Queries require events and a positive multiple of three");
        }
        Random random = new Random(seed ^ 0x130013L);
        List<Query> result = new ArrayList<>();
        for (int index = 0; index < count / 3; index++) {
            int position = index < Math.min(events.size(), 24) ? index : random.nextInt(events.size());
            NormalizedMemoryEvent event = events.get(position);
            Instant valid = index % 6 == 0 ? event.getValidTime().getStart().minusNanos(1)
                : index % 6 == 1 ? event.getValidTime().getEnd().get() : event.getValidTime().getStart();
            Instant system = index % 4 == 0 ? event.getRecordedAt().minusNanos(1) : event.getRecordedAt();
            FactKey key = index % 11 == 10 ? new FactKey(event.getFactKey().getSubjectId(),
                event.getFactKey().getPredicate(), "absent-scope") : event.getFactKey();
            for (QueryMode mode : QueryMode.values()) {
                result.add(new Query(result.size(), mode, key, valid,
                    mode == QueryMode.AS_OF ? system : null, position + 1));
            }
        }
        result.sort(Comparator.comparingInt((Query query) -> query.afterAttempt).thenComparingInt(query -> query.id));
        return java.util.Collections.unmodifiableList(result);
    }
}
