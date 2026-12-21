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
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.apache.geaflow.ai.temporal.api.QueryMode;
import org.apache.geaflow.ai.temporal.model.FactKey;
import org.apache.geaflow.ai.temporal.model.FactValue;
import org.apache.geaflow.ai.temporal.model.MemoryEventOperation;
import org.apache.geaflow.ai.temporal.model.MemoryFactVersion;
import org.apache.geaflow.ai.temporal.model.MemoryFactVersionStatus;
import org.apache.geaflow.ai.temporal.model.TimeInterval;
import org.apache.geaflow.ai.temporal.model.VersionRelation;
import org.apache.geaflow.ai.temporal.model.VersionRelationType;
import org.apache.geaflow.ai.temporal.oracle.FullReplayOracle;
import org.apache.geaflow.ai.temporal.query.TemporalQueryService;
import org.apache.geaflow.ai.temporal.semantics.CanonicalSnapshot;
import org.apache.geaflow.ai.temporal.semantics.EventLedger;
import org.apache.geaflow.ai.temporal.semantics.EventLedgerDecision;
import org.apache.geaflow.ai.temporal.semantics.NormalizedMemoryEvent;
import org.apache.geaflow.ai.temporal.semantics.TemporalState;
import org.apache.geaflow.ai.temporal.udga.BatchCoordinator;
import org.apache.geaflow.ai.temporal.udga.TemporalBatchResult;

/** Experiment-only sessions; legacy replay baselines retain their original semantics. */
public final class TemporalBenchmarkMethods {

    public enum Method { LWW, SINGLE_TIMESTAMP, FULL_REPLAY_ORACLE, UDGA }

    public interface Session extends AutoCloseable {
        Update apply(List<NormalizedMemoryEvent> events) throws Exception;

        CanonicalSnapshot snapshot();

        /** Null means unsupported, never an empty successful historical answer. */
        List<MemoryFactVersion> query(TemporalBenchmarkQueries.Query query);

        @Override
        default void close() {
        }
    }

    public static final class Update {
        public final CanonicalSnapshot snapshot;
        public final int accepted;
        public final int duplicates;
        public final int lossyNoops;
        private final String path;
        private final TemporalBatchResult coordinated;
        private final JsonObject profile;
        private JsonObject details;

        Update(CanonicalSnapshot snapshot, String path, int accepted, int duplicates,
               int lossyNoops, JsonObject details) {
            this.snapshot = snapshot;
            this.path = path;
            this.accepted = accepted;
            this.duplicates = duplicates;
            this.lossyNoops = lossyNoops;
            this.details = details;
            this.coordinated = null;
            this.profile = null;
        }

        Update(TemporalBatchResult result, int accepted, int duplicates, JsonObject profile) {
            this.snapshot = result.getSnapshot();
            this.accepted = accepted;
            this.duplicates = duplicates;
            this.lossyNoops = 0;
            this.path = null;
            this.coordinated = result;
            this.profile = profile;
        }

        /** Report decoding is deliberately outside the measured update call. */
        public JsonObject details() {
            if (details == null) {
                details = coordinated.toJson();
                details.add("profile", profile);
            }
            return details;
        }

        public String path() {
            return path != null ? path : accepted == 0 ? "DUPLICATE_NOOP"
                : "COMPLETED".equals(details().get("fallbackStatus").getAsString()) ? "ORACLE_FALLBACK" : "UDGA_LOCAL";
        }
    }

    private static final Comparator<NormalizedMemoryEvent> ORDER = Comparator
        .comparing(NormalizedMemoryEvent::getRecordedAt).thenComparing(NormalizedMemoryEvent::getEventId);

    private TemporalBenchmarkMethods() {
    }

    public static Session open(Method method, Path directory) {
        return open(method, directory, TemporalBenchmarkConfig.smoke());
    }

    public static Session open(Method method, Path directory, TemporalBenchmarkConfig config) {
        java.util.Objects.requireNonNull(config, "config");
        if (method == Method.UDGA) {
            return new Session() {
                private final BatchCoordinator coordinator = new BatchCoordinator(directory);

                @Override
                public Update apply(List<NormalizedMemoryEvent> events) throws Exception {
                    int before = snapshot().getEvents().size();
                    TemporalBatchResult result = coordinator.applyBatch(events, config.propagation(), config.fallbackPolicy());
                    int accepted = snapshot().getEvents().size() - before;
                    return new Update(result, accepted, events.size() - accepted, coordinator.getLastProfile());
                }

                @Override
                public CanonicalSnapshot snapshot() {
                    return coordinator.getSnapshot();
                }

                @Override
                public List<MemoryFactVersion> query(TemporalBenchmarkQueries.Query query) {
                    return coordinator.query(query.mode, query.key, query.validAt, query.systemAt).getVersions();
                }
            };
        }
        return new ReplaySession(method);
    }

    public static List<MemoryFactVersion> select(CanonicalSnapshot snapshot, TemporalBenchmarkQueries.Query query) {
        TemporalQueryService service = new TemporalQueryService();
        return query.mode == QueryMode.CURRENT ? service.current(snapshot.getState(), query.key, query.validAt)
            : query.mode == QueryMode.HISTORICAL ? service.historical(snapshot.getState(), query.key, query.validAt)
            : service.asOf(snapshot.getState(), query.key, query.validAt, query.systemAt);
    }

    private static final class ReplaySession implements Session {
        private final Method method;
        private EventLedger ledger = new EventLedger();
        private CanonicalSnapshot snapshot = new CanonicalSnapshot(
            new TemporalState(Collections.emptyMap(), Collections.emptyList()), Collections.emptyList(),
            Collections.emptyMap());
        private Map<FactKey, KeyState> states = new TreeMap<>();

        private ReplaySession(Method method) {
            this.method = java.util.Objects.requireNonNull(method, "method");
        }

        @Override
        public Update apply(List<NormalizedMemoryEvent> events) {
            List<NormalizedMemoryEvent> ordered = new ArrayList<>(events);
            ordered.sort(ORDER);
            EventLedger nextLedger = new EventLedger(ledger);
            List<NormalizedMemoryEvent> accepted = new ArrayList<>();
            for (NormalizedMemoryEvent event : ordered) {
                if (nextLedger.commit(event) == EventLedgerDecision.ACCEPTED) {
                    accepted.add(event);
                }
            }
            List<NormalizedMemoryEvent> timeline = new ArrayList<>(snapshot.getEvents());
            timeline.addAll(accepted);
            CanonicalSnapshot result;
            Map<FactKey, KeyState> nextStates = new TreeMap<>(states);
            int lossy = 0;
            if (method == Method.FULL_REPLAY_ORACLE) {
                result = new FullReplayOracle().replayToSnapshot(timeline);
            } else {
                java.util.Set<FactKey> touched = new java.util.HashSet<>();
                for (NormalizedMemoryEvent event : accepted) {
                    if (touched.add(event.getFactKey())) {
                        nextStates.put(event.getFactKey(), new KeyState(states.get(event.getFactKey())));
                    }
                    lossy += nextStates.get(event.getFactKey()).apply(event, method);
                }
                Map<FactKey, List<MemoryFactVersion>> next = new TreeMap<>();
                for (Map.Entry<FactKey, KeyState> entry : nextStates.entrySet()) {
                    List<MemoryFactVersion> versions = new ArrayList<>();
                    for (NormalizedMemoryEvent event : entry.getValue().values.values()) {
                        versions.add(new MemoryFactVersion("benchmark-v2:" + event.getEventId(),
                            event.getEvent().getFact().get(), MemoryFactVersionStatus.ACTIVE,
                            TimeInterval.unboundedFrom(Instant.ofEpochMilli(Long.MIN_VALUE)),
                            TimeInterval.unboundedFrom(event.getRecordedAt()), event.getEvidence()));
                    }
                    if (!versions.isEmpty()) {
                        next.put(entry.getKey(), versions);
                    }
                }
                Map<String, String> generating = new TreeMap<>();
                List<VersionRelation> relations = new ArrayList<>();
                for (List<MemoryFactVersion> versions : next.values()) {
                    for (MemoryFactVersion version : versions) {
                        generating.put(version.getId(), version.getId().substring("benchmark-v2:".length()));
                    }
                    for (int left = 0; left < versions.size(); left++) {
                        for (int right = left + 1; right < versions.size(); right++) {
                            relations.add(new VersionRelation(VersionRelationType.CONFLICTS_WITH,
                                versions.get(left).getId(), versions.get(right).getId()));
                        }
                    }
                }
                result = new CanonicalSnapshot(new TemporalState(next, relations), timeline, generating);
            }
            ledger = nextLedger;
            states = nextStates;
            snapshot = result;
            return new Update(result, method == Method.FULL_REPLAY_ORACLE ? "FULL_PREFIX_REPLAY"
                : "LOSSY_CURRENT_V2", accepted.size(), events.size() - accepted.size(), lossy, new JsonObject());
        }

        @Override
        public CanonicalSnapshot snapshot() {
            return snapshot;
        }

        @Override
        public List<MemoryFactVersion> query(TemporalBenchmarkQueries.Query query) {
            return method != Method.FULL_REPLAY_ORACLE && query.mode != QueryMode.CURRENT
                ? null : select(snapshot, query);
        }
    }

    /** Reset markers also survive empty current state, preventing late resurrection. */
    private static final class KeyState {
        private NormalizedMemoryEvent reset;
        private final Map<FactValue, NormalizedMemoryEvent> values = new TreeMap<>();

        private KeyState(KeyState previous) {
            if (previous != null) {
                reset = previous.reset;
                values.putAll(previous.values);
            }
        }

        private int apply(NormalizedMemoryEvent event, Method method) {
            int lossy = event.getOperation() == MemoryEventOperation.RETRACT && values.isEmpty() ? 1 : 0;
            if (reset != null && ORDER.compare(event, reset) <= 0) {
                return lossy;
            }
            boolean clear = method == Method.LWW || event.getOperation() != MemoryEventOperation.ADD;
            if (clear) {
                reset = event;
                values.values().removeIf(existing -> ORDER.compare(existing, event) <= 0);
            }
            if (event.getOperation() != MemoryEventOperation.RETRACT) {
                FactValue value = event.getFactValue().get();
                NormalizedMemoryEvent existing = values.get(value);
                if (existing == null || ORDER.compare(existing, event) < 0) {
                    values.put(value, event);
                }
            }
            return lossy;
        }
    }
}
