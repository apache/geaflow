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

import java.time.Instant;
import java.util.Collections;
import java.util.List;
import org.apache.geaflow.ai.temporal.api.QueryMode;
import org.apache.geaflow.ai.temporal.api.TemporalMemoryFacade;
import org.apache.geaflow.ai.temporal.model.Evidence;
import org.apache.geaflow.ai.temporal.model.FactKey;
import org.apache.geaflow.ai.temporal.model.MemoryEntity;
import org.apache.geaflow.ai.temporal.model.MemoryEvent;
import org.apache.geaflow.ai.temporal.model.MemoryFact;
import org.apache.geaflow.ai.temporal.model.MemoryFactVersion;
import org.apache.geaflow.ai.temporal.model.Source;
import org.apache.geaflow.ai.temporal.model.TimeInterval;
import org.apache.geaflow.ai.temporal.semantics.CanonicalSnapshot;
import org.apache.geaflow.ai.temporal.semantics.EventNormalizer;
import org.apache.geaflow.ai.temporal.semantics.TemporalErrorCode;
import org.apache.geaflow.ai.temporal.semantics.TemporalValidationException;

public final class TemporalTargetRetryExample {
    public static void main(String[] args) {
        TemporalMemoryFacade memory = new TemporalMemoryFacade();
        EventNormalizer normalizer = new EventNormalizer();
        FactKey key = new FactKey("alice", "worksAt", "profile");
        MemoryEntity alice = new MemoryEntity("alice", "person");
        TimeInterval valid = TimeInterval.unboundedFrom(Instant.parse("2024-01-01T00:00:00Z"));
        List<Evidence> evidence = Collections.singletonList(new Evidence("employment-proof",
            new Source("synthetic-registry", "Synthetic Employment Registry"), "Fictional example"));
        MemoryEvent seed = MemoryEvent.add("employment-01", MemoryFact.relationship("employment",
            alice, "worksAt", new MemoryEntity("acme", "organization")), valid,
            Instant.parse("2024-03-01T00:00:00Z"), evidence);
        memory.applyBatch(Collections.singletonList(normalizer.normalize(seed, key)));
        CanonicalSnapshot before = memory.getSnapshot();
        MemoryFactVersion current = memory.query(QueryMode.CURRENT, key,
            valid.getStart(), null).getVersions().get(0);
        require("acme".equals(current.getFact().getTarget().get().getId()), "Expected Acme");
        MemoryEvent change = MemoryEvent.correct("employment-change", MemoryFact.relationship(
            "employment", alice, "worksAt", new MemoryEntity("globex", "organization")), valid,
            Instant.parse("2024-03-02T00:00:00Z"), evidence);
        try {
            memory.applyBatch(Collections.singletonList(normalizer.normalize(
                change.targeting("missing-version"), key)));
            throw new IllegalStateException("Missing target was accepted");
        } catch (TemporalValidationException error) {
            require(error.getCode() == TemporalErrorCode.REJECT_TARGET_NOT_FOUND, "Wrong error");
        }
        require(before.equals(memory.getSnapshot()), "Rejected batch changed state or event history");
        memory.applyBatch(Collections.singletonList(normalizer.normalize(
            change.targeting(current.getId()), key)));
        require(memory.getSnapshot().getEvents().size() == 2, "Same-id retry was not accepted");
        require("globex".equals(memory.query(QueryMode.CURRENT, key, valid.getStart(), null)
            .getVersions().get(0).getFact().getTarget().get().getId()), "Expected Globex");
        require("acme".equals(memory.query(QueryMode.AS_OF, key, valid.getStart(),
            Instant.parse("2024-03-01T00:00:00Z")).getVersions().get(0).getFact()
            .getTarget().get().getId()), "Past relationship was changed");
        System.out.println("{\"rejectedCode\":\"REJECT_TARGET_NOT_FOUND\",\"stateUnchanged\":true,"
            + "\"sameIdRetry\":\"ACCEPTED\",\"current\":\"globex\",\"past\":\"acme\",\"acceptedEvents\":2}");
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalStateException(message);
        }
    }
}
