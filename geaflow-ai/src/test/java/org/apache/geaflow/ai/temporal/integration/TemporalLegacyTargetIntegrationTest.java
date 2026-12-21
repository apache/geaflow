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

package org.apache.geaflow.ai.temporal.integration;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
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
import org.apache.geaflow.ai.temporal.oracle.FullReplayOracle;
import org.apache.geaflow.ai.temporal.semantics.CanonicalSnapshot;
import org.apache.geaflow.ai.temporal.semantics.EventNormalizer;
import org.apache.geaflow.ai.temporal.semantics.NormalizedMemoryEvent;
import org.apache.geaflow.ai.temporal.semantics.TemporalErrorCode;
import org.apache.geaflow.ai.temporal.semantics.TemporalValidationException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class TemporalLegacyTargetIntegrationTest {

    private static final FactKey KEY = new FactKey("alice", "city", "profile");
    private final FullReplayOracle oracle = new FullReplayOracle();

    @Test
    public void legacyCorrectionRejectionIsAtomicAndRetryRemainsAvailable() {
        assertLegacyRejectionIsAtomic(false);
    }

    @Test
    public void legacyRetractionRejectionIsAtomicAndRetryRemainsAvailable() {
        assertLegacyRejectionIsAtomic(true);
    }

    private void assertLegacyRejectionIsAtomic(boolean retract) {
        MemoryEvent seed = add();
        String existingTarget = oracle.replay(Collections.singletonList(seed)).get(0).getId();
        for (String target : Arrays.asList("missing-version", existingTarget)) {
            IncrementalTemporalIntegrator integrator = new IncrementalTemporalIntegrator();
            integrator.apply(seed);
            List<MemoryFactVersion> beforeState = integrator.snapshot();
            List<MemoryEvent> beforeEvents = integrator.eventSnapshot();
            MemoryEvent change = retract ? retract() : correct();

            IllegalArgumentException error = Assertions.assertThrows(IllegalArgumentException.class,
                () -> integrator.apply(change.targeting(target)));

            Assertions.assertTrue(error.getMessage().contains("normalized"));
            Assertions.assertEquals(beforeState, integrator.snapshot());
            Assertions.assertEquals(beforeEvents, integrator.eventSnapshot());
            // Reusing the rejected id must succeed; rejection must not occupy the event ledger.
            integrator.apply(change);
            List<MemoryEvent> accepted = Arrays.asList(seed, change);
            Assertions.assertEquals(accepted, integrator.eventSnapshot());
            Assertions.assertEquals(oracle.replay(accepted), integrator.snapshot());
            integrator.apply(change);
            Assertions.assertEquals(accepted, integrator.eventSnapshot());
        }
    }

    @Test
    public void legacyOracleRejectsTargetedCorrectionsAndRetractions() {
        MemoryEvent seed = add();
        List<MemoryFactVersion> before = oracle.replay(Collections.singletonList(seed));
        for (MemoryEvent change : Arrays.asList(correct(), retract())) {
            for (String target : Arrays.asList("missing-version", before.get(0).getId())) {
                List<MemoryEvent> input = Arrays.asList(seed, change.targeting(target));
                List<MemoryEvent> unchanged = new ArrayList<>(input);

                IllegalArgumentException error = Assertions.assertThrows(
                    IllegalArgumentException.class, () -> oracle.replay(input));

                Assertions.assertTrue(error.getMessage().contains("normalized"));
                Assertions.assertEquals(unchanged, input);
                Assertions.assertEquals(before, oracle.replay(Collections.singletonList(seed)));
                Assertions.assertFalse(oracle.replay(Arrays.asList(seed, change)).isEmpty());
            }
        }
    }

    @Test
    public void normalizedReplayFacadeAndQueriesStillHonorVersionTargets() {
        EventNormalizer normalizer = new EventNormalizer();
        TemporalMemoryFacade facade = new TemporalMemoryFacade();
        IncrementalTemporalIntegrator integrator = new IncrementalTemporalIntegrator();
        List<NormalizedMemoryEvent> events = new ArrayList<>();
        NormalizedMemoryEvent seed = normalizer.normalize(add(), KEY);
        events.add(seed);
        integrator.apply(seed);
        facade.applyBatch(Collections.singletonList(seed));
        CanonicalSnapshot before = facade.getSnapshot();
        NormalizedMemoryEvent invalid = normalizer.normalize(correct().targeting("missing-version"),
            KEY);

        Assertions.assertEquals(TemporalErrorCode.REJECT_TARGET_NOT_FOUND,
            Assertions.assertThrows(TemporalValidationException.class,
                () -> integrator.apply(invalid)).getCode());
        Assertions.assertEquals(TemporalErrorCode.REJECT_TARGET_NOT_FOUND,
            Assertions.assertThrows(TemporalValidationException.class,
                () -> facade.applyBatch(Collections.singletonList(invalid))).getCode());
        Assertions.assertEquals(before, facade.getSnapshot());
        Assertions.assertEquals(before, integrator.canonicalSnapshot());

        String originalTarget = before.getState().getVersions().get(0).getId();
        NormalizedMemoryEvent correction = normalizer.normalize(correct().targeting(originalTarget),
            KEY);
        events.add(correction);
        integrator.apply(correction);
        facade.applyBatch(Collections.singletonList(correction));
        Assertions.assertEquals(oracle.replayToSnapshot(events), integrator.canonicalSnapshot());
        Assertions.assertEquals(oracle.replayToSnapshot(events), facade.getSnapshot());
        MemoryFactVersion current = facade.query(QueryMode.CURRENT, KEY, time("2024-06-01"), null)
            .getVersions().get(0);
        Assertions.assertEquals("Rome", current.getFact().getLiteralValue().get());

        NormalizedMemoryEvent retraction = normalizer.normalize(retract().targeting(current.getId()),
            KEY);
        events.add(retraction);
        integrator.apply(retraction);
        facade.applyBatch(Collections.singletonList(retraction));
        Assertions.assertEquals(oracle.replayToSnapshot(events), integrator.canonicalSnapshot());
        Assertions.assertEquals(oracle.replayToSnapshot(events), facade.getSnapshot());
        TemporalMemoryFacade replayed = new TemporalMemoryFacade();
        Assertions.assertEquals(facade.getSnapshot(), replayed.replay(events).getSnapshot());
        Assertions.assertTrue(facade.query(QueryMode.CURRENT, KEY, time("2024-06-01"), null)
            .getVersions().isEmpty());
        Assertions.assertEquals("Beijing", facade.query(QueryMode.AS_OF, KEY, time("2024-06-01"),
            time("2024-02-15")).getVersions().get(0).getFact().getLiteralValue().get());
        Assertions.assertEquals("Rome", facade.query(QueryMode.AS_OF, KEY, time("2024-06-01"),
            time("2024-03-15")).getVersions().get(0).getFact().getLiteralValue().get());
        Assertions.assertTrue(facade.query(QueryMode.AS_OF, KEY, time("2024-06-01"),
            time("2024-04-15")).getVersions().isEmpty());
        Assertions.assertEquals(3, facade.query(QueryMode.HISTORICAL, KEY, time("2024-06-01"), null)
            .getVersions().size());
    }

    private static MemoryEvent add() {
        return MemoryEvent.add("seed", fact("Beijing"), interval(), time("2024-02-01"),
            evidence("seed"));
    }

    private static MemoryEvent correct() {
        return MemoryEvent.correct("change", fact("Rome"), interval(), time("2024-03-01"),
            evidence("change"));
    }

    private static MemoryEvent retract() {
        return MemoryEvent.retract("retract", "fact-city", interval(), time("2024-04-01"),
            evidence("retract"));
    }

    private static MemoryFact fact(String value) {
        return MemoryFact.attribute("fact-city", new MemoryEntity("alice", "person"), "city", value);
    }

    private static List<Evidence> evidence(String id) {
        return Collections.singletonList(new Evidence("evidence-" + id,
            new Source("registry", "registry"), "Evidence for " + id));
    }

    private static TimeInterval interval() {
        return new TimeInterval(time("2024-01-01"), time("2025-01-01"));
    }

    private static Instant time(String date) {
        return Instant.parse(date + "T00:00:00Z");
    }
}
