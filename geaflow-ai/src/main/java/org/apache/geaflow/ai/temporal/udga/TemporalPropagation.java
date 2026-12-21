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

import java.time.Instant;
import java.util.Objects;
import org.apache.geaflow.ai.temporal.candidate.RetrievalProfile;

/** A reproducible candidate query slice and an application-level propagation bound. */
public final class TemporalPropagation {

    private final RetrievalProfile profile;
    private final Instant validAt;
    private final Instant systemAt;
    private final int topK;
    private final int maxIterations;

    public TemporalPropagation(RetrievalProfile profile, Instant validAt, Instant systemAt,
                               int topK, int maxIterations) {
        this.profile = Objects.requireNonNull(profile, "profile");
        this.validAt = Objects.requireNonNull(validAt, "validAt");
        this.systemAt = Objects.requireNonNull(systemAt, "systemAt");
        if (topK <= 0 || maxIterations <= 0 || maxIterations == Integer.MAX_VALUE) {
            throw new IllegalArgumentException("topK and maxIterations must be positive");
        }
        this.topK = topK;
        this.maxIterations = maxIterations;
    }

    public RetrievalProfile getProfile() {
        return profile;
    }

    public Instant getValidAt() {
        return validAt;
    }

    public Instant getSystemAt() {
        return systemAt;
    }

    public int getTopK() {
        return topK;
    }

    public int getMaxIterations() {
        return maxIterations;
    }
}
