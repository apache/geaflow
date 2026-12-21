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
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadMXBean;

/** Opt-in observations live outside business Rows, traces, hashes and tracker identities. */
final class TemporalExecutionProfile {
    private static final ThreadMXBean THREADS = ManagementFactory.getThreadMXBean();
    private final boolean enabled = Boolean.getBoolean("temporal.benchmark.profile");
    private final JsonObject phases = new JsonObject();
    private final JsonObject cpuPhases = new JsonObject();
    private long previous = System.nanoTime();
    private long previousCpu = enabled ? cpu() : -1;

    static long cpu() {
        return THREADS.isCurrentThreadCpuTimeSupported() && THREADS.isThreadCpuTimeEnabled()
            ? THREADS.getCurrentThreadCpuTime() : -1;
    }

    void lap(String name) {
        long now = System.nanoTime();
        if (enabled) {
            phases.addProperty(name, now - previous);
            long currentCpu = cpu();
            cpuPhases.addProperty(name.replace("WallNanos", ""), currentCpu < 0 || previousCpu < 0 ? null : currentCpu - previousCpu);
            previousCpu = currentCpu;
        }
        previous = now;
    }

    JsonObject json() {
        if (enabled) {
            phases.add("driverCpuNanosByPhase", cpuPhases);
        }
        return enabled ? phases : new JsonObject();
    }
}
