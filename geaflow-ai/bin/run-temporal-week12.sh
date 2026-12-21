#!/usr/bin/env bash
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
set -euo pipefail
repo="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
raw="${1:-$repo/geaflow-ai/target/climate-fever/climate-fever-1.0.1.jsonl}"
: "${JAVA_HOME:?Set JAVA_HOME to the native Linux JDK 8 installation}"
export PATH="$JAVA_HOME/bin:$PATH"
maven="${MVN:-mvn}"
source_root="${TEMPORAL_SOURCE_ROOT:-$repo}"
mkdir -p "$repo/tmp"
artifacts="$(mktemp -d "$repo/tmp/week12-acceptance-XXXXXXXX")"
build="$(mktemp -d /tmp/geaflow-week12-build-XXXXXXXX)"
printf '%s\n' "Acceptance workspace: $artifacts" "Native build workspace: $build"
mkdir -p "$build/geaflow-ai" "$build/tools"
cp "$source_root/pom.xml" "$build/pom.xml"
cp "$source_root/geaflow-ai/pom.xml" "$build/geaflow-ai/pom.xml"
cp -R "$source_root/geaflow-ai/src" "$build/geaflow-ai/src"
cp "$source_root/tools/checkstyle.xml" "$source_root/tools/checkstyle-suppressions.xml" "$build/tools/"
(cd "$build"; find pom.xml tools geaflow-ai/pom.xml geaflow-ai/src -type f -print0 | sort -z | xargs -0 sha256sum) > "$artifacts/source-sha256.txt"
git -C "$repo" rev-parse HEAD > "$artifacts/base-commit.txt" 2>/dev/null || printf '%s\n' unavailable > "$artifacts/base-commit.txt"
printf '%s\n' "$build" > "$artifacts/native-workspace.txt"
printf '%s\n' "$source_root" > "$artifacts/source-workspace.txt"
# Windows supplies its verified JAR so native tests exercise the identical artifact.
if [[ -n "${TEMPORAL_PREBUILT_JAR:-}" ]]; then
  printf '%s\n' WINDOWS_ARTIFACT_NATIVE_TESTS > "$artifacts/build-mode.txt"
  "$maven" -o -f "$build/geaflow-ai/pom.xml" -Duser.timezone=UTC test > "$artifacts/build.log" 2>&1 || {
    tail -60 "$artifacts/build.log"
    exit 1
  }
  cp "$TEMPORAL_PREBUILT_JAR" "$build/geaflow-ai/target/geaflow-ai-0.8.0-SNAPSHOT-jar-with-dependencies.jar"
  "$maven" -o -f "$build/geaflow-ai/pom.xml" -Duser.timezone=UTC -DcoverageAgent= surefire:test@udga-packaged >> "$artifacts/build.log" 2>&1 || {
    tail -60 "$artifacts/build.log"
    exit 1
  }
else
  printf '%s\n' NATIVE_VERIFY > "$artifacts/build-mode.txt"
  "$maven" -o -f "$build/geaflow-ai/pom.xml" -Duser.timezone=UTC -Dmaven.javadoc.skip=true verify > "$artifacts/build.log" 2>&1 || {
    tail -60 "$artifacts/build.log"
    exit 1
  }
fi
cp "$build/geaflow-ai/target/geaflow-ai-0.8.0-SNAPSHOT-jar-with-dependencies.jar" "$artifacts/application.jar"
cp -R "$build/geaflow-ai/target/surefire-reports" "$build/geaflow-ai/target/packaged-reports" "$artifacts/"
sha256sum "$artifacts/application.jar" > "$artifacts/application-sha256.txt"
result=0
"$JAVA_HOME/bin/java" -Xmx4g -Duser.timezone=UTC -cp "$artifacts/application.jar" \
  org.apache.geaflow.ai.temporal.benchmark.TemporalAcceptanceCli \
  "$build/results" "$build/geaflow-ai/src/test/resources/temporal/gold" "$raw" \
  "$artifacts/surefire-reports" \
  > "$artifacts/result.json" 2> "$artifacts/acceptance.log" || result=$?
# Export reviewable evidence; full Local Mode work directories remain in the native workspace.
if [[ -d "$build/results" ]]; then
  tar --exclude='*/local' -cf - -C "$build" results | tar -xf - -C "$artifacts"
fi
if [[ "$result" -ne 0 ]]; then
  tail -60 "$artifacts/acceptance.log"
  exit "$result"
fi
printf '%s\n' "Passed: $artifacts/results/success.json"
