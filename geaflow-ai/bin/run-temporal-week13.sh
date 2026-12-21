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
mode="${1:-smoke}"
case "$mode" in smoke|pilot|matrix) ;; *) printf '%s\n' 'Use smoke, pilot or matrix' >&2; exit 1 ;; esac
: "${JAVA_HOME:?Set JAVA_HOME to the native Linux JDK 8 installation}"
export PATH="$JAVA_HOME/bin:$PATH"
maven="${MVN:-mvn}"
source_root="${TEMPORAL_SOURCE_ROOT:-$repo}"
mkdir -p "$repo/tmp"
artifacts="$(mktemp -d "$repo/tmp/week13-${mode}-XXXXXXXX")"
build="$(mktemp -d /var/tmp/geaflow-week13-build-XXXXXXXX)"
printf '%s\n' "Artifacts: $artifacts" "Native workspace: $build"
mkdir -p "$build/geaflow-ai" "$build/tools" "$build/geaflow/geaflow-common"
cp "$source_root/pom.xml" "$build/pom.xml"
cp "$source_root/geaflow-ai/pom.xml" "$build/geaflow-ai/pom.xml"
cp -R "$source_root/geaflow-ai/src" "$source_root/geaflow-ai/bin" "$build/geaflow-ai/"
cp "$source_root/geaflow/pom.xml" "$build/geaflow/pom.xml"
cp "$source_root/geaflow/geaflow-common/pom.xml" "$build/geaflow/geaflow-common/pom.xml"
cp -R "$source_root/geaflow/geaflow-common/src" "$build/geaflow/geaflow-common/"
cp "$source_root/tools/checkstyle.xml" "$source_root/tools/checkstyle-suppressions.xml" "$build/tools/"
(cd "$build"; find pom.xml tools geaflow/pom.xml geaflow/geaflow-common/pom.xml geaflow/geaflow-common/src geaflow-ai/pom.xml geaflow-ai/src geaflow-ai/bin -type f -print0 | sort -z | xargs -0 sha256sum) > "$artifacts/source-sha256.txt"
if [[ -n "${TEMPORAL_GIT_BASE:-}" ]]; then
  printf '%s\n' "$TEMPORAL_GIT_BASE" > "$artifacts/base-commit.txt"
  printf '%s\n' "${TEMPORAL_GIT_STATUS:-CLEAN}" > "$artifacts/git-status.txt"
elif git -C "$repo" rev-parse HEAD > "$artifacts/base-commit.txt" 2>/dev/null; then
  git -C "$repo" status --porcelain > "$artifacts/git-status.txt"
else
  printf '%s\n' 'Cannot read Git metadata; use the PowerShell launcher for Windows worktrees.' >&2
  exit 1
fi
printf '%s\n' "$build" > "$artifacts/native-workspace.txt"
build_goal=verify
if [[ -n "${TEMPORAL_PREBUILT_JAR:-}" ]]; then build_goal=test; fi
printf '%s\n' "source=$source_root" "build_goal=$build_goal" > "$artifacts/build-mode.txt"
# The common module's legacy date fixtures require Shanghai; benchmark JVMs still use UTC.
"$maven" -o -f "$build/geaflow/geaflow-common/pom.xml" -Duser.timezone=Asia/Shanghai -Dmaven.javadoc.skip=true install > "$artifacts/common-build.log" 2>&1 || {
  tail -60 "$artifacts/common-build.log"
  exit 1
}
cp -R "$build/geaflow/geaflow-common/target/surefire-reports" "$artifacts/common-reports"
sha256sum "$build/geaflow/geaflow-common/target/geaflow-common-0.8.0-SNAPSHOT.jar" > "$artifacts/common-artifact-sha256.txt"
"$maven" -o -f "$build/geaflow-ai/pom.xml" -Duser.timezone=UTC -Dmaven.javadoc.skip=true "$build_goal" > "$artifacts/build.log" 2>&1 || {
  for reports in surefire-reports packaged-reports; do
    if [[ -d "$build/geaflow-ai/target/$reports" ]]; then cp -R "$build/geaflow-ai/target/$reports" "$artifacts/"; fi
  done
  tail -60 "$artifacts/build.log"
  exit 1
}
if [[ -n "${TEMPORAL_PREBUILT_JAR:-}" ]]; then
  cp "$TEMPORAL_PREBUILT_JAR" "$build/geaflow-ai/target/geaflow-ai-0.8.0-SNAPSHOT-jar-with-dependencies.jar"
  "$maven" -o -f "$build/geaflow-ai/pom.xml" -Duser.timezone=UTC -DcoverageAgent= surefire:test@udga-packaged >> "$artifacts/build.log" 2>&1 || {
    cp -R "$build/geaflow-ai/target/surefire-reports" "$build/geaflow-ai/target/packaged-reports" "$artifacts/"
    tail -60 "$artifacts/build.log"
    exit 1
  }
fi
cp "$build/geaflow-ai/target/geaflow-ai-0.8.0-SNAPSHOT-jar-with-dependencies.jar" "$artifacts/application.jar"
cp -R "$build/geaflow-ai/target/surefire-reports" "$build/geaflow-ai/target/packaged-reports" "$artifacts/"
sha256sum "$artifacts/application.jar" > "$artifacts/application-sha256.txt"
date -u +'%Y-%m-%dT%H:%M:%SZ' > "$artifacts/started-at-utc.txt"
stat -f -c '%T %n' "$build" "$artifacts" > "$artifacts/filesystems.txt"
arguments=("$mode" "$build/results")
if [[ "$mode" == pilot ]]; then arguments+=("${2:-1000}"); fi
if [[ "$mode" == matrix ]]; then arguments+=("${2:-86400}" "${3:-1800}"); fi
result=0
"$JAVA_HOME/bin/java" -Xms2g -Xmx2g -XX:+UseG1GC -Duser.timezone=UTC \
  "-Dtemporal.benchmark.sourceFreeze=$artifacts/source-sha256.txt" \
  -cp "$build/geaflow-ai/target/geaflow-ai-0.8.0-SNAPSHOT-jar-with-dependencies.jar" \
  org.apache.geaflow.ai.temporal.benchmark.TemporalBenchmarkCli "${arguments[@]}" \
  > "$artifacts/run.log" 2>&1 || result=$?
printf '%s\n' "$result" > "$artifacts/exit-code.txt"
if [[ -d "$build/results" ]]; then
  tar --exclude='*/local' -cf - -C "$build" results | tar -xf - -C "$artifacts"
  applied="$(find "$build/results" -name applied-config.json -type f -print -quit)"
  if [[ -n "$applied" ]]; then cp "$applied" "$artifacts/local-applied-config-example.json"; fi
fi
printf '%s\n' "Result: $artifacts/results/result.json" "Full work files: $build/results"
exit "$result"
