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
param(
    [string]$Distribution = 'Ubuntu-22.04',
    [string]$LinuxJavaHome = '/usr/lib/jvm/java-8-openjdk-amd64',
    [string]$RawPath = ''
)
$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest
$repo = (Resolve-Path (Join-Path $PSScriptRoot '../..')).Path
if (-not $RawPath) {
    $RawPath = Join-Path $repo 'geaflow-ai/target/climate-fever/climate-fever-1.0.1.jsonl'
}
if (-not (Test-Path -LiteralPath $RawPath -PathType Leaf)) {
    throw "Missing pinned CLIMATE-FEVER input: $RawPath. See docs/temporal/REPRODUCING.md."
}
function Convert-ToWslPath([string]$Value) {
    $converted = & wsl.exe -d $Distribution -- wslpath -a -u ($Value.Replace('\', '/'))
    if ($LASTEXITCODE -ne 0) { throw "Cannot convert path for WSL: $Value" }
    return $converted.Trim()
}
$mavenCommand = (Get-Command mvn.cmd -ErrorAction Stop).Source
$windowsBuild = Join-Path $repo ('tmp/week12-windows-' + [Guid]::NewGuid().ToString('N'))
New-Item -ItemType Directory -Path (Join-Path $windowsBuild 'geaflow-ai'), (Join-Path $windowsBuild 'tools') | Out-Null
Copy-Item -LiteralPath (Join-Path $repo 'pom.xml') -Destination $windowsBuild
Copy-Item -LiteralPath (Join-Path $repo 'geaflow-ai/pom.xml') -Destination (Join-Path $windowsBuild 'geaflow-ai')
Copy-Item -LiteralPath (Join-Path $repo 'geaflow-ai/src') -Destination (Join-Path $windowsBuild 'geaflow-ai') -Recurse
Copy-Item -LiteralPath (Join-Path $repo 'tools/checkstyle.xml'), (Join-Path $repo 'tools/checkstyle-suppressions.xml') -Destination (Join-Path $windowsBuild 'tools')
Write-Host "Windows verification workspace: $windowsBuild"
& $mavenCommand -o -f (Join-Path $windowsBuild 'geaflow-ai/pom.xml') '-Duser.timezone=UTC' verify *> (Join-Path $windowsBuild 'build.log')
if ($LASTEXITCODE -ne 0) {
    Get-Content -LiteralPath (Join-Path $windowsBuild 'build.log') -Tail 50
    throw 'Windows verification failed; native acceptance was not started.'
}
$linuxSource = Convert-ToWslPath $windowsBuild
$linuxJar = Convert-ToWslPath (Join-Path $windowsBuild 'geaflow-ai/target/geaflow-ai-0.8.0-SNAPSHOT-jar-with-dependencies.jar')
$maven = $mavenCommand -replace '\.cmd$', ''
$linuxMaven = Convert-ToWslPath $maven
$linuxScript = Convert-ToWslPath (Join-Path $PSScriptRoot 'run-temporal-week12.sh')
$linuxRaw = Convert-ToWslPath ((Resolve-Path -LiteralPath $RawPath).Path)
$linuxRepository = Convert-ToWslPath (Join-Path ([Environment]::GetFolderPath('UserProfile')) '.m2/repository')
$mavenArgs = "-Dmaven.repo.local=$linuxRepository"
$settings = Join-Path ([Environment]::GetFolderPath('UserProfile')) '.m2/settings.xml'
if (Test-Path -LiteralPath $settings) {
    $linuxSettings = Convert-ToWslPath $settings
    $mavenArgs += " -s $linuxSettings"
}
& wsl.exe -d $Distribution -- env "JAVA_HOME=$LinuxJavaHome" "MVN=$linuxMaven" "MAVEN_ARGS=$mavenArgs" "TEMPORAL_SOURCE_ROOT=$linuxSource" "TEMPORAL_PREBUILT_JAR=$linuxJar" bash $linuxScript $linuxRaw
if ($LASTEXITCODE -ne 0) { throw "Week 12 acceptance failed. Check the printed workspace logs." }
