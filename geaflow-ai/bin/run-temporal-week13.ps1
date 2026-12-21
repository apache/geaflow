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
    [ValidateSet('smoke', 'pilot', 'matrix')][string]$Mode = 'smoke',
    [ValidateSet(1, 100, 1000)][int]$PilotBatchSize = 1000,
    [ValidateRange(1, 604800)][long]$BudgetSeconds = 86400,
    [ValidateRange(1, 86400)][long]$TrialTimeoutSeconds = 1800,
    [string]$Distribution = 'Ubuntu-22.04',
    [string]$LinuxJavaHome = '/usr/lib/jvm/java-8-openjdk-amd64'
)
$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest
function Convert-ToWslPath([string]$Value) {
    $converted = & wsl.exe -d $Distribution -- wslpath -a -u ($Value.Replace('\', '/'))
    if ($LASTEXITCODE -ne 0) { throw "Cannot convert path: $Value" }
    return $converted.Trim()
}
$maven = (Get-Command mvn.cmd -ErrorAction Stop).Source -replace '\.cmd$', ''
$linuxMaven = Convert-ToWslPath $maven
$repository = Convert-ToWslPath (Join-Path ([Environment]::GetFolderPath('UserProfile')) '.m2/repository')
$mavenArgs = "-Dmaven.repo.local=$repository"
$settings = Join-Path ([Environment]::GetFolderPath('UserProfile')) '.m2/settings.xml'
if (Test-Path -LiteralPath $settings) {
    $mavenArgs += ' -s ' + (Convert-ToWslPath $settings)
}
$script = Convert-ToWslPath (Join-Path $PSScriptRoot 'run-temporal-week13.sh')
$repo = (Resolve-Path (Join-Path $PSScriptRoot '../..')).Path
$base = & git -C $repo rev-parse HEAD
if ($LASTEXITCODE -ne 0) { throw 'Cannot freeze Git base.' }
$gitStatus = (& git -C $repo status --porcelain) -join "`n"
if ($LASTEXITCODE -ne 0) { throw 'Cannot freeze Git status.' }
if (-not $gitStatus) { $gitStatus = 'CLEAN' }
$arguments = @($Mode)
if ($Mode -eq 'pilot') { $arguments += $PilotBatchSize }
if ($Mode -eq 'matrix') { $arguments += $BudgetSeconds; $arguments += $TrialTimeoutSeconds }
& wsl.exe -d $Distribution -- env "JAVA_HOME=$LinuxJavaHome" "MVN=$linuxMaven" "MAVEN_ARGS=$mavenArgs" "TEMPORAL_GIT_BASE=$base" "TEMPORAL_GIT_STATUS=$gitStatus" bash $script @arguments
if ($LASTEXITCODE -ne 0) { throw 'Week 13 run failed or is incomplete; inspect the printed artifact directory.' }
