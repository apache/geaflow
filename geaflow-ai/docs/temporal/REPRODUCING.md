# Reproducing bounded regression and historical experiments

The committed-source reproduction route below targets commit `ad0b4a449152d71a35d273744324092b73e1aab6`. It requires a native Linux environment with JDK 8, Maven 3.9.x, Python 3, and Git. Once Maven dependencies are provisioned, the bounded gate compiles and tests the shuffle and AI modules without executing a full reactor build. No GPU, paid API, or model download is required.

The reference local gate was executed with Linux JDK 8u514 and Maven 3.9.11. Adapt the installation paths to your environment and ensure that your native filesystem has sufficient free space. Note that Windows-owned Git worktrees may contain a Windows-style absolute `.git` pointer; in that setup, either export the source archive using Windows Git or pass the mounted metadata path to the checker via `--git-dir` (a standard native Linux clone needs neither workaround). Because the code baseline predates this documentation contribution, a source-only export of that commit does not bundle these guides.

Because the implementation includes shared `geaflow-shuffle` buffering changes, building `geaflow-ai` alone against an older cached `geaflow-shuffle` artifact can package stale shuffle classes even when compilation succeeds. Always install into a private, writable shuffle coordinate and verify the packaged class bytes. Never overwrite your primary dependency cache or mix untracked local test files into a claimed committed-source build.

## Export the submitted source

Run the following commands from the repository root in PowerShell. Always select a fresh archive path so prior attempts remain intact. Ensure `HEAD` points to the exact revision under review, and record its hash rather than treating a dirty working tree as a committed-source build.

```powershell
$sourceArchive = Join-Path $PWD 'tmp/temporal-ad0b4a44-source.tar'
if (Test-Path -LiteralPath $sourceArchive) { throw 'Choose a fresh archive path' }
New-Item -ItemType Directory -Path (Split-Path -Parent $sourceArchive) -Force | Out-Null
git archive --format=tar "--output=$sourceArchive" HEAD pom.xml geaflow/pom.xml geaflow/geaflow-core/pom.xml geaflow/geaflow-core/geaflow-engine/pom.xml geaflow/geaflow-core/geaflow-engine/geaflow-shuffle geaflow-ai/pom.xml geaflow-ai/src geaflow-ai/bin tools/checkstyle.xml tools/checkstyle-suppressions.xml
if ($LASTEXITCODE -ne 0) { throw 'Source export failed' }
git rev-parse HEAD
Get-FileHash -LiteralPath $sourceArchive -Algorithm SHA256
```

The `ad0b4a44` baseline does not include the separately evaluated `temporal-regression` Maven profile; use the explicit package and single-test invocation commands below. Any build that incorporates reviewed source overlays must log every overlaid file and hash, and must be labeled `baseline-plus-candidate` rather than pure committed-source evidence.

## Preparing another machine

To provision a new machine, start from a clean checkout of the recorded commit on a native Linux filesystem (required for Local Mode execution). Install JDK 8, Maven 3.9.x, and Protoc 21.7, configure your project Maven settings, and set `JAVA_HOME`, `MVN`, `MAVEN_CACHE`, and `MAVEN_SETTINGS` accordingly. Note that an unpopulated Maven repository cannot run the offline acceptance gate directly.

For a first-time online dependency bootstrap, run the standard reactor install:

```bash
git clone https://github.com/Gardenia-zx/geaflow.git /path/to/clean-geaflow
cd /path/to/clean-geaflow
git checkout --detach ad0b4a449152d71a35d273744324092b73e1aab6
"$MVN" -B -s "$MAVEN_SETTINGS" -Dmaven.repo.local="$MAVEN_CACHE" \
  -Pjdk8 -pl geaflow-ai -am -DskipTests -Dmaven.javadoc.skip=true install
```

Treat this step as environment provisioning rather than a regression pass: it downloads and compiles upstream dependencies and requires its own disk and time budget. A fresh-cache bootstrap was not re-executed during this documentation update; the existing-cache committed-source package and smoke route has separate recorded evidence in [VERIFICATION.md](VERIFICATION.md). Once dependencies are cached, export the source archive and run the isolated overlay gate below.

## Native source and private dependency repository

Execute the following steps in WSL or native Linux using the exported source archive, substituting your local installation paths. In this workspace, `/var/tmp` resides on a D-backed VHD (so both host and VHD free space should be checked); on a standalone Linux machine, choose any native temporary directory with adequate capacity.

```bash
export ARCHIVE=/path/to/temporal-ad0b4a44-source.tar
export JAVA_HOME=/path/to/jdk8
export PATH="$JAVA_HOME/bin:$PATH"
export MVN=/path/to/apache-maven-3.9.11/bin/mvn
export MAVEN_CACHE=/path/to/populated-maven-repository
export MAVEN_SETTINGS=/path/to/settings.xml
export BUILD="$(mktemp -d /var/tmp/geaflow-temporal-regression-XXXXXXXX)"
tar -xf "$ARCHIVE" -C "$BUILD"
mkdir "$BUILD/java-tmp"
```

Record a source manifest before starting the build (and list any overlaid files if evaluating a candidate). The Python snippet below creates a lightweight repository overlay that symlinks existing cached artifacts while copying only the writable `geaflow-shuffle` coordinate, avoiding a full cache copy:

```bash
python3 - <<'PY'
import os, shutil
from pathlib import Path
base = Path(os.environ['MAVEN_CACHE'])
target = Path(os.environ['BUILD']) / 'repository'
coordinate = Path('org/apache/geaflow/geaflow-shuffle')
assert base.is_dir() and not target.exists()
def overlay(source, destination, relative=Path()):
    if relative == coordinate:
        shutil.copytree(source, destination)
    elif relative == Path() or relative in coordinate.parents:
        destination.mkdir()
        for child in source.iterdir():
            overlay(child, destination / child.name, relative / child.name)
    else:
        destination.symlink_to(source, target_is_directory=source.is_dir())
overlay(base, target)
assert not (target / coordinate).is_symlink()
PY
```

Record SHA-256 hashes of the original shuffle coordinate before and after building. Because the acceptance gate runs offline (`-o`), any missing dependency surfaces immediately as a prerequisite error rather than fetching unpinned artifacts mid-run.

## Build and bounded regression

```bash
args=(-o -s "$MAVEN_SETTINGS" "-Dmaven.repo.local=$BUILD/repository"
      -Duser.timezone=UTC -Dmaven.javadoc.skip=true
      "-Djava.io.tmpdir=$BUILD/java-tmp" "-Djunit.jupiter.tempdir.basedir=$BUILD/java-tmp")
"$MVN" "${args[@]}" -f "$BUILD/geaflow/geaflow-core/geaflow-engine/geaflow-shuffle/pom.xml" install
"$MVN" "${args[@]}" -f "$BUILD/geaflow-ai/pom.xml" package
"$MVN" "${args[@]}" -f "$BUILD/geaflow-ai/pom.xml" \
  -DcoverageAgent= \
  '-Dtest=TemporalUdgaIntegrationTest#packagedApplicationContinuesCommittedStateInIndependentJvms' \
  surefire:test@udga-packaged
export SOURCE="$BUILD"
export APP="$BUILD/geaflow-ai/target/geaflow-ai-0.8.0-SNAPSHOT-jar-with-dependencies.jar"
sha256sum "$APP"
```

On committed `ad0b4a44`, the expected test totals are `22` for `geaflow-shuffle`, `514` for `geaflow-ai` default tests, and `1` for the explicitly selected packaged continuation test, with zero failures, errors, or skips. The `package` step runs all default unit and integration tests—covering manual Gold, fixed-seed differential replay, temporal queries, candidate retrieval, recovery, and bounded Week 13/14 checks—before assembling the fat JAR. The subsequent `surefire:test@udga-packaged` step runs the multi-JVM packaged continuation test without invoking the heavy packaged capacity suites.

Note that an uncommitted Week 15 candidate introduces a `temporal-regression` Maven profile along with expanded production-code-source, 816-coordinate, and CLI assertions inside the packaged test; its historical `510 + 1` count belongs to that candidate branch. Do not pass `-Ptemporal-regression` against pure `ad0b4a44`, as Maven will only log a missing-profile warning and proceed with the broader lifecycle. Use that profile only when testing the candidate POM/test overlay or after those changes are merged. Because untracked local unit tests are excluded from `git archive`, the `514` count also differs from Week 14's local `575` count.

An unprofiled `mvn verify` remains the broader historical gate, executing the Week 13/14 packaged benchmark and capacity suites (such as `HOT10k` and dense `N200`) that are omitted from this low-disk sequence. Likewise, the `week12-acceptance` profile opts into the 1,000-attempt all-batch audited-window test at a much higher resource cost. Do not report a bounded regression pass as either of those full gates. Also note that `-Dmaven.javadoc.skip=true` explicitly skips Javadoc generation; record it as skipped rather than passed.

After building, inspect `target/surefire-reports` in both modules and `geaflow-ai/target/packaged-reports`. Parse all `TEST-*.xml` files to verify expected test suites, positive test counts, and zero failures, errors, or skips, and confirm that Checkstyle, Apache RAT, and Maven completed cleanly. Compare the freshly compiled AI and shuffle `.class` bytes against the entries packaged inside the fat JAR, binding the verification record to the source manifest (note that the fat JAR's overall SHA-256 may vary across builds due to ZIP entry timestamps).

Finally, run the [README quick-start example](README.md) with `RUN` pointing to a fresh subdirectory under `BUILD` to exercise the assembled JAR directly. Verify that invalid CLI flags or corrupted checkpoints write structured errors to `stderr` without altering existing commit files.

## Documentation example gate

Start from a Git checkout that includes the fifteen documentation files under `geaflow-ai/docs/temporal` (if testing against an older code checkout, copy these fifteen files into `geaflow-ai/docs/temporal` first; no weekly reports are required). Set `DOCS` to `geaflow-ai/docs/temporal`, `CHECKOUT` to the Git repository root (not the `.git`-less archive extraction), and `APP` to the assembled dependency/application JAR, then specify a fresh output directory:

```bash
python3 -m unittest discover -s "$DOCS/tools" -p 'test_check_examples.py'
python3 "$DOCS/tools/check_examples.py" --source "$CHECKOUT" --jar "$APP" \
  --java-home "$JAVA_HOME" --output "$CHECKOUT/tmp/documentation-check-new"
```

The checker first validates every local Markdown link against `PUBLIC_FILES` plus files committed at `HEAD` outside `geaflow-ai/docs/temporal`, ensuring that untracked or private workspace files cannot satisfy a link. Next, it compiles all temporal production `.java` sources into a fresh class directory and runs eighteen CLI and Java example checks against explicit expected outputs. The resulting `result.json` logs the ordered classpath, dependency JAR SHA-256, individual source/document/class hashes, Git revision and dirty status, JDK and OS details, executed commands, and output hashes, leaving the supplied JAR unmodified. Note that this tool acts as a source-overlay documentation gate rather than a full Maven package build, native UDGA recovery test, or formal benchmark run. The `--output` directory must not exist beforehand so prior runs are preserved.

When invoking the checker from WSL against a Windows-owned Git worktree, append `--git-dir /path/to/native-mounted/worktree-metadata` pointing to the Linux-mounted target of the `.git` file pointer. This allows read-only Git queries (`--no-optional-locks`) without modifying repository metadata or invoking Windows binaries; native Linux clones and native Windows Python runs do not require `--git-dir`.

## Resource and interruption rules

A practical local acceptance budget is `4 GiB` of new temporary, build, and output data, with retained summary reports kept under `512 MiB` (these are operational guardrails rather than hard runtime guarantees). Ensure at least `4 GiB` of free host disk space before starting a stage, and pause safely if free space drops below `2 GiB` or if the per-run budget is reached. Under WSL, monitor both Windows host and Linux VHD free space. Avoid duplicating large JARs or reference snapshots, never delete historical evidence to free space, and run at most one Local Mode acceptance job at a time.

Establish a time cutoff before launching long stages. If a run is interrupted, record the source/commit/candidate hashes, exact command, native working path, logs, completed steps, and pending work. An interrupted run or incomplete Surefire XML is never counted as a pass. Resume pending steps in a fresh directory when appropriate, and never restart a completed terminal matrix or pool incomplete formal benchmark repetitions.

## Existing datasets and formal results

Running the bounded regression and documentation examples requires no external dataset download. Retrieval evidence evaluation reuses the pinned `CLIMATE-FEVER` file (SHA-256 `8a4b9032d861be482ffb49dddfd283ffa6089e654f1e968040011882c5eb6e0b`), whose first 1,000 claims yield 3,746 evidence texts, 1,787 positive pairs, and 677 positive queries. This dataset evaluates Evidence retrieval Gold rather than bitemporal correction/retraction Gold. Because third-party dataset licensing is separate from the repository's Apache 2.0 code license, no raw or derived dataset text is bundled in this documentation.

Use the commands above for bounded committed-source verification. Historical experiment runners and raw logs remain outside this documentation contribution. Details on the formal `5 + 20` benchmark protocol, `VERIFY`/`MEASURE` separation, observed matrix coverage, and CSV recomputation are provided in [BENCHMARK.md](BENCHMARK.md), while [LIMITATIONS.md](LIMITATIONS.md) documents incomplete cells and operational boundaries.
