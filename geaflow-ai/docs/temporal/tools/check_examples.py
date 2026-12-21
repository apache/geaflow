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

"""Small source-overlay documentation gate. Each attempt requires a fresh output directory."""
import argparse
from collections import Counter
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import shutil
import subprocess
from urllib.parse import unquote, urlsplit


PUBLIC_DOCS = ('README.md', 'FEATURES.md', 'SEMANTICS.md', 'DESIGN.md', 'API.md',
               'INPUT_SCHEMA.md', 'EXAMPLES.md', 'REPRODUCING.md', 'BENCHMARK.md',
               'LIMITATIONS.md', 'VERIFICATION.md')
PUBLIC_FILES = PUBLIC_DOCS + ('examples/relationship.jsonl',
    'examples/TemporalTargetRetryExample.java', 'tools/check_examples.py', 'tools/test_check_examples.py')


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def check_city_answer(name, answer):
    expected = {'current': ['Tianjin'], 'historical': ['Beijing', 'Beijing', 'Shanghai', 'Shanghai', 'Tianjin'],
                'asof-1': ['Beijing'], 'asof-2': ['Beijing'], 'asof-3': ['Shanghai'],
                'asof-4': ['Shanghai', 'Tianjin'], 'asof-5': ['Tianjin'], 'valid-end': []}
    versions = answer['versions']
    assert sorted(v['value']['value'] for v in versions) == expected[name], name + ': wrong values'
    assert all(v['value']['kind'] == 'LITERAL' for v in versions), name + ': wrong value kind'
    if name == 'historical':
        assert Counter((v['value']['value'], v['status']) for v in versions) == Counter({
            ('Beijing', 'ACTIVE'): 2, ('Shanghai', 'ACTIVE'): 1,
            ('Shanghai', 'RETRACTED'): 1, ('Tianjin', 'ACTIVE'): 1}), 'wrong audit/tombstone versions'
    else:
        assert all(v['status'] == 'ACTIVE' for v in versions), name + ': inactive answer'
    if name in ('asof-1', 'asof-2'):
        evidence = {e['id'] for e in versions[0]['evidence']}
        assert evidence == ({'city-evidence-1'} if name == 'asof-1'
                            else {'city-evidence-1', 'city-evidence-2'}), name + ': wrong past evidence'


def local_links(docs, names, tracked_files=()):
    docs = docs.resolve()
    allowed = {(docs / name).resolve() for name in PUBLIC_FILES}
    allowed.update(path.resolve() for path in tracked_files if docs not in path.resolve().parents)
    checked = 0
    for name in names:
        assert name in PUBLIC_DOCS, 'Document is outside the publication set: ' + name
        page = docs / name
        for destination in re.findall(r'(?<!!)\[[^\]]*\]\(([^)]+)\)', page.read_text(encoding='utf-8-sig')):
            scheme = urlsplit(destination).scheme.lower()
            if scheme in ('http', 'https', 'mailto'):
                continue
            assert not scheme, str(page) + ': non-public URL ' + destination
            path, _, fragment = unquote(destination.strip('<>')).partition('#')
            target = (page.parent / path).resolve() if path else page
            assert target in allowed, str(page) + ': outside publication/committed-source set: ' + destination
            assert target.is_file(), str(page) + ': missing ' + destination
            if fragment and target.suffix == '.md':
                headings = re.findall(r'^#+\s+(.+?)\s*$', target.read_text(encoding='utf-8-sig'), re.M)
                slugs = [re.sub(r'[^\w\- ]', '', h.lower()).replace(' ', '-') for h in headings]
                assert fragment in slugs, str(page) + ': missing anchor ' + destination
            checked += 1
    return checked


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source', required=True, type=Path)
    parser.add_argument('--jar', required=True, type=Path)
    parser.add_argument('--output', required=True, type=Path)
    parser.add_argument('--java-home', type=Path)
    parser.add_argument('--git-dir', type=Path, help='Native Git metadata path for a Windows-owned WSL worktree')
    args = parser.parse_args()
    root, jar, out = args.source.resolve(), args.jar.resolve(), args.output.resolve()
    docs = Path(__file__).resolve().parents[1]
    assert jar.is_file() and (root / 'geaflow-ai/src').is_dir()
    assert not out.exists(), 'Choose a new output directory; retain previous attempts'
    out.mkdir(parents=True)
    record = dict(status='IN_PROGRESS', startedAt=dt.datetime.now(dt.timezone.utc).isoformat(),
                  scope='FRESH_TEMPORAL_SOURCE_OVERLAY_DOCUMENTATION_GATE',
                  notRun=['Maven package/regression', 'native UDGA recovery', 'formal benchmark', 'fresh-cache bootstrap'],
                  commands=[], checks=[])
    result = out / 'result.json'

    def save():
        result.write_text(json.dumps(record, indent=2) + '\n', encoding='utf-8')

    save()
    env = os.environ.copy()
    removed = [key for key in ('JAVA_TOOL_OPTIONS', '_JAVA_OPTIONS', 'JDK_JAVA_OPTIONS') if key in env]
    for key in removed:
        env.pop(key)
    home = args.java_home or (Path(env['JAVA_HOME']) if env.get('JAVA_HOME') else None)
    java = ((home / 'bin' / ('java.exe' if os.name == 'nt' else 'java'))
            if home else Path(shutil.which('java') or '')).resolve()
    javac = ((home / 'bin' / ('javac.exe' if os.name == 'nt' else 'javac'))
             if home else Path(shutil.which('javac') or '')).resolve()
    assert java.is_file() and javac.is_file(), 'A complete JDK, including javac, is required'

    def run(name, command, expected=0, timeout=60):
        process = subprocess.run([str(x) for x in command], cwd=root, env=env,
                                 capture_output=True, timeout=timeout)
        stdout, stderr = out / (name + '.stdout'), out / (name + '.stderr')
        stdout.write_bytes(process.stdout)
        stderr.write_bytes(process.stderr)
        record['commands'].append(dict(name=name, argv=[str(x) for x in command], exitCode=process.returncode,
                                       stdoutSha256=sha(stdout), stderrSha256=sha(stderr)))
        save()
        assert process.returncode == expected, (name, process.returncode, process.stderr.decode('utf-8', 'replace')[-2000:])
        return process

    try:
        version = run('java-version', [java, '-version'])
        version_text = (version.stdout + version.stderr).decode('utf-8', 'replace')
        assert '1.8.0' in version_text, 'This gate records the JDK 8 route'
        sources = sorted((root / 'geaflow-ai/src/main/java/org/apache/geaflow/ai/temporal').rglob('*.java'))
        source_hashes = {p.relative_to(root).as_posix(): sha(p) for p in sources}
        names = PUBLIC_DOCS
        assets = [docs / name for name in PUBLIC_FILES]
        assert all(p.is_file() and not p.is_symlink() for p in assets), 'Publication files must be regular files'
        document_hashes = {p.relative_to(docs).as_posix(): sha(p) for p in assets if p.is_file()}
        fixture = root / 'geaflow-ai/src/main/resources/temporal/example-events.jsonl'
        git = ['git', '--no-optional-locks']
        if args.git_dir:
            assert args.git_dir.is_dir(), 'The explicit Git metadata directory must exist'
            git += ['--git-dir=' + str(args.git_dir.resolve()), '--work-tree=' + str(root)]
        tracked = subprocess.check_output(git + ['ls-tree', '-rz', '--name-only', 'HEAD'], cwd=root).decode('utf-8')
        tracked_files = {root / path for path in tracked.split('\0') if path}
        record.update(commit=subprocess.check_output(git + ['rev-parse', 'HEAD'], cwd=root).decode().strip(),
            gitStatus=subprocess.check_output(git + ['status', '--short'], cwd=root).decode('utf-8'),
            gitMetadataCommand=git,
            sourceRoot=str(root), documentsRoot=str(docs), java=str(java), javaVersion=version_text,
            os=platform.platform(), ignoredAmbientJvmOptions=removed, sourceFiles=len(sources),
            sourceHashes=source_hashes, sourceManifestSha256=hashlib.sha256(json.dumps(source_hashes, sort_keys=True).encode()).hexdigest(),
            dependencyJar=str(jar), dependencyJarSha256=sha(jar), documentHashes=document_hashes,
            fixtureSha256=sha(fixture), publicationFiles=list(PUBLIC_FILES),
            committedPathListSha256=hashlib.sha256(tracked.encode('utf-8')).hexdigest(),
            linkScope='Exactly PUBLIC_FILES plus files committed at HEAD outside geaflow-ai/docs/temporal')
        record['localLinksChecked'] = local_links(docs, names, tracked_files)
        classes = out / 'classes'
        classes.mkdir()
        source_list = out / 'sources.txt'
        source_list.write_text('\n'.join('"' + p.as_posix().replace('"', '\\"') + '"' for p in sources) + '\n', encoding='utf-8')
        run('compile-temporal', [javac, '-encoding', 'UTF-8', '-source', '8', '-target', '8',
            '-cp', jar, '-d', classes, '@' + str(source_list)], timeout=120)
        cp = str(classes) + os.pathsep + str(jar)
        record['classpath'] = [str(classes), str(jar)]
        cli = [java, '-Xmx512m', '-Duser.timezone=UTC', '-cp', cp,
               'org.apache.geaflow.ai.temporal.cli.TemporalMemoryCli']

        def invoke(name, arguments, expected=0):
            proc = run(name, cli + list(arguments), expected)
            answer = json.loads((proc.stdout if expected == 0 else proc.stderr).decode('utf-8'))
            record['checks'].append(dict(name=name, exitCode=proc.returncode))
            return answer

        journal = out / 'city.json'
        replay = invoke('replay', ['replay', '--input', fixture, '--output', journal,
                                 '--candidate-profile', 'RULE_ALL', '--candidate-top-k', '20'])
        assert [len(replay['snapshot'][key]) for key in ('events', 'versions', 'relations')] == [5, 9, 10]
        coordinates = ['--subject', 'alice', '--predicate', 'city', '--scope', 'profile']
        for name in ['current', 'historical'] + ['asof-' + str(day) for day in range(1, 6)] + ['valid-end']:
            mode = 'AS_OF' if name.startswith('asof-') else 'HISTORICAL' if name == 'historical' else 'CURRENT'
            command = ['query', '--run', journal, '--mode', mode] + coordinates + [
                '--valid-at', '2024-02-01T00:00:00Z' if name == 'valid-end' else '2024-01-16T00:00:00Z']
            if name.startswith('asof-'):
                command += ['--system-at', '2024-03-0' + name[-1] + 'T00:00:00Z']
            check_city_answer(name, invoke(name, command))
        before = sha(journal)
        candidates = invoke('candidates', ['candidates', '--run', journal, '--mode', 'AS_OF'] + coordinates + [
            '--valid-at', '2024-01-16T00:00:00Z', '--system-at', '2024-03-04T00:00:00Z',
            '--text', 'Alice city Shanghai', '--profile', 'RULE_ALL', '--top-k', '1'])
        assert len(candidates['facts']) == 2 and sha(journal) == before
        assert invoke('trace', ['trace', '--run', journal, '--id', 'city-05-retract'])['decisionTraces']
        assert invoke('validate', ['validate', '--run', journal])['valid']
        before = sha(journal)
        assert invoke('bad-mode', ['query', '--run', journal, '--mode', 'as-of'] + coordinates + [
            '--valid-at', '2024-01-16T00:00:00Z'], 2)['code'] == 'REJECT_INPUT'
        assert sha(journal) == before
        bad = json.loads(fixture.read_text(encoding='utf-8').splitlines()[0])
        bad['unknownField'] = True
        bad_file = out / 'bad-event.jsonl'
        bad_file.write_text(json.dumps(bad) + '\n', encoding='utf-8')
        error = invoke('bad-event', ['replay', '--input', bad_file, '--output', out / 'bad-run.json'], 2)
        assert error['code'] == 'REJECT_INPUT' and error['line'] == 1 and not (out / 'bad-run.json').exists()
        api_source = out / 'TemporalApiExample.java'
        snippet = re.search(r'```java\n(.*?)\n```', (docs / 'API.md').read_text(encoding='utf-8-sig'), re.S).group(1)
        api_source.write_text(snippet, encoding='utf-8')
        for name, source in [('java-api', api_source), ('target-retry', docs / 'examples/TemporalTargetRetryExample.java')]:
            run(name + '-compile', [javac, '-encoding', 'UTF-8', '-cp', cp, '-d', classes, source])
            command = [java, '-Xmx512m', '-Duser.timezone=UTC', '-cp', cp, source.stem]
            output = json.loads(run(name, command + ([fixture] if name == 'java-api' else [])).stdout.decode('utf-8'))
            if name == 'target-retry':
                assert output == dict(rejectedCode='REJECT_TARGET_NOT_FOUND', stateUnchanged=True,
                    sameIdRetry='ACCEPTED', current='globex', past='acme', acceptedEvents=2)
            record['checks'].append(dict(name=name, exitCode=0))
        relationship = docs / 'examples/relationship.jsonl'
        inline = re.findall(r'```json\n(.*?)\n```', (docs / 'INPUT_SCHEMA.md').read_text(encoding='utf-8-sig'), re.S)
        assert json.loads(relationship.read_text()) in [json.loads(block) for block in inline]
        relation_journal = out / 'relationship.json'
        invoke('relationship-replay', ['replay', '--input', relationship, '--output', relation_journal])
        relation = invoke('relationship-query', ['query', '--run', relation_journal, '--mode', 'CURRENT',
            '--subject', 'alice', '--predicate', 'worksAt', '--scope', 'profile', '--valid-at', '2024-01-16T00:00:00Z'])
        assert len(relation['versions']) == 1
        assert relation['versions'][0]['value'] == dict(kind='ENTITY_REF', value='acme', label='organization')
        assert relation['versions'][0]['status'] == 'ACTIVE'
        assert all(sha(root / name) == digest for name, digest in source_hashes.items())
        assert all(sha(docs / name) == digest for name, digest in document_hashes.items())
        assert sha(jar) == record['dependencyJarSha256'] and sha(fixture) == record['fixtureSha256']
        record.update(status='PASSED', exampleChecks=len(record['checks']),
                      classHashes={p.relative_to(classes).as_posix(): sha(p) for p in sorted(classes.rglob('*.class'))})
    except BaseException as error:
        record.update(status='FAILED', error=repr(error))
        raise
    finally:
        record['finishedAt'] = dt.datetime.now(dt.timezone.utc).isoformat()
        save()
    print(json.dumps({key: record[key] for key in ('status', 'commit', 'sourceFiles', 'exampleChecks',
          'localLinksChecked', 'dependencyJarSha256')}, indent=2))


if __name__ == '__main__':
    main()
