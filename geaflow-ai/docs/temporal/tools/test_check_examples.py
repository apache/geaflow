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

import copy
from pathlib import Path
import tempfile
import unittest
from check_examples import check_city_answer, local_links


def version(value, evidence, status='ACTIVE'):
    return dict(value=dict(kind='LITERAL', value=value), status=status,
                evidence=[dict(id=identity) for identity in evidence])


class CityAnswerChecks(unittest.TestCase):
    def test_correct_current_is_accepted(self):
        check_city_answer('current', dict(versions=[version('Tianjin', ['city-evidence-4'])]))

    def test_wrong_single_current_value_is_rejected(self):
        with self.assertRaises(AssertionError):
            check_city_answer('current', dict(versions=[version('Shanghai', ['city-evidence-3'])]))

    def test_future_evidence_in_past_view_is_rejected(self):
        with self.assertRaises(AssertionError):
            check_city_answer('asof-1', dict(versions=[version('Beijing', ['city-evidence-1', 'city-evidence-2'])]))

    def test_exclusive_end_must_be_empty(self):
        with self.assertRaises(AssertionError):
            check_city_answer('valid-end', dict(versions=[version('Tianjin', ['city-evidence-4'])]))

    def test_historical_tombstone_is_required(self):
        answer = dict(versions=[version('Beijing', ['city-evidence-1']),
            version('Beijing', ['city-evidence-1', 'city-evidence-2']),
            version('Shanghai', ['city-evidence-3']), version('Tianjin', ['city-evidence-4']),
            version('Shanghai', ['city-evidence-5'], 'RETRACTED')])
        check_city_answer('historical', answer)
        broken = copy.deepcopy(answer)
        broken['versions'][-1]['status'] = 'ACTIVE'
        with self.assertRaises(AssertionError):
            check_city_answer('historical', broken)

    def test_retracted_current_version_is_rejected(self):
        with self.assertRaises(AssertionError):
            check_city_answer('current', dict(versions=[version('Tianjin', ['city-evidence-4'], 'RETRACTED')]))


class PublicationLinkChecks(unittest.TestCase):
    def check_packet(self, link, relative_target, allowed=True):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            docs = root / 'geaflow-ai/docs/temporal'
            docs.mkdir(parents=True)
            (docs / 'README.md').write_text('[reference](' + link + ')\n')
            if relative_target is not None:
                target = root / relative_target
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_text('# Example\n')
            if allowed:
                self.assertEqual(1, local_links(docs, ['README.md']))
            else:
                with self.assertRaises(AssertionError):
                    local_links(docs, ['README.md'])

    def test_local_weekly_report_is_not_a_public_dependency(self):
        self.check_packet('WEEK14-FINAL.md', 'geaflow-ai/docs/temporal/WEEK14-FINAL.md', False)

    def test_local_raw_report_is_not_a_public_dependency(self):
        self.check_packet('../../../tmp/report.json', 'tmp/report.json', False)

    def test_untracked_source_is_not_a_public_dependency(self):
        self.check_packet('../../private.java', 'geaflow-ai/private.java', False)

    def test_file_url_is_not_an_external_public_link(self):
        self.check_packet('file:///private/result.json', None, False)

    def test_candidate_document_and_heading_are_allowed(self):
        self.check_packet('FEATURES.md#example', 'geaflow-ai/docs/temporal/FEATURES.md')

    def test_missing_candidate_document_is_rejected(self):
        self.check_packet('FEATURES.md', None, False)

    def test_committed_source_proof_allows_a_source_link(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            docs = root / 'geaflow-ai/docs/temporal'
            docs.mkdir(parents=True)
            source = root / 'geaflow-ai/Example.java'
            source.parent.mkdir(exist_ok=True)
            source.write_text('class Example {}\n')
            (docs / 'README.md').write_text('[source](../../Example.java)\n')
            self.assertEqual(1, local_links(docs, ['README.md'], {source}))


if __name__ == '__main__':
    unittest.main()
