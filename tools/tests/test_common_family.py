"""Keep the service dependency graph on one Common source revision."""
import importlib.util
from pathlib import Path
import unittest


spec = importlib.util.spec_from_file_location(
    'boundary', Path(__file__).resolve().parents[1] / 'ci/boundary.py')
boundary = importlib.util.module_from_spec(spec)
spec.loader.exec_module(boundary)


class SourceTests(unittest.TestCase):
    def setUp(self):
        self.locked = []
        self.registry = {}
        self.direct = []
        for url, names in (
                (boundary.WALLET_URL, boundary.CANONICAL | {'zakura-transaction-wire'}),
                (boundary.NODE_URL, {'zakura-chain', 'zakura-state', 'zakura-test'})):
            for name in sorted(names):
                rev = 'a' * 40
                spec = {'git': url, 'rev': rev}
                if name in boundary.CANONICAL:
                    self.registry[name] = spec
                else:
                    self.direct.append({'name': name, **spec})
                self.locked.append({'name': name, 'source': f'git+{url}?rev={rev}#{rev}'})
        self.patches = {'crates-io': self.registry}

    def problems(self):
        return boundary.source_violations([{'dependencies': self.direct}], self.patches, self.locked)

    def test_only_canonical_sources(self):
        self.assertEqual(self.problems(), [])
        self.registry['zakura-pir-client']['git'] = 'https://example.org/wallet-libraries.git'
        self.assertTrue(self.problems())

    def test_lock_disallows_an_extra_node_copy(self):
        self.locked.append({'name': 'zakura-rt', 'source': 'registry'})
        self.assertTrue(self.problems())

    def test_node_revision_must_be_hex(self):
        self.direct[-1]['rev'] = 'z' * 40
        self.assertTrue(self.problems())

    def test_deny_common_source_override(self):
        self.patches[boundary.COMMON_URL] = {'alias': {'package': 'zakura-protocol'}}
        self.assertTrue(self.problems())

    def test_reject_old_names(self):
        old = {'name': 'zcash_protocol', 'version': '7.0.0',
               'source': 'registry+https://github.com/rust-lang/crates.io-index'}
        self.assertTrue(boundary.common_family_violations([old], {}))


class CommonFamilyTests(unittest.TestCase):
    def setUp(self):
        self.revision = 'a' * 40
        self.patch = {'git': 'https://github.com/zakura-core/common.git',
                      'rev': self.revision}
        self.patches = {'zakura-protocol': dict(self.patch),
                        'zakura-reddsa': dict(self.patch)}
        self.package = {'name': 'zakura-reddsa', 'version': '7.0.0-alpha.5',
                        'source': f"git+{self.patch['git']}?rev={self.revision}#{self.revision}"}

    def test_current_family_passes(self):
        self.assertEqual(boundary.common_family_violations([self.package], self.patches), [])

    def test_old_transitive_copy_is_rejected_alongside_current_copy(self):
        old = {**self.package, 'version': '4.0.0',
               'source': 'registry+https://github.com/rust-lang/crates.io-index'}
        problems = boundary.common_family_violations([self.package, old], self.patches)
        self.assertEqual(len(problems), 1)
        self.assertIn('zakura-reddsa 4.0.0', problems[0])

    def test_current_version_from_another_source_is_rejected(self):
        other = {**self.package, 'source': 'registry+https://github.com/rust-lang/crates.io-index'}
        self.assertTrue(boundary.common_family_violations([other], self.patches))

    def test_mixed_patch_revisions_are_rejected(self):
        self.patches['zakura-reddsa']['rev'] = 'b' * 40
        self.assertTrue(boundary.common_family_violations([self.package], self.patches))

    def test_unrelated_version_three_package_is_allowed(self):
        other = {'name': 'tempfile', 'version': '3.0.0', 'source': 'registry'}
        self.assertEqual(boundary.common_family_violations([other], self.patches), [])

    def test_published_release_without_overrides(self):
        """Published Common 7.0.0 is accepted while stale and mixed-source copies are refused."""
        published = {**self.package, 'version': '7.0.0',
                     'source': 'registry+https://github.com/rust-lang/crates.io-index'}
        self.assertEqual(boundary.common_family_violations([published], {}), [])
        for bad in [{**published, 'version': '7.0.0-alpha.8'}, self.package]:
            self.assertTrue(boundary.common_family_violations([published, bad], {}))
        self.assertTrue(boundary.common_family_violations([published],
                        {'zakura-reddsa': self.patch}))


if __name__ == '__main__':
    unittest.main()
