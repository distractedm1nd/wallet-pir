"""Qualification must remain cumulative and independent for each service."""
import json
import hashlib
import io
import os
from pathlib import Path
import re
import subprocess
import sys
import tarfile
import tempfile
import time
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'tools/ci'))
sys.path.insert(0, str(ROOT / 'tools/lib'))
import qualification as q
import runner_storage as storage
import doctor
import launch
from wallet_pir_ops import release

SHA, BASE = 'a' * 40, 'b' * 40
REPO = 'valargroup/wallet-pir'


def candidate(**changes):
    return dict(id=1, head_sha=SHA, head_branch='main', event='push', status='in_progress',
                conclusion=None, path='.github/workflows/ci-qualify.yml', run_attempt=2,
                head_repository={'full_name': REPO}, **changes)


def job(family, **changes):
    value = dict(name=f'{q.FAMILIES[family]} / Prepare qualified release artifacts',
                 status='completed', conclusion='success')
    return {**value, **changes}


def complete_jobs(family):
    prefix = q.FAMILIES[family]
    names = ['Select full checks', 'Validate selected helper checks', 'Full checks complete',
             'Build candidate release artifacts', 'Prepare qualified release artifacts']
    if family != 'ops':
        names.append('Shared lint and tests')
    names += {'receiver': ['Receiver lint and tests', 'Validate Enhance infrastructure'],
              'ops': ['Validate Enhance infrastructure', 'Validate transparent elastic infrastructure'],
              'enhance': ['Enhance lint', 'Enhance tests', 'Validate Enhance infrastructure'],
              'transparent': ['Transparent lint', 'Transparent tests', 'Validate transparent elastic infrastructure']}[family]
    return [{'name': f'{prefix} / {name}', 'status': 'completed', 'conclusion': 'success'} for name in names]


class QualificationTests(unittest.TestCase):
    def test_release_binds_the_executable_contract_to_archive_checksums(self):
        kind = 'pir-query-server'
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            target = root / 'target/release'
            target.mkdir(parents=True)
            report = {'schema': 'wallet-pir-contract-info/1', 'executable': kind,
                      'contract_version': '1.0.0', 'contract_major': 1, 'products': ['status'], 'backends': []}
            binary = target / kind
            binary.write_text("#!/bin/sh\nprintf '%s\\n' '" + json.dumps(report) + "'\n")
            binary.chmod(0o755)
            with patch.object(release, 'BINARIES', {kind: [kind]}), patch.object(release, 'FILES', {kind: []}):
                release.assemble(SHA, target.parent, root / 'output', kind)
                archive = root / 'output' / (kind + '.tar.gz')
                destination = root / 'extracted'
                release.extract(archive, destination, SHA, kind)
                info = json.loads((destination / 'contracts.json').read_text())['executables'][kind]
                self.assertEqual(info['sha256'], hashlib.sha256(binary.read_bytes()).hexdigest())
                payload = {p.name: p.read_bytes() for p in destination.iterdir()}
                metadata = json.loads(payload['contracts.json'])
                metadata['executables'][kind]['sha256'] = 'f' * 64
                payload['contracts.json'] = json.dumps(metadata).encode()
                payload['SHA256SUMS'] = ''.join(hashlib.sha256(data).hexdigest() + '  ' + name + '\n'
                    for name, data in sorted(payload.items()) if name != 'SHA256SUMS').encode()
                with tarfile.open(archive, 'w:gz') as output:
                    for name, data in payload.items():
                        entry = tarfile.TarInfo(name)
                        entry.size = len(data)
                        output.addfile(entry, io.BytesIO(data))
                with self.assertRaisesRegex(ValueError, 'digest differs from executable'):
                    release.extract(archive, root / 'refused', SHA, kind)

    def test_fleet_cpu_build_shares_one_locked_release_invocation_for_both_hosts(self):
        with patch.object(q, 'run') as run:
            q.build('fleet', ['enhance', 'status', 'transparent-history', 'transparent-detail'])
        self.assertEqual(run.call_count, 1)
        command = run.call_args.args[0]
        self.assertEqual(command[:4], ['cargo', 'build', '--locked', '--release'])
        features = set(command[command.index('--features') + 1].split(','))
        for host in ('pir-publisher', 'pir-query-server'):
            self.assertTrue({host + '/' + product for product in
                             ('enhance', 'status', 'transparent-history', 'transparent-detail', 'native-reinspiring')} <= features)
        self.assertFalse(any('cuda' in feature for feature in features))

    def test_skipped_reusable_publication_does_not_hide_the_executed_gate(self):
        jobs = complete_jobs('enhance')
        name = 'Enhance / Prepare qualified release artifacts'
        skipped = dict(name=name, status='completed', conclusion='skipped')
        self.assertTrue(release.service_jobs(jobs + [skipped], 'enhance'))
        self.assertFalse(release.service_jobs(jobs + [dict(skipped, conclusion='failure')], 'enhance'))
        self.assertFalse(release.service_jobs([j for j in jobs if j['name'] != name] + [skipped], 'enhance'))

    def test_cuda_publication_rechecks_archive_integrity_abi_and_clean_source(self):
        kind = 'enhance-pir-native-cuda'
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            target = root / 'target'
            (target / 'release').mkdir(parents=True)
            (target / 'release/server').write_bytes(b'candidate binary')
            with patch.object(release, 'BINARIES', {kind: ['server']}), \
                    patch.object(release, 'FILES', {kind: []}):
                for dirty in [False, True]:
                    output = root / str(dirty)
                    with patch.object(release.subprocess, 'check_output', return_value=b'edited' if dirty else b''):
                        release.assemble(SHA, target, output / kind, kind, release.CUDA_BUILD)
                    if dirty:
                        with self.assertRaisesRegex(ValueError, 'candidate source was dirty'):
                            q.verify('enhance', SHA, output, cuda=True)
                    else:
                        q.verify('enhance', SHA, output, cuda=True)
                        archive = output / kind / (kind + '.tar.gz')
                        archive.write_bytes(b'broken archive')
                        with self.assertRaises(tarfile.ReadError):
                            q.verify('enhance', SHA, output, cuda=True)
        with self.assertRaisesRegex(ValueError, 'CUDA candidates belong to Enhance'):
            q.verify('receiver', SHA, Path('/unused'), cuda=True)


    def test_qualification_rejects_dirty_candidates_before_publication(self):
        def extract(_archive, destination, _sha, _kind):
            destination.mkdir()
            (destination / 'candidate.json').write_text(json.dumps({'source_dirty': True}))
        with patch.object(q.release, 'extract', side_effect=extract):
            with self.assertRaisesRegex(ValueError, 'candidate source was dirty'):
                q.verify('enhance', SHA, Path('/unused'))


    def test_publication_survives_skipped_other_families_but_requires_its_gates(self):
        workflow = (ROOT / '.github/workflows/ci-full.yml').read_text()
        for name, gates in [('release', ['complete', 'build']), ('release-cuda', ['complete', 'build-cuda'])]:
            job = workflow.split(f'\n  {name}:\n', 1)[1]
            expression = re.search(r'^    if: (.+)$', job, re.M).group(1)

            def permitted(results, cancelled=False):
                # GitHub implicitly adds success() without a status function;
                # an unrelated skipped ancestor then skips this job as well.
                if not re.search(r'\b(always|cancelled|success|failure)\(', expression):
                    return False
                condition = expression.removeprefix('${{').removesuffix('}}').strip()
                condition = condition.replace('!inputs.defer-release', 'True')
                condition = condition.replace('!cancelled()', repr(not cancelled)).replace('always()', 'True')
                condition = condition.replace('&&', ' and ').replace('||', ' or ')
                values = {'inputs.family': 'enhance' if name == 'release-cuda' else 'receiver',
                          'github.event_name': 'push', 'github.ref': 'refs/heads/main'}
                values.update({f'needs.{gate}.result': result for gate, result in results.items()})
                for key, value in values.items():
                    condition = condition.replace(key, repr(value))
                return eval(condition, {'__builtins__': {}}, {})

            passed = dict.fromkeys(gates, 'success')
            self.assertTrue(permitted(passed), name)
            self.assertFalse(permitted(passed, cancelled=True), name)
            for gate in gates:
                for result in ['failure', 'skipped', 'cancelled', 'queued']:
                    self.assertFalse(permitted({**passed, gate: result}), (name, gate, result))


    def test_ci_only_feedback_does_not_compile_unchanged_rust_but_full_coverage_remains(self):
        packages = q.workspace_packages()
        for paths in [['tools/ci/fast.py', 'tools/lib/wallet_pir_ops/release.py'],
                      ['.github/workflows/ci-qualify.yml'], ['.github/actions/qualify-artifacts/action.yml'], ['.gitignore']]:
            result = q.plan(packages, paths)
            self.assertEqual(result['packages'], [])
            self.assertEqual(set(result['groups']), q.FULL_GROUPS)
            self.assertIn('check-tools', result['helpers'])
        for path in ['Cargo.toml', 'Cargo.lock', '.cargo/config.toml', 'unknown.file']:
            self.assertTrue(q.plan(packages, ['tools/ci/fast.py', path])['packages'])
        self.assertIn('receiver-indexer', q.plan(packages, ['tools/ci/fast.py',
                      'src/receiver/receiver-indexer/src/main.rs'])['packages'])

    def test_only_main_service_runs_from_the_repository_are_trusted(self):
        self.assertTrue(release.service_run(candidate(), SHA, REPO))
        for key, value in [('head_sha', BASE), ('head_branch', 'feature'), ('event', 'pull_request'),
                           ('path', '.github/workflows/ci.yml'), ('run_attempt', None),
                           ('head_repository', {'full_name': 'outsider/fork'})]:
            with self.subTest(key=key):
                self.assertFalse(release.service_run({**candidate(), key: value}, SHA, REPO))

    def test_failed_unrelated_job_does_not_invalidate_completed_service(self):
        jobs = [*complete_jobs('receiver'), job('enhance', conclusion='failure')]
        self.assertTrue(release.service_jobs(jobs, 'receiver'))
        self.assertFalse(release.service_jobs(jobs, 'enhance'))
        for jobs in [[], [job('receiver', status='in_progress')],
                     [job('receiver', conclusion='skipped')], [job('receiver'), job('receiver')]]:
            self.assertFalse(release.service_jobs(jobs, 'receiver'))
        for missing in complete_jobs('receiver'):
            with self.subTest(missing=missing['name']):
                jobs = [j for j in complete_jobs('receiver') if j != missing]
                self.assertFalse(release.service_jobs(jobs, 'receiver'))

    def test_common_gates_are_required_once_and_service_gates_remain_independent(self):
        common_names = ['Select full checks', 'Full checks complete', 'Validate selected helper checks',
                        'Validate Enhance infrastructure',
                        'Validate transparent elastic infrastructure']
        common = [dict(name='Common / '+n, status='completed', conclusion='success') for n in common_names]
        service_names = {'receiver': ['Receiver lint and tests'], 'transparent': ['Transparent lint', 'Transparent tests'],
                         'enhance': ['Enhance lint', 'Enhance tests'], 'ops': []}
        for family, names in service_names.items():
            required = ['Select full checks', 'Full checks complete', 'Build candidate release artifacts',
                        'Prepare qualified release artifacts', *names]
            own = [dict(name=q.FAMILIES[family]+' / '+n, status='completed', conclusion='success') for n in required]
            shared = ([dict(name='Shared / '+n, status='completed', conclusion='success') for n in
                       ['Select full checks', 'Shared lint and tests', 'Full checks complete']] if family != 'ops' else [])
            jobs = common + shared + own + [job('enhance' if family != 'enhance' else 'receiver', conclusion='failure')]
            if family == 'ops':
                jobs.append(dict(name='Shared / Shared lint and tests', status='completed', conclusion='failure'))
            self.assertTrue(release.service_jobs(jobs, family))
            for gate in common + shared + own:
                for outcome in ['failure', 'skipped', 'cancelled']:
                    changed = [{**j, 'conclusion': outcome} if j == gate else j for j in jobs]
                    self.assertFalse(release.service_jobs(changed, family), (family, gate['name'], outcome))

    def test_resolution_accepts_only_completed_service_and_digest(self):
        for digest in ['sha256:' + 'c' * 64, '', 'invalid']:
            with self.subTest(digest=digest), tempfile.TemporaryDirectory() as directory:
                output = Path(directory) / 'output'
                artifact = {'name': f'receiver-pir-{SHA}', 'expired': False, 'digest': digest}
                replies = [{'workflow_runs': [candidate()]}, {'jobs': complete_jobs('receiver')},
                           {'artifacts': [artifact]}, {'workflow_runs': []}]
                with patch.dict(os.environ, GITHUB_REPOSITORY=REPO, GITHUB_OUTPUT=str(output)), \
                        patch.object(release, 'api', side_effect=replies):
                    if digest.startswith('sha256:'):
                        release.resolve(SHA, 'receiver-pir')
                        self.assertIn('run-id=1', output.read_text())
                        self.assertIn(digest, output.read_text())
                    else:
                        with self.assertRaises(ValueError):
                            release.resolve(SHA, 'receiver-pir')

    def test_baseline_ignores_nonancestors_and_uses_current_attempt_jobs(self):
        previous = {**candidate(), 'head_sha': BASE}
        for status in ['ahead', 'diverged', 'behind']:
            with patch.object(release, 'api', side_effect=[{'jobs': complete_jobs('receiver')}, {'status': status}]) as api:
                self.assertEqual(q.baseline(REPO, SHA, 'receiver', [previous]), BASE if status == 'ahead' else None)
                self.assertIn('/attempts/2/jobs?', api.call_args_list[0].args[0])

    def test_selection_uses_each_service_baseline_and_broadens_truncated_diffs(self):
        for files in [[{'filename': 'src/receiver/receiver-indexer/src/main.rs'}],
                      [{'filename': 'Cargo.lock'}], [{'filename': 'unknown.file'}],
                      [{'filename': 'unknown.file'}] * 300]:
            with patch.object(q, 'history', return_value=[]), patch.object(q, 'baseline', return_value=BASE) as base, \
                    patch.object(release, 'api', return_value={'files': files}):
                selected = q.selection(REPO, SHA)
                self.assertEqual(base.call_count, 5)
                self.assertEqual(base.call_args.kwargs, {'cuda': True})
                self.assertTrue(selected['receiver']['selected'])
                # Receiver changes also rebuild the unified native publisher.
                self.assertTrue(selected['enhance']['selected'])

    def test_operations_only_changes_do_not_select_native_suites(self):
        with patch.object(q, 'history', return_value=[]), patch.object(q, 'baseline', return_value=BASE), \
                patch.object(release, 'api', return_value={'files': [{'filename': 'tools/lib/wallet_pir_ops/bundle.py'}]}):
            result = q.selection(REPO, SHA)
        self.assertTrue(result['ops']['selected'])
        self.assertFalse(any(result[name]['selected'] for name in ['enhance', 'receiver', 'transparent']))

    def test_missing_baseline_qualifies_every_family(self):
        with patch.object(q, 'history', return_value=[]):
            self.assertTrue(all(v['selected'] for v in q.selection(REPO, SHA).values()))

    def test_explicit_all_is_cpu_only_unless_cuda_is_requested(self):
        for include_cuda in (False, True):
            with patch.object(q, 'history') as history:
                selected = q.selection(REPO, SHA, 'all', include_cuda)
            history.assert_not_called()
            self.assertEqual(selected['cuda']['selected'], include_cuda)
            self.assertTrue(all(selected[family]['selected'] for family in q.FAMILIES))

    def test_cuda_selection_uses_its_own_qualified_baseline(self):
        cuda_base = 'c' * 40
        def baseline(_repo, _sha, _family, _runs, cuda=False):
            return cuda_base if cuda else BASE
        def api(path):
            if f'/compare/{cuda_base}...' in path:
                return {'files': [{'filename': 'src/shared/pir-cuda/src/lib.rs'}]}
            return {'files': [{'filename': 'docs/README.md'}]}
        with patch.object(q, 'history', return_value=[]), \
                patch.object(q, 'baseline', side_effect=baseline), \
                patch.object(release, 'api', side_effect=api):
            result = q.selection(REPO, SHA)
        self.assertEqual(result['cuda']['base'], cuda_base)
        self.assertTrue(result['cuda']['selected'])
        self.assertTrue(result['enhance']['selected'])
        self.assertFalse(result['receiver']['selected'])


class StorageTests(unittest.TestCase):
    def test_cleanup_retains_recent_open_and_newest_generations(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            generations = []
            for i in range(5):
                path = root / 'full-test' / f'{i:016x}'
                path.mkdir(parents=True)
                os.utime(path, (i, i))
                generations.append(path)
            expected = storage.candidates(root, now=200000, references=[str(generations[1] / 'release-fast/deps/x')])
            self.assertEqual(expected, [generations[2], generations[0]])
            self.assertEqual(storage.candidates(root, now=10), [])
            link = root / 'fast'
            link.symlink_to(root / 'full-test', target_is_directory=True)
            self.assertNotIn(link, storage.candidates(root, now=200000))

    def test_incremental_cleanup_preserves_recent_open_and_linked_sessions(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            incremental = root / 'fast' / ('a' * 16) / 'release-fast' / 'incremental'
            incremental.mkdir(parents=True)
            old, recent, opened = [incremental / name for name in ('old', 'recent', 'opened')]
            for path in (old, recent, opened):
                path.mkdir()
                (path / 'session').mkdir()
                os.utime(path / 'session', (0, 0))
                os.utime(path, (0, 0))
            os.utime(recent / 'session', (199999, 199999))
            (incremental / 'linked').symlink_to(old, target_is_directory=True)
            selected = storage.incremental_candidates(
                root, now=200000, references=[str(opened / 'session' / 'work-products.bin')])
            self.assertEqual(selected, [old])
            # Reclaiming incremental state leaves final binaries and dependencies alone.
            binary = incremental.parent / 'query-server'
            binary.write_bytes(b'compiled')
            with patch.object(storage, 'open_paths', return_value=[str(opened)]):
                with patch.object(storage.time, 'time', return_value=200000):
                    storage.maintain(root, apply=True, minimum_free=0)
            self.assertFalse(old.exists())
            self.assertTrue(recent.is_dir())
            self.assertTrue(opened.is_dir())
            self.assertEqual(binary.read_bytes(), b'compiled')

    def test_fast_target_drops_incremental_sessions_and_keeps_finished_artifacts(self):
        with tempfile.TemporaryDirectory() as directory:
            target = Path(directory).resolve()
            profile = target / 'release-fast'
            incremental = profile / 'incremental'
            poisoned = incremental / 'poisoned'
            poisoned.mkdir(parents=True)
            (poisoned / 'session').mkdir()
            linked = incremental / 'linked'
            linked.symlink_to(poisoned, target_is_directory=True)
            fingerprint = profile / '.fingerprint' / 'crate'
            fingerprint.mkdir(parents=True)
            (fingerprint / 'dep-info').write_bytes(b'fresh')
            binary = profile / 'query-server'
            binary.write_bytes(b'compiled')
            other = target / 'linked-profile'
            other.symlink_to(profile, target_is_directory=True)
            removed = storage.drop_target_incremental(target)
            self.assertEqual(removed, ['release-fast/incremental/linked', 'release-fast/incremental/poisoned'])
            self.assertFalse(poisoned.exists())
            self.assertFalse(linked.exists())
            self.assertFalse(incremental.exists())
            self.assertEqual((fingerprint / 'dep-info').read_bytes(), b'fresh')
            self.assertEqual(binary.read_bytes(), b'compiled')
            self.assertTrue(other.is_symlink())

    def test_compiler_wait_returns_as_soon_as_the_cancelled_compiler_exits(self):
        with tempfile.TemporaryDirectory() as directory:
            proc = Path(directory)
            live = proc / '42'
            live.mkdir()
            (live / 'comm').write_text('rustc\n')
            other = proc / '7'
            other.mkdir()
            (other / 'comm').write_text('python3\n')
            now = {'t': 0.0}

            def clock():
                now['t'] += 0.1
                return now['t']

            slept = []

            def sleep(seconds):
                slept.append(seconds)
                (live / 'comm').write_text('python3\n')

            self.assertEqual(storage.wait_for_compilers(5, proc=proc, sleep=sleep, clock=clock), [])
            self.assertEqual(slept, [0.5])
            self.assertEqual(storage.compiler_processes(proc), [])

    def test_compiler_wait_fails_instead_of_starting_a_second_compiler(self):
        with tempfile.TemporaryDirectory() as directory:
            proc = Path(directory)
            live = proc / '9'
            live.mkdir()
            (live / 'comm').write_text('cargo\n')
            now = {'t': 0.0}

            def clock():
                now['t'] += 1.0
                return now['t']

            with self.assertRaisesRegex(TimeoutError, 'still running after 2s'):
                storage.wait_for_compilers(2, proc=proc, sleep=lambda _seconds: None, clock=clock)

    def test_last_used_marker_preserves_a_recently_reused_old_generation(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for i in range(4):
                path = root / 'fast' / f'{i:016x}'
                path.mkdir(parents=True)
                os.utime(path, (i, i))
            (root / 'fast' / f'{0:016x}' / '.last-used').touch()
            selected = storage.candidates(root, now=time.time(), keep=1)
            self.assertNotIn(root / 'fast' / f'{0:016x}', selected)


class LauncherTests(unittest.TestCase):
    def test_explicit_permissions_receipt_and_changed_source_refusal(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / 'repo'
            root.mkdir()
            for args in [('init', '-q'), ('config', 'user.email', 'fixture@example.invalid'), ('config', 'user.name', 'Fixture')]:
                subprocess.run(['git', *args], cwd=root, check=True)
            (root / 'rust-toolchain.toml').write_text('[toolchain]\nchannel="1.97.1"\n')
            subprocess.run(['git', 'add', 'rust-toolchain.toml'], cwd=root, check=True)
            subprocess.run(['git', 'commit', '-qm', 'Fixture'], cwd=root, check=True)
            previous = os.umask(0o002)
            try:
                receipt = Path(directory) / 'receipt.json'
                command = [sys.executable, '-c', 'import os; assert os.umask(0) == 0o022']
                self.assertEqual(launch.execute(command, receipt, cwd=root, rust=False), 0)
                self.assertTrue(json.loads(receipt.read_text())['passed'])
                with self.assertRaisesRegex(ValueError, 'already exists'):
                    launch.execute(command, receipt, cwd=root, rust=False)
                command = [sys.executable, '-c', 'open("rust-toolchain.toml","a").write("# changed")']
                changed = Path(directory) / 'changed.json'
                self.assertNotEqual(launch.execute(command, changed, cwd=root, rust=False), 0)
                self.assertFalse(json.loads(changed.read_text())['passed'])
            finally:
                os.umask(previous)


class LauncherPrerequisiteTests(unittest.TestCase):
    """The launcher and doctor run protoc and Python imports before any workload."""

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.directory = Path(directory.name)
        self.root = self.directory / 'repo'
        self.root.mkdir()
        for args in [('init', '-q'), ('config', 'user.email', 'fixture@example.invalid'), ('config', 'user.name', 'Fixture')]:
            subprocess.run(['git', *args], cwd=self.root, check=True)
        (self.root / 'rust-toolchain.toml').write_text('[toolchain]\nchannel="1.97.1"\n')
        subprocess.run(['git', 'add', 'rust-toolchain.toml'], cwd=self.root, check=True)
        subprocess.run(['git', 'commit', '-qm', 'Fixture'], cwd=self.root, check=True)
        self.bin = self.directory / 'bin'
        self.bin.mkdir()
        for program in ('cargo', 'rustc', 'clang'):
            self.tool(program, 'true')
        self.broken = self.tool('protoc', "echo 'dyld: Library not loaded: libabsl_die_if_null.dylib' >&2\nexit 134")
        self.marker = self.directory / 'workload-ran'
        # An empty home keeps the developer's ~/.cargo/bin out of the launcher's PATH.
        environment = patch.dict('os.environ', {'HOME': str(self.directory / 'home'),
                                                'PATH': str(self.bin) + os.pathsep + os.environ['PATH']})
        environment.start()
        self.addCleanup(environment.stop)
        os.environ.pop('PROTOC', None)

    def tool(self, name, body, directory=None):
        path = (directory or self.bin) / name
        path.write_text('#!/bin/sh\n' + body + '\n')
        path.chmod(0o755)
        return path

    def workload(self, check='True'):
        return [sys.executable, '-c', f'import os; assert {check}; open({str(self.marker)!r}, "w")']

    def test_broken_protoc_on_path_is_rejected_by_name_before_the_checkout_and_workload(self):
        (self.root / 'untracked').write_text('dirty')
        receipt = self.directory / 'receipt.json'
        with self.assertRaisesRegex(ValueError, f'protoc at {re.escape(str(self.broken))}: exit 134: dyld: Library not loaded'):
            launch.execute(self.workload(), receipt, cwd=self.root)
        self.assertFalse(self.marker.exists())
        self.assertFalse(receipt.exists())

    def test_hanging_protoc_times_out_within_the_bound(self):
        self.tool('protoc', 'exec tail -f /dev/null')
        begin = time.monotonic()
        with patch('doctor.PROTOC_TIMEOUT', 1), self.assertRaisesRegex(ValueError, 'timed out after 1s'):
            launch.execute(self.workload(), self.directory / 'receipt.json', cwd=self.root)
        self.assertLess(time.monotonic() - begin, 5)
        self.assertFalse(self.marker.exists())

    def test_working_protoc_override_beats_a_broken_one_on_path_and_is_recorded(self):
        good = self.tool('protoc', 'echo libprotoc 29.3', self.directory)
        os.environ['PROTOC'] = str(good)
        receipt = self.directory / 'receipt.json'
        check = f'os.environ["PROTOC"] == {str(good)!r}'
        self.assertEqual(launch.execute(self.workload(check), receipt, cwd=self.root), 0)
        result = json.loads(receipt.read_text())
        self.assertTrue(result['passed'])
        self.assertEqual((result['protoc_path'], result['protoc_version']), (str(good), 'libprotoc 29.3'))

    def test_doctor_reports_the_protoc_the_launcher_rejects(self):
        with patch('doctor.probe', return_value=True):
            row = next(row for row in doctor.inspect() if row['check'] == 'protoc')
        self.assertFalse(row['ok'])
        self.assertIn(f'set PROTOC=<working protoc> or repair {self.broken} (exit 134: dyld', row['remedy'])
        with self.assertRaisesRegex(ValueError, f'protoc at {re.escape(str(self.broken))}:'):
            launch.execute(self.workload(), self.directory / 'receipt.json', cwd=self.root)

    def test_missing_python_module_is_named_before_the_workload(self):
        with patch('doctor.PYTHON_MODULES', ('json', 'wallet_pir_absent_module')), \
                self.assertRaisesRegex(ValueError, r'cannot import wallet_pir_absent_module \(ModuleNotFoundError') as raised:
            launch.execute(self.workload(), self.directory / 'receipt.json', cwd=self.root, rust=False)
        self.assertNotIn('json', str(raised.exception))
        self.assertFalse(self.marker.exists())



class UnifiedCampaignTests(unittest.TestCase):
    def setUp(self):
        import importlib.util
        path = ROOT / 'tools/transparent/scripts/unified-http-sync-campaign.py'
        spec = importlib.util.spec_from_file_location('unified_campaign', path)
        self.campaign = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(self.campaign)

    def test_zero_test_success_is_rejected_and_the_normal_case_runs(self):
        campaign = self.campaign
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            binary = root / 'fixture-tests'
            binary.write_text('#!' + sys.executable + '\nimport sys\n'
                              'print("test result: ok. " + ("0" if "--ignored" in sys.argv else "1") + " passed; 0 failed; 0 ignored;")\n')
            binary.chmod(0o700)
            _, case, ignored = campaign.CASES['unified']
            self.assertFalse(ignored)
            signal_group = campaign.signal_case_group
            def signal_owned_group(process, number):
                self.assertIsNotNone(os.waitid(os.P_PID, process.pid, os.WEXITED | os.WNOHANG | os.WNOWAIT))
                signal_group(process, number)
            with patch.object(campaign, 'signal_case_group', side_effect=signal_owned_group) as cleanup, \
                 patch.object(campaign.os, 'killpg', side_effect=PermissionError('empty group')):
                self.assertEqual(campaign.run_case(binary, case, ignored, root, os.environ.copy(), 10), 0)
                self.assertEqual(campaign.run_case(binary, case, True, root, os.environ.copy(), 10), 1)
                self.assertGreater(cleanup.call_count, 0)

    def test_timed_out_case_still_terminates_its_running_group(self):
        campaign = self.campaign
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            binary = root / 'fixture-tests'
            binary.write_text('#!' + sys.executable + '\nimport time\ntime.sleep(30)\n')
            binary.chmod(0o700)
            with patch.object(campaign.os, 'killpg', wraps=os.killpg) as terminate:
                with self.assertRaises(subprocess.TimeoutExpired):
                    campaign.run_case(binary, 'slow_case', False, root, os.environ.copy(), 0.2)
                self.assertEqual(terminate.call_args_list[0].args[1], campaign.signal.SIGTERM)

    def test_abrupt_case_exit_cleans_a_descendant_ignoring_term(self):
        import signal
        campaign = self.campaign
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            child_record = root / 'child.json'
            child_code = ("import json,os,signal,time; from pathlib import Path; "
                          "signal.signal(signal.SIGTERM,signal.SIG_IGN); "
                          f"Path({str(child_record)!r}).write_text(json.dumps(dict(pid=os.getpid(),group=os.getpgrp()))); "
                          "time.sleep(30)")
            binary = root / 'fixture-tests'
            binary.write_text('#!' + sys.executable + '\nimport os,subprocess,sys,time\n'
                              f'subprocess.Popen([sys.executable,"-c",{child_code!r}])\n'
                              f'while not os.path.exists({str(child_record)!r}): time.sleep(.01)\n'
                              'os._exit(7)\n')
            binary.chmod(0o700)
            def live(pid):
                report = subprocess.run(['ps', '-o', 'stat=', '-p', str(pid)],
                                        capture_output=True, text=True, timeout=2)
                state = report.stdout.strip()
                return bool(state) and not state.startswith('Z')
            try:
                self.assertEqual(campaign.run_case(binary, 'abrupt', False, root, os.environ.copy(), 5), 7)
                child = json.loads(child_record.read_text())
                deadline = time.monotonic() + 2
                while live(child['pid']) and time.monotonic() < deadline:
                    time.sleep(.02)
                self.assertFalse(live(child['pid']), 'an abnormal case must leave no live descendant')
            finally:
                if child_record.exists():
                    child = json.loads(child_record.read_text())
                    if live(child['pid']) and os.getpgid(child['pid']) == child['group']:
                        os.kill(child['pid'], signal.SIGKILL)

    def test_permission_refusal_is_only_ignored_when_the_group_is_empty(self):
        from types import SimpleNamespace
        campaign = self.campaign
        for still_live in [False, True]:
            with self.subTest(still_live=still_live), \
                 patch.object(campaign.subprocess, 'check_output',
                              side_effect=['99 123 S\n', '99 123 S\n' if still_live else '99 123 Z\n']), \
                 patch.object(campaign.os, 'killpg', side_effect=PermissionError('refused')) as send:
                if still_live:
                    with self.assertRaises(PermissionError):
                        campaign.signal_case_group(SimpleNamespace(pid=123), campaign.signal.SIGTERM)
                else:
                    campaign.signal_case_group(SimpleNamespace(pid=123), campaign.signal.SIGTERM)
                self.assertEqual(send.call_count, 1)

    def test_later_case_exception_cannot_record_an_earlier_success(self):
        campaign = self.campaign
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            binaries = dict.fromkeys(['pir-publisher', 'pir-query-server', campaign.TEST,
                                     'transparent_provider_installation', 'campaign-client'], root / 'binary')
            with patch.object(sys, 'argv', ['campaign', '--output', str(root)]), \
                 patch.object(campaign, 'build', return_value=binaries), \
                 patch.object(campaign, 'digest', return_value='f' * 64), \
                 patch.object(campaign.platform, 'platform', return_value='fixture'), \
                 patch.object(campaign.platform, 'machine', return_value='fixture'), \
                 patch.object(campaign.subprocess, 'check_output', side_effect=[SHA, b'']), \
                 patch.object(campaign.subprocess, 'run'), \
                 patch.object(campaign, 'run_case', side_effect=[0, PermissionError('expired group')]):
                with self.assertRaises(PermissionError):
                    campaign.main()
            results = list(root.glob('*/result.json'))
            self.assertEqual(len(results), 1)
            self.assertNotEqual(json.loads(results[0].read_text())['exit_code'], 0)


if __name__ == '__main__':
    unittest.main()
