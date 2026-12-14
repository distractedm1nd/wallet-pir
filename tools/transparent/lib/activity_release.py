"""Read-only release checks for the historical v11 input and candidate tools."""
import hashlib
import json
from pathlib import Path
import re
import tomllib

ROOT = Path('/srv/transparent-activity')
RELEASE_SHA = '12ce12918446eaa56e2d766ec2f43d82c531abb9'
RELEASE = ROOT/'build/evidence'/('release-'+RELEASE_SHA)
JOURNAL = ROOT/'full-v3/journal'
OUTPUT = ROOT/'full-v11/publications/initial'
EVIDENCE = ROOT/'full-v11/preparation'
GEOMETRIES = {'recent_geometry':'recent-4k-8k', 'archive_geometry':'archive-wide',
              'directory_choice':'all', 'range_profile':'zcash-transparent-range-v2'}


def require(ok, message):
    if not ok:
        raise ValueError(message)


def checksum(path):
    with Path(path).open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def verify_release(expected):
    require(re.fullmatch('[0-9a-f]{64}', expected or '') is not None, 'invalid release receipt checksum')
    require(checksum(RELEASE/'result.json') == expected, 'release receipt identity changed')
    result = json.loads((RELEASE/'result.json').read_text())
    require(result['status'] == 'passed' and result['source_sha'] == RELEASE_SHA
            and result['profile'] == 'release', 'publication requires the frozen successful fat-LTO release')
    source = ROOT/'build/sources'/RELEASE_SHA
    require(result['source'] == str(source) and result['cargo_lock_sha256'] == checksum(source/'Cargo.lock'),
            'release source/dependency identity changed')
    profile = tomllib.loads((source/'Cargo.toml').read_text())['profile']['release']
    require(profile.get('lto') == 'fat' and profile.get('codegen-units') == 1, 'release profile changed')
    require(result['compiler'].startswith('rustc 1.97.1 ') and len(result['binaries']) == 18,
            'unexpected compiler or incomplete retained release')
    for name, entry in result['binaries'].items():
        path = RELEASE/'artifacts'/name
        require(not path.is_symlink() and path.is_file() and entry['retained_path'] == str(path)
                and checksum(path) == entry['sha256'], 'retained executable identity changed')
    return result
