"""Check the row exporter against the actual canary pin validator."""
import hashlib
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

TOOLS = Path(__file__).resolve().parents[2]
EXPORT = TOOLS / 'transparent/scripts/activity-query-fixture.py'
PINS = TOOLS / 'enhance/scripts/transparent-canary-pins.py'


class QueryFixtureTests(unittest.TestCase):
    def setUp(self):
        root = tempfile.TemporaryDirectory()
        self.addCleanup(root.cleanup)
        self.root = Path(root.name)
        self.out = self.root / 'fixture.json'
        self.map = self.root / 'shards.json'
        self.shards = []

    def shard(self, height, geometry='decoupled-2k-8k', sealed=True, page_sealed=True):
        root = self.root / str(height)
        root.mkdir()
        segments = []
        # The only occupied row is in segment 1 and falls between regular samples.
        for index, data in enumerate((bytes(128), bytes(3) + b'x' + bytes(124))):
            for name in ('directory', 'pages-0'):
                (root / f'{name}.{index}.bin').write_bytes(data)
            segments.append(dict(rows=64, row_bytes=2, sha256=hashlib.sha256(data).hexdigest()))
        manifest = dict(schema='transparent-shard-v13', directory_segments=segments,
                        page_children=[dict(index=0, sealed=page_sealed, page_segments=segments)])
        (root / 'manifest.json').write_text(json.dumps(manifest))
        self.shards.append(dict(shard_id=height, geometry=geometry, manifest_digest=root.name,
                                sealed=sealed, end_height=height, terminal_block_hash='a' * 64))
        self.map.write_text(json.dumps(dict(shards=self.shards)))
        return root

    def export(self, *flags, error=None):
        result = subprocess.run([sys.executable, EXPORT, '--shard-dir', self.root,
                                 '--out', self.out, *flags], text=True, capture_output=True)
        if error:
            self.assertNotEqual(result.returncode, 0)
            self.assertIn(error, result.stderr)
            self.assertFalse(self.out.exists())
        else:
            self.assertEqual(result.returncode, 0, result.stderr)
            return json.loads(self.out.read_bytes())['tables']

    def test_full_export_finds_occupied_rows_in_later_segments(self):
        self.shard(1)
        self.shard(2)
        tables = self.export()
        self.assertEqual(len(tables), 4)
        for table in tables:
            occupied = [sample for sample in table['samples'] if sample['nonempty']]
            self.assertEqual(occupied, [dict(row=1, nonempty=True, sha256=[
                hashlib.sha256(data).hexdigest() for data in (bytes(2), b'\x00x')])])

    def test_representative_pins_only_sealed_groups(self):
        self.shard(1, geometry='decoupled-32k-32k')
        self.shard(2)
        self.shard(3, page_sealed=False)
        self.shard(4, sealed=False)
        tables = self.export('--representative')
        self.assertEqual(len(tables), 4)
        self.assertLess(self.out.stat().st_size, 2 * 1024 * 1024)
        self.assertEqual({(t['shard_id'], t['table']) for t in tables},
                         {(1, 'directory'), (1, 'pages-0'), (2, 'pages-0'), (3, 'directory')})
        pins = json.loads(subprocess.check_output([sys.executable, PINS, '--fixture', self.out,
                                                  '--shard-map', self.map]))
        self.assertEqual(pins['anchor_height'], 3)

    def test_representative_requires_every_group(self):
        self.shard(1, geometry='decoupled-32k-32k', page_sealed=False)
        self.shard(2)
        self.export('--representative', error='missing sealed tables')
        self.export('--representative', '--include-provisional', error='not allowed')

    def test_verify_every_byte_before_writing(self):
        root = self.shard(1)
        path = root / 'pages-0.1.bin'
        path.write_bytes(path.read_bytes()[:-1])
        self.export(error='wrong length')
        path.write_bytes(bytes(128))
        self.export(error='SHA-256 differs')


if __name__ == '__main__':
    unittest.main()
