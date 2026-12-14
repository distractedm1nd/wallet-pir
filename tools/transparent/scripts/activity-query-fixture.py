#!/usr/bin/env python3
"""Export exact row hashes from a verified, immutable candidate publication."""
import argparse
import datetime
import hashlib
import json
import sys
from pathlib import Path

SCHEMA = 'transparent-shard-v13'


GROUPS = {(geometry, kind) for geometry in ('decoupled-2k-8k', 'decoupled-32k-32k')
          for kind in ('directory', 'pages')}
MAX_FIXTURE_BYTES = 2 * 1024 * 1024


def verify_segment(path, segment):
    """Hash the whole file and locate its first occupied row in one pass."""
    digest = hashlib.sha256()
    offset = 0
    occupied = None
    with path.open('rb') as stream:
        while chunk := stream.read(1024 * 1024):
            digest.update(chunk)
            if occupied is None and (suffix := chunk.lstrip(b'\x00')):
                occupied = (offset + len(chunk) - len(suffix)) // segment['row_bytes']
            offset += len(chunk)
    if offset != segment['rows'] * segment['row_bytes']:
        raise ValueError(f'{path} has the wrong length')
    if digest.hexdigest() != segment['sha256']:
        raise ValueError(f'{path} SHA-256 differs from the manifest')
    return occupied


def sample_table(root, entry, name, segments):
    rows, width = segments[0]['rows'], segments[0]['row_bytes']
    if rows <= 0 or width <= 0 or not all(s['rows'] == rows and s['row_bytes'] == width for s in segments):
        raise ValueError('inconsistent table geometry')
    paths = [root / f'{name}.{i}.bin' for i in range(len(segments))]
    occupied = [verify_segment(path, segment) for path, segment in zip(paths, segments)]
    first = min((index for index in occupied if index is not None), default=None)
    if first is None:
        return None
    indices = {i * (rows - 1) // 31 for i in range(32)}
    indices.add(first)
    samples = [dict(row=index, sha256=[], nonempty=False) for index in sorted(indices)]
    for path in paths:
        with path.open('rb') as stream:
            for sample in samples:
                stream.seek(sample['row'] * width)
                value = stream.read(width)
                if len(value) != width:
                    raise ValueError(f'{path} changed during sampling')
                sample['sha256'].append(hashlib.sha256(value).hexdigest())
                sample['nonempty'] |= any(value)
    if not any(sample['nonempty'] for sample in samples):
        raise ValueError('occupied row changed during sampling')
    return dict(shard_id=entry['shard_id'], revision=entry['manifest_digest'],
                geometry=entry['geometry'], table=name, rows=rows, row_bytes=width,
                segments=len(segments), samples=samples, sealed=entry['sealed'],
                source_table_sha256=[s['sha256'] for s in segments])


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--shard-dir', type=Path, required=True)
    parser.add_argument('--out', type=Path, required=True, help='Immutable output file, or - for stdout')
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--representative', action='store_true',
                      help='Select one sealed table per canary traffic group under 2 MiB')
    mode.add_argument('--include-provisional', action='store_true',
                      help='Only for a frozen disposable candidate, never moving-tail load')
    args = parser.parse_args()
    raw = (args.shard_dir / 'shards.json').read_bytes()
    tables = []
    entries = json.loads(raw)['shards']
    needed = GROUPS.copy()
    if args.representative:
        entries.sort(key=lambda entry: entry['end_height'], reverse=True)
    for entry in entries:
        if args.representative and not needed:
            break
        if not entry['sealed'] and not args.include_provisional:
            continue
        root = args.shard_dir / entry['manifest_digest']
        manifest = json.loads((root / 'manifest.json').read_bytes())
        if manifest['schema'] != SCHEMA:
            raise ValueError('candidate fixture requires ' + SCHEMA)
        # A directory shard's own table, then each page shard's `pages-<j>`;
        # an empty page shard has no table, and an open one is still growing.
        named = [('directory', manifest['directory_segments'])] + [
            (f"pages-{child['index']}", child['page_segments']) for child in manifest['page_children']
            if child['page_segments'] and (child['sealed'] or args.include_provisional)]
        for name, segments in named:
            group = (entry['geometry'], name.split('-')[0])
            if args.representative and group not in needed:
                continue
            table = sample_table(root, entry, name, segments)
            if table is None:
                if args.representative:
                    continue
                raise ValueError('fixture has no occupied sample')
            tables.append(table)
            needed.discard(group)
    if args.representative and needed:
        raise ValueError(f'missing sealed tables for {sorted(needed)}')
    result = dict(schema=SCHEMA, source=str(args.shard_dir),
                  created_utc=datetime.datetime.now(datetime.timezone.utc).isoformat(),
                  source_map_sha256=hashlib.sha256(raw).hexdigest(), tables=tables,
                  oracle='Exact row hashes from independently verified published plaintext; extraction correctness is a separate chain oracle gate',
                  provisional_frozen=args.include_provisional)
    encoded = (json.dumps(result, separators=(',', ':'))+'\n').encode()
    if args.representative and len(encoded) >= MAX_FIXTURE_BYTES:
        raise ValueError('representative fixture must be smaller than 2 MiB')
    if args.out == Path('-'):
        sys.stdout.buffer.write(encoded)
        sys.stdout.buffer.flush()
    else:
        with args.out.open('xb') as file:
            file.write(encoded)
    print(json.dumps(dict(tables=len(tables), sha256=hashlib.sha256(encoded).hexdigest())),
          file=sys.stderr if args.out == Path('-') else sys.stdout)


if __name__ == '__main__':
    main()
