#!/usr/bin/env python3
"""Dependency boundary between wallet-pir and the Zakura chain and wallet libraries.

wallet-libraries owns the canonical PIR primitive and protocol packages
(`CANONICAL`); wallet-pir owns serving, stores and operations. Dependencies run
one way: wallet-pir may consume wallet-libraries; wallet-libraries never consumes
wallet-pir packages. The receiver framing packages use only the library-owned
wire codec, with cryptography disabled.

No manifest may declare a direct dependency of any kind on a Zakura Common or
node package except the chain reader, the ratcheted allowlist, and the address
fixture dev-dependency of the unpublished end-to-end test consumer. Pure PIR
packages may use only the canonical PIR packages and the explicit receiver codec adapter from
wallet-libraries. Their normal/build graphs
must contain no Common or node packages. Cargo unifies features in whole-workspace
metadata, where the indexer enables receiver cryptography and client fixtures
enable test cryptography: fresh standalone consumers independently enforce
production graphs without those unified features.

Serving libraries (`SERVING`) serve prepared publications. No dependency of any
kind, including target-specific ones, may reach a chain reader, an ingestion or
application package (`INGESTION` or `APPLICATIONS`), or another product's
package, or a tool under `tools/`. Product packages live under `src/<product>/`,
shared libraries under `src/shared/`, and the publisher and query-server hosts at
`src/pir-publisher` and `src/pir-query-server`. Their workspace graphs (including
their own dev-dependencies) and standalone graphs are resolved and checked too.
Status serving additionally owns its HTTP runtime and may use the neutral
`pir-pipeline` lifecycle utility; publisher and chain dependencies remain forbidden.
The query-server host (`QUERY_HOST`) serves Transparent from its own `transparent`
module; it is held to the pure-package rules and, through local manifests of any
dependency kind, never reaches a publisher, the chain reader or a tool.

Product publisher and query cores (`RUNTIME_FREE`) leave the Tokio runtime and
HTTP transport (`TRANSPORT`) to the publisher and query-server hosts. They declare
no transport edge of any kind, and their standalone production graphs with every
feature they define enabled resolve none. Shared foundations the cores use
(`HOST_FEATURES`) may offer host adapters only as optional features; their
default standalone graphs resolve none. `RUNTIME_PENDING` lists the cores that
still own transport while that refactor moves it into the hosts; an entry that is
no longer needed fails the resolved check.

The chain reader (`CHAIN_READER`, src/shared/pir-chain) is the one package that
reads node data. It alone may declare the direct Common and node edges listed in
`CHAIN_READER_EDGES`, each with its reason, and its node edges share one exact Git
revision; tools/ci/chain_graph.py checks its fresh consumer graphs.

Common and node packages are named exactly: wallet-libraries packages and the
chain reader are intentionally `zakura-*` packages too, and low-level PIR
cryptography (ipir-sp, reinspiring, spiral, hashes, randomness) is wallet-pir's own.
"""
from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import tempfile
import sys
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
ALLOWLIST = ROOT / 'tools/ci/boundary-allowlist.json'

# Zakura Common: the forks zakura-core/libraries publishes, and the crates.io
# originals they replace, which would be the same code under another identity.
COMMON = {
    'zakura-address', 'zakura-bellman', 'zakura-bls12-381', 'zakura-equihash',
    'zakura-halo2-gadgets', 'zakura-halo2-legacy-pdqsort', 'zakura-halo2-poseidon',
    'zakura-halo2-proofs', 'zakura-jubjub', 'zakura-keys', 'zakura-note-encryption',
    'zakura-orchard', 'zakura-orchard-legacy', 'zakura-pairing', 'zakura-pasta-curves',
    'zakura-primitives', 'zakura-proofs', 'zakura-protocol', 'zakura-reddsa',
    'zakura-reddsa-frost', 'zakura-redjubjub',
    'zakura-sapling-crypto', 'zakura-sinsemilla', 'zakura-transparent', 'zakura-zip321', 'zakura-zcash-script',
    'bellman', 'bls12_381', 'equihash', 'halo2_gadgets', 'halo2_legacy_pdqsort',
    'halo2_poseidon', 'halo2_proofs', 'jubjub', 'orchard', 'pairing', 'pasta_curves',
    'reddsa', 'redjubjub', 'sapling-crypto', 'sinsemilla', 'zcash_address', 'zcash_keys',
    'zcash_note_encryption', 'zcash_primitives', 'zcash_proofs', 'zcash_protocol',
    'zcash_transparent', 'zip321',
}
# The Zakura node's crates, from zakura-core/zakura.
NODE = {
    'zakura-chain', 'zakura-consensus', 'zakura-header-chain', 'zakura-mmr-tree',
    'zakura-network', 'zakura-node-services', 'zakura-rpc', 'zakura-script',
    'zakura-state', 'zakura-test', 'zakura-jsonl-trace', 'zakura-rt',
}
WALLET_LIBRARIES = 'github.com/zakura-core/wallet-libraries'
WALLET_URL = f'https://{WALLET_LIBRARIES}.git'
NODE_URL = 'https://github.com/zakura-core/zakura.git'
COMMON_URL = 'https://github.com/zakura-core/common.git'
# The chain reader and the only direct Common and node edges it may declare.
CHAIN_READER = 'zakura-server-chain'
CHAIN_READER_MANIFEST = 'src/shared/pir-chain/Cargo.toml'
WALLET_TEST_MANIFEST = 'tools/pir-e2e-tests/Cargo.toml'
CHAIN_READER_EDGES = {
    'zakura-protocol': 'Common network parameters and consensus branch identities',
    'zakura-orchard': 'Ironwood tree root validation, enabled only by the receiver feature',
    'zakura-chain': 'node encoders for synthetic fixtures, the RocksDB block conversion and '
                    'the independent decoder oracle in tests',
    'zakura-state': "the opt-in RocksDB reader of the node's finalized state; its format "
                    "must match the running node's",
    'zakura-test': 'historical node block vectors for decoder comparison tests',
}
# Protocol framing packages that must not acquire chain or wallet behaviour.
PURE = {
    'receiver-pir-server',
    'pir-observability', 'pir-control', 'pir-runtime',
    'transparent-shared', 'pir-query-server',
    'enhance-shared', 'status-shared', 'pir-serving',
    'pir-publication',
}
# Serving libraries and the chain reading, ingestion and application packages
# they must never reach. Each product's applications compose its serving library;
# the shared raw PIR runtime they call is held to the same rule.
SERVING = {'enhance-shared', 'status-shared', 'transparent-shared',
           'pir-runtime', 'pir-serving', 'pir-cuda'}
INGESTION = {
    'pir-publisher', 'pir-pipeline', 'pir-node-rpc', 'zakura-server-chain', 'enhance-publisher',
    'receiver-indexer',
    'transparent-publisher', 'status-publisher',
    # Optional publisher diagnostics make the tools package node-capable.
    'transparent-tools',
}
PRODUCTS = ('src/enhance/', 'src/status/', 'src/transparent/', 'src/receiver/')
SHARED = 'src/shared/'
# Development and operations tools consume product libraries, never the reverse.
TOOLS = 'tools/'
# Application packages: services, operational dashboards and development tools.
# Serving libraries compose into them, never the reverse.
APPLICATIONS = {
    'pir-publisher', 'enhance-publisher', 'status-publisher', 'pir-query-server', 'pir-apm', 'enhance-pir-load-test', 'pir-monitor',
    'enhance-pir-client', 'native-certificate', 'transparent-publisher',
    'transparent-tools', 'receiver-indexer', 'receiver-pir-server',
}
# The query-server host composes every product's serving code (its `transparent`
# module serves Transparent directly). Through no dependency of any kind may it
# reach a publisher, the chain reader or a tool under `tools/`.
QUERY_HOST = 'pir-query-server'
QUERY_HOST_FORBIDDEN = {
    'pir-publisher', 'enhance-publisher', 'status-publisher', 'transparent-publisher',
    'receiver-indexer', 'zakura-server-chain', 'transparent-tools',
}
# Shared packages consumed by a subset of products. A serving library of any other
# product reaching one still crosses a product boundary.
SHARED_SCOPES = {
    'src/shared/pir-serving/': ('src/enhance/', 'src/status/'),
}

# Lifecycle code has no product, chain, wallet or PIR-engine dependency.
# The direct surface is deliberately smaller than tokio's feature-unified utility
# graph. Every kind of edge counts, including optional and target-specific edges.
# Synchronization transport is HTTPS transfer and discovery, never a product or PIR
# engine; polling and publication sequencing belong to the query-server host.
SYNC_MANAGER = 'pir-sync-manager'
SYNC_DIRECT = {'bytes', 'pir-pipeline', 'reqwest', 'serde', 'serde_json',
               'sha2', 'tokio',
               'tempfile', 'rustls', 'tokio-rustls'}
PIPELINE = 'pir-pipeline'
PIPELINE_DIRECT = {'tokio', 'tracing'}
# Node JSON-RPC transport: authentication, framing, bounds and deadlines only.
NODE_RPC = 'pir-node-rpc'
NODE_RPC_DIRECT = {'reqwest', 'serde', 'serde_json', 'thiserror', 'tokio'}
# Reusable engines and the transport stay free of the publisher host, chain
# decoding, node state, product cryptography and node databases, in their normal,
# build and dev graphs. The root publisher's RPC-only selection is held to the
# same rule for its normal/build graph.
ENGINE_GRAPHS = {PIPELINE: None, NODE_RPC: None, 'pir-publisher': ['chain']}
ENGINE_FORBIDDEN = NODE | COMMON | {
    'pir-publisher', 'zakura-server-chain', 'zakura-transaction-wire', 'zakura-receiver-crypto',
    'rocksdb', 'librocksdb-sys', 'ipir-sp', 'reinspiring',
    'enhance-publisher', 'status-publisher', 'transparent-publisher', 'receiver-indexer',
}
# The internal publisher-query publication contract: content-addressed objects,
# pointer succession, durable floors and object caches. It performs no network
# I/O and has no runtime, product, chain or PIR-engine dependency.
PUBLICATION = 'pir-publication'
PUBLICATION_PATH = 'src/shared/pir-publication/'
PUBLICATION_DIRECT = {'hex', 'pir-control', 'rand', 'serde', 'serde_json', 'sha2', 'tempfile'}
# The independently published Publisher-Query Server contract. It stays free of
# HTTP frameworks, runtimes, products and workspace packages so it can build from
# its packaged sources alone; the sync manager is its one local consumer here.
DISCOVERY = 'pir-service-discovery'
DISCOVERY_PATH = 'src/shared/pir-service-discovery/'
DISCOVERY_DIRECT = {'semver', 'serde', 'serde_json'}
# These chain-free serving foundations also must not import the lifecycle.
# The query-server host, whose `transparent` module serves Transparent, uses the
# lifecycle for its HTTPS manager.
PIPELINE_FOUNDATIONS = {'receiver-pir-server', 'pir-control', 'pir-observability'}
PIPELINE_UTILITIES = {
    'tokio', 'tokio-macros', 'pin-project-lite', 'proc-macro2', 'quote', 'syn',
    'unicode-ident', 'bytes', 'libc', 'mio', 'parking_lot', 'parking_lot_core',
    'lock_api', 'scopeguard', 'smallvec', 'signal-hook-registry', 'socket2',
    'cfg-if', 'errno', 'wasi', 'windows-sys', 'windows-link', 'windows-targets',
    'windows_aarch64_gnullvm', 'windows_aarch64_msvc', 'windows_i686_gnu',
    'windows_i686_gnullvm', 'windows_i686_msvc', 'windows_x86_64_gnu',
    'windows_x86_64_gnullvm', 'windows_x86_64_msvc', 'redox_syscall', 'bitflags',
    'hermit-abi', 'log', 'once_cell', 'tracing', 'tracing-attributes',
    'tracing-core', 'valuable',
}

# Runtime and HTTP transport packages the hosts own.
TRANSPORT = {'tokio', 'tokio-stream', 'tokio-util', 'axum', 'axum-core', 'hyper', 'hyper-util',
             'reqwest', 'tower', 'tower-http', 'h2'}
# Shared foundations and the host-only features that alone may reach TRANSPORT.
HOST_FEATURES = {'pir-observability': {'http'}, 'pir-control': {'admission'}}
RUNTIME_FREE = {
    'pir-publication', 'pir-runtime', 'pir-serving', 'pir-cuda', 'receiver-store', 'status-shared',
    'enhance-shared', 'enhance-publisher', 'status-publisher',
    'transparent-publisher', 'transparent-shared',
    'receiver-indexer', 'receiver-pir-server',
}
# Temporary exceptions; remove each as its product's transport moves to the hosts.
RUNTIME_PENDING = {
    'enhance-shared', 'enhance-publisher', 'status-publisher',
    'transparent-publisher', 'transparent-shared',
    'receiver-indexer', 'receiver-pir-server',
}

RECEIVER = {'receiver-pir-server'}
# Receiver recovery: the protocol package with its `receiver-crypto` feature. The
# publisher's feature of that name adds witness path construction over it.
CODEC = 'zakura-pir-protocol'
CODEC_FEATURE = 'receiver-crypto'
CODEC_PACKAGES = {CODEC, 'zakura-pir-publisher'}
# The canonical PIR primitive and protocol packages wallet-libraries owns. A pure
# package may consume them; their own graphs are checked like the package's.
CANONICAL = {
    'zakura-filters', 'zakura-pir-protocol', 'zakura-pir-client',
    'zakura-pir-publisher', 'zakura-pir-query-server', 'zakura-pir-server-core',
}
# Every package wallet-libraries publishes. Released ones resolve from crates.io,
# so they are recognized by name as well as by their Git source.
WALLET_LIBRARY_PACKAGES = CANONICAL | {
    'zakura-client-backend', 'zakura-client-sqlite', 'zakura-near-intents',
    'zakura-one-time-ivk', 'zakura-pczt', 'zakura-pir-config', 'zakura-service-config',
    'zakura-transaction-wire', 'zakura-wallet-lib', 'zakura-pq-keys',
}


def wallet_library(name, source):
    """Whether `name` from `source` (a Git URL, a registry source or empty) is a
    wallet-libraries package, from its repository or released under its name."""
    return WALLET_LIBRARIES in (source or '') or name in WALLET_LIBRARY_PACKAGES
# Retained evidence outside the active product. It is still checked for direct
# Common and node edges; only the pure-package rules skip it.
EXCLUDED = ('evidence/', 'target/')


def serving_ingestion_problem(owner, name, target):
    """Whether a serving library edge reaches ingestion. Status roles, and their
    use of the shared lifecycle utility, are owned by `pir-query-server`."""
    return name in INGESTION


def serving_target_problem(owner, target, name=None):
    """Why a serving library at repository path `owner` may not reach the package
    `name` at repository path `target`, or None. Paths are directories relative to
    the root."""
    product = next((p for p in PRODUCTS if owner.startswith(p)), None)
    if name in APPLICATIONS:
        return 'application package'
    if target.startswith(TOOLS):
        return 'tool package'
    if not target.startswith(SHARED) and (product is None or not target.startswith(product)):
        return "another product's package"
    scope = next((s for folder, s in SHARED_SCOPES.items() if target.startswith(folder)), None)
    if scope is not None and not owner.startswith(scope):
        return "another product's package"
    return None


def relative_directory(path, root):
    """`path` relative to `root` as a POSIX directory with a trailing slash, or None
    outside the repository."""
    try:
        return Path(os.path.normpath(path)).relative_to(root).as_posix().rstrip('/') + '/'
    except ValueError:
        return None


def shared_dependencies(path, root):
    """The [workspace.dependencies] of the nearest workspace enclosing `path`."""
    for directory in path.parents:
        manifest = directory / 'Cargo.toml'
        if manifest.exists():
            workspace = tomllib.loads(manifest.read_text()).get('workspace')
            if workspace is not None:
                return workspace.get('dependencies', {})
        if directory == root:
            break
    return {}


def manifests(root=ROOT):
    """Every package manifest, with its direct dependencies of every kind and whether
    it lies in a preserved (EXCLUDED) tree."""
    packages = []
    paths = []
    for directory, children, files in os.walk(root):
        directory = Path(directory)
        # A nested checkout is another source snapshot. Preserved evidence in
        # this checkout still receives the direct dependency checks.
        if directory != root and '.git' in (*children, *files):
            children[:] = []
            continue
        children[:] = sorted(child for child in children if child not in {'.git', 'target'}
                             and not (directory == root and child == '.local-pir'))
        if 'Cargo.toml' in files:
            paths.append(directory / 'Cargo.toml')
    for path in sorted(paths):
        relative = path.relative_to(root).as_posix()
        if relative.startswith('target/') or '/target/' in relative:
            continue
        data = tomllib.loads(path.read_text())
        if 'package' not in data:
            continue
        shared = shared_dependencies(path, root)
        dependencies = []
        tables = [('', data)] + [(f'target.{t}.', v) for t, v in data.get('target', {}).items()]
        for prefix, table in tables:
            for kind in ('dependencies', 'dev-dependencies', 'build-dependencies'):
                for key, value in table.get(kind, {}).items():
                    if isinstance(value, dict) and value.get('workspace'):
                        value = shared.get(key, {})
                    value = value if isinstance(value, dict) else {'version': value}
                    local = value.get('path')
                    if local is not None:
                        local = relative_directory(path.parent / local, root)
                    dependencies.append({'name': value.get('package', key),
                                         'kind': prefix + kind, 'git': value.get('git', ''),
                                         'rev': value.get('rev', ''),
                                         'path': local,
                                         'optional': value.get('optional', False),
                                         'default-features': value.get('default-features', True),
                                         'features': value.get('features', [])})
        packages.append({'name': data['package']['name'], 'manifest': relative,
                         'dependencies': dependencies,
                         'features': sorted(data.get('features', {})),
                         'autobins': data['package'].get('autobins', True),
                         'publish': data['package'].get('publish', True),
                         'bins': [target.get('name') for target in data.get('bin', [])],
                         'preserved': relative.startswith(EXCLUDED)})
    return packages


# Serving libraries; `pir-query-server` is their only executable entrypoint.
SERVING_LIBRARIES = ('receiver-pir-server',
                     'enhance-publisher', 'status-publisher', 'transparent-publisher')


def serving_binary_violations(packages):
    """Serving crates that could build an executable: each must set
    `autobins = false` and declare no `[[bin]]` target."""
    problems = []
    for package in packages:
        if package['name'] not in SERVING_LIBRARIES or package['preserved']:
            continue
        if package.get('autobins', True) is not False:
            problems.append(f"{package['name']}: serving library must set autobins = false")
        for name in package.get('bins', []):
            problems.append(f"{package['name']}: serving library declares binary {name}; "
                            'run it through pir-query-server or pir-publisher')
    return problems


def query_host_violations(packages):
    """Publishers, chain readers and tools the query-server host reaches through
    local manifests, following dependencies of every kind (including dev and
    target-specific edges) of each local package it reaches."""
    local = {package['name']: package for package in packages if not package['preserved']}
    if QUERY_HOST not in local:
        return []
    problems, seen, pending = [], set(), [QUERY_HOST]
    while pending:
        current = pending.pop()
        if current in seen:
            continue
        seen.add(current)
        for dependency in local[current]['dependencies']:
            name, path = dependency['name'], dependency.get('path')
            if name in QUERY_HOST_FORBIDDEN or (path and path.startswith(TOOLS)):
                problems.append(f"{QUERY_HOST}: reaches {name} through {current} "
                                f"{dependency['kind']}; the query host never depends on "
                                'publishers, chain readers or tools')
            elif path and name in local:
                pending.append(name)
    return sorted(set(problems))


def violations(packages, allowed):
    """Direct edges that cross the boundary, and allowlist entries that are stale."""
    found, problems = set(), []
    reader_edges, reader_revisions = set(), set()
    for package in packages:
        reader = (package['name'] == CHAIN_READER and package['manifest'] == CHAIN_READER_MANIFEST
                  and not package.get('preserved'))
        if package['name'] == CHAIN_READER and not reader and not package.get('preserved'):
            problems.append(f"{package['manifest']}: the chain reader belongs at {CHAIN_READER_MANIFEST}")
        for dependency in package['dependencies']:
            name = dependency['name']
            reason = runtime_edge_problem(package, dependency)
            if reason:
                problems.append(f"{package['manifest']}: {reason}")
            if package['name'] == SYNC_MANAGER:
                local_pipeline = (name == PIPELINE and not dependency['git'] and
                                  dependency.get('path') == 'src/shared/pir-pipeline/') or (
                                  name == DISCOVERY and not dependency['git'] and
                                  dependency.get('path') == DISCOVERY_PATH) or (
                                  name == PUBLICATION and not dependency['git'] and
                                  dependency.get('path') == PUBLICATION_PATH)
                registry_utility = (name in SYNC_DIRECT - {PIPELINE, PUBLICATION} and
                                    not dependency.get('path') and not dependency['git'])
                if not (local_pipeline or registry_utility):
                    problems.append(f"{package['manifest']}: sync manager has a "
                                    f"{dependency['kind']} outside its utility boundary: {name}")
            if package['name'] == PUBLICATION and (
                    name not in PUBLICATION_DIRECT or dependency['git']
                    or (dependency.get('path') and not (
                        name == 'pir-control'
                        and dependency.get('path') == 'src/shared/pir-control/'))):
                problems.append(f"{package['manifest']}: publication contract has a "
                                f"{dependency['kind']} outside its boundary: {name}")
            if package['name'] == DISCOVERY and (
                    name not in DISCOVERY_DIRECT or dependency.get('path')
                    or dependency['git']):
                problems.append(f"{package['manifest']}: service discovery has a "
                                f"{dependency['kind']} outside its contract boundary: {name}")
            if package['name'] == PIPELINE and (
                    name not in PIPELINE_DIRECT or dependency.get('path')
                    or dependency['git']):
                problems.append(f"{package['manifest']}: pipeline has a "
                                f"{dependency['kind']} outside its utility boundary: {name}")
            if package['name'] == NODE_RPC and (
                    name not in NODE_RPC_DIRECT or dependency.get('path')
                    or dependency['git']):
                problems.append(f"{package['manifest']}: node transport has a "
                                f"{dependency['kind']} outside its boundary: {name}")
            if reader and name in CHAIN_READER_EDGES:
                reader_edges.add(name)
                if name in NODE:
                    reader_revisions.add((dependency['git'], dependency.get('rev', '')))
                continue
            if name in COMMON or name in NODE:
                if (package['name'] == 'pir-e2e-tests'
                        and package['manifest'] == WALLET_TEST_MANIFEST
                        and package.get('publish') is False
                        and ((dependency['kind'] == 'dev-dependencies' and name == 'zakura-transparent')
                             or (dependency['kind'] == 'dependencies' and dependency.get('optional')
                                 and name in {'zakura-protocol', 'zakura-primitives'}))):
                    continue
                edge = f"{package['name']} -> {name}"
                found.add(edge)
                if edge not in allowed:
                    problems.append(f"{package['manifest']}: {dependency['kind']} on "
                                    f"{'Common' if name in COMMON else 'node'} package {name}")
            if (package['name'] in PURE and not package.get('preserved')
                    and wallet_library(name, dependency['git'])
                    and (name not in CANONICAL
                         or (name == CODEC and CODEC_FEATURE in dependency.get('features', [])))):
                problems.append(f"{package['manifest']}: pure PIR package has a "
                                f"{dependency['kind']} on wallet-libraries package {name}")
            if package['name'] in PIPELINE_FOUNDATIONS and name == PIPELINE:
                problems.append(f"{package['manifest']}: serving foundation has a "
                                f"{dependency['kind']} on ingestion engine {name}")
            if package['name'] in SERVING and not package.get('preserved'):
                owner = package['manifest'].rsplit('/', 1)[0] + '/'
                reason = (
                    'chain reading or ingestion package'
                    if serving_ingestion_problem(owner, name, dependency.get('path'))
                    else dependency.get('path') and serving_target_problem(owner, dependency['path'], name))
                if reason:
                    problems.append(f"{package['manifest']}: serving library has a "
                                    f"{dependency['kind']} on {reason} {name}")
    if any(p['name'] == CHAIN_READER and p['manifest'] == CHAIN_READER_MANIFEST for p in packages):
        for name in sorted(set(CHAIN_READER_EDGES) - reader_edges):
            problems.append(f'{CHAIN_READER} -> {name}: permitted reader edge no longer exists; '
                            'remove it from CHAIN_READER_EDGES')
        if len(reader_revisions) > 1 or any(
                url != NODE_URL or not re.fullmatch('[0-9a-f]{40}', rev)
                for url, rev in reader_revisions):
            problems.append(f'{CHAIN_READER_MANIFEST}: node edges must share one exact Git revision')
    for edge in sorted(set(allowed) - found):
        problems.append(f'{edge}: allowlisted edge no longer exists; remove it from '
                        f'{ALLOWLIST.relative_to(ROOT)}')
    return problems


def runtime_edge_problem(package, dependency):
    """Why a direct edge gives a runtime-free core or a shared foundation the host
    runtime or transport, or None. Cores may declare no transport edge of any kind;
    foundations only optional production edges, which their host features enable."""
    owner, name = package['name'], dependency['name']
    if name not in TRANSPORT or package.get('preserved'):
        return None
    if owner in RUNTIME_FREE and owner not in RUNTIME_PENDING:
        return f"runtime-free core has a {dependency['kind']} on host transport {name}"
    if (owner in HOST_FEATURES and dependency['kind'].endswith('dependencies')
            and not dependency['kind'].endswith('dev-dependencies')
            and not dependency.get('optional')):
        return f"shared foundation has a non-optional {dependency['kind']} on host transport {name}"
    return None


def runtime_resolved_violations(metadata, name):
    """Host transport packages the standalone consumer `metadata` of the repository
    package `name` reaches through normal or build edges."""
    packages = {p['id']: p for p in metadata['packages']}
    nodes = {n['id']: n for n in metadata['resolve']['nodes']}
    roots = [p['id'] for p in metadata['packages'] if p['name'] == name and p['source'] is None]
    reached, seen, pending = set(), set(), list(roots)
    while pending:
        current = pending.pop()
        if current in seen:
            continue
        seen.add(current)
        if packages[current]['name'] in TRANSPORT:
            reached.add(packages[current]['name'])
        pending.extend(dep['pkg'] for dep in nodes[current]['deps']
                       if any(k['kind'] in (None, 'build') for k in dep['dep_kinds']))
    return sorted(reached)


def runtime_graph_violations():
    """Resolve each runtime-free core with every feature it defines, and each shared
    foundation with its defaults, alone; report transport they reach and pending
    exceptions that are no longer needed. CUDA-enabled cores are included: `main`
    fetches the locked graph first."""
    features = {p['name']: p['features'] for p in manifests() if not p['preserved']}
    problems = []
    for name in sorted(RUNTIME_FREE | set(HOST_FEATURES)):
        selected = [] if name in HOST_FEATURES else features[name]
        reached = runtime_resolved_violations(standalone_metadata({name}, {name: selected}), name)
        if name in RUNTIME_PENDING:
            if not reached:
                problems.append(f'{name}: no longer reaches host transport; '
                                f'remove it from RUNTIME_PENDING')
        elif reached:
            problems.append(f"{name}: production graph resolves host transport {', '.join(reached)}")
    return problems


def resolved_violations(metadata, *, workspace_unified=False):
    """Check pure normal/build graphs, allowing only the canonical codec adapter.

    Workspace metadata unifies indexer crypto into that adapter. Ignore Common
    reached through that adapter only in this workspace view; the standalone
    consumer below must independently pass without that exemption. Node packages
    and other wallet-library packages are always refused.
    """
    packages = {p['id']: p for p in metadata['packages']}
    nodes = {n['id']: n for n in metadata['resolve']['nodes']}
    problems = set()
    for root_id, package in packages.items():
        if package['name'] == SYNC_MANAGER and package['source'] is None:
            seen, queue = set(), [root_id]
            while queue:
                current = queue.pop()
                if current in seen:
                    continue
                seen.add(current)
                target = packages[current]
                if current != root_id and (
                        (target['source'] is None
                         and target['name'] not in {PIPELINE, DISCOVERY, PUBLICATION, 'pir-control'})
                        or target['name'] in COMMON | NODE | CANONICAL
                        or target['name'] in {'ipir-sp', 'inspiring', 'reinspiring',
                                              'simplepir-kernel', 'valar-spiral-rs'}
                        or (target['source'] is not None and
                            not target['source'].startswith('registry'))):
                    problems.add(f"{SYNC_MANAGER}: resolves outside its utility boundary: {target['name']}")
                queue.extend(dep['pkg'] for dep in nodes[current]['deps'])
        if package['name'] == PIPELINE and package['source'] is None:
            seen, queue = set(), [root_id]
            while queue:
                current = queue.pop()
                if current in seen:
                    continue
                seen.add(current)
                target = packages[current]
                if current != root_id and (
                        target['name'] not in PIPELINE_UTILITIES
                        or not (target['source'] or '').startswith('registry')):
                    problems.add(f"{PIPELINE}: resolves outside its utility boundary: {target['name']}")
                queue.extend(dep['pkg'] for dep in nodes[current]['deps'])
        if package['name'] in PIPELINE_FOUNDATIONS and package['source'] is None:
            seen, queue = set(), [root_id]
            while queue:
                current = queue.pop()
                if current in seen:
                    continue
                seen.add(current)
                if current != root_id and packages[current]['name'] == PIPELINE:
                    problems.add(f"{package['name']}: serving foundation resolves {PIPELINE}")
                queue.extend(dep['pkg'] for dep in nodes[current]['deps'])
        if package['name'] in SERVING and package['source'] is None:
            problems.update(serving_resolved_violations(root_id, packages, nodes))
        if package['name'] not in PURE or package['source'] is not None:
            continue
        seen, queue = set(), [(root_id, False)]
        while queue:
            current, through_codec = queue.pop()
            if (current, through_codec) in seen:
                continue
            seen.add((current, through_codec))
            target = packages[current]
            library = wallet_library(target['name'], target['source'])
            # The protocol and publisher packages carry receiver cryptography behind a
            # feature, which workspace metadata unifies into every product that uses
            # them. Standalone consumers below resolve without it and get no exemption.
            codec = ((package['name'] in RECEIVER or workspace_unified) and library
                     and target['name'] in CODEC_PACKAGES
                     and CODEC_FEATURE in nodes[current].get('features', []))
            # Workspace dev-dependencies unify client fixture features into
            # every use of the client. Standalone serving consumers below
            # resolve without those features and receive no exemption.
            client_fixture = (library and target['name'] == 'zakura-pir-client'
                              and 'testing' in nodes[current].get('features', []))
            through_codec = through_codec or codec or client_fixture
            if current != root_id:
                if (target['name'] in NODE
                        or (library and not codec and target['name'] not in CANONICAL)
                        or (target['name'] in COMMON
                            and not (workspace_unified and through_codec))):
                    problems.add(f"{package['name']}: resolves {target['name']}")
            for dep in nodes[current]['deps']:
                if any(k['kind'] in (None, 'build') for k in dep['dep_kinds']):
                    queue.append((dep['pkg'], through_codec))
    return sorted(problems)


def serving_resolved_violations(root_id, packages, nodes):
    """Packages a serving library's resolved graph reaches but must not: chain
    readers, nodes, ingestion and application packages, or another product's
    packages. Every kind of edge counts; dev-dependencies are resolved only for the
    library itself, so only its own appear."""
    package = packages[root_id]
    owner = relative_directory(Path(package['manifest_path']).parent, ROOT) or ''
    problems, seen, queue = set(), set(), [root_id]
    while queue:
        current = queue.pop()
        if current in seen:
            continue
        seen.add(current)
        target = packages[current]
        if current != root_id:
            local = target['source'] is None and relative_directory(
                Path(target['manifest_path']).parent, ROOT)
            if (serving_ingestion_problem(owner, target['name'], local) or target['name'] in NODE
                    or (local and serving_target_problem(owner, local, target['name']))):
                problems.add(f"{package['name']}: serving library resolves {target['name']}")
        queue.extend(dep['pkg'] for dep in nodes[current]['deps'])
    return problems


DATABASE = {'zakura-state', 'rocksdb', 'librocksdb-sys', 'zakura-rocksdb', 'zakura-librocksdb-sys'}
DATABASE_FREE = {
    'transparent-publisher': DATABASE,
    'transparent-tools': DATABASE | {'zakura-server-chain', 'transparent-publisher'},
}


def database_reader_violations(metadata):
    """The default publisher may read node RPCs, but must not build a database reader;
    default tools builds resolve neither."""
    packages = {p['id']: p for p in metadata['packages']}
    nodes = {n['id']: n for n in metadata['resolve']['nodes']}
    problems = set()
    for root in metadata['packages']:
        if root['name'] not in DATABASE_FREE or root['source'] is not None:
            continue
        seen, pending = set(), [root['id']]
        while pending:
            current = pending.pop()
            if current in seen:
                continue
            seen.add(current)
            name = packages[current]['name']
            if name in DATABASE_FREE[root['name']]:
                problems.add(f"{root['name']}: default build resolves {name}")
            pending.extend(dep['pkg'] for dep in nodes[current]['deps']
                           if any(k['kind'] in (None, 'build') for k in dep['dep_kinds']))
    return sorted(problems)


def reached_names(metadata, name, kinds):
    """Package names reachable from repository package `name`: its own edges of
    `kinds` (None is normal), then normal and build edges transitively."""
    packages = {p['id']: p for p in metadata['packages']}
    nodes = {n['id']: n for n in metadata['resolve']['nodes']}
    root = next(i for i, p in packages.items() if p['name'] == name and p['source'] is None)
    reached, seen = set(), set()
    pending = [(root, kinds)]
    while pending:
        current, allowed = pending.pop()
        if (current, allowed) in seen:
            continue
        seen.add((current, allowed))
        for dep in nodes[current]['deps']:
            if any(k['kind'] in allowed for k in dep['dep_kinds']):
                reached.add(packages[dep['pkg']]['name'])
                pending.append((dep['pkg'], (None, 'build')))
    return reached


def engine_graph_violations(workspace):
    """Resolve the shared engines, the node transport and the root publisher's
    RPC-only selection alone, and the engines' development graphs in `workspace`
    metadata; report any heavy package they reach."""
    problems = []
    for name, features in sorted(ENGINE_GRAPHS.items()):
        graphs = [('production', standalone_metadata({name}, {name: features or []}), (None, 'build'))]
        if features is None:
            graphs.append(('development', workspace, (None, 'build', 'dev')))
        for label, metadata, kinds in graphs:
            heavy = sorted(reached_names(metadata, name, kinds) & ENGINE_FORBIDDEN)
            if heavy:
                selection = f" with features {','.join(features)}" if features else ''
                problems.append(f"{name}{selection}: {label} graph reaches {', '.join(heavy)}")
    return problems


def standalone_metadata(names, features=None):
    """Resolve a fresh consumer of the named repository packages alone, without
    features other workspace members unify into them (such as the indexer's
    receiver crypto). `features` optionally maps a package to the features the
    consumer enables on it.

    Seed from the committed lockfile and source overrides so dependencies retain
    the workspace's pinned identities. The
    temporary consumer adds only its own root; it cannot modify repository files.
    Dependencies have already been fetched by `cargo fetch --locked` in `main`.
    """
    folders = {p['name']: p['manifest'].rsplit('/', 1)[0]
               for p in manifests() if not p['preserved']}
    with tempfile.TemporaryDirectory(prefix='boundary-') as directory:
        root = Path(directory)
        lines = ['[package]', 'name = "boundary-consumer"',
                 'version = "0.0.0"', 'edition = "2021"', '[workspace]', '[dependencies]']
        for name in sorted(names):
            selected = (features or {}).get(name, [])
            lines.append(f'{name} = {{ path = {json.dumps(str(ROOT / folders[name]))}, '
                         f'features = {json.dumps(selected)} }}')
        patches = tomllib.loads((ROOT / 'Cargo.toml').read_text()).get('patch', {})
        for source, dependencies in patches.items():
            lines.append(f'[patch.{json.dumps(source)}]')
            for name, specification in dependencies.items():
                if isinstance(specification, dict):
                    specification = dict(specification)
                    if 'path' in specification:
                        specification['path'] = str((ROOT / specification['path']).resolve())
                    value = '{ ' + ', '.join(
                        f'{json.dumps(key)} = {json.dumps(value)}'
                        for key, value in specification.items()) + ' }'
                else:
                    value = json.dumps(specification)
                lines.append(f'{json.dumps(name)} = {value}')
        (root / 'Cargo.toml').write_text('\n'.join(lines) + '\n')
        (root / 'src').mkdir()
        (root / 'src/lib.rs').write_text('')
        (root / 'Cargo.lock').write_bytes((ROOT / 'Cargo.lock').read_bytes())
        return json.loads(subprocess.check_output(
            ['cargo', 'metadata', '--offline', '--format-version', '1'], cwd=root))


def source_violations(manifests, patches, locked):
    """Check direct pins and every transitive copy in the workspace lockfile."""
    problems = []
    direct = [dep for package in manifests if not package.get('preserved')
              for dep in package['dependencies']]
    for source, table in patches.items():
        if source != 'crates-io' and (source.removesuffix('.git') == COMMON_URL.removesuffix('.git')
                                      or set(table) & (COMMON | NODE | WALLET_LIBRARY_PACKAGES)):
            problems.append(f'unsupported source override in patch.{source}')
    registry = patches.get('crates-io', {})
    for package in sorted(CANONICAL - registry.keys()):
        problems.append(f'missing wallet-libraries patch for {package}')
    for url, family, required in [
        (WALLET_URL, WALLET_LIBRARY_PACKAGES, CANONICAL | {'zakura-transaction-wire'}),
        (NODE_URL, NODE, {'zakura-chain', 'zakura-state', 'zakura-test'}),
    ]:
        declarations = [dep for dep in direct if dep['name'] in family
                        and (dep['git'] or dep.get('path') or dep['name'] not in registry)]
        declarations.extend(spec for name, spec in registry.items() if spec.get('package', name) in family)
        pins = {(spec.get('git'), spec.get('rev', '')) for spec in declarations}
        if len(pins) != 1 or any(origin != url or not re.fullmatch('[0-9a-f]{40}', rev)
                                 for origin, rev in pins):
            problems.append(f'{url} requires one exact upstream revision')
            continue
        rev = next(iter(pins))[1]
        expected = f'git+{url}?rev={rev}#{rev}'
        found = set()
        for package in locked:
            if package['name'] in family:
                found.add(package['name'])
                if package.get('source') != expected:
                    problems.append(f"{package['name']} must resolve from {expected}")
        for name in sorted(required - found):
            problems.append(f'{name} missing from workspace lockfile')
    return problems


def common_family_violations(packages, patches):
    """Reject stale Common releases and mixed sources, including unused lock entries.

    A root protocol patch selects a development family, which every Common patch and
    resolved package must use. Without one, every Common package must be the
    published 7.0.0 release. Either way, updating a direct dependency cannot leave an
    older copy hidden behind a transitive or optional dependency.
    """
    names = COMMON
    patches = {name: patch for name, patch in patches.items() if name in names}
    selected = patches.get('zakura-protocol')
    problems = []
    if selected:
        if selected.get('git') != COMMON_URL or not re.fullmatch('[0-9a-f]{40}', selected.get('rev', '')):
            return ['Common development patches require one exact upstream revision']
        expected = f"git+{selected['git']}?rev={selected['rev']}#{selected['rev']}"
        for name, patch in patches.items():
            if patch.get('git') != selected['git'] or patch.get('rev') != selected['rev']:
                problems.append(f'{name}: Common patch must use the same revision as zakura-protocol')
    else:
        expected = 'registry+https://github.com/rust-lang/crates.io-index'
        if patches:
            problems.append('Common patches require a matching zakura-protocol patch')
    for package in packages:
        if package['name'] not in names:
            continue
        release = '0.0.4' if package['name'] == 'zakura-zcash-script' else '7.0.0'
        version_ok = package['name'].startswith('zakura-') and (
            package['version'].split('-')[0] == release if selected else package['version'] == release)
        if not version_ok or package.get('source') != expected:
            problems.append(f"{package['name']} {package['version']}: Common must use the selected v7 family")
    return problems


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument('--resolved', action='store_true',
                        help='also check pure packages against cargo metadata')
    parser.add_argument('--offline', action='store_true',
                        help='resolve only already-fetched dependencies without network access')
    args = parser.parse_args(argv)
    allowed = json.loads(ALLOWLIST.read_text())['edges']
    from cuda_boundary import manifest_violations, cpu_graph_violations
    packages = manifests()
    problems = violations(packages, allowed) + manifest_violations()
    problems += serving_binary_violations(packages)
    problems += query_host_violations(packages)
    overrides = tomllib.loads((ROOT / 'Cargo.toml').read_text())['patch']
    patches = overrides['crates-io']
    locked = tomllib.loads((ROOT / 'Cargo.lock').read_text())['package']
    problems += source_violations(packages, overrides, locked)
    problems += [f'Cargo.lock: {problem}' for problem in common_family_violations(locked, patches)]
    if args.resolved:
        metadata = json.loads(subprocess.check_output(
            ['cargo', 'metadata', '--locked', '--format-version', '1',
             *(['--offline'] if args.offline else [])], cwd=ROOT))
        problems += cpu_graph_violations(metadata)
        # Standalone consumers resolve offline from the committed lockfile. Fetch
        # every locked package first, so optional graphs (all-feature cores,
        # including CUDA) resolve the same identities; --offline relies on a
        # prior `make prepare-dev`.
        if not args.offline:
            subprocess.check_call(['cargo', 'fetch', '--locked', '--quiet'], cwd=ROOT)
        from backend_features import cpu_features
        features = cpu_features([p['name'] for p in metadata['packages'] if p['source'] is None])
        cpu_metadata = json.loads(subprocess.check_output(
            ['cargo', 'metadata', '--locked', '--format-version', '1', '--features', ','.join(features),
             *(['--offline'] if args.offline else [])], cwd=ROOT))
        problems += cpu_graph_violations(cpu_metadata)
        problems += common_family_violations(metadata['packages'], patches)
        problems += resolved_violations(metadata, workspace_unified=True)
        problems += resolved_violations(standalone_metadata(RECEIVER))
        for name in ('enhance-shared', 'pir-query-server'):
            problems += cpu_graph_violations(standalone_metadata({name}))
        problems += database_reader_violations(standalone_metadata(set(DATABASE_FREE)))
        for name in sorted(SERVING | PIPELINE_FOUNDATIONS | {PIPELINE, SYNC_MANAGER, PUBLICATION}):
            problems += resolved_violations(standalone_metadata({name}))
        problems += runtime_graph_violations()
        problems += engine_graph_violations(metadata)
    for problem in problems:
        print(problem, file=sys.stderr)
    return 1 if problems else 0


if __name__ == '__main__':
    sys.exit(main())
