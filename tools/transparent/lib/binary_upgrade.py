"""Worker or controller binary upgrade for the current v13 history and 4k8 display fleets.

New transactions change the workers' executable under the unified publisher:
when the inventory's `publisher.managed_products` names the product,
`pir-publisher.service` is the controller authority, its product settings in
the installed publisher configuration are the controller settings, and the
product's own status listener reports authority. The publisher's executable
changes through `pir-deploy publisher`. History workers are autonomous HTTPS
providers there.

The release identity is the request's Git revision and binary digest; the
publication identity is everything the controller owns (configuration, source
revision, journal, roots) plus each worker's ready identity, and it must be
identical before, after each restart and after rollback. Staging, journals,
rollback and the production lock are the shared engine's; this module adds only
the product refusals. Anything outside the supported topology refuses rather
than being adapted.

Standalone product controllers, which drove their workers directly, are
retired: a request against one supports only `status` and `rollback` of a
transaction it already recorded (worker or controller component). Rollback
keeps the pinned unit and file checks and re-pins a History continuous load.
"""
import dataclasses
import hashlib
import json
import os
import re
from urllib.parse import urlsplit, urlunsplit

from wallet_pir_ops import contract, durable
from wallet_pir_ops.deploy import descriptors, units
from wallet_pir_ops.deploy.engine import Deployer, DeployError
from wallet_pir_ops.deploy.transaction import Journal

SCHEMA = 'transparent-binary-upgrade/1'
GIT = re.compile('^[0-9a-f]{40}$')
SHA256 = re.compile('^[0-9a-f]{64}$')
# The supported topologies; another unit set is unknown state, not a variant.
PRODUCTS = {
    'transparent-history': {
        'workers': ('transparent-v13-archive.service', 'transparent-v13-recent.service'),
        # Existing product upgrade budget, not the binary engine's generic 180 seconds.
        'worker_warm_seconds': 1800,
        'controller': 'transparent-v13-publish-controller.service',
        'config': '/opt/transparent-publisher/v13/controller.json',
        # The product's section of the unified publisher configuration and the
        # setting naming its status listener.
        'publisher_product': 'transparent_history',
        'status_listen': 'listen',
        # Values the controller configuration must hold: a single journal
        # writer (follow_journal false).
        'config_equals': {'follow_journal': False, 'data_dir': '/srv/transparent-activity/full-v4/journal',
                          'publication_root': '/srv/transparent-activity/full-v13/publications'},
        'publication_keys': ('source_sha',),
        # Ownership a restart must not change. The map, assignment digests,
        # replica group and shard count follow the controller's current
        # `<map>.assignment.json`, which changes with every publication.
        'ready_keys': ('role', 'worker_id'),
        'roles': ('archive-owner', 'recent-replica'),
        # The continuous exact-answer load latches on any worker hash other
        # than its pins; a worker upgrade pauses it and re-pins it.
        'load': {'unit': 'transparent-v2-5qps-continuous.service', 'root': '/srv/transparent-activity/canonical-load/v13'},
    },
    'transparent-display': {
        'workers': ('transparent-txid-display-worker.service',),
        'worker_warm_seconds': 7200,
        'controller': 'transparent-txid-display-k8-controller.service',
        # Run mode takes no --geometry: root/display-root.json pins txid-4k8,
        # so the request pins that file's digest under controller.files.
        'controller_root_file': 'display-root.json',
        'publisher_product': 'transaction_details',
        'status_listen': 'status_listen',
        'publication_keys': ('root',),
        'ready_keys': ('role',),
        'roles': ('combined',),
        'load': None,
    },
}
# pir-apm on the controller host. Its configuration names each service's alert_mode
# but is read only at APM start; the incident database records the mode each family
# last evaluated in, and monitor-status reports delivery. Read for reporting only.
# The workers' release executable (the descriptors' `binary`).
SERVER = 'pir-query-server'
APM_CONFIG = '/etc/pir-quality/transparent-production.json'
APM_STATE = '/var/lib/pir-apm/incidents.sqlite'
APM_LISTEN = '127.0.0.1:3002'
APM_SERVICE = {'transparent-history': 'transparent', 'transparent-display': 'txid'}
REQUEST_KEYS = {'schema', 'service', 'component', 'release', 'publication', 'controller', 'workers', 'load'}
COMPONENTS = ('workers', 'controller')
# The unified owner of both products' controller duties.
PUBLISHER_UNIT = 'pir-publisher.service'
PUBLISHER_CONFIG = '/etc/wallet-pir/publisher.json'
# Autonomous HTTPS History providers, the only History workers of the unified
# publisher: each worker pins its configuration and unit, and its holdings
# decide the only ready identity it may report. A full-holdings provider has no
# assignment; a recent provider owns the `assignment.json` its own bootstrap
# staged (routing/manager.rs). Settings are the enabled
# `transparent_history.settings` of the `--config FILE`, whose whole bytes are
# pinned.
PROVIDER_PIN_KEYS = {'ready_identity', 'limits', 'args', 'config_sha256', 'unit_sha256'}
PROVIDER_IDENTITY = {True: {'role': None, 'worker_id': None},
                     False: {'role': 'recent-replica', 'worker_id': 'provider'}}


def problem_if(condition, message, problems):
    if condition:
        problems.append(message)


def load_request(path, expected_sha256):
    """The pinned request; its bytes must hash to the reviewed digest."""
    with open(path, 'rb') as handle:
        data = handle.read()
    if hashlib.sha256(data).hexdigest() != expected_sha256:
        raise DeployError('request checksum differs from --request-sha256')
    request = json.loads(data)
    validate(request)
    return request


def validate(request):
    def require(condition, message):
        if not condition:
            raise DeployError('invalid upgrade request: ' + message)
    require(isinstance(request, dict) and REQUEST_KEYS <= set(request)
            and set(request) <= REQUEST_KEYS | {'previous_maps', 'repair', 'selected_workers', 'unready_predecessors'},
            'keys must be %s with optional previous_maps, repair, selected_workers and unready_predecessors' % sorted(REQUEST_KEYS))
    require(request['schema'] == SCHEMA, 'schema must be ' + SCHEMA)
    product = PRODUCTS.get(request['service'])
    require(product is not None, 'service must be one of %s' % sorted(PRODUCTS))
    require(request['component'] in COMPONENTS, 'component must be one of %s' % list(COMPONENTS))
    load = request['load']
    workers = request['workers']
    require(isinstance(workers, dict) and workers, 'workers maps target keys to pinned state')
    providers = request['service'] == 'transparent-history' and all(
        isinstance(p, dict) and set(p) == PROVIDER_PIN_KEYS for p in workers.values())
    selected = request.get('selected_workers', list(workers))
    if 'selected_workers' in request:
        require(providers and request['component'] == 'workers' and isinstance(selected, list)
                and selected and all(isinstance(key, str) for key in selected)
                and len(set(selected)) == len(selected) and set(selected) <= set(workers),
                'selected_workers names distinct pinned HTTPS History workers')
    if 'unready_predecessors' in request:
        unready = request['unready_predecessors']
        require(providers and request['component'] == 'workers' and isinstance(unready, dict)
                and unready and set(unready) <= set(selected)
                and all(isinstance(pin, dict) and set(pin) == {'binary_sha256', 'invocation_id'}
                        and isinstance(pin['binary_sha256'], str) and SHA256.fullmatch(pin['binary_sha256'])
                        and pin['binary_sha256'] != request['release'].get('binary_sha256')
                        and isinstance(pin['invocation_id'], str) and re.fullmatch('[0-9a-f]{32}', pin['invocation_id'])
                        for pin in unready.values()) and 'repair' not in request,
                'unready_predecessors pins selected running binaries and systemd invocations; cannot combine with repair')
    if providers:
        require(request['component'] == 'workers' and load is None,
                'HTTPS providers have only worker transactions and no fleet load pins; load must be null')
    elif product['load'] is None:
        require(load is None, '%s has no continuous load to coordinate; load must be null' % request['service'])
    else:
        require(isinstance(load, dict) and set(load) == {'host', 'pins_sha256', 'resume_after_upgrade'} and isinstance(load['host'], str)
                and bool(SHA256.match(load['pins_sha256'] or '')) and type(load['resume_after_upgrade']) is bool,
                'load is {host, pins_sha256, resume_after_upgrade}')
    if 'previous_maps' in request:
        previous = request['previous_maps']
        worker_repair = providers or (request['service'] == 'transparent-display' and request['component'] == 'workers')
        require(worker_repair and isinstance(previous, dict) and previous and set(previous) <= set(workers)
                and all(isinstance(value, str) and SHA256.fullmatch(value) for value in previous.values()),
                'previous_maps pins older publication hashes for existing HTTPS provider or display workers only')
    if 'repair' in request:
        repair = request['repair']
        require(providers and isinstance(repair, dict) and set(repair) == {'transaction', 'predecessors'}
                and isinstance(repair['transaction'], str)
                and re.fullmatch(r'transparent-history-[A-Za-z0-9-]+', repair['transaction'])
                and isinstance(repair['predecessors'], dict) and repair['predecessors']
                and set(repair['predecessors']) <= set(workers)
                and all(isinstance(v, str) and SHA256.fullmatch(v)
                        and v != request['release'].get('binary_sha256') for v in repair['predecessors'].values()),
                'repair pins the failed History transaction and exact predecessor binaries')
    release = request['release']
    require(isinstance(release, dict) and set(release) == {'git_sha', 'binary_sha256'}, 'release is {git_sha, binary_sha256}')
    require(bool(GIT.match(release['git_sha'])), 'release.git_sha is a full 40-digit revision')
    require(bool(SHA256.match(release['binary_sha256'])), 'release.binary_sha256 is 64 lowercase hex digits')
    publication = request['publication']
    publication_keys = set(product['publication_keys'])
    if providers and isinstance(publication, dict) and 'publication_root' in publication:
        publication_keys.add('publication_root')
        require(isinstance(publication['publication_root'], str) and publication['publication_root'].startswith('/')
                and os.path.normpath(publication['publication_root']) == publication['publication_root'],
                'publication_root pins an absolute normalized publisher directory')
    require(isinstance(publication, dict) and set(publication) == publication_keys
            and all(isinstance(v, str) and v for v in publication.values()),
            'publication names exactly %s' % list(product['publication_keys']))
    controller = request['controller']
    require(isinstance(controller, dict) and set(controller) == {'host', 'unit_sha256', 'files'},
            'controller is {host, unit_sha256, files}')
    require(bool(SHA256.match(controller['unit_sha256'])), 'controller.unit_sha256 pins its effective unit')
    files = controller['files']
    require(isinstance(files, dict) and files and all(p.startswith('/') and SHA256.match(d or '') for p, d in files.items()),
            'controller.files maps absolute paths to sha256')
    if 'config' in product:
        # Which file holds the settings depends on the owner; controller_problems checks it.
        require(product['config'] in files or PUBLISHER_CONFIG in files,
                'controller.files must pin %s or %s' % (product['config'], PUBLISHER_CONFIG))
    for key, pinned in workers.items():
        if providers:
            require(all(SHA256.match(pinned[k] or '') for k in ('config_sha256', 'unit_sha256')),
                    '%s pins config_sha256 and unit_sha256' % key)
            require(pinned['ready_identity'] in PROVIDER_IDENTITY.values(),
                    '%s.ready_identity must be a full or recent provider identity' % key)
        else:
            require(isinstance(pinned, dict) and set(pinned) == {'ready_identity', 'limits', 'args'},
                    '%s is {ready_identity, limits, args}, or every worker pins %s' % (key, sorted(PROVIDER_PIN_KEYS)))
            ready = pinned['ready_identity']
            require(isinstance(ready, dict) and set(ready) == set(product['ready_keys']),
                    '%s.ready_identity pins exactly %s' % (key, list(product['ready_keys'])))
            require(ready['role'] in product['roles'], '%s.ready_identity.role must be one of %s' % (key, list(product['roles'])))
        require(isinstance(pinned['limits'], dict) and isinstance(pinned['args'], list), '%s limits/args' % key)
    return request


def notification_state(ex, host, product_service):
    """Report lines on alert delivery for this service, from the running APM, never inferred.

    A running observer or continuous load proves exact-answer coverage, not alert
    delivery. The configuration on disk is labelled as configured only: APM reads
    it at start, so it can disagree with the running process. The running mode is
    the one each family last recorded in APM's incident database, and delivery
    health comes from APM's monitor-status; either is unknown when unreadable.
    """
    from tools.transparent.lib import alert_activation
    service = APM_SERVICE[product_service]
    lines = []
    try:
        config = json.loads(ex.read(host, APM_CONFIG) or 'null')
        configured = {s['service']: s.get('alert_mode', 'shadow') for s in config['services']}.get(service)
    except (TypeError, KeyError, ValueError):
        configured = None
    lines.append('notifications: %s alert_mode configured on disk (read only at APM start): %s'
                 % (service, configured or 'unknown'))
    modes = alert_activation.running_modes(ex, host, APM_STATE)
    running = None if modes is None else modes.get('mode:quality-' + service)
    lines.append('notifications: %s mode of the running APM: %s' % (
        service, running or ('unknown (incident database unreadable)' if modes is None else 'unknown (not recorded)')))
    if configured and running and configured != running:
        lines.append('notifications: configured %s differs from running %s; APM has not restarted since the change'
                     % (configured, running))
    lines.append(alert_activation.delivery_line('notifications: APM', alert_activation.monitor_status(ex, host, APM_LISTEN)))
    if running != 'active':
        lines.append('notifications: %s incidents during this upgrade are recorded only; Slack is not notified' % service)
    return lines


def unit_digest(state):
    """The normalized effective unit: every setting and argument, with the ExecStart binary abstracted."""
    config = units.effective([state['fragment_text'] or ''] + [d['text'] for d in state['drop_ins']])
    return hashlib.sha256(json.dumps(units.normalized(config), sort_keys=True).encode()).hexdigest()


class Upgrade:
    """The product refusals for one pinned request; every method only reads."""

    def __init__(self, request, service, inventory, publisher=None):
        self.discovery_major = contract.source_major()
        self.request = request
        self.product = PRODUCTS[request['service']]
        self.service = service
        self.inventory = inventory
        # The unified publisher's descriptor, when the registry defines one.
        self.publisher = publisher
        self.unified = False
        self.digest = durable.digest(request)
        self.providers = all('config_sha256' in pinned for pinned in request['workers'].values())

    def unified_owner(self, controllers):
        """The single pir-publisher server managing this product, None when none does, or refusal."""
        spec = self.inventory.services.get('publisher')
        if spec is None or self.product['publisher_product'] not in (spec.get('managed_products') or []):
            return None
        if controllers:
            raise DeployError('unsupported topology: %s and a standalone controller both own %s'
                              % (PUBLISHER_UNIT, self.request['service']))
        if self.publisher is None:
            raise DeployError('the inventory names a unified publisher; pass --descriptors '
                              'tools/deploy/publisher/transparent-services.toml')
        servers = descriptors.targets(self.publisher, self.inventory)
        if [(t.host, t.unit) for t in servers] != [(self.request['controller']['host'], PUBLISHER_UNIT)]:
            raise DeployError('unsupported topology: the unified owner must be %s on %s'
                              % (PUBLISHER_UNIT, self.request['controller']['host']))
        return servers[0]

    def worker_targets(self):
        """Exactly the supported worker set, or refusal."""
        everything = descriptors.targets(self.service, self.inventory)
        workers = [t for t in everything if t.role.name == 'worker']
        others = [t.key for t in everything if t.role.name == 'external-worker']
        if others:
            raise DeployError('unsupported topology: external workers %s are present' % others)
        units_ = sorted(t.unit for t in workers)
        if units_ != sorted(self.product['workers']):
            raise DeployError('unsupported topology: workers %s, expected exactly %s' % (units_, list(self.product['workers'])))
        if sorted(t.key for t in workers) != sorted(self.request['workers']):
            raise DeployError('request pins workers %s but the inventory has %s'
                              % (sorted(self.request['workers']), sorted(t.key for t in workers)))
        controllers = [t for t in everything if t.role.name == 'controller']
        owner = self.unified_owner(controllers)
        if owner is not None:
            # The product's status listener is read from the installed configuration.
            self.unified, self.controller, self.controller_url = True, owner, None
        elif [(t.host, t.unit) for t in controllers] != [(self.request['controller']['host'], self.product['controller'])]:
            raise DeployError('unsupported topology: controller must be %s on %s'
                              % (self.product['controller'], self.request['controller']['host']))
        else:
            self.controller = controllers[0]
            self.controller_url = self.controller.url(self.controller.role.health)
        workers = [dataclasses.replace(t, role=dataclasses.replace(t.role, ready_timeout=self.product['worker_warm_seconds']))
                   for t in workers]
        self.workers = workers
        return workers

    def component(self, ex):
        """The targets and service this transaction changes; the controller gets its own release root and name."""
        workers = self.worker_targets()
        if self.request['component'] == 'workers':
            selected = self.request.get('selected_workers')
            return [t for t in workers if selected is None or t.key in selected], self.service
        if self.unified:
            raise DeployError('%s owns the %s controller; change its executable with pir-deploy publisher '
                              '(docs/publisher.md), not transparent-binary-*' % (PUBLISHER_UNIT, self.request['service']))
        state = ex.probe_unit(self.controller.host, self.controller.unit)
        try:
            binary = units.split_exec(units.exec_start(units.effective(
                [state['fragment_text'] or ''] + [d['text'] for d in state['drop_ins']])))[1]
        except units.UnitError as error:
            raise DeployError('controller ExecStart: %s' % error) from error
        name = os.path.basename(binary)
        if name == self.service.binary:
            raise DeployError('controller runs %s, the worker executable; refusing to select it as the controller' % binary)
        return [self.controller], dataclasses.replace(self.service, root=self.service.root + '/controller', binary=name)

    def require_current(self, action):
        """Refuse a new transaction against a retired standalone controller.

        Only `status` and `rollback` of an already recorded transaction remain
        for a topology without the unified publisher.
        """
        if not self.unified and action not in ('status', 'rollback'):
            raise DeployError('standalone %s is retired; only status and rollback of a recorded transaction '
                              'remain. Upgrade workers under %s' % (self.product['controller'], PUBLISHER_UNIT))

    def settings_path(self):
        return PUBLISHER_CONFIG if self.unified else self.product.get('config')

    def controller_settings(self, ex):
        """The controller's product settings: the standalone file, or the enabled product's publisher section."""
        text = ex.read(self.request['controller']['host'], self.settings_path())
        document = json.loads(text) if text else {}
        if not self.unified:
            return document
        section = document.get(self.product['publisher_product']) if isinstance(document, dict) else None
        if not isinstance(section, dict) or section.get('enabled') is not True or not isinstance(section.get('settings'), dict):
            raise ValueError('%s does not enable %s' % (PUBLISHER_CONFIG, self.product['publisher_product']))
        return section['settings']

    def status_url(self, ex):
        if self.controller_url is not None:
            return self.controller_url
        return 'http://%s/v1/status' % self.controller_settings(ex)[self.product['status_listen']]

    def controller_problems(self, ex, *, check_authority=True):
        problems = []
        controller = self.request['controller']
        host = controller['host']
        state = ex.probe_unit(host, self.controller.unit)
        problem_if(check_authority and state['active_state'] != 'active', 'controller is %s' % state['active_state'], problems)
        problem_if(unit_digest(state) != controller['unit_sha256'], 'controller unit changed from the pinned bytes', problems)
        if self.unified:
            problem_if(PUBLISHER_CONFIG not in controller['files'], 'controller.files must pin ' + PUBLISHER_CONFIG, problems)
            standalone = ex.probe_unit(host, self.product['controller'])
            problem_if(standalone['active_state'] not in ('inactive', 'failed') or standalone['main_pid'],
                       'standalone %s is %s beside %s' % (self.product['controller'], standalone['active_state'],
                                                          PUBLISHER_UNIT), problems)
        elif 'config' in self.product:
            problem_if(self.product['config'] not in controller['files'],
                       'controller.files must pin ' + self.product['config'], problems)
        for path, digest in sorted(controller['files'].items()):
            problem_if(ex.sha256(host, path) != digest, 'controller file %s differs from its pinned digest' % path, problems)
        try:
            config = self.controller_settings(ex) if self.settings_path() else {}
        except ValueError as error:
            return problems + ['controller settings: %s' % error]
        if 'config' in self.product:
            for key, value in self.product['config_equals'].items():
                if key == 'publication_root' and self.providers:
                    value = self.request['publication'].get('publication_root', value)
                problem_if(config.get(key) != value, 'controller %s is %r, expected %r' % (key, config.get(key), value), problems)
            for key, value in self.request['publication'].items():
                problem_if(config.get(key) != value, 'publication %s is %r, request pins %r' % (key, config.get(key), value), problems)
            if self.providers:
                # Providers synchronize from the unified publisher's HTTPS publication.
                problem_if(not self.unified, 'HTTPS provider workers need %s' % PUBLISHER_UNIT, problems)
            elif self.unified:
                problems.append('%s publishes History over HTTPS only; pin each provider worker configuration '
                                'instead' % PUBLISHER_UNIT)
        else:
            root = self.request['publication']['root']
            if self.unified:
                problem_if(config.get('root') != root, 'publisher display root is %r, request pins %r'
                           % (config.get('root'), root), problems)
            else:
                words = units.split_exec(units.exec_start(units.effective(
                    [state['fragment_text'] or ''] + [d['text'] for d in state['drop_ins']])))[2].split()
                problem_if('--geometry' in words, 'controller passes --geometry, which run mode does not take', problems)
                problem_if(not any(words[i:i + 2] == ['--root', root] for i in range(len(words))),
                           'controller does not run --root %s' % root, problems)
            layout_path = '%s/%s' % (root, self.product['controller_root_file'])
            problem_if(layout_path not in controller['files'],
                       'controller.files must pin %s' % layout_path, problems)
            try:
                layout = json.loads(ex.read(host, layout_path) or 'null')
                geometry = layout.get('geometry') if isinstance(layout, dict) else None
            except ValueError:
                geometry = None
            problem_if(geometry != 'txid-4k8', 'display layout must use txid-4k8, found %r' % geometry, problems)
        if check_authority:
            problems.extend(self.authority_problems(ex)[1])
        return problems

    def worker_problems(self, ex, target):
        """Limits, arguments and ready identity of one worker against its pin."""
        pinned = self.request['workers'][target.key]
        state = ex.probe_unit(target.host, target.unit)
        problems = []
        service = units.effective([state['fragment_text'] or ''] + [d['text'] for d in state['drop_ins']]).get('Service', {})
        for key, value in sorted(pinned['limits'].items()):
            actual = service.get(key)
            actual = actual[-1] if isinstance(actual, list) else actual
            problem_if(actual != value, '%s %s is %r, pinned %r' % (target.key, key, actual, value), problems)
        tail = units.split_exec((service.get('ExecStart') or [''])[-1])[2] if service.get('ExecStart') else ''
        words = tail.split()
        # The release's pir-query-server takes its settings only as `--config
        # FILE`; a worker still running a retired executable's flags cannot be
        # carried by swapping the binary under the same arguments.
        problem_if(self.request['component'] == 'workers' and self.service.binary == SERVER
                   and words[:1] != ['--config'],
                   '%s runs a retired executable with command-line settings; %s takes only --config FILE, '
                   'so install its configured unit before a binary-only upgrade' % (target.key, SERVER), problems)
        if self.providers:
            problem_if(unit_digest(state) != pinned['unit_sha256'], '%s unit changed from the pinned bytes' % target.key, problems)
            try:
                path, config = self.provider_config(ex, target)
                problem_if(ex.sha256(target.host, path) != pinned['config_sha256'],
                           '%s configuration %s differs from its pinned digest' % (target.key, path), problems)
                expected = PROVIDER_IDENTITY[config.get('full_holdings') is True]
                problem_if(pinned['ready_identity'] != expected, '%s configuration makes it %r, request pins %r'
                           % (target.key, expected, pinned['ready_identity']), problems)
                problem_if(not config.get('publisher') or config.get('assignment') or config.get('worker_id'),
                           '%s is not an autonomous HTTPS provider configuration' % target.key, problems)
            except (TypeError, KeyError, ValueError) as error:
                problems.append('%s provider configuration: %s' % (target.key, error))
        for index in range(0, len(pinned['args']), 2):
            pair = pinned['args'][index:index + 2]
            present = any(words[i:i + len(pair)] == pair for i in range(len(words)))
            problem_if(not present, '%s does not run %s' % (target.key, ' '.join(pair)), problems)
        # A repair may start from an explicitly reviewed older publication.
        # This applies only to the predecessor; the replacement must be current.
        previous = (self.request.get('previous_maps', {}).get(target.key)
                    if state['exe_sha256'] != self.request['release']['binary_sha256'] else None)
        repair = self.request.get('repair', {}).get('predecessors', {}).get(target.key)
        unready = self.request.get('unready_predecessors', {}).get(target.key)
        if unready and state['exe_sha256'] != self.request['release']['binary_sha256']:
            problem_if(state['active_state'] != 'active' or not state['main_pid']
                       or state['exe_sha256'] != unready['binary_sha256']
                       or state.get('invocation_id') != unready['invocation_id'],
                       '%s unready predecessor differs from the pinned running invocation' % target.key, problems)
            address = urlsplit(target.url(target.role.ready_url or target.role.health))
            status, body = ex.http_get(target.host, urlunsplit((address.scheme, address.netloc, '/v2/shards/init', '', '')))
            try:
                invalidated = status == 503 and json.loads(body).get('error') == 'publication invalidated by reorg'
            except (ValueError, AttributeError):
                invalidated = False
            if not invalidated and status == 0:
                # A restarted, fenced owner cannot open its wallet listener
                # before recovery. Its durable revocations still identify this
                # exact pinned predecessor as the one requiring repair.
                try:
                    _, config = self.provider_config(ex, target)
                    revoked = json.loads(ex.read(target.host, config['shard_dir'].rstrip('/') + '/active.invalid.json') or 'null')
                    invalidated = isinstance(revoked, list) and bool(revoked) and all(
                        isinstance(digest, str) and SHA256.fullmatch(digest) for digest in revoked)
                except (KeyError, TypeError, ValueError):
                    invalidated = False
            problem_if(not invalidated, '%s predecessor is not refusing reorganized history' % target.key, problems)
        elif repair and state['exe_sha256'] != self.request['release']['binary_sha256']:
            # Only the recorded failed rollback process may lack readiness.
            # Configuration and ownership checks above still apply, and the
            # replacement follows the normal current-publication checks.
            problem_if(state['active_state'] != 'active' or state['exe_sha256'] != repair,
                       '%s repair predecessor differs from the pinned running binary' % target.key, problems)
        else:
            problems.extend(self.ready_problems(ex, target.key, target.host,
                                               target.url(target.role.ready_url or target.role.health), previous=previous))
        return problems

    def authority_problems(self, ex):
        """The controller's current map and its health; the map advances during a rollout."""
        controller = self.request['controller']
        try:
            url = self.status_url(ex)
        except (KeyError, TypeError, ValueError) as error:
            return None, ['controller status listener is unknown: %s' % error]
        status, body = ex.http_get(controller['host'], url)
        try:
            document = json.loads(body) if status == 200 else None
        except ValueError:
            document = None
        if not isinstance(document, dict):
            return None, ['controller status answered %s' % status]
        problems = []
        if self.request['service'] == 'transparent-display':
            published = document.get('published')
            current = published.get('map_sha256') if isinstance(published, dict) else None
            problem_if(document.get('phase') != 'running', 'controller phase is %r' % document.get('phase'), problems)
            problem_if(document.get('halted') is not None, 'controller is halted: %r' % document.get('halted'), problems)
            problem_if(document.get('stalled') is not False, 'controller stalled is %r' % document.get('stalled'), problems)
        else:
            current = document.get('map_sha256')
            problem_if(document.get('phase') != 'serving', 'controller phase is %r' % document.get('phase'), problems)
        if not isinstance(current, str) or not SHA256.match(current):
            return None, problems + ['controller reports no current map_sha256']
        return current, problems

    def ready_problems(self, ex, key, host, url, *, previous=None):
        """Pinned ownership fields, readiness, and the controller's current map before or after the read."""
        pinned = self.request['workers'][key]['ready_identity']
        before, problems = self.authority_problems(ex)
        status, body = ex.http_get(host, url)
        after, after_problems = self.authority_problems(ex)
        problems += after_problems
        try:
            document = json.loads(body) if status == 200 else None
        except ValueError:
            document = None
        if not isinstance(document, dict):
            return problems + ['%s ready answered %s' % (key, status)]
        problems += ['%s ready %s is %r, pinned %r' % (key, field, document.get(field), value)
                     for field, value in sorted(pinned.items()) if document.get(field) != value]
        problem_if(document.get('map_sha256') not in {before, after, previous} - {None},
                   '%s serves map %r, controller current is %r' % (key, document.get('map_sha256'), after or before),
                   problems)
        if self.request['service'] == 'transparent-display':
            problem_if(document.get('ready') is not True or document.get('warm') is not True,
                       '%s is not ready and warm' % key, problems)
            problem_if(type(document.get('covered_through')) is not int, '%s has no covered_through' % key, problems)
        else:
            if self.providers:
                problems += self.provider_problems(ex, key, document)
            problem_if(document.get('ready') is not True, '%s is not ready' % key, problems)
            problem_if(type(document.get('target_runtimes')) is not int or document.get('target_runtimes', 0) <= 0
                       or type(document.get('warm_runtimes')) is not int,
                       '%s runtime counts are missing or invalid' % key, problems)
            selected = self.request.get('selected_workers')
            require_warm = not self.providers or selected is None or key in selected
            problem_if(require_warm and document.get('warm_runtimes') != document.get('target_runtimes'),
                       '%s warm_runtimes %r of target %r' % (key, document.get('warm_runtimes'),
                                                             document.get('target_runtimes')), problems)
            problem_if(type(document.get('prewarm_failed')) is not int or document.get('prewarm_failed') != 0, '%s prewarm_failed %r' % (key, document.get('prewarm_failed')),
                       problems)
        return problems

    def provider_config(self, ex, target):
        """The `--config FILE` path of a provider unit and its parsed settings."""
        state = ex.probe_unit(target.host, target.unit)
        service = units.effective([state['fragment_text'] or ''] + [d['text'] for d in state['drop_ins']]).get('Service', {})
        words = units.split_exec(service['ExecStart'][-1])[2].split()
        if words[:1] != ['--config'] or len(words) < 2:
            raise ValueError('unit does not run --config FILE')
        document = json.loads(ex.read(target.host, words[1]) or 'null')
        history = document.get('transparent_history') if isinstance(document, dict) else None
        if not isinstance(history, dict) or history.get('enabled') is not True:
            raise ValueError('%s does not enable transparent_history' % words[1])
        config = history.get('settings')
        if not isinstance(config, dict):
            raise ValueError('%s has no transparent_history.settings object' % words[1])
        return words[1], config

    def discovery_problems(self, ex):
        """Read-only: every provider's publisher must serve a compatible discovery document.

        A current query server refuses to synchronize from a publisher that
        answers 404 at the discovery path, so restarting onto it would leave the
        provider unable to follow its publisher.
        """
        problems = []
        for target in self.workers:
            try:
                publisher = self.provider_config(ex, target)[1]['publisher'].rstrip('/')
            except (TypeError, KeyError, ValueError, AttributeError) as error:
                problems.append('%s provider configuration: %s' % (target.key, error))
                continue
            status, body = ex.http_get(target.host, publisher + contract.DISCOVERY_PATH)
            expected = self.discovery_major
            try:
                major = contract.publisher_document_major(status, body)
            except contract.ContractError:
                major = None
            problem_if(major != expected, '%s publisher %s answered discovery %s, not a pir-publisher %s.x '
                       'document; upgrade the publisher first' % (target.key, publisher, status, expected), problems)
        return problems

    def provider_problems(self, ex, key, document):
        """Provider ownership from its own `<shard_dir>/active.json` record (history/live.rs Publication).

        Full holdings own every shard and record no assignment. A recent provider
        records the `assignment.json` it staged inside its publication directory;
        the ready identity must match that assignment's `provider` entry.
        """
        from tools.transparent.lib import provider_assignment
        target = next(t for t in self.workers if t.key == key)
        map_sha256 = document.get('map_sha256')
        try:
            _, config = self.provider_config(ex, target)
            root = config['shard_dir'].rstrip('/')
            active = json.loads(ex.read(target.host, root + '/active.json') or 'null')
            directory = active['directory'].rstrip('/')
            problems = [] if active['map_sha256'] == map_sha256 else [
                '%s active record names map %r, ready serves %r' % (key, active['map_sha256'], map_sha256)]
            problem_if(not directory.startswith(root + '/'), '%s active publication escapes %s' % (key, root), problems)
            if config.get('full_holdings') is True:
                problem_if(active.get('assignment') is not None, '%s full provider records an assignment' % key, problems)
                return problems
            problem_if(active.get('assignment') != directory + '/assignment.json',
                       '%s active assignment is %r, not its staged publication\'s' % (key, active.get('assignment')), problems)
            assignment = json.loads(ex.read(target.host, active['assignment']) or 'null')
            problem_if(assignment['set']['map_sha256'] != map_sha256, '%s assignment names another map' % key, problems)
            entry = [w for w in assignment['workers'] if w['id'] == 'provider']
            expected = {'assignment_sha256': provider_assignment.assignment_digest(assignment),
                        'worker_assignment_sha256': provider_assignment.worker_assignment_digest(assignment, 'provider'),
                        'role': entry[0]['role'], 'replica_group': entry[0]['replica_group'],
                        'assigned_shards': len(entry[0]['shards'])}
        except (TypeError, KeyError, IndexError, ValueError, AttributeError) as error:
            return ['%s: no valid provider active record for map %r (%s)' % (key, map_sha256, error)]
        return problems + ['%s ready %s is %r, its active assignment says %r' % (key, field, document.get(field), value)
                           for field, value in sorted(expected.items()) if document.get(field) != value]

    def problems(self, ex, targets=None):
        problems = self.controller_problems(ex)
        if self.providers:
            problems += self.discovery_problems(ex)
        for target in self.workers if targets is None else targets:
            problems.extend(self.worker_problems(ex, target))
        return problems

    def worker_ids(self):
        return {pinned['ready_identity']['worker_id']: key for key, pinned in self.request['workers'].items()}

    def load_problems(self, ex, check_pin):
        """No latch, and pins naming exactly the binaries the workers run now."""
        load, spec = self.request['load'], self.product['load']
        if load is None:
            return []
        host, root = load['host'], spec['root']
        problems = []
        problem_if(ex.sha256(host, root + '/latched.json') is not None,
                   'continuous load has an unresolved critical latch (%s/latched.json)' % root, problems)
        if check_pin:
            problem_if(ex.sha256(host, root + '/pins.json') != load['pins_sha256'],
                       'load pins.json differs from load.pins_sha256', problems)
        try:
            pins = json.loads(ex.read(host, root + '/pins.json') or 'null')
            ids = self.worker_ids()
            if set(pins) != set(ids):
                return problems + ['load pins %s, workers are %s' % (sorted(pins), sorted(ids))]
        except (TypeError, ValueError) as error:
            return problems + ['load pins.json is unreadable: %s' % error]
        targets = {t.key: t for t in self.workers}
        for worker_id, key in sorted(ids.items()):
            running = ex.probe_unit(targets[key].host, targets[key].unit)['exe_sha256']
            problem_if(pins[worker_id] != running, 'load pins %s to %s but it runs %s' % (worker_id, pins[worker_id], running),
                       problems)
        return problems


class UpgradeDeployer(Deployer):
    """The shared engine with the product refusals under its lock and after each restart.

    Explicit rollback of a recorded History worker transaction with a
    continuous load stops the load, restores the workers and writes pins naming
    the binaries that run; the load stays stopped and its latch and incidents
    are untouched.
    """

    def __init__(self, upgrade, operation, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.upgrade = upgrade
        self.operation = operation
        self.load_was_active = None

    def contract_guard(self, plans, identities, journal):
        if not self.upgrade.providers:
            # These retained workers read local publications validated by the
            # pinned upgrade request. They do not use HTTPS discovery; their
            # authority/private-protocol gates still run through schema_fence.
            return
        super().contract_guard(plans, identities, journal)

    def can_replace_incomplete(self, journal):
        repair = self.upgrade.request.get('repair')
        if (not repair or repair['transaction'] != journal.id or journal.status != 'rollback-failed'):
            return False
        touched = [journal.hosts[index] for index in journal.touched()]
        return bool(touched) and set(repair['predecessors']) == {r['key'] for r in touched} and all(
            r['role'] == 'worker' and r['action'] != 'install'
            and repair['predecessors'][r['key']] == r['previous']['exe_sha256']
            and self.restored_process_running(journal, r, repair['predecessors'][r['key']])
            for r in touched)

    def check(self, record, expected):
        # Worker /health is diagnostic; /ready owns the readiness fields.
        # Use the endpoint already captured in the transaction for both
        # activation and rollback, without changing its recorded unit or URLs.
        verify = record['verify']
        if record['role'] == 'worker' and verify.get('ready_url'):
            record = {**record, 'verify': {**verify, 'health': verify['ready_url'], 'ready_url': None}}
        ok, reason = super().check(record, expected)
        if ok and record['role'] == 'controller':
            # A listening status endpoint can precede publication restoration.
            # Keep polling within the existing role deadline until authority is ready.
            _, problems = self.upgrade.authority_problems(self.ex)
            if problems:
                return False, '; '.join(problems)
        if ok and record['role'] == 'worker' and expected == self.upgrade.request['release']['binary_sha256']:
            # The process can serve on demand before its background warmup
            # finishes. Keep the existing full-warm acceptance gate in the
            # bounded wait instead of failing the immediate post-start check.
            status, body = self.ex.http_get(record['host'],
                                            record['verify'].get('ready_url') or record['verify']['health'])
            try:
                document = json.loads(body) if status == 200 else {}
            except ValueError:
                document = {}
            if isinstance(document, dict):
                warm, target = document.get('warm_runtimes'), document.get('target_runtimes')
                if ((type(warm) is int and type(target) is int and 0 <= warm < target)
                        or (self.upgrade.request['service'] == 'transparent-display'
                            and document.get('warm') is False)):
                    return False, 'background warming has not reached the acceptance target'
            if (self.upgrade.request.get('previous_maps') or self.upgrade.request.get('repair')
                    or self.upgrade.request.get('unready_predecessors')):
                problems = self.upgrade.ready_problems(
                    self.ex, record['key'], record['host'],
                    record['verify'].get('ready_url') or record['verify']['health'])
                if problems:
                    return False, '; '.join(problems)
        return ok, reason

    def wait_verified(self, record, expected):
        # Use the product's existing cold-start budget for both new transactions
        # and recovery of a transaction whose generic worker deadline was shorter.
        if record['role'] == 'worker':
            record = {**record, 'verify': {**record['verify'], 'timeout': self.upgrade.product['worker_warm_seconds']}}
        return super().wait_verified(record, expected)

    def schema_fence(self):
        super().schema_fence()
        if self.operation == 'rollback':
            # Recovery must remain possible when the new process is unhealthy.
            # Keep the pinned configuration and unit contract checks; the shared
            # journal independently checks ownership of every restored change.
            problems = self.upgrade.controller_problems(self.ex, check_authority=False)
        else:
            self.upgrade.require_current(self.operation)
            if self.upgrade.request.get('repair'):
                previous = Journal.load(self.state_dir, self.service.name)
                if previous is None or not self.can_replace_incomplete(previous):
                    raise DeployError('repair requires the exact acknowledged restored processes of the failed rollback')
            problems = self.upgrade.problems(self.ex)
            problems += self.upgrade.load_problems(self.ex, check_pin=True)
        if problems:
            raise DeployError('product state refused under the lock; nothing was changed:\n  ' + '\n  '.join(problems))

    def pause_load(self, journal):
        """Stop the continuous load before restoring workers, recording whether it ran."""
        load = self.upgrade.request['load']
        if load is None or self.load_was_active is not None:
            return
        unit = self.upgrade.product['load']['unit']
        self.load_was_active = self.ex.probe_unit(load['host'], unit)['active_state'] == 'active'
        journal.event('load paused', host=load['host'], unit=unit, was_active=self.load_was_active)
        self.ex.systemctl(load['host'], 'stop', unit)
        self.out('exact-answer load: %s stopped for the restarts' % unit)

    def repin_load(self, journal):
        """Pins naming what the workers run now, written atomically; returns the pins."""
        load, root = self.upgrade.request['load'], self.upgrade.product['load']['root']
        targets = {t.key: t for t in self.upgrade.workers}
        pins = {worker_id: self.ex.probe_unit(targets[key].host, targets[key].unit)['exe_sha256']
                for worker_id, key in sorted(self.upgrade.worker_ids().items())}
        data = (json.dumps(pins, indent=2) + '\n').encode()
        journal.event('load pins', host=load['host'], previous_sha256=self.ex.sha256(load['host'], root + '/pins.json'),
                      new_sha256=hashlib.sha256(data).hexdigest())
        self.ex.write(load['host'], root + '/pins.json', data, 0o644)
        return pins

    def wait_for_controller(self):
        """Let the controller recover from a worker restart within its own readiness budget.

        A warm worker can answer HTTP before the controller retries a failed
        control call. Publication and ownership checks still run after recovery.
        """
        timeout = self.upgrade.controller.role.ready_timeout
        deadline = self.clock() + timeout
        while True:
            _, problems = self.upgrade.authority_problems(self.ex)
            if not problems:
                return
            if self.clock() >= deadline:
                raise DeployError('controller did not resume publication within %ss: %s'
                                  % (timeout, '; '.join(problems)))
            self.sleep(self.poll_seconds)

    def activate(self, journal, index, sha):
        super().activate(journal, index, sha)
        record = journal.hosts[index]
        if self.upgrade.request['component'] == 'workers':
            self.wait_for_controller()
            # A restarted worker must come back owning the controller's current assignment.
            problems = self.upgrade.ready_problems(self.ex, record['key'], record['host'],
                                                   record['verify']['ready_url'] or record['verify']['health'])
            problems += self.upgrade.controller_problems(self.ex)
        else:
            # A restarted controller must keep its contract and every worker its current map.
            problems = self.upgrade.problems(self.ex)
        if problems:
            raise DeployError('publication identity changed after restarting %s: %s' % (record['key'], '; '.join(problems)))

    def rollback_journal(self, journal, force=False):
        component = {(t.host, t.unit) for t in self.targets}
        if any((r['host'], r['unit']) not in component for r in journal.hosts):
            raise DeployError('transaction %s changed units outside this request\'s %s component'
                              % (journal.id, self.upgrade.request['component']))
        explicit = self.operation == 'rollback' and self.upgrade.request['component'] == 'workers'
        if explicit:
            self.pause_load(journal)
        super().rollback_journal(journal, force)
        if explicit and self.load_was_active is not None:
            pins = self.repin_load(journal)
            self.out('exact-answer load: %s stays stopped after rollback; pins %s; start it after the exact gate'
                     % (self.upgrade.product['load']['unit'], json.dumps(pins, sort_keys=True)))
