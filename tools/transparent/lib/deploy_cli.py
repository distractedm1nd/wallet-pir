"""Transparent provider, display and qualification adapters for the deploy CLI.

The product owns these command families and their existing recovery journals.
Ordinary product imports are distinct from explicitly pinned source validation.
"""
from importlib import import_module
import json
from pathlib import Path
import shlex
import sys

from wallet_pir_ops.paths import ROOT
from wallet_pir_ops.deploy import descriptors
from wallet_pir_ops.deploy.engine import DeployError

TXID_DISPLAY = ('plan', 'preflight', 'deploy', 'status', 'stop', 'rollback', 'retire', 'ingest-start',
                'ingest-status', 'ingest-stop', 'bootstrap', 'verify', 'measure-start', 'measure-stop')
TXID_DISPLAY_PHASES = ('stage', 'workers', 'route', 'controller')
BINARY_UPGRADE = ('plan', 'preflight', 'baseline', 'deploy', 'status', 'rollback')
ALERT_ACTIVATION = ('plan', 'preflight', 'deploy', 'status', 'rollback', 'test')
LOAD_REPAIR = ('plan', 'preflight', 'deploy', 'status', 'rollback')
PROVIDER_MAINTENANCE = ('plan', 'preflight', 'deploy', 'status')


def register(commands):
    for name in PROVIDER_MAINTENANCE:
        command = commands.add_parser('transparent-provider-maintenance-' + name,
                                      help='pinned recent-provider quiescence, offline collection and unchanged resume')
        command.add_argument('--request', required=True)
        command.add_argument('--request-sha256', required=True)
        if name == 'deploy':
            command.add_argument('--expect-plan-sha256', required=True)
        if name in ('plan', 'preflight'):
            command.add_argument('--output', help='private file containing the complete reviewable plan and deletion manifest')
    for name in TXID_DISPLAY:
        command = commands.add_parser('txid-display-' + name, help='txid display proof of concept beside history')
        command.add_argument('--request', required=True)
        command.add_argument('--request-sha256', required=True)
        if name in ('deploy', 'ingest-start', 'bootstrap', 'verify', 'measure-start', 'retire'):
            command.add_argument('--expect-plan-sha256', required=True)
        if name == 'deploy':
            command.add_argument('--phase', choices=TXID_DISPLAY_PHASES, required=True)
            command.add_argument('--archive', help='stage: the CI transparent-txid-display bundle')
            command.add_argument('--publication-map-sha256', help='workers: the bootstrap candidate map')
            command.add_argument('--replace-active',
                                 help='workers: the map of the lineage a fresh one replaces on each worker')
        elif name == 'plan':
            command.add_argument('--render-dir', help='also write every rendered file here for review')
        elif name == 'rollback':
            command.add_argument('--transaction')
        elif name == 'ingest-start':
            command.add_argument('--smoke', action='store_true', help='ten blocks into a separate directory')
        elif name == 'bootstrap':
            command.add_argument('--start-height', type=int)
            command.add_argument('--through-height', type=int)

    for name in BINARY_UPGRADE:
        command = commands.add_parser('transparent-binary-' + name,
                                      help='worker binary upgrade under the unified publisher; status and '
                                           'rollback of recorded standalone-controller transactions')
        command.add_argument('--request', required=True)
        command.add_argument('--request-sha256', required=True)
        if name in ('preflight', 'deploy'):
            command.add_argument('--binary', help="local binary of the request's component; omit when already staged")
        if name == 'preflight':
            command.add_argument('--stage', action='store_true',
                                 help='under the lock, upload the immutable release directory and run its self-check')
        if name == 'deploy':
            command.add_argument('--skip-exact-check', action='store_true')
        if name == 'rollback':
            command.add_argument('--transaction')
            command.add_argument('--force', action='store_true')

    for name in ALERT_ACTIVATION:
        command = commands.add_parser('transparent-alerts-' + name,
                                      help='locked pir-apm upgrade and Transparent/txid/monitor alert-mode activation')
        command.add_argument('--request', required=True)
        command.add_argument('--request-sha256', required=True)
        if name in ('preflight', 'deploy', 'test'):
            command.add_argument('--binary', help="local pir-apm binary of the request's release; omit when already staged")
        if name == 'rollback':
            command.add_argument('--transaction')
            command.add_argument('--force', action='store_true')
        if name == 'test':
            command.add_argument('--component', choices=('apm', 'monitor'), required=True)

    for name in LOAD_REPAIR:
        command = commands.add_parser('transparent-load-repair-' + name,
                                      help='locked reinstall of the stopped History continuous load script')
        command.add_argument('--request', required=True)
        command.add_argument('--request-sha256', required=True)
        if name == 'deploy':
            command.add_argument('--expect-plan-sha256', required=True)
        if name == 'rollback':
            command.add_argument('--transaction')
            command.add_argument('--force', action='store_true')


def dispatch(args, executor=None, out=print, **options):
    if args.command.startswith('transparent-provider-maintenance-'):
        from wallet_pir_ops.bundle import check_installed
        from wallet_pir_ops.deploy.remote import SSHExecutor
        module = import_module('tools.transparent.lib.provider_maintenance')
        if not args.inventory:
            raise DeployError('pass --inventory or set WALLET_PIR_DEPLOY_INVENTORY')
        request = module.load_request(args.request, args.request_sha256)
        if args.command.endswith('-deploy'):
            check_installed(mutation=True, revision=request['git_sha'])
        inventory = descriptors.load_inventory(args.inventory)
        services = descriptors.load_descriptors(args.descriptors)
        return module.run(args, executor or SSHExecutor(inventory), out, inventory, services, **options)
    if args.command.startswith('transparent-binary-'):
        return binary_upgrade(args, executor, out, **options)
    if args.command.startswith('transparent-alerts-'):
        return alert_activation(args, executor, out, **options)
    if args.command.startswith('transparent-load-repair-'):
        return load_repair(args, executor, out, **options)
    if not args.inventory:
        raise DeployError('pass --inventory or set WALLET_PIR_DEPLOY_INVENTORY')
    if args.command.startswith('txid-display-'):
        module = import_module('tools.txid.lib.txid_display_poc')
        return module.main(args, descriptors.load_inventory(args.inventory), out, executor=executor, **options)
    raise DeployError("unknown Transparent operation: " + args.command)


def alert_activation(args, executor, out, lock=None, sleep=None, clock=None, **_options):
    """`transparent-alerts-*`: the locked APM and monitor alert activation."""
    from wallet_pir_ops.bundle import check_installed
    from wallet_pir_ops.deploy.remote import SSHExecutor
    module = import_module('tools.transparent.lib.alert_activation')
    if not args.inventory:
        raise DeployError('pass --inventory or set WALLET_PIR_DEPLOY_INVENTORY')
    request = module.load_request(args.request, args.request_sha256)
    if not args.command.endswith(('-plan', '-preflight', '-status')):
        check_installed(mutation=True, revision=request['apm']['release']['git_sha'])
    inventory = descriptors.load_inventory(args.inventory)
    timing = {k: v for k, v in (('sleep', sleep), ('clock', clock)) if v is not None}
    return module.run(args, executor or SSHExecutor(inventory), out, inventory, lock=lock, **timing)


def load_repair(args, executor, out, **options):
    """`transparent-load-repair-*`: the locked continuous load script repair."""
    from wallet_pir_ops.bundle import check_installed
    from wallet_pir_ops.deploy.remote import SSHExecutor
    module = import_module('tools.transparent.lib.load_repair')
    if not args.inventory:
        raise DeployError('pass --inventory or set WALLET_PIR_DEPLOY_INVENTORY')
    request = module.load_request(args.request, args.request_sha256)
    if args.command.endswith('-deploy'):
        # The installed script is this operations release's own copy.
        check_installed(mutation=True, revision=request['script']['git_sha'])
    inventory = descriptors.load_inventory(args.inventory)
    return module.run(args, executor or SSHExecutor(inventory), out, inventory, **options)


def binary_upgrade(args, executor, out, **options):
    """`transparent-binary-*`: the shared engine on the request's component with product refusals."""
    from wallet_pir_ops.bundle import check_installed
    from wallet_pir_ops.deploy.engine import file_sha256
    from wallet_pir_ops.deploy.lifecycle import Lifecycle
    from wallet_pir_ops.deploy.remote import SSHExecutor
    module = import_module('tools.transparent.lib.binary_upgrade')
    action = args.command.removeprefix('transparent-binary-')
    if not args.inventory:
        raise DeployError('pass --inventory or set WALLET_PIR_DEPLOY_INVENTORY')
    request = module.load_request(args.request, args.request_sha256)
    release = request['release']
    if action in ('deploy', 'rollback') or getattr(args, 'stage', False):
        # Every binary change names the installed operations package's revision.
        check_installed(mutation=True, revision=release['git_sha'])
    services = descriptors.load_descriptors(args.descriptors)
    inventory = descriptors.load_inventory(args.inventory)
    executor = executor or SSHExecutor(inventory)
    upgrade = module.Upgrade(request, services[request['service']], inventory, services.get('publisher'))
    targets, component = upgrade.component(executor)
    upgrade.require_current(action)
    deployer = module.UpgradeDeployer(upgrade, action, component, inventory, executor, args.state_dir, args.baseline,
                                      out=out, **options)
    # The baseline records both components, so either transaction is covered;
    # a unified publisher is not a component of this transaction.
    both = upgrade.workers + ([] if upgrade.unified else [upgrade.controller])
    deployer.targets = both if action == 'baseline' else targets
    workers = upgrade.workers
    sha, binary = release['binary_sha256'], getattr(args, 'binary', None)
    if binary and file_sha256(Path(binary).resolve()) != sha:
        raise DeployError('--binary does not hash to release.binary_sha256')
    out('release: %s git %s binary %s as %s; publication: %s'
        % (request['component'], release['git_sha'], sha, component.release_binary(sha),
           json.dumps(request['publication'], sort_keys=True)))
    if action == 'status':
        Lifecycle(deployer).status()
        problems = upgrade.problems(executor, workers) + upgrade.load_problems(executor, check_pin=False)
    elif action == 'baseline':
        deployer.capture_baseline()
        problems = []
    elif action == 'rollback':
        Lifecycle(deployer).rollback(args.transaction, args.force)
        problems = upgrade.problems(executor, workers) + upgrade.load_problems(executor, check_pin=False)
    elif action == 'deploy':
        Lifecycle(deployer).deploy(sha, binary, {'request_sha256': args.request_sha256, 'git_sha': release['git_sha']},
                                   skip_exact_check=args.skip_exact_check)
        problems = upgrade.problems(executor, workers) + upgrade.load_problems(executor, check_pin=False)
    else:
        result = Lifecycle(deployer).inspect(action, sha, binary, stage=getattr(args, 'stage', False))
        problems = (list(result.problems) + upgrade.problems(executor, workers)
                    + upgrade.load_problems(executor, check_pin=True))
    if action in ('plan', 'preflight', 'status'):
        for line in module.notification_state(executor, request['controller']['host'], request['service']):
            out(line)
    for problem in problems:
        out('problem: ' + problem)
    if action in ('plan', 'preflight', 'deploy'):
        out('rollback: ' + shlex.join([sys.executable, str(ROOT / 'tools/scripts/wallet-pir-deploy.py'), '--inventory',
                                       args.inventory, '--state-dir', args.state_dir, 'transparent-binary-rollback',
                                       '--request', args.request, '--request-sha256', args.request_sha256]))
    return 1 if problems else 0
