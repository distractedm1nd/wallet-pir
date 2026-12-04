# Unified publisher

`pir-publisher` is one process that runs any configured subset of Enhance,
Status, Transparent history, transaction-detail and Receiver publishing. Its
management server owns listener binding and process shutdown. For Status, Enhance,
History and transaction details, the host also owns the preparation sequence and
publication scheduler. Product libraries supply chain acquisition, journals,
material construction, semantic checks and guarded authority updates. Products do not wait for a common publication height.

## Source and dependency ownership

The publisher host lives at `src/pir-publisher`. Each product publisher lives
beside that product's query server: `src/enhance/enhance-publisher`,
`src/status/status-publisher`, `src/transparent/transparent-publisher`, and
`src/receiver/receiver-indexer`. Those packages keep their existing names.
`src/shared/pir-pipeline` is the shared lifecycle library: it also owns the
publication engine, the transport-free chain follower and the live and backfill
ingestion schedulers, so products and fast tests use them without the host or a
node stack. `src/shared/pir-node-rpc` is the bounded node JSON-RPC transport
(credentials, deadlines, response bounds, batches) with no chain decoding;
`zakura-server-chain` builds its `NodeClient` on it and the root follower uses it
alone. `src/shared` otherwise holds shared libraries only. `src/receiver/receiver-store` holds the
indexer's SQLite stores. History and transaction details remain separate modes
of `transparent-publisher`. Enhance, Status, and Transparent wallet-client and
chain-fixture regressions run with the host, not as a second copy of that stack
on each product crate.

Query serving is the separate [query-server host](query-server.md) at
`src/pir-query-server`. Product query libraries remain under their product
directories. Serving libraries must not depend on publisher packages. Shared
protocol, verification and runtime libraries remain under `src/shared`. The
pipeline depends only on Tokio: its HTTP adapter is
generic over a product's router, and the application supplies the actual server.

`pir-publisher` compiles a product only when that product's Cargo feature is
enabled: `enhance`, `status`, `transparent-history`, `transparent-detail`, or `receiver`. History and transaction-detail publishing compile independently. `native-reinspiring`
selects native packing for Enhance and Status and does nothing unless that
product feature is also enabled. The publisher host has no CUDA feature. A
configuration section for a product that was not compiled is rejected.

This layout changes no wallet protocol, record codec, publication identity,
journal, database or runtime-cache format. Maintenance is available through
root subcommands; the product crates have no standalone executables. Crate relocation does not relocate deployed data or change upstream
wallet-libraries revisions.

The binary composes product service facades into `PublisherDefinition` values.
Each definition declares listeners, writable paths and readiness probes, and owns
a startup factory. Static checks inspect those declarations without opening
credentials or product state. The generic `run_registered` host reserves all
listeners before starting any factory; it contains no product-specific routing,
controller settings or readiness response schemas.

`pir-publisher::publisher::PublisherEngine` executes build, store, verify and
candidate assembly in that order. Its prepared token retains the product's
borrowed state or preparation permit. Commit rechecks the exact source, checks
local invalidation and shutdown again after the await, then enters the product's
guarded durable update. Preparation alone grants no distribution authority.

The contracts live below products in `pir-pipeline::publisher`: `Publication`
supplies bounded material and state operations; `Publisher` supplies input,
wake conditions and failure policy. The root injects its executor into product
construction, so production and integration callers use the same sequence
without a normal dependency from product libraries back to the host. Product
code keeps its algorithms, codecs, settings, routes and recovery rules; the
root contains no product implementation modules. The common file verifier in
`pir-publication` reuses exact-file evidence without weakening semantic checks.

The engine finishes started operations before observing a service stop and
always runs the product drain. Filters retain the ingestion-only pipeline;
Receiver uses the root ingestion scheduler while retaining its existing table
preparation and serving mechanisms.

## Configuration and local use

Build the native CPU application used by the deployed protocols:

```sh
cargo build --locked --profile release-fast -p pir-publisher \
  --features enhance,status,transparent-history,transparent-detail,receiver,native-reinspiring
pir-publisher --config /etc/wallet-pir/publisher.json --check
pir-publisher --config /etc/wallet-pir/publisher.json
```

The [all-product example](../tools/deploy/publisher/publisher.example.json)
is a typed configuration example, not a production inventory. Replace its
addresses, state paths, bootstrap inputs, inventories, public Status salt and
release identity with the operator's existing values. Preserve each product's
extraction and confirmation policy; all products use the root node credentials.

The five product sections are `enhance`, `status`, `transparent_history`,
`transaction_details` and `receiver`. Each has `enabled` and `settings`.
Omitted sections are disabled. A disabled section may omit settings and starts
no task, opens no store and reads no credential. Product settings retain their
existing names and semantics; non-optional settings must be explicit. Receiver
is continuous, and Enhance's embedded Status setting is replaced
by the separate Status section. No configuration reload is performed.

The root `chain` section (`rpc_url`, `rpc_cookie` or explicit `no_auth: true`
for Receiver-only nodes, and `poll_ms`, default
1000) names the one node every chain-following product reads. Point
`rpc_cookie` at the node's own cookie file, not a systemd credential copy: the
node writes a new cookie when it restarts, and the publisher rereads the file
after a refused call to pick it up. Enhance, Status,
Transparent History and Transparent Filters require it and no longer accept
their own node endpoint, cookie or polling settings (`zakura_rpc_url`,
`zakura_cookie`, `poll_seconds`, `rpc_url`, `rpc_cookie`, `cookie`). Transaction
details also use the root follower and require the root chain settings.
Receiver also requires it. Its service settings no longer accept `rpc_url`,
`cookie`, `no_auth`, `poll_seconds`, `serve`, `start_height`, or `end_height`.
Receiver always starts at Ironwood activation and targets two confirmations
by default (`depth`); canonical committed progress above that target is kept.
Its independent canonical guard consumes root observations while tables prepare.

### Root chain following

When a chain-following product is enabled, the host runs one follower that
reads the node's genesis and tip once per pass and delivers every pass,
including an unchanged tip. Each such product supplies its journal's writer
operations through its registration; the host runs a live scheduler and a
separate backfill scheduler over that one writer. On every pass the live
scheduler compares the journal's own durable checkpoints with the node, so a
restart or a skipped pass cannot hide a reorg. Before removing any orphaned
blocks it lets the product withdraw publications that depend on them. Short
gaps extend live; longer gaps go to the backfill scheduler, which commits
bounded batches toward a fixed target and releases the writer between batches
so reorg withdrawal stays responsive. A product offers new publication work
only after its coverage equals the observed tip. A node behind the journal
removes nothing. Existing journals are opened in place and resume at their
committed coverage; at an unchanged tip no block is read or rewritten.

`--check` parses and validates the configuration, listener declarations and
writable paths. It neither reads credentials nor contacts nodes or workers,
opens stores or binds sockets. It cannot establish input validity or readiness.
Credential values must never appear in configuration: use installed credential
files or the existing runtime environment. Receiver's optional partner feed
still reads `NEAR_INTENTS_EXPLORER` at runtime. The service optionally reads
`/etc/wallet-pir/publisher.env` for those existing environment settings, including
`ENHANCE_INTERNAL_TOKEN`. Install that file with restricted permissions from
Infisical; never commit its contents.

## HTTP and supervision

All enabled listener addresses are reserved before any publisher starts. Keep
existing loopback proxy listeners, private control/artifact listeners and public
edge rules. Listeners need distinct fixed private or loopback addresses;
management is loopback only. The application does not move public routes or
make control routes public. It uses the existing product routers and admission
rules without a new public API or protocol prefix.

The management listener exposes `/health` and `/ready`. Health reports each
product's lifecycle state and observed readiness; it remains available when a
product fails. `/ready` answers 503 unless every enabled product passes its
product probes. Running a task alone does not establish readiness. Existing
product health and metrics endpoints retain their response contracts. An empty
configuration is useful for management diagnostics and has no product work.

### Service discovery

The management listener also serves `GET /.well-known/pir-service-discovery`
with `{"service":"pir-publisher","version":"1.0.0"}` and `Cache-Control:
no-store`. The version comes from the
[`pir-service-discovery`](../src/shared/pir-service-discovery/README.md) crate
the publisher is built with; there is no configuration override. Query servers
that synchronize over HTTPS (Transparent history and transaction details) read
it from the configured publisher origin before they start and before every
synchronization pass, and refuse to start without it.

This is a cutover: before upgrading those query servers, the publisher's HTTPS
edge must proxy exactly that path, for `GET` only, to the management listener.
Do not proxy `/health`, `/ready` or any other management or control route. The
document is compatibility metadata only; it is not health and grants no
publication authority.

Status retains a bounded dedicated runtime and prepares material on its own
rayon pool, two threads unless `STATUS_PREPARATION_THREADS` sets another count,
so its rebuilds neither wait behind other products' preparation on the global
pool nor delay it. Receiver also uses a dedicated
runtime thread because its SQLite connections belong to their owner thread.
Other product tasks remain independently scheduled with existing preparation
and admission limits. These are scheduling boundaries, not process memory
isolation: an out-of-memory kill affects every enabled product.

A terminal product error stops that product without automatically reopening its
state; ordinary failures retain the product's retry policy. History withdraws
its public authority on fatal input failure. Status permanently fences admission
when its source task exits. Receiver keeps its canonical guard active while
publication completes. Transaction-detail halts retain their persisted reason
and status endpoint; shutdown waits for background builds and transports before
releasing their owner locks. Unexpected task panics stop the unified process
rather than attempting recovery over potentially unfinished work.

SIGINT and SIGTERM request cooperative shutdown. Publishers finish their current
publication operations and stop owned auxiliary tasks before releasing state.
History candidate preparation is the exception: the candidate build checks the
stop request before each journal block and each shard that block completes;
source-set verification before each revision, each 1 MiB read of a hash and
route checks; runtime preparation between segments; and inventory finalization
before each file, each 1 MiB read and each runtime self-check. A stopped
candidate is abandoned as a normal outcome without beginning activation or
changing the active publication; the build writes no map, and an interrupted
hash records no evidence or receipt. Display stops the same way while it
restores its saved distribution at startup (verification, row checks, runtime
segments, finalization) and between the recent-shard build, candidate write and
runtime preparation of a cycle. Blocking work is awaited before state is released:
the unit already running when the stop arrives, one shard's files, one runtime
build or self-check, or one Display recent-shard build or runtime preparation, finishes
first. Activation that has begun still completes; inventory preparation is
already complete at that boundary.
Application lock files for Enhance, Status and Receiver prevent two updated
processes from owning the same state. Older binaries do not know these locks:
operator cutover must stop their services first. Do not forcibly remove locks
or start a replacement while the previous process is still stopping.

## Autonomous Status HTTPS publication

Status captures complete source observations independently of consumers, prepares
worker database units and router packing material on the publisher, and offers
`/provider/status/v1/` behind the existing TLS edge. Its private configuration
keeps `state_dir`, `salt_hex`, `window_blocks` and `private_listen`; worker/router
control origins are removed. It never waits for consumer acknowledgments.

Only a verified source observation supplies a new timestamp. Immutable artifacts
and prepared allocations are reused across unchanged observations. Identical
observations keep the current publication until it is five seconds old, then
refresh it from a newly checked observation; changed data, anchors and recovery
publish immediately. This avoids replacing authority on every source poll while
consumers finish their live checks. Query servers independently fetch,
verify, load and activate material through `pir-sync-manager`; Status no longer
uses publisher heartbeats. The twenty-second wallet observation-age limit is
unchanged. See [Status distribution](status/status_distributed.md).
This describes source capability, not a production cutover record.

## Transparent HTTPS publication

History and transaction details always publish full prepared publications over
HTTPS. Runtime preparation and the distribution API are unconditional, and the
publisher never contacts, prepares or activates query servers. History has no
fleet command, fleet configuration or shadow mode; transaction details has no
workers file and publishes only from its live node (`rpc_cookie` is required).
The retired `http_only`, `distribute_prepared`, `ship_runtimes`, `shadow`,
`fleet_command` and `fleet_config` History settings and the `http_only`,
`ship_runtimes`, `workers`, `mode`, `blocks_per_step`, `step_interval_ms`,
`replay_end`, `exit_when_idle` and `trust_sealed` transaction-detail settings are rejected at
startup. Installed settings must already use the current format. Ordinary updates
preserve every product setting exactly; the original configuration remains in
the deployment journal for rollback.
The publisher still needs its existing journal, initial publication or display
controller root, node access and durable state. It finalizes data without waiting
for consumers, and refuses to publish incomplete prepared material.

History and Display finalization list a source table with the digest their
verified set proved when this process hashed that same file and its device, inode, length,
modification and change times are unchanged; any other table is hashed again,
and every listed table must match its manifest digest. A runtime self-check
reads its source rows under the same rule. Runtimes use the same exact-file evidence: unchanged objects are neither
rehashed nor loaded again after this process has verified and self-checked them.

Both products store large immutable files once in `.objects/`, with checked
relative references from publication directories. Runtime preparation verifies
source tables and runtimes before publication. Active views and HTTP readers
retain their publication directories while collection removes only unowned
material. Object installation and reference creation hold a shared store lock;
collection holds its exclusive lock throughout the reference scan and deletion.

Storage conversion and historical ownership/HTTPS cutover commands are retired.
This tool version requires current publication roots with completed storage-layout
records and current four-product configuration. It does not translate legacy
settings or load historical migration requests for recovery.

Storage migration, old-root retirement and retained-root cleanup used the pinned
migration package. Retain the original package, requests and evidence for
historical inspection. Deployment, restart and rollback to the immediate
predecessor go through `pir-deploy` (see [Updating the unified
coordinator](#updating-the-unified-coordinator)).

Transaction-detail activation first saves a durable intent containing the next
restart record and HTTP authority, then commits both records before switching the
in-memory view. Startup completes any intent under the root lock before opening
state or collecting files. Recovered material still needs preparation and a live
chain check before serving.

History keeps `/provider/v1/`. Display offers the same discovery/immutable-file
pattern under `/provider/txid/v1/`, with a distinct inventory schema. Each product
has its own revision and live canonicality checks. These are distribution APIs;
the wallet's `/v2/` routes, payloads and protocol identities are unchanged.
A TLS edge may expose both distribution prefixes from one origin while the
products retain separate loopback listeners.

For complete local history, run `pir-query-server --config FILE` with a
`transparent_history` section whose settings name `"publisher": "<HTTPS-origin>"`,
its existing managed settings and `"full_holdings": true`, without an archive
upstream. For display, run a separate `pir-query-server --config FILE` with a
`transaction_details` section: `"role": "combined"`, `"publisher"`, an absolute
`"state_dir"`, `"publisher_network": "main"` and `"publisher_genesis"`, with an
optional `"publisher_ca"` PEM file. See [Query server host](query-server.md#transparent).
Both processes need explicit cache and download budgets sized for their complete
holdings, including active/candidate overlap. Full holdings are not a claim that
production history fits on one machine.

Each consumer owns a separate durable directory. It downloads missing immutable
objects, verifies and warms a new serving view, rechecks publisher authority,
then persists and atomically activates it. Required runtimes include archives;
missing or invalid files never trigger a local PIR build. A failed ordinary
update preserves a valid predecessor. Restart reuses verified completed files
but still requires fresh HTTPS authority; cached bytes alone cannot start a
wallet listener. `/v1/provider-status` is private operational status, separate
from wallet routes. Synchronization runs independently of wallet requests.
A withdrawal observed during preparation fences affected active and retained
views immediately, even when the incoming candidate has different revision
identities. Every authority recheck also validates the exact anchors of active
and retained views before rejecting a superseded candidate. This fences orphaned
answers when a consumer skips a withdrawal and sees the recovered canonical
publication directly; a still-canonical predecessor remains available. A display publisher restarted after a recent reorg leaves its saved
noncanonical view unpublished while normal journal reconciliation rebuilds it;
invalid material, a different chain identity or RPC failures still refuse startup.

Journal reuse is independent of distribution state. Existing version-2 journals
retain fixed 87-byte records when appended; version-3 journals retain their
length-prefixed records. Version-2 metadata is restored from committed display
source sidecars when available and otherwise remains unknown. Existing source
sidecars must be copied with the journal. Unsupported metadata, a different
chain identity or a different start height is refused without moving data aside.
No conversion, journal consolidation or historical re-ingestion is part of this
prototype. Derived publications and prepared runtimes may be rebuilt locally
from the retained source data.

Qualification must include complete, consistent production snapshots and the
unchanged current released wallet at its existing origin with valid TLS. Synthetic
HTTPS tests and client-library tests do not establish either gate. Never run a
second writer against a live journal or test against a real wallet database.

## Release and deployment preparation

The `pir-publisher` artifact is built in the native CPU release lane and contains
the binary, example configuration, unit template and opt-in descriptor. Its
release revision and checksums are verified through the existing artifact
resolver. No CUDA build is required to run the CPU publisher.

The [descriptor](../tools/deploy/publisher/services.toml) represents the shared
process once as service `publisher`, role `server`. The inventory tool reads it with
`wallet-pir-deploy.py --descriptors tools/deploy/publisher/services.toml fleet`.
The existing default fleet registry and product worker inventories are unchanged.
The unit reads operator-managed `/etc/wallet-pir/publisher.json`; the example
must never replace a live configuration automatically. Binary rollouts of the
publisher use `pir-deploy publisher <sha>`; the descriptor is not an automatic
consolidation of old fleet inventories.

The deployment inventory's `services.publisher` entry must contain one server,
`vars.management_listen`, a `managed_products` list matching enabled sections,
and an `exact_check` that runs the existing independent encrypted-answer probes
for every enabled product. Inventory loading rejects standalone publisher roles
for those products in the same inventory. Separate inventories cannot discover
one another: the operator must review the full live fleet for old owners.

Before any production activation:

1. Capture fresh units, configuration, process identities, chain sources,
   private/public addresses, probes and current publication state.
2. Map existing writable paths and worker/artifact origins into the unified
   configuration. Retain schemas, runtime-shipping policy and publication modes.
3. Review enabled products against `managed_products`, credential access,
   memory/cpu headroom and every product's existing qualification requirements.
4. Stage the configuration and run its static check, then `pir-deploy --dry-run
   publisher <sha>`. Prepare initial unit/configuration installation explicitly;
   binary deployment is not data migration.
5. Obtain production approval. Stop the old owners before the unified process
   acquires state. Install through the locked deploy tooling, with existing
   public edges and query-worker placement preserved.
6. Check aggregate readiness, each product's publication/canonicality and the
   independent encrypted-answer probes. Report deployment status and rollback.
7. To reverse the cutover, first stop and join the unified process, then restore
   the retained standalone unit configurations and binaries over the unchanged
   data formats. Rerun all affected probes.

Receiver currently runs on another host. Enabling it on the coordinator needs a
separately reviewed relocation of its index, witnesses, provider state,
credentials, node access and serving edge. This implementation does not perform
that relocation, modify DNS or change any production host.

## Updating the unified coordinator

Every publisher update is a build release rolled with
[`pir-deploy`](operations.md#deploying-a-build): `pir-deploy publisher <sha>` when the
release keeps the live contract major, and `pir-deploy product <group> <sha>
--breaking` or `pir-deploy all <sha>` when it changes it, so every consumer moves
with the publisher. `pir-deploy --dry-run publisher <sha>` checks the new binary
against the host's configuration and probes the running service first. If the new
process does not become ready and pass `pir-probe`, `pirctl` restores the previous
release; `pir-deploy rollback publisher` does the same later.

A binary update keeps the installed configuration, unit, sandbox, environment
files and resource limits; change those through the host's configuration, not the
release. Native startup validates the active publication's existing
`history-restore.json` and its authority before serving, then verifies bodies in
the background; without that record it performs full preparation.

The one-time Receiver adoption into the shared publisher (reingestion, authority
handover and edge switch) is complete and its tooling is retired. Receiver now
publishes from the shared publisher; later updates keep it enabled.

Private control changes require the publisher, Enhance packing router and query
ingress to change together: deploy them from the same release with `--breaking` or
`all`. Ordinary publisher updates do not restart Transparent workers. Publisher
updates do not deploy GPU artifacts or replace production-snapshot, native-wallet
and sustained-service qualification.

The APM sidecar must match the wallet ownership change: its init and query
metrics come from query ingress, while publisher health and publication metrics
stay on the publisher. Update it with `pir-deploy product monitoring <sha>`, which
keeps its unit arguments, credential files and durable incident/delivery state.
Acceptance requires fresh monitoring coverage; a stale sidecar can report missing
init coverage despite correct wallet answers.

## Fast branch builds

`pir-deploy` installs only published `build-<sha12>` releases. To deploy a branch,
dispatch the Release workflow on it (`gh workflow run release.yml --ref <branch>`),
then roll that commit's release with `pir-deploy --dry-run` and the mode you need.
These are unqualified branch artifacts: readiness and the release's `pir-probe`
answers remain required; a full integration campaign is not part of this iteration.

## Product libraries and commands

`enhance-publisher`, `status-publisher` and `transparent-publisher` are libraries
with no executable targets. Build and run `pir-publisher` for publishing and
maintenance. Its independent product features are `enhance`, `status`,
`transparent-history`, `transparent-detail` and `receiver`; defaults enable none.
The two Transparent features select separate configuration sections and owners.

Long-running services use `pir-publisher --config FILE`. Existing history and
display settings live under `transparent_history.settings` and
`transaction_details.settings`. The former per-block `transparent_filters`
section is removed, and a configuration that still names it is refused; delete
it, and the filter unit that ran it, before upgrading.

Maintenance uses root subcommands:

| Former executable | Root command |
|---|---|
| `enhance-pir-server` | `pir-publisher enhance` |
| `status-pir` | `pir-publisher status` |
| `shard-publish` | `pir-publisher publish-history` |
| `transparent-event-ingest` | `pir-publisher ingest-events` (requires `rocksdb-reader`) |
| `txid-display-controller` offline commands | `pir-publisher detail` |
| `transparent-publisher --check-shard-dir` | `pir-publisher verify-filters --shard-dir DIR` |

The standalone history controller and display `run` command are removed. Their
services run through the root configuration and publish live over HTTPS.
No executable aliases or data conversion are needed. Install the matching binary,
configuration and unit together through the supported deployment tooling.
