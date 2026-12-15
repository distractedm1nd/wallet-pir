# Transparent PIR deployment

## Bootstrap Transparent History v13

Start with an empty journal and publication root. History reads journal v4
(`key_kind || key_len || key_bytes`) and publishes `transparent-shard-v13`
with `FLAG_PQ`. It rejects older journals and shard manifests. Use matching
wallets and new query-server state and cache directories. See [status](status.md)
for live state and [remaining work](remaining-work.md) for open gates.

### Build and ingest from genesis

Pin the reviewed source commit and merged wallet-libraries revisions. Use a
mainnet archive node that retains raw transactions and transparent indexes.
Build against the node's Zakura revision. Set `STATE` to its cache root,
`COOKIE` to its RPC cookie file and `RPC` to its RPC URL. Pick a finalized
height `ANCHOR`. Record its hash and header time independently at the node.
Check free space for the journal, publication and subsequent revisions on the
actual filesystems. Keep a single writer per journal.

```sh
set -eu
SHA=$(git rev-parse HEAD)
JOURNAL=/srv/transparent-activity/full-v4/journal
ROOT=/srv/transparent-activity/full-v13/publications
PUBLICATION="$ROOT/initial-$ANCHOR"
REPORTS="/srv/transparent-activity/full-v13/checks-$ANCHOR"
mkdir -p "$ROOT"
mkdir "$REPORTS"
cargo build --locked --release -p pir-publisher -p transparent-tools \
  --features pir-publisher/rocksdb-reader,pir-publisher/transparent-detail,transparent-tools/rocksdb-reader \
  --bin pir-publisher --bin shard-cutoff --bin event-spotcheck --bin shard-verify --bin quality-canary
export PATH="$PWD/target/release:$PATH"
pir-publisher ingest-events --state-dir "$STATE" --data-dir "$JOURNAL" \
  --start-height 0 --stop-height "$ANCHOR"
```

Always pass `--start-height 0`, including when resuming a checkpoint.
The reader reopens its RocksDB secondary every 4,096 blocks to follow live
compaction. For a static snapshot, pass `--state-window-blocks 0` to reuse
the same reader and cache for the whole ingest.
The CLI defaults to Ironwood activation. If you run Transaction Details,
repeat the ingest with `--txid-display` and a separate fresh `--data-dir`.
Its controller needs its own v4 journal and display sidecars.

### Check events and publish both tiers

Set `HEIGHTS` to comma-separated heights for known spends and outputs.
Include PQ activity, v7 explicit fees, shielded balances and NSM burns where
the chain has them. Record absent cases and run them in the PQ test campaign.
Stop on any mismatch or change to the pinned anchor. Keep the six-month
boundary from `cutoff.height` for this publication lineage.

```sh
event-spotcheck --data-dir "$JOURNAL" --through "$ANCHOR" --heights "$HEIGHTS" \
  --zakura-rpc-url "$RPC" --zakura-cookie "$COOKIE" --source-sha "$SHA" \
  --out "$REPORTS/spotcheck.json"
shard-cutoff --data-dir "$JOURNAL" --state-dir "$STATE" --anchor-height "$ANCHOR" \
  --months 6 --archive-geometry decoupled-32k-32k --source-sha "$SHA" \
  --out "$REPORTS/cutoff.json"
RECENT=$(jq -er .cutoff.height "$REPORTS/cutoff.json")
pir-publisher publish-history --data-dir "$JOURNAL" --output "$PUBLICATION" \
  --through "$ANCHOR" --recent-from "$RECENT" --recent-geometry decoupled-2k-8k \
  --archive-geometry decoupled-32k-32k --range-profile zcash-transparent-range-v2 \
  --directory-choice all --zakura-rpc-url "$RPC" --zakura-cookie "$COOKIE" \
  --source-sha "$SHA" --record "$REPORTS/publication.json"
shard-verify --shard-dir "$PUBLICATION" --publication "$REPORTS/publication.json" \
  --expect-directory-choice all --expect-start 0 --expect-through "$ANCHOR" --expect-recent-from "$RECENT" \
  --expect-recent-geometry decoupled-2k-8k --expect-archive-geometry decoupled-32k-32k \
  --data-dir "$JOURNAL" --rebuild-all --out "$REPORTS/verification.json"
```

Confirm that the publication record matches the node's anchor hash. Check
the schema in each `<manifest_digest>/manifest.json`. The map `shards.json`
has no schema field. Keep the verified publication immutable.

### Qualify the mainnet probe

Generate the probe from the first verified mainnet v13 publication with sealed
directories and pages in both tiers. The release workflow requires the v13 probe.
The [v12 capture](https://github.com/valargroup/wallet-pir/blob/b35fd1fe0588b7c98854c2df4e86e594cda69db1/tools/deploy/probe/transparent-history.json) remains in Git history.

```sh
CANDIDATE="$REPORTS/transparent-history.json"
python3 tools/transparent/scripts/activity-query-fixture.py \
  --shard-dir "$PUBLICATION" --representative --out "$CANDIDATE"
python3 tools/enhance/scripts/transparent-canary-pins.py \
  --fixture "$CANDIDATE" --shard-map "$PUBLICATION/shards.json" \
  --rpc-url "$RPC" --cookie "$COOKIE" >"$REPORTS/pins.json"
cat "$REPORTS/pins.json"
```

The exporter verifies the file length and SHA-256 of each selected segment.
It chooses one occupied sealed table per traffic group and keeps the encoded
fixture below the validator's 2 MiB input limit. The validator checks each
revision against the map and checks the highest selected terminal block
against the node. Review the four tables, hashes and anchor. Copy the candidate
to `tools/deploy/probe/transparent-history.json` and commit it. Publish that
commit as the release. Never derive expected bytes from a query-server answer.

### Deploy and check the first release

1. Set `transparent_history.data_dir`, `publication_root` and
   `initial_publication` to the fresh paths. Check the publisher and each query
   server with `--config <file> --check`. Point each host's `pirctl` probe at
   its local listener. Confirm the archive upstream can serve recent replicas.
2. Rehearse startup and failed verification in staging. For the approved
   release, run `tools/deploy/pir-deploy --cold product transparent <release-sha> --breaking`.
   The fleet lease covers the publisher and then the unified and Transparent
   query hosts. Use `--cold all <release-sha>` for a coordinated all-product
   rollout if Transaction Details also needs its first release.
3. Require local verification on every host and the final public probe.
   Run the canary against the Transparent origin with the pins from the node.

   ```sh
   quality-canary --url "$ORIGIN" --fixture "$CANDIDATE" --all \
     --fixture-sha256 "$(jq -er .fixture_sha256 "$REPORTS/pins.json")" \
     --anchor-height "$(jq -er .anchor_height "$REPORTS/pins.json")" \
     --anchor-hash "$(jq -er .anchor_hash "$REPORTS/pins.json")" \
     --rpc-url "$RPC" --cookie "$COOKIE"
   ```

4. Retarget the independent canary with
   `tools/enhance/scripts/retarget-transparent-quality.py`. Check
   [monitoring](../enhance/observability-alerting.md), wallet recovery and
   tail publication before admitting traffic. Record the release, map, probe
   and anchor hashes with the qualification results.

On failure, withdraw History from routing. Preserve logs and verified data.
A release symlink rollback leaves external configuration and data in place.
Restore a consistent v13 release, configuration, publication and probe under
the fleet lease. Repeat verification before reopening. For subsequent compatible
updates, run the [operator guide](../operations.md) dry run first.

## Node RPC policy

The JSON-RPC path uses the server-only `zakura-server-chain` adapter
(`src/shared/pir-chain`). It reads the RPC cookie when constructed, maps HTTP 401 to an invalid
cookie, and allows 120 seconds for the whole request, including connecting and
reading the body. There is no separate connection timeout. The whole response,
including a batch, is limited to 64 MiB with or without Content-Length. The
prevout readers halve an oversized batch until a prefix fits. They double
the batch size after each full response up to 256 transactions. They fail if
one transaction exceeds the limit. The client matches replies by integer ID
and returns them in request order. Chain interpretation, canonical
checks and the direct RocksDB reader remain in that chain adapter.
These source policies do not identify the release currently deployed.

## Target configuration

| Parameter | Recent | Archive |
|---|---|---|
| Initial range | From the start of the archive shard open six calendar months before the pinned anchor time | Genesis through block before recent range, in sealed full shards |
| Selected profile | `decoupled-2k-8k` | `decoupled-32k-32k` |
| Directory / page rows | 2,048 / 8,192 | 32,768 / 32,768 |
| Bytes per row | 4,096 | 4,096 |
| Inline events per entry | 2 | 2 |
| Workers | 2 full recent replicas | 1 static owner holding every archive shard |
| Host target | 4 vCPU / 8 GiB | 8 vCPU / 64 GiB, memory optimized (`m-8vcpu-64gb`) |
| Runtime cache (RAM) | 5 GiB = 5368709120 bytes | 48 GiB = 51539607552 bytes |
| Runtime cache (disk limit) | 10 GiB = 10737418240 bytes | 96 GiB = 103079215104 bytes |
| Process MemoryMax | 7 GiB | 56 GiB |
| Process MemoryHigh (hardening rollout target) | 5.5 GiB = 5905580032 bytes | 48 GiB = 51539607552 bytes |
| Swap | Disabled for service | Disabled for service |
| Build/query slots initially | 1 / 2 | 1 / 2 |
| Disk restore slots | 4 | 4 |
| Revision retention | 3 superseded plus current, bounded disk policy | Same where revisions apply |
| Local SSD target | Included disk (160 GiB price baseline) | 200 GiB each |
| Warm state | All held tables and advertised tail; budget retained tail runtimes | Every archive shard before readiness |

These are proposed operating budgets within the accepted architecture, not target-host RSS measurements. Cache reservations omit overhead. Verify full-process and cgroup memory during cold builds, queued HTTP traffic, revision overlap and restart. Do not raise limits automatically to fit a failed census.

Each worker runs `pir-query-server --config /etc/transparent-pir/shard-server.json` as a canonical HTTPS consumer: its `transparent_history` section names the publisher's HTTPS origin (`publisher`, `publisher_network`, `publisher_genesis`, optional `publisher_ca`), its `shard_dir`, `cache_bytes` and `build_slots`, and either an `archive_upstream` (with `archive_ca`) or `full_holdings`. The worker downloads and verifies the publication itself; no roster, assignment, `worker_id` or push setting configures it, and every section rejects unknown fields. Field reference: [query server](../query-server.md#transparent) and [HTTPS consumer](prepared-distribution.md#https-consumer). The service binds only its configured private `listen` address (`pir-query-server` refuses unspecified addresses), and worker-local probes read it from `/etc/transparent-pir/shard-server.json`.

Use one 2 vCPU / 4 GiB routing host initially. This is a single point of failure. The existing chain node/indexer/publisher remains separate from retrieval capacity budgeting. Keep archive restores off recent workers. Serve immutable public filters and setup from an object/CDN origin, with a refreshable map; verify cross-origin map consistency and retain an independent wallet anchor source.

### Elastic recent replicas

> **Historical, not a current deployment instruction.** This section and the
> commands below describe the push-fleet elastic proof of concept, whose roster
> (`TRANSPARENT_FLEET_JSON`), assignment and `worker_id` settings HTTPS-only
> publication removed on 2026-10-22. They are retained as the record behind the
> two-replica floor evidence and the retained source; do not use them to
> configure an HTTPS consumer.

The accepted recent tier is two full copies; four hosts was a load target, not a
requirement. Two replicas passed the 20 QPS gate at 20.9 QPS, p99 53 ms, with
runtime construction in its own low-priority pool
([evidence](https://github.com/valargroup/wallet-pir/blob/c00c2101e85fb9518ef8509f4478ed097ce49814/evidence/transparent/recent-floor-2026-09-29/README.md)). Elastic copies are
added and removed by the actuator from `tools/infra/digitalocean/transparent/worker-pool/`
(one droplet and project entry per member, its own state and host lock), never
by the production root; the scaler decides within `scaler/policy.json`
(`min_recent` 2, `max_recent`, budgets, cost cap). Serving recent replicas never
drop below two outside maintenance. Archive owners stay static and manual: the
scaler and actuator never change them, the partition or `recent_from`. The fleet
inventory owns membership once it exists; `TRANSPARENT_FLEET_JSON` only seeds it.
Formats and invariants: [elastic recent replicas](elastic-recent.md).

Operator commands on the coordinator:

- `transparent-fleet-inventory.py drain|undrain|retire|quarantine <id>`: intent;
  drain needs two other serving recent replicas.
- `transparent-fleet-actuator status|scale-out --count N|scale-in [--member id]|replace <id>`:
  journaled operations with the runtime credential; `touch scaler/disabled` stops
  every side effect. `resolve-apply` and `abandon` clear a fenced operation after
  Terraform state and DigitalOcean are reconciled by hand.
- Pause the scaler (`mode: observe`) during a canary soak or full-fleet upgrade:
  the canary gate binds the whole roster.
- `transparent-fleet-inventory.py --archive repartition|restore`: replace archive
  owners; see [archive owner changes](#archive-owner-changes).

Each worker schema has its own fleet configuration, state and scaler directories
(v11: `/opt/transparent-publisher/v11/fleet.json`, `v11/state`, `v11/scaler`).
The scaler reads worker upstreams only from that schema's `state/inventory.json`;
without it, it scrapes nothing and holds. The schema cutover seeds that inventory
from the installed roster and initial assignment. To seed it by hand, run
`transparent-fleet-inventory.py --fleet-config <schema>/fleet.json init`,
then restore the roster's bytes, since the cutover recipe pins them.
APM's `PIR_APM_SCALER_STATUS`, the actuator's `actuator.json` (`fleet_config`,
`scaler_dir`) and the kill switch must name the same schema's directories as the
scaler. The schema recipe does not manage the actuator's units, so a rollback
would leave an actuator pointed at the wrong schema. Keep the actuator disabled
and the scaler in `observe` until the recipe covers the actuator.

## Sizing and availability

Recheck storage and resident memory against the first v13 census before launch.
The following measurements cover earlier layouts.

Uniform full-chain `archive-wide` evidence is 162 shards and 57.1 decimal GB plaintext. Applying measured c-8 per-shard RSS gives approximately 93.2 GiB prepared residency, or 81 shards / 46.6 GiB per half. This is a sizing proxy, not the mixed-tier census. The mixed-tier archive is 77 shards (0–76). A single-owner prototype on 2026-09-29 reserved 41.35 GiB of its 48 GiB cache for all of them at planning headroom 0.05 (the live adapter's; 0.15 refuses it), with about 36 GiB resident. One owner therefore holds the whole archive: 48 GiB runtime cache in RAM, 96 GiB on disk, `MemoryMax` 56G, `MemoryHigh` 48 GiB, one build slot. In production (`transparent-pir-archive-03`, worker `a704616c`) it runs at 34.1 GiB RSS with 52% of host memory available, and at about 20 archive queries/s uses 1.4 of 8 cores and 12% of its query slots, with the same per-query evaluation time (about 11 ms) as the two-owner split ([evidence](https://github.com/valargroup/wallet-pir/blob/c00c2101e85fb9518ef8509f4478ed097ce49814/evidence/transparent/archive-consolidation-2026-09-29/README.md)).

Retain space for the current assignment, candidate publication and rollback artifacts plus at least 20% disk headroom. The publisher needs independent peak-RSS and temporary-disk measurements; census RSS is not publisher RSS. Do not duplicate immutable sealed bytes per tail revision unnecessarily.

There is one copy of the archive. Losing or restarting its owner makes every archive shard unavailable until it is warm again: about 100–300 s from its disk runtime cache (291 s measured, including a restage), about 27 minutes cold at one build slot (1,596 s measured). With two owners the same event took out half. This is an accepted risk (2026-09-29). Recent replication does not make archive or router highly available. If archive availability requirements rise, the path is two 128 GiB hosts each holding a complete archive copy, or replicated assignments, before claiming failover. Do not apply the old nine-host 219 restores/s estimate to this fleet.

### Archive owner changes

Archive owners are static and changed only by an operator, under the production
lock, with the scaler out of `act` mode (`scaler/policy.json` `mode: observe`).
The planner cannot mix old and new owners of overlapping ranges, so owners
switch at one publication boundary: the old ones keep serving the previous
publication until the new ones activate.

1. **Host.** Add the name to `transparent_archive_names` in the coordinator's
   production tfvars and apply a saved plan reviewed as one droplet create and
   one in-place project change. The first plan after the `count` to `for_each`
   change must show only moves.
   Set `transparent_worker_deploy_public_key` in the same tfvars so the fleet
   key reaches the new host at first boot; it was unset on 2026-09-29 and the
   key was installed by hand.
2. **Standby.** The new owner must serve the active publication warm before
   the cutover. The SSH standby installer (`transparent-archive-standby.py`),
   which copied a publication to the host, was removed with HTTPS-only
   publication on 2026-10-22, and no replacement HTTPS standby procedure is
   documented yet. Measured on 2026-09-29: 1,596 s cold at one build slot;
   291 s to restart onto a newer publication from the disk runtime cache.
   `repartition` checks the standby against the worker's own copy of the map
   it serves.
3. **Cutover.** `transparent-fleet-inventory.py --archive repartition --ranges a2:0-76 --owner transparent-pir-archive-NN=<ssh_host>,<ssh_host>:8093,<host key or file>,51539607552,56G,1`.
   It refuses unless the new owner is ready and warm on the active archive
   shards. The next publication plans the new owner; the reconciler stages it
   by hard links, prepares and activates it, and the router switches owners at
   that activation. Watch freshness (at most 20 s), router 5xx and the
   continuous-load supervisor.
4. **Rollback.** If the new owner is not prepared within two publications, a
   wrong row appears or freshness exceeds 60 s:
   `transparent-fleet-inventory.py --archive restore --revision <repartition.from_revision>`.
   It is refused once an old owner is stopped or unreachable, and after any
   later archive change.
5. **Removal.** Only after the measurement gates pass and the change is
   confirmed: stop the old owners (`systemctl disable --now transparent-shard-server`),
   remove their names from `transparent_archive_names` and apply a saved plan
   reviewed as exactly one destroy per name and one project change. After that
   `restore` is no longer possible.

Combined 20 QPS results (2026-09-29, 10 minutes each on top of the continuous
5 QPS load, two recent replicas, every query exact, [evidence](https://github.com/valargroup/wallet-pir/blob/c00c2101e85fb9518ef8509f4478ed097ce49814/evidence/transparent/archive-consolidation-2026-09-29/README.md)):

| Topology | Mixed 3 × 7 QPS: p50 / p99 | Archive-only 4 × 5 QPS: p50 / p99 |
|---|---|---|
| Two archive owners | 17 / 50 ms at 20.9 QPS | 16 / 33 ms at 19.5 QPS |
| One archive owner | 14 / 45 ms at 20.9 QPS | 18 / 35 ms at 19.6 QPS |

The cutover itself failed twelve synthetic archive queries over about twelve
seconds while the router could not yet dial the new owner; the standby tool now
checks that path first.

## Proposed wallet objectives from the 2026-09-08 fleet series

Proposed, not adopted: they come from three repetitions of the load series
against the activated fleet ([r1](https://github.com/valargroup/wallet-pir/blob/c00c2101e85fb9518ef8509f4478ed097ce49814/evidence/transparent/runs/fleet-series-2026-09-08-r1/README.md),
[r2](https://github.com/valargroup/wallet-pir/blob/c00c2101e85fb9518ef8509f4478ed097ce49814/evidence/transparent/runs/fleet-series-2026-09-08-r2/README.md),
[r3](https://github.com/valargroup/wallet-pir/blob/c00c2101e85fb9518ef8509f4478ed097ce49814/evidence/transparent/runs/fleet-series-2026-09-08-r3/README.md)) at 8 and 32
concurrent wallets from a client inside the VPC over plain HTTP, and a
wallet over the internet pays TLS and its own client work on top. The 128-
and 512-wallet steps are not yet cleanly measured (owner restarts by hand
during both 128-wallet steps), so no throughput objective is proposed.

| Wallet class | Observed p50 / p95 at 32 wallets (r2, r3) | Proposed objective | Private bytes per sync |
|---|---|---|---:|
| Catch-up, 1–30 days, 4 scripts | 0.6–0.9 s / 1.0–1.8 s | p95 under 5 s | about 1 MB |
| Small active wallet, 1 script | 0.4 s / 1.2–1.4 s | p95 under 5 s | about 2 MB |
| Six-month restore, 10 scripts | 1.8–1.9 s / 3.5–3.6 s | p95 under 10 s | about 3 MB |
| Old-birthday restore, 3 scripts | 8–9 s / 37–38 s | p95 under 60 s | 73 MB, 63 MB of it filters |
| Forty-script wallet from the cutoff | 14–15 s / 22 s | p95 under 60 s | about 20 MB |
| Unused wallet from genesis | 6 s / 7–8 s | p95 under 15 s | 63 MB of filters, no private work |

Outside any objective: the heaviest reused scripts (hundreds of thousands
of events) take minutes and hundreds of megabytes and are a per-script tail
a product must bound with its own work budget. Every covered sync in every
step of every repetition digested exactly to the journal.

Capacity findings the objectives rest on: no worker refused a query at 8 or
32 wallets, queue depth stayed under 6 on the hot owner, memory was flat
(owners 49.7 GB resident against 56 GiB, replicas 4.9 GB against 7 GiB).
Demand between the two archive owners was seven to one, set by where the
reused scripts live, not by shard count: the archive split by resident
bytes is even, the split by demand is not. Balancing owners by demand, or a
third owner, is the lever if archive-02's queue grows at higher load.

## Budget baseline

Public DigitalOcean list prices checked 2026-09-07: four regular Basic 8 GiB/4 vCPU hosts at $48, two regular memory-optimized 64 GiB/8 vCPU hosts at $336, one Basic 4 GiB router at $24: **$888/month compute**. [Provider pricing](https://www.digitalocean.com/pricing/droplets). At the same prices the current floor, two recent replicas, one archive owner and the router, is $456/month before elastic copies.

This excludes existing node/indexer/publisher, CDN/object storage, backups, taxes and transfer overages. Basic shared workers are a cost baseline, not guaranteed sustained bandwidth. Recheck SKU/region availability and benchmark both shared and dedicated alternatives before provisioning. Additional vCPUs do not imply independent memory bandwidth. Two full-copy 128 GiB archive hosts alone would cost $1344/month at the same listed family.

## Publication and rollout procedure

Operational timeouts do not establish or relax the beta's 15-minute
single-failure recovery target, nor the canary freshness limits or observation
durations.

1. Verify live state and journal identity. Pin source SHA, schema, anchor hash/time, explicit cutoff height and cutoff derivation algorithm in candidate metadata.
2. Use a new publication directory; never overwrite the rollback set or switch an existing schema in place. Publish through `.github/workflows/publish-transparent-shards.yml`, which takes the commit, journal, fresh output directory, anchor height, recorded `recent_from` and both geometries, re-derives the cutoff with `shard-cutoff --expect-cutoff` and refuses a disagreement, publishes `--through` the anchor, and stores `publication.json` and `cutoff.json` beside `shards.json`.
3. Validate complete coverage, manifests, tables, filters, true directory placement and exact replay before touching running services. Stage verified bytes at assigned owners.
4. Query servers fetch the publication from the publisher over HTTPS. The shard-push worker workflow (`deploy-transparent-shard.yml` and its shell installer) was removed with HTTPS-only publication on 2026-10-22; no repository workflow ships shard sets to workers.
5. Canary real wallet recovery, tail republishing and outage handling, then expand only after workload gates pass. Record actual deployment state and measurement artifacts.
6. Roll back binary, publication and routing together. Preserve the previously valid revision/coverage relationship; a wallet must explicitly recover from an incompatible or lower anchor rather than silently accept it.

The v13 publisher manages publication and filter authority together.
Use the [operator guide](../operations.md) for subsequent releases.

## Runtime persistence and deployment identity

Fleet units set `runtime_cache_dir` to `/srv/transparent-pir/runtime-cache` and
`runtime_cache_max_bytes` at twice the configured RAM cache budget. Standalone
servers leave persistence disabled unless a cache directory is supplied. The
cache stores public encoded databases and packing matrices, keyed by revision,
table, segment, plaintext digest, parameters, setup seed and cache compatibility
version. Application release SHAs and publication directory names do not
invalidate compatible entries. Changes to the pinned PIR/NTT representation or
setup derivation require a compatibility-version change and a cold-cache rehearsal.

The first cache-enabled activation builds and writes its runtimes. Later
compatible restarts restore them, while still verifying source tables. Cache
restoration consumes the existing RAM reservation and a separate bounded pool
(`--runtime-restore-slots`, default 4). Cold fallbacks still use the configured
build slots. The qualified M1 rollout selects two cold-build slots for recent
replicas; archive settings are unchanged. This target does not imply every worker
has upgraded: [status](status.md) records the dated rollout inventory.
Prewarm schedules enough jobs for both pools; blocking jobs retain
their slot and reservation even when the caller is cancelled. Missing,
corrupt or incompatible entries rebuild; a failed cache write is counted and
logged but does not prevent serving a successfully built runtime. This reduces
warm-up work; it does not provide interruption-free archive handover.

The prepared-subset gate checks cache capacity before stopping a worker. Keep
current, candidate and rollback runtime entries, one largest-entry temporary and
at least 20% filesystem headroom. The disk limit is a cap on persistent cache
entries; the atomic-write temporary needs additional free space. Entries are
written atomically under a process-shared lock. After verified activation, cache
pruning retains all revision directories in the active and rollback sets. When
both units name the same physical set, plaintext revision pruning is deferred.
Never delete a rollback set to make a capacity check pass.

For a schema cutover, use a separate static-set parent and set
`TRANSPARENT_RUNTIME_CACHE_DIR` to a separate cache directory. The fleet deploy
preserves that explicit cache path on later runs and checks disk headroom on its
actual filesystem. A live publisher's collector retains only its active,
prepared and retired runtime digests; sharing a cache with a different schema
would let either publisher remove the other's prepared or rollback entries.
After the old controller stops and the fixed fleet switches, move the old
worker publication roots aside before restoring publication control. Save the
active and revocation records, and restore paths, records, binaries and routing
together on rollback. Static cutover pruning being disabled alone does not
protect data from the live collector.

`assignment_sha256` remains the full assignment-document digest. The additive
`worker_assignment_sha256` readiness field excludes generation timestamp, source
SHA and other workers while binding the publication and this worker's assignment.
`binary_sha256` identifies the executable captured at service startup. An unchanged
worker can therefore retain its older audit document. New publications still
restart workers because map metadata is held in memory. Unmanaged systemd drop-ins
must be reconciled before deployment. `force_redeploy=true` disables worker skips.

Workers take no control commands: each query server synchronizes publications
from its HTTPS publisher and reports status on its loopback `management_listen`.
Readiness reports disk cache bytes/hits/misses/write failures, and Prometheus
reports restore counts and cumulative restore time separately from cold builds.

Acceptance is a measured compatible-binary deployment below ten minutes for the
deployment phases, excluding build/CI time. Validate one replica and then one
owner before expanding, then repeat with compatible cache entries and verify the
wallet regression. Record peak RSS/cgroup memory, disk use, errors and warm/cold filesystem
cache state alongside phase timings. See [remaining work](remaining-work.md) for
open rollout gates and [evidence](../../evidence/transparent/README.md) for recorded measurements.

### Verification carried across revisions

HTTPS consumers check exact byte counts while receiving bulk artifacts and
store the publisher's expected digest with the completed file. Small metadata
is hashed immediately. Bulk SHA-256 checks run once after serving starts, on
one process-wide thread that pauses between chunks while queries wait or run.
A failed check withdraws only dependent shards until a refetched replacement
passes validation. Unchanged checked files reuse their saved validation across
restarts. See [prepared distribution](prepared-distribution.md) for the trust
boundary, recovery policy and operational status. No filesystem-specific
integrity feature is required; macOS and Linux use the same policy.

Local sidecar receipts carry the download identity to staged files. Publisher
preparation owns semantic source and runtime checks; query activation checks
receipt identity, regular-file status and size without repeating those checks.
Copied files receive their own background hash check. Files used directly by
the publisher or developer, without network receipts, retain their full
verification path.

Existing catalog copies must match the downloaded artifact before receiving
its identity. Receipt generation 2 invalidates older download and semantic
receipts, which could have been assigned to different same-size catalog bytes.
Older receipt identities cannot inherit a new validation result.

Receipts establish checked content, not serving authority. Fresh publisher
information, canonical anchors, withdrawal records and activation fences still
apply. Changes to semantic verification must bump the local receipt version.

For local source files without a network receipt, a candidate publication within a running process
inherits verification from the publication it replaces, per table segment:
only when the candidate's segment is the same committed segment (runtime
identity — the revision digest for a directory, the chained child identity
for a page shard — table kind, index, digest and geometry) and resolves to the
very file the process hashed, by device, inode, length, modification time and
change time sampled before and after hashing, with both filesystem clocks older
than the read by more than a timestamp tick. Creating or removing hard links
changes change time and conservatively requires hashing again; a restored
modification time cannot hide an in-place write. Files already linked before
verification can carry their verification into another revision. The
candidate's sources name its own links, so collecting the old publication
breaks no read. A replaced file, an in-place write, a missing file or a file
written just before it was hashed is verified in full; cold builds and cache
restores still re-check their sources. Display revisions inherit whole, by
digest, and skip their row checks only when every segment is inherited. Each
load reports segments and bytes hashed and inherited, row-check bytes, wall and
thread CPU time; `prepare` replies and the control `status` (`last_preparation`)
carry it, with the refusal kind (`invalid_source`, `runtime`, `admission`,
`superseded`) when a prepare fails. The on-disk runtime and publication formats
are unchanged.

Required history and transaction-detail runtime checks also accept
process-local byte-checksum evidence from an earlier successful self-check.
For received files the saved network digest supplies the byte identity;
standalone local runtimes still require a full checksum scan.

Measure baseline and candidate on the same isolated Linux host with the same
publication sequence, data size, query load, build flags and initial page-cache
condition. Use at least three alternating runs each. Record median and min/max
for first load, staging, preparation, warming, activation and public
advertisement; include CPU seconds, source verification counters, runtime
checked/reused counts, peak memory and disk overhead. Keep first load and
restart separate from steady updates. Capture CPU and off-CPU profiles separately
from unprofiled timings and identify the top three paths before and after.
The improvement target is under 30 seconds for each representative update with
one of 96 source segments changed; the existing 60-second readiness budget is
unchanged. Retain raw runs under ignored `.local-pir/` and report exact commits
and host identity. Production catch-up remains a separate deployment check.

## Ingest, infrastructure and aging

The journal's start height is persistent identity, not a resume cursor. Read metadata before starting ingestion; a genesis journal requires `start_height=0`. A mismatched start can set the old journal aside. Keep the workflow mismatch guard and resume from committed next height. Publication uses the read-only journal-opening path.

Ingest reads the chain from the node's own RocksDB (`--state-dir`, the
workflow's `state_dir` input, `/root/.cache/zakura` on the coordinator) as a
read-only secondary instance; previous outputs resolve through the node's
transaction index. Omitting `state_dir` selects the JSON-RPC path, which is
roughly a hundred times slower and exists only so an old dispatch keeps its
meaning. Resume a genesis journal with `start_height=0` and `state_dir` set.

Historical reports mention Terraform state drift, unintended transparent-spend provisioning, SSH firewall drift, volume lookup mismatch and stale SSH host keys. Re-verify these as preflight findings rather than blindly following archived repair commands. Inspect the saved plan and protect the shared node/volume and Enhance services.

`shard-cutoff` subtracts six calendar months from the anchor's header time.
It keeps the time of day and clamps the day to the target month's last day.
The calendar height follows the last block whose timestamp precedes the cutoff.
The tool checks eleven consecutive blocks at or after the cutoff time to
account for non-monotone block times.

The tool replays the archive sealer with `--archive-geometry decoupled-32k-32k`.
If a shard remains open at the calendar boundary, the recent tier starts at
that shard's first height. Otherwise it starts at the calendar height.
This keeps every archive shard sealed and gives the recent tier at least six
calendar months. Retain the inventory workflow's `cutoff.json` and pass its
cutoff height to the publication workflow. The workflow checks the derivation
before publication. The historical v11 publication used the calendar height
3,289,805 and left shard 81 part-filled. Its cutoff predates this rule.

Old recent shards keep their geometry within the publication lineage until a declared re-cut replaces them. They can move to archive ownership after verified copying and routing handoff. Budget their actual growth; the previous 6.5 GiB/year figure is an extrapolation, not a retention guarantee. Re-cutting sealed recent shards into wider archive shards is possible only as a [declared re-cut](architecture.md#declared-re-cuts): the map names every entry it replaced, and wallets that read declarations keep the history they hold. No publisher builds re-cut maps yet, and production must not be re-cut until every client in use reads declarations; the publisher work is open in [remaining work](remaining-work.md).


## Continuous publication

The unified publisher changes through `pir-deploy publisher <sha>`
([publisher](../publisher.md#updating-the-unified-coordinator)). The standalone continuous-publisher workflow
(`deploy-transparent-publisher.yml` and its installer), which pushed worker
binaries over SSH, was removed with HTTPS-only publication on 2026-10-22;
retained source revisions keep it for historical rollback. Deep reorg recovery
should normally be left to the controller rather than restoring historical
artifacts.

The service polls the node's best-chain height/hash every second, commits each
block to the event journal and rebuilds only the affected publication suffix.
Near-tip extraction uses raw-block RPC, because the RocksDB secondary cannot
observe non-finalized blocks. Publication has a 30-second freshness target from
node acceptance to warm public coverage. Rapid blocks may share a publication;
coverage remains contiguous. Historical catch-up and deep reorg rebuilding are
reported separately from steady-state freshness.

Activation requires all archive owners and at least one warm recent replica.
With `manage_all_workers: true` the reconciler prepares every member, archive
owners included; the foreground adapter only waits for those jobs and never
stages a worker itself. Preparation returns at quorum plus
`prepare_grace_seconds`, so recent replicas that finish their tail build moments
after the first one activate together; the grace costs freshness directly. A
replica that misses it is activated and routed by the reconciler as soon as it
attests the current publication. Activation also returns at quorum plus a short
grace and waits at most `activation_lock_seconds` for a worker lock.

Membership probes run without the routing lock. A change is applied under it
only if no activation, invalidation or withdrawal happened since the probe
(`state/routing-generation.json`). A transport failure, or an unknown canonical
endpoint, unroutes a recent replica only after three consecutive failures
spanning five seconds (`membership_failures`, `membership_failure_seconds`); a
status that answers but does not attest (not warm, another digest, a fork)
removes it at once. Archive owners leave routing only through activation quorum
or invalidation. The reconciler writes observed member states and the routed
recent count to `state/membership.json`; the controller's `ready_replicas`
reads it while it is under ten seconds old.

An `https-recent` roster member is a provider that updates itself over HTTPS;
its entry also names `status_listen`, the provider's loopback listener. The
adapter never plans, stages, prepares, activates, invalidates or opens a control
session for it, and it never counts toward quorum, `routed_recent` or
`ready_replicas`. The reconciler reads its `/v1/provider-status` and
`/<api_version>/shards/init` on its host over one direct SSH command, every half
second. It is rendered in the recent group only while its own status shows the
fleet's exact active `map_sha256`, warm and not invalidated, with every recent
shard local and unrevoked at the published manifest digest, and its `init` shows
the same map, network, genesis, profile, start height and covered range.
The publication endpoint must also be canonical. The first refusing observation
withdraws it; transport failures follow the replica rule above. Activation
drops it until it attests the new publication. Its admission or withdrawal
never routes a fleet without quorum, so it can never force a withdrawal.

Artifact transfers use their own SSH master for up to 60 seconds, never the
owned control session: a transfer on that connection delayed status past its
budget. Assignment plans are written once per publication, locally and on each
worker; a worker refuses a prepare that names a publication it already holds
under a different row of the assignment. A publisher redeploy carries
operational `fleet.json` settings over (`OPERATIONAL_KEYS` in
`transparent-live-fleet.py`). Cancelling a slower replica does not delay an
already warm quorum. An unchanged router configuration skips
reload only when its successful application marker matches; an interrupted
rename/reload is retried.
Workers synchronize each publication from their HTTPS publisher, keep current runtimes
resident within their existing cache budgets, and swap snapshots without a
restart. Preparation evicts unpinned runtimes from retired generations before
building and warms only current revisions. Retained revisions remain available
on demand; filling spare cache capacity with them consumes the next build's
scratch-memory headroom. Both public map URLs, filters and initialization use the same active
publication. The controller keeps three unused candidate directories; workers
keep the newest three retired serving snapshots plus any older snapshot still
held by a request. An old reader does not prevent collection of other idle
snapshots. The server releases its startup snapshot after launching prewarm;
provider status reports `retired_snapshots` so a growing backlog is
visible. Three superseded normal tail revisions may also accompany the current set.
History workers stage under `worker_root/workers/<worker-id>/`. Each revision
is transferred once into `.sources/<manifest-digest>`; publication directories
contain relative links to those revisions. Creating or collecting a publication
therefore leaves table inode timestamps unchanged, allowing verification reuse.
The worker accepts only links to this sibling catalog with a real revision
directory, then performs its normal manifest and table verification. Staging and
collection share `.sources.lock`; collection defers during a transfer and removes
catalog revisions only after no retained publication references them. Worker
namespaces keep one worker's collection from deleting another worker's sources.
The first publication may seed the catalog from the prior layout by hard link;
that operation requires fresh verification once. Prior-layout directories remain
available for rollback and are not removed by the new namespace's collection.

A reorg affecting served coverage withdraws it before rebuilding. A fork
strictly above served coverage may retain that coverage only after the fleet
independently verifies its canonical endpoint and warm routed workers; otherwise
it withdraws. Workers refuse orphaned revisions and discard affected preparation; the publisher preserves the valid
sealed prefix and creates a new immutable suffix publication. Retry and restart
must revalidate the candidate against the node before exposing it. Wallets still
accept anchors against their own chain view and rederive affected ledger state.

The coordinator exposes private `/v1/status` and `/metrics` on port 8094.
Freshness, node/journal/public heights, lag, ready replicas, withdrawal and reorg
depth are observable. The controller emits a structured stale-publication alert
when a pending observed block exceeds 30 seconds. No Prometheus runs: `pir-apm`
scrapes the coordinator's `/metrics` and owns the publication alerts
([observability and alerting](../enhance/observability-alerting.md)).
The production deployment key is supplied by the GitHub Environment and stored
only in the controller's root-readable runtime credential directory.

### Deployment identity and coordinator routing

- **Deploy identity.** The transparent router and every worker must authorise
  the public half of `WALLET_PIR_DEPLOY_SSH_KEY` before that secret is rotated.
  Publisher shadow mode now checks every host first and changes nothing if one
  refuses it. On 2026-09-27 a rotated key was authorised nowhere; append the new
  key and verify from the coordinator before removing the old one.
- **Coordinator routing.** Public transparent metadata depends on the
  continuous-publication route in the coordinator Caddyfile. Enhance deploys
  render that file from `tools/deploy/coordinator/Caddyfile`, which carries the
  route; `tools/tests/operations/test_coordinator_caddyfile.py` fails if it is removed. After
  any coordinator deploy, confirm that
  `https://transparent-pir.valargroup.dev/v1/shards/init` returns 200.

## Hardening rollout gate

Continuous-publication recent worker upgrades preserve the 5.5 GiB MemoryHigh
setting in both deployment paths. It triggers file-cache reclamation below the
hard limit; cache and transient allocation admission remain separate. The
[canary evidence](https://github.com/valargroup/wallet-pir/blob/42b5f9c145cc3f2a400c428938c566d2cc9699db/docs/transparent-pir/evidence/hardening-2026-09-08/README.md) records the observed
tradeoff and failed lower threshold. Other workers retain their installed
settings until their rollout.

The push-fleet hardening tools were removed with HTTPS-only publication on
2026-10-22: the maintenance upgrader (`upgrade-transparent-fleet.py`), its
canary supervisor (`run-transparent-hardening-rollout.py`), the read-only
observer (`observe-transparent-hardening.py`), the one-at-a-time recent roll
(`roll-recent-replicas.py`) and the worker pre-start helpers they installed for
the `headless_console` and `storage_nodiscard` fleet settings. Retained source
revisions keep them for the evidence they produced. Binary rollback on a worker
never rebound the framebuffer or changed serial-console configuration; restoring
graphics or online discard is a separate, explicit host operation. The
[bounded disk-stall experiment](https://github.com/valargroup/wallet-pir/blob/c00c2101e85fb9518ef8509f4478ed097ce49814/evidence/transparent/productionize-m1-shoup-reduction-2026-09-11/README.md)
records the discard policy's qualification.

The M1 post-rollout requirement is **six continuous hours and at least 300 new
canonical blocks per worker**, confirmed by Roman on 2026-09-13 as the updated
requirement under which the fleet observation had passed. This supersedes the
previously documented twelve-hour requirement. The initial loaded canary
remains six hours and 300 blocks. Correctness, freshness, routing, memory,
restart/OOM and provenance requirements remain unchanged.

For the September 12 observation, accept the first six-hour window ending
approximately 06:49:59 UTC under the separate
[dated transition record](../../evidence/transparent/productionize-m1-six-hour-acceptance-2026-09-13/README.md). Preserve the original 24-hour launch
and its later failed terminal result; do not relabel that command successful.
The later freshness incident remains an M5 follow-up before beta. This specific
operator-confirmed transition does not permit arbitrary successful prefixes to
be selected from future failed observations. Future runs must be launched with
the approved duration and preserve complete results and query logs.
The full-fleet gate must match the tested binary, fleet script, configuration
and roster digest; elapsed time alone is insufficient. The foreground adapter and
reconciler must use the same `fleet.json`. Enable `managed_recent_workers` for
recent-01 at the canary stage; once every worker's binary reports the control
status fields, set `manage_all_workers: true` instead.
With `control_sessions: true`, short control commands use authenticated SSH
masters owned by `transparent-control-sessions.service`, separate from artifact
transfers and long-running preparation. Install and start that unit, then verify
status through every owned connection before enabling the configuration flag
and restarting the reconciler. Restart the session unit after roster or SSH
authentication configuration changes. It owns foreground SSH processes, reconnects
after exit and uses a separate private socket namespace. Clients cannot silently
fall back to fresh connections; cancellation cannot terminate the shared master
or wait indefinitely for its output descriptors. Bootstrap configurations without
the flag retain direct SSH. Preparation always uses direct SSH. Read-only status
retries one transport failure (1 s then 1.5 s command budgets within the 3 s
membership timeout).
The shared supervisor library, `tools/lib/wallet_pir_ops/control_sessions.py`
([control sessions](../control-sessions.md)), builds the same socket
names and SSH arguments; a test holds the two equal. This script stays
standalone on the coordinator and does not import the library.
The optional `status_socket_forwarding: true` flag requires `control_sessions`
and carries status over root-only Unix forwards owned by the same supervisor.
It is disabled by default; consult [status](status.md) for whether it is deployed.
Each request has its own stream, a 1 MiB newline-framed response limit and the
same status timeout/retry policy. Missing forwards do not fall back to helper
execution. Mutations keep their existing SSH paths. Verify all worker forwards
before enabling clients; changes require matching acceptance evidence.

Returned status still must attest the current warm publication. Transport
failures change membership only under the hysteresis above; invalid or rejected
status is not retried. Mutating control
commands are never blindly retried after an ambiguous transport failure.
One daemon task owns each managed worker's preparation across foreground quorum
cancellation; it coalesces queued targets and reattests status after restart.
A superseded but canonical prepared candidate may advance an unrouted worker
privately when its height is already covered by the public authority. The worker
remains excluded until it attests the exact current public map. This prevents a
burst from discarding every completed preparation and indefinitely delaying
replica coverage. Future candidates and withdrawn/orphaned publications cannot
use this path.


Audit a closed observation with `tools/transparent/scripts/audit-transparent-observation.py`
against the extracted bundle. The supervisor cannot certify a gate shorter than
the one it was launched with, and a monitor that fails writes a thin result with
no provenance, so acceptance is a separate audit rather than an exit code. Every
threshold is a flag. The current audit still defaults to the historical
twelve-hour duration, so pass `--seconds 21600` for the six-hour requirement.
The report names each threshold that
departs from the default or from the value the run was launched with, so a
relaxed gate is visible in the evidence. It reads a directory, contacts no host
and changes nothing.

```sh
python3 tools/transparent/scripts/audit-transparent-observation.py \
  --observation <extracted>/observation --seconds 21600 \
  --canary-result <canary>/result.json --upgrade-result <upgrade>/result.json \
  --out <evidence>/audit.json
```

Cross-stage reconciliation compares the worker binary and roster digests, which
must agree across the canary, the upgrade and the observation. It deliberately
does not compare `fleet_config_sha256` across stages: the canary and the full
fleet legitimately run different configurations, and that digest is instead
required to agree among the six observation workers. A worker whose result
reports identity its own `/v1/ready` attestation contradicts fails.

A freshness sample at or just past its budget records the monitor abandoning the
read. It bounds the true recovery time from below and is never a catch-up
measurement; establish the actual time from the worker log before quoting one.

The retained observations were taken by the removed hardening observer, which
made at most two attempts for a read-only HTTP GET after a reset, broken pipe,
remote disconnect or unexpected TLS EOF, within one eight-second budget, and
counted all elapsed time in freshness. Its results record monitor identity and
retry policy. See [qualification evidence](https://github.com/valargroup/wallet-pir/blob/c00c2101e85fb9518ef8509f4478ed097ce49814/evidence/transparent/productionize-m1-http-retry-2026-09-12/README.md)
and [status](status.md) for deployment state.

## Opt-in archive parent filters

The user approved publishing the evaluated archive configuration after accepting the large-script overhead. Use **8 consecutive sealed archive shards per parent, M=100, P=6**. Keep recent and provisional filters direct. Parent-enabled clients accept the coarse-activity leakage described in the contract. The production manifest URL is `https://enhance-pir.valargroup.dev/v1/filters/parents/archive-wide.json`.

The public bundle contains only `archive-wide.json` and `artifacts/<sha256>.bin`. Stage a previously evaluated bundle with `tools/transparent/scripts/stage-transparent-parents.py --candidate /path/to/archive-wide-k8-m100.json --map-url https://enhance-pir.valargroup.dev/v1/filters/shards --out /srv/transparent-parent-filters/releases/NEW_RELEASE`. The script checks exact live sealed archive descriptors, complete archive coverage, precision/group sizes and evaluated body digests before creating the serving tree. It does not regenerate filters or independently prove their journal completeness; that comes from the full-journal evaluator.

The coordinator Caddy template routes `/v1/filters/parents/*` to `/srv/transparent-parent-filters/public` with a five-minute HTTP cache lifetime. Point that symlink to the staged immutable release atomically. When first adding the route, preserve existing routing, validate the candidate Caddyfile before installation, save the predecessor, reload Caddy, and verify the manifest and every parent digest through public HTTPS. Restore the predecessor on activation failure. Do not restart the PIR fleet to publish static parent artifacts.

The bundle is tied to exact sealed child revisions. Refresh it after archive membership or revisions change; wallets reject stale parent descriptors and fall back to children. To withdraw a release, unlink its public symlink after checking the current target. Existing validated client caches can remain usable for unchanged child revisions. See the [production evidence](https://github.com/valargroup/wallet-pir/blob/c00c2101e85fb9518ef8509f4478ed097ce49814/evidence/transparent/parent-filters-production-2026-09-08/README.md) for the deployed release, canary and rollback record.

Reference clients opt in with `HttpFilterSource::with_parent_experiment(manifest_url, "archive-wide".into())`; loadtest scenarios use `experimental_parent_manifests.archive-wide`. Hosting the bundle does not change already-installed wallet applications. No script-count bypass is enabled.

## macOS recovery beta acceptance targets

Agreed planning targets, 2026-09-09; **not measured acceptance or a general
production SLO**. The [execution plan](remaining-work.md) defines the bounded,
recovery-only beta. Existing hardening/publication gates above still apply.

- Capacity protocol: 8, 20 and 40 concurrent wallets; advance to 80 only if 40
  passes. At each level perform three 60-minute sustained runs with the existing
  mixed profile distribution and publication active. Collect at least 100
  completed observations per ordinary profile before accepting its p95; extend
  measurement if the three runs do not supply enough samples.
- Freeze the ordinary-wallet candidate thresholds from
  [the proposed wallet objectives](#proposed-wallet-objectives-from-the-2026-09-08-fleet-series)
  before running: p95 below 5 seconds for catch-up/small active, 10 seconds for
  six-month restore, 60 seconds for old-birthday and cutoff forty-script wallets,
  and 15 seconds for unused wallets. These thresholds must pass the new protocol;
  the older measurements do not establish their acceptance.
- Heavy reused histories remain outside those ordinary-profile latency targets.
  Use the existing scenario's 600-second recovery deadline for a bounded attempt;
  preserve explicit incomplete state and test continuation. Do not exclude such
  attempts from failure/incomplete reporting or claim their completion SLO.
- Stop load escalation on correctness failure, OOM, sustained available host
  memory below 20%, or publication freshness violation. Planned beta demand must
  be at most 50% of measured sustainable completed-sync throughput at the accepted
  workload mix, with bounded queues and resources.
- Outage rehearsal budget: restore canonical service and exact completion within
  15 minutes for each tested single failure. Temporary archive-owner unavailability
  is accepted for this beta; redundant general availability is a separate decision.
- Begin with five internal testers. Expand to at most 20 after 48 passing hours
  only if the measured capacity envelope permits it. Require seven consecutive
  days after the last release-affecting fix; such fixes restart observation.

These are release-test criteria, not automatic deployment, fault-injection or
infrastructure-provisioning actions. Any revised target needs an explicit recorded
change before retesting, with the previous failed result retained.


## Service-quality monitoring

The dedicated page is `/apm/transparent/` on the Enhance APM origin. The shared
[observability guide](../enhance/observability-alerting.md) owns collector,
history, guardrail and independent-canary configuration. Metrics stay on private
service endpoints or loopback Caddy admin; no public metrics route is introduced.

Worker binary upgrades coordinate the continuous load through
`transparent-binary-*` ([binary upgrades](#binary-upgrades-for-v13-history-and-4k8-display)).
The existing six-hour / 300-block and full-fleet observation gates are unchanged.

## Public router and API versions

The v12 addresses below describe the previous routing layout. Verify the
v13 upstream and private listener against the new fleet inventory.

`https://transparent-pir.valargroup.dev` serves each wallet API version under its
own prefix ([architecture](architecture.md#api-versions)). Its router,
`transparent-pir-router-01`, holds no version of its own. It is a shell (both
sites, the 1 MB body bound, a catch-all 404, proxy errors with `Retry-After`)
around one route file per version in [tools/deploy/api](../../tools/transparent/deploy/api):

- [v2.caddy](../../tools/transparent/deploy/api/v2.caddy): `/v2/txid/*` goes to the one-query
  display site at `10.142.0.18:8095`, and every other `/v2/*` path goes to the
  v12 fleet's internal listener at `10.142.0.9:8080` with the upstream's own host
  header. The v12 fleet's `fleet.json` sets `"api_version": "v2"`, so its own
  adapter renders `/v2/` on `transparent-pir-v12.valargroup.dev` and on that
  listener.
- [v1.caddy](../../tools/transparent/deploy/api/v1.caddy): `/v1/*` answers 410 with a JSON body
  naming `/v2`, once v1 is retired.

`transparent-public-router.py` inlines the files in version order and installs
the result as one file through the adapter's swap step, which validates it,
keeps the previous file and restores it if the reload fails. A file may only
handle paths under its own prefix. Its config is a JSON file with `public_host`,
`internal_listen`, `router_host`, `ssh_key` and `known_hosts`; it runs from the
coordinator under the production lock:

- `render --config <file>` prints the router;
- `apply --config <file>` installs it;
- `--withdraw vN` answers that prefix 503 and leaves the others serving.

Adding a version means one more `v<N>.caddy` that sends `/v<N>/*` to the new
fleet's router, then `apply`. Each version's fleet keeps rendering its own
router; no fleet writes the public one. **Firewall:** the v12 worker's firewall
admits the router's tag on 8080 (`transparent-v12.tf`), and the display site's
worker rule admits it on 8095.

**Rollback:** reinstall the previous router file (`Caddyfile.live-previous` on
the router) and reload Caddy.

## Txid display one-query site (2026-10-12)

Vizor `main` ships the `txid-2k` client, which refuses the one-query map, so
the cutover below would leave those builds without private display. Instead
the `txid-2k8` lineage runs beside the live one, on its own host and public
hostname, `https://transparent-pir-txid.valargroup.dev`. Its release serves
`/v2/txid/`, and the public router forwards `/v2/txid/` on
`transparent-pir.valargroup.dev` to its worker port, so newer wallet builds use
the shared origin's `/v2` while `/v1/txid/` stays on the `txid-2k` lineage.

- **Host.** `transparent-pir-txid-k8-01` (`m-8vcpu-64gb-intel`), from
  `transparent-txid-display-site.tf` with `transparent_txid_display_site_enabled`.
  Its own firewall opens 80 and 443 publicly and 8095 to the coordinator, and
  Terraform owns its unproxied Cloudflare record. Caddy on the host serves the
  site; the router and its Caddyfile are untouched.
- **Request.** A site request (`site.name`, `site.hostname`) has no `router`,
  `terraform` or router host, and runs the combined layout. Its coordinator
  paths and unit names carry the name: `/opt/transparent-txid-display-k8`,
  `transparent-txid-display-k8-controller.service` and so on, with controller
  status port 8098. The site's Caddy handles, probes and map watcher use
  `/v2/txid/`; a router request keeps `/v1/txid/`. Its phases are `stage`, `workers`, `route` (the host's whole
  Caddyfile) and `controller`; `stop` and `retire` write the withdrawn site.
  The worker host's own paths are the usual ones, so it must hold no other
  display worker.
- **Profile and limits.** Since 2026-10-13 the site serves `txid-4k8` tables
  at the 8-bit display profile (release `e1f94158`, the code of
  `transparent-v0.1.0-rc.3`), with `archive_target` and `recent_window`
  180,000: 96 runtimes of 160.17 MiB, about 15 GiB. The worker keeps the 48G
  `MemoryMax`, 32 GiB cache and 40 GiB disk cache it had for `txid-2k8`'s 191
  runtimes. Moving a site to a release whose runtimes change runs `stage`,
  `stop`, `workers` (with any current `candidate-*` map; a worker that serves
  a map keeps it), `route` and `controller`; `/v2/txid/` is down while the
  worker rebuilds.
- **Geometry change.** A root fixes its geometry and seal, so a new geometry
  is a fresh root and lineage: bootstrap it, then `stop`, `workers
  --replace-active <served map>`, `route`, `controller`. Bootstrap cannot read
  the journal while the site's controller writes it, so the `txid-4k8` cutover
  bootstrapped from a hardlinked snapshot of the journal (its data files
  hardlinked, its checkpoint and metadata copied, its sidecar directory
  linked) through 100 blocks below the snapshot's end, while `txid-2k8` kept
  serving; the controller then replayed the rest. `/v2/txid/` was down about
  six minutes. The bootstrap reads the journal twice and is limited by the
  volume's read latency; warming the page cache ahead of it, 32 reads at a
  time, took it from 67 to 36 minutes
  ([evidence](../../evidence/txid/txid-display-4k8-2026-10-13/README.md)).
- **Journal.** A live controller appends to its journal, so the site needs its
  own: `/srv/txid-display-genesis/journal-v3`, a copy of `journal-v2x` taken
  while the `txid-2k` controller is stopped for the copy. The volume is ext4, so
  the copy is a full second journal (66 GB), not a reflink. Its root is
  `/srv/txid-display-genesis/v4/root` (`txid-4k8`); the `txid-2k8` root,
  `v3/root`, is kept for rollback.
- **Order.** `terraform apply` for the host and record; add the host to the
  deploy inventory and to the coordinator's publisher `known_hosts`; copy the
  journal; then `plan`, `preflight`, `stage`, `bootstrap`, `workers`, `route`,
  `controller`, `verify`. Nothing in this order stops or changes the `txid-2k`
  lineage except the controller pause for the copy.

Retiring the `txid-2k` lineage, once no supported wallet build uses it, is a
separate decision: its `retire` closes the shared port variable, which this
site does not need.

## Independent canaries under /v2

Configure `pir-monitor` to probe v13 History and one-query txid display once
a minute. See [observability](../enhance/observability-alerting.md).

- **History (`transparent`).** `quality-canary`, a binary in `transparent-tools`
  (`cargo build --release -p transparent-tools --bin quality-canary`). Its wallet transport already asks for
  `/v2/shards`, so `--url https://transparent-pir.valargroup.dev` reaches History with
  no extra flag. It refuses with `oracle_invalid` until it has a matching v13 fixture.
- **Txid display (`txid`).** `txid-quality-canary`, a binary in the service-owned
  `transparent-loadtest` package
  (`cargo build --release -p transparent-tools --bin txid-quality-canary`).
  `--url` defaults to `https://transparent-pir.valargroup.dev`; the client appends
  `/v2/txid/`. `--fixture FILE` holds `{"txid": "<display hex>", "height": N,
  "entry_sha256": "<hex>"}`: copy one archive-tier sample from a
  `txid-inventory fixture` document, built on the coordinator from the site's
  publication and heights index, never from a server answer. Each run is one
  cold private lookup that must return exactly that entry; it prints
  `{"passed", "category", "duration_seconds"}` and exits 1 otherwise. A different
  or missing entry is `answer_mismatch`; an unreadable fixture or a schema this
  build does not know is `oracle_invalid`; anything else (`placement_unknown`,
  `recent_below_floor`, `unavailable`, `protocol_failure`) counts as a failed
  request. It prints neither the txid nor any query material.

Add it to `PIR_MONITOR_SERVICE_PROBES_CONFIG` as
`{"service": "txid", "command": ["/opt/pir-quality/.../txid-quality-canary",
"--fixture", "/etc/pir-quality/txid-fixture.json"], "timeout_seconds": 45}`.

## Binary upgrades for v13 History and 4k8 Display

`tools/scripts/wallet-pir-deploy.py transparent-binary-{plan,preflight,baseline,deploy,status,rollback}
--request F --request-sha256 H` (`tools/transparent/lib/binary_upgrade.py`) changes the workers'
executable per transaction through the shared engine: immutable `releases/<binary sha256>` staging
under the service root (for example `/opt/transparent-publisher`), the managed ExecStart drop-in,
the production lock, the service's journal sequence and touched-target rollback.

HTTPS History requests may set `selected_workers` to a nonempty list of distinct
keys from `workers`. Keep the complete fleet and its worker pins in the request;
only the selected workers are changed, while all workers and the publisher still
pass the normal checks. Omitting this field selects every worker.
Full warming is a release gate for selected workers. An unselected provider must
remain ready with valid ownership, runtime counts and no preparation failures;
its ongoing background warming does not block another provider's repair.
The optional `publication.publication_root` pins a reviewed prepared-storage
directory from the already pinned publisher configuration, instead of the
original publication directory. A mismatch or a relative directory refuses.

For a recent worker already refusing history after a reorganization,
`unready_predecessors` may map a selected worker key to
`{binary_sha256, invocation_id}`. Both pins must match its running predecessor,
and `/v2/shards/init` must return 503 with `publication invalidated by reorg`.
When a restarted owner has not opened that listener yet, a nonempty valid
`active.invalid.json` in its pinned provider root supplies the revocation evidence.
This exception admits only that predecessor; its replacement must meet the
current-publication and warm-readiness requirements. It cannot combine with
`repair`, which remains specific to a recorded failed rollback.

- **Unified owner.** New transactions run only when the inventory's `publisher.managed_products`
  names the product: the one `pir-publisher.service` server on `controller.host` is the controller
  authority; pass `--descriptors tools/deploy/publisher/transparent-services.toml`. The request pins
  that unit and `/etc/wallet-pir/publisher.json`; the enabled product section holds the settings
  checked below, and its `listen` (history) or `status_listen` (display) serves the product's
  `/v1/status`. Only `workers` transactions run, never restarting the publisher, and `baseline`
  records only the workers; a `controller` request refuses and the publisher executable changes
  through `pir-deploy publisher <sha>` ([publisher](../publisher.md)). A standalone controller still
  running or still in the inventory beside it refuses.
- **History providers.** The publisher distributes History only over HTTPS, so its History workers
  are autonomous providers: each pins its `--config` file (`config_sha256`) and unit (`unit_sha256`),
  the request has `load: null`, and fleet-controlled worker pins refuse. Every provider's publisher
  must serve a compatible discovery document.
- **Release identity** is the request's `release.git_sha` and `release.binary_sha256`; a mutating
  command also requires the installed operations package to name that Git revision.
- Pin `publication.source_sha` for v13 History. For 4k8 Display, pin
  `<root>/display-root.json` under `controller.files`. Record the publisher's
  normalized unit and configuration digests. Record each worker's readiness
  identity, cache limits and arguments. Display uses the `combined` role.
- **Current authority.** The publisher's map advances during a rollout, so nothing map-dependent is
  pinned. A worker's `map_sha256` must equal the current map (history `/v1/status` `map_sha256` with
  phase `serving`; display `published.map_sha256` with phase `running`, `halted` null and `stalled`
  false), read before and after the worker. A recent History provider's assignment fields must match
  the `assignment.json` its own active publication records; `warm_runtimes` must equal
  `target_runtimes` with no `prewarm_failed`. Display workers must be `ready`, `warm` and report
  `covered_through`. After a worker becomes HTTP-ready, the operator waits within the authority's
  readiness budget for publication to recover, then repeats the publication and ownership checks.
  An authority that remains stalled causes rollback; worker HTTP readiness alone cannot commit the
  upgrade.
- History refuses unless its section holds `follow_journal: false`, the full-v4 journal and the
  full-v13 publication root. Display refuses unless its section names the pinned `root`.
- Worker readiness uses the existing product warmup budgets: 1,800 seconds for history and 7,200
  seconds for the 4k8 Display request. Full warm readiness remains required; the generic binary
  engine's 180-second default is insufficient for the documented archive restore times.
- Use the unified publisher for new deployments. For standalone controller
  records the upgrade tool permits only `status` and `rollback`. A History
  rollback checks the recorded load host, resume policy and `pins.json`
  digest under `/srv/transparent-activity/canonical-load/v13`.
  It stops `transparent-v2-5qps-continuous.service`, restores the workers and
  writes pins for those binaries. Keep the load stopped until exact answers
  pass. Preserve the latch and incident records.
- **Alert delivery is reported, not inferred.** `plan`, `preflight` and `status` print `notifications:` lines
  for this service:
  - the `alert_mode` configured in `/etc/pir-quality/transparent-production.json`, labelled as read only at
    APM start;
  - the mode the running APM last evaluated in, from its incident database;
  - a warning when the two disagree;
  - delivery health from APM's `monitor-status`.

  Anything unreadable is `unknown`. When the running mode is not `active`, the output says that incidents
  during the upgrade are recorded only. pir-apm keeps running through a worker upgrade. Once a service is
  active, the unavailability a restart causes fires and recovers real incidents (archive warm-up takes
  minutes). The tool sends no deployment notification of its own.
- The upgrade tool accepts only `transparent-v13-archive.service` and
  `transparent-v13-recent.service` for History. Display uses
  `transparent-txid-display-worker.service`.
- The checks run in preflight, under the lock before any change, after every restart (a changed
  identity or an unhealthy authority fails the transaction and rolls back every touched target) and
  after rollback. Publications, assignments, journals and routing are never written; unit drift
  beyond the binary refuses.
- `make check-ops-contracts` runs `tools/transparent/tests/test_binary_upgrade.py`.

## Recent provider containment and offline collection

`transparent-provider-maintenance-{plan,preflight,deploy,status}` operates only on
the installed `transparent-v13-recent.service`. Requests use schema
`transparent-provider-maintenance/1` and name `git_sha`, `worker` (the qualified
inventory key), `action`, `expected`, and `retained_publications` (absolute rollback
publication paths, or an empty list). `expected` pins `unit_sha256` (the normalized
effective unit digest), `config_sha256`, `binary_sha256` and `invocation_id` (null
only when systemd reports no invocation). The operations release must match
`git_sha`. Pass `--request` and `--request-sha256` to every command; deploy also
requires `--expect-plan-sha256`.

- `action: quiesce` stops only the exact pinned invocation already returning the
  reorganization refusal above. Archive must remain ready. This contains growth
  while the replacement is validated; it does not establish recovery.
- `action: collect` requires the recent worker stopped, no unfinished History
  upgrade, and exclusive bootstrap and source-catalog locks. Plan/preflight with
  `--output FILE` saves the complete private deletion manifest. Retain the saved
  active publication and its inputs, explicit rollback publications, and three
  newest unused trees. Collection removes older trees, then unreferenced catalog
  revisions, then unlinked objects. It preserves safety records and foreign files,
  refuses malformed metadata, and never follows publication symlinks. Changed
  manifest identities refuse before deletion. Deleted cache bytes have no rollback.
- `action: resume` starts the unchanged pinned predecessor after collection. It
  does not assert readiness. Capture its new invocation and use a recent-only
  binary-upgrade request to install the validated fix; do not leave the old retry
  loop running unattended.

Each action is a separate approved, journaled transaction under the production
lock. Recheck the unit and configuration pins between actions. On interruption,
inspect `status` and actual process state before continuing. An unknown stop or
partial collection must not trigger an automatic restart. Neither archive nor
publisher is restarted; no incident latch or safety floor is reset.

The autonomous worker also collects failed publication attempts before allocating
another tree and after a refused pass. It protects active, retained, held and
candidate trees plus three unused trees. A blocked collector refuses further
staging; successful activation is not required to reclaim abandoned versions.
Check filesystem free space rather than summing hard-linked directory sizes.

## Continuous load repair

`transparent-load-repair-{plan,preflight,deploy,status,rollback}` (`tools/transparent/lib/load_repair.py`)
restores a stopped `transparent-v2-5qps-continuous.service` when its checker script is at fault. It
installs this operations release's `transparent-quality-load.py` at the immutable
`/srv/transparent-activity/ops/load-scripts/<sha256>/` and changes only the script path in the
file that owns the effective `ExecStart`. On the coordinator that is the publisher's
`zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz-publisher.conf` drop-in, not the fragment. The rewritten
effective unit must equal the current one except for that path, so arguments, limits and controller
bindings are kept. It starts only that unit. The request (`transparent-load-repair/1`) pins:

- the fragment bytes, every drop-in as `previous.drop_ins` `{path: sha256}` (`{}` for none), and
  the script the effective `ExecStart` runs now;
- the load's `pins.json`, `rate-query` and `fixture.json`;
- each pinned worker's `{host, unit}`;
- an independent encrypted-answer `exact_check` `{host, argv, timeout}`. Copy it from the
  inventory's History exact check.

If a prior upgrade left stale load pins, `load.replacement_pins` may explicitly map
every worker ID to its reviewed running binary hash. The operation still pins the
old `pins.json` bytes and refuses worker or input drift. It writes replacement pins
only after the independent encrypted-answer check, alongside the repaired unit file.
Rollback restores both previous files and leaves the checker stopped. Without this
field, the existing worker pins must match and are never changed.

Plan and preflight are read-only; preflight also runs the exact check. Deploy takes the reviewed
`plan_sha256` and holds the production lock. It refuses a `latched.json`, a worker that is not
running its pinned binary, changed load inputs or unit files, a running unit or an unfinished
transaction. It then stages the script and runs the exact check, and only after that writes the
owning file and starts the unit. It waits up to 300 s for `status.json` to report `running`. A
failure or `rollback` stops the unit and restores the journaled previous bytes of that file;
rollback refuses a file changed outside the transaction unless `--force`. The fragment and other
drop-ins, old script, pins, permit, latch and incident logs are never written. Run from an unpacked
operations release, deploy requires that release to be `script.git_sha`; a checkout without
`operations.json` is accepted as for other recipes.

```sh
D=tools/scripts/wallet-pir-deploy.py; R=(--request repair.json --request-sha256 "$(sha256sum < repair.json | cut -d' ' -f1)")
$D --inventory "$INV" --state-dir "$STATE" transparent-load-repair-plan "${R[@]}"
$D --inventory "$INV" --state-dir "$STATE" transparent-load-repair-preflight "${R[@]}"
$D --inventory "$INV" --state-dir "$STATE" transparent-load-repair-deploy "${R[@]}" --expect-plan-sha256 <plan_sha256>
$D --inventory "$INV" --state-dir "$STATE" transparent-load-repair-status "${R[@]}"
```

Tests: `tools/transparent/tests/test_load_repair.py`, in `make check-ops-deploy`.

## Transparent alert activation

`transparent-alerts-{plan,preflight,deploy,status,rollback,test}` (`tools/transparent/lib/alert_activation.py`)
is the supported way to upgrade the coordinator's running pir-apm and change only these alert modes:

- the `alert_mode` of the named services (`transparent`, `txid`) in pir-apm's Transparent configuration;
- the external pir-monitor's `PIR_MONITOR_SERVICE_ALERT_MODE`.

The second setting is one family covering the Receiver, Status, Transparent and txid probes together. The
monitor's global `PIR_MONITOR_ALERT_MODE` and pir-apm's other families are not changed.

Production activated Transparent and txid quality alerts and the external service probes on
2026-10-19 at about 17:39 UTC with source `653793f985c5b17622d581e4d616a341c2aea613`.
Transaction `transparent-alerts-20261019T173754Z-ea059a45242d-4d2ecc` committed; subsequent status verified
both running modes and preserved credential wrappers. The APM binary is
`ea059a45242dd83ac60db8569a7828ce841840a0670a8f88ad1e50d2fce5c0cd`. Operations qualification
[39293602410](https://github.com/valargroup/wallet-pir/actions/runs/39293602410), main CI, and all 154 APM
and 5 monitor tests passed at that source. The binary came from the successful release-build job in
[39293606439](https://github.com/valargroup/wallet-pir/actions/runs/39293606439); the unrelated Enhance
publisher lifecycle timeout was explicitly excluded from this APM-only acceptance. Full Enhance
qualification is not claimed.

The isolated live-source check passed before activation. Final checks found ready workers, fresh canonical
publications agreeing across origins, four successful public exact probes, no active disabled-scaler incident,
and empty outboxes. Both labelled firing/recovery pairs reached Slack:
[APM](https://zcashzcaloors.slack.com/archives/C0C3L7DDKC2/p1792431633161929) and
[external monitor](https://zcashzcaloors.slack.com/archives/C0C3L7DDKC2/p1792431673654559).
Capacity and scaling modes retain their prior shadow settings. The 24-hour active observation window
starts at activation; the delivery tests do not complete that window or the separate policy-threshold drills.
Rollback uses the pinned request and the committed transaction above, with the command shown below.

The request (`transparent-alert-activation/1`, bound by `--request-sha256`) has two components. `apm` is
`pir-apm.service` and `monitor` is `pir-monitor.service`; `monitor` may be `null`. Each component pins:

- the host;
- `unit_files_sha256`, the exact loaded fragment and drop-ins;
- `wrapper_sha256`, the `credential-exec.py` digest;
- `running_sha256`, the executable after the wrapper execs it;
- its incident database (`state_path`) and loopback `listen`, which must equal the running process's own
  `*_STATE_PATH` and `*_LISTEN`;
- the `environment` label for test messages.

`apm` also pins:

- `release`: `git_sha` (40 lowercase hex) and `binary_sha256`;
- `config`: `path` (which must be the running `PIR_APM_TRANSPARENT_CONFIG`), `previous_sha256`, and
  `alert_modes`, which names only `transparent` and `txid`.

`monitor` also pins `service_alert_mode`.

Every host observation goes through `alert_host_probe.py`. Its source is sent to `python3 -c` on the host, and it
prints only small whitelisted JSON fields:

- the running process's settings, read from `/proc/<pid>/environ` and limited to path, listen and mode keys;
- each family's mode from the incident database, opened read-only;
- a summary of `monitor-status`, read with a 16 MiB bound. An oversized or invalid body is an error, never a
  truncated parse. Delivery failures are reported as present or absent, never as text.

Secrets in the environment or in error messages never leave the host. `plan`, `preflight` and `status` print the
observed values next to the pins.

What a deploy changes:

- **pir-apm.** The release is staged immutably at `/opt/pir-quality/releases/<sha256>/pir-apm` and must pass
  `--help` there. Before any live write, under the lock, it then runs as an isolated shadow process beside the
  running one:
  - it uses the running process's nonsecret `PIR_APM_*` settings, so it reads the real configured sources;
  - its state, history and configuration copy are temporary, with every mode set to `shadow`;
  - it uses loopback port 3092, has no webhook and no scaler, and runs as the unit's user;
  - it is stopped and removed within 120 s.

  It must evaluate with the Transparent configuration enabled and record `shadow` for `transparent` and `txid`.
  Through its `/api/quality`, with the same bound, each service must also have:
  - at least one configured source;
  - every source sampled without error, within APM's own freshness limits (45 s, or 90 s for the independent
    probe);
  - every source that reports readiness ready;
  - a publication sampled within 90 s, canonical and agreed across origins.

  Only source names reach the runner, never their error text. If any of this fails, the deploy fails with nothing
  live changed.

  Only the final binary argument of `python3 <credential-exec.py> <pir-apm>` changes, through the managed
  `zzz…-wallet-pir-release.conf` ExecStart drop-in. A deploy refuses when:
  - any other unit setting would change;
  - a later drop-in sets ExecStart;
  - the unit does not run through the wrapper.

  The configuration changes only the named services' `alert_mode`.
- **pir-monitor.** A deploy writes `/etc/pir-monitor/service-alert-mode.env` and the drop-in
  `pir-monitor.service.d/95-service-alert-mode.conf`, which adds that file as the last `EnvironmentFile` so it
  applies over `Environment=` and `monitor.env`. Credential drop-ins, wrappers, `monitor.env` and every SQLite
  database are left as they are.
- **Under the production lock.** The deploy checks the schema fence, then reruns every pin and process-binding
  check. The runner journal records each previous byte and the previous running modes before any write. Each
  component is restarted and verified in turn:
  - a new systemd invocation running the expected executable, still bound to the request's paths;
  - an `evaluated_at` later than before the restart;
  - `progress_ok`, working storage, and configured delivery with no failure;
  - the requested running modes.

  A lost restart reply is recorded as uncertain and resolved by observation. Any failure after a write restores
  every touched component. Each restored process must have evaluated again and recorded its previous modes; its
  delivery health is reported but not required.
- **Rollback.** `rollback` restores a committed or interrupted transaction. It refuses when a file changed after
  the transaction, unless given `--force` after review.
- **Status.** With the same request, `status` checks the live state against that request's committed transaction
  (new state) or rolled-back transaction (previous state), not against the pre-deploy pins, and reports drift.
  Without a finished transaction, it checks the pins.

`test --component apm|monitor` sends real labelled test messages:

- It queues one labelled `PIR test · FIRED` / `RECOVERED` pair into that component's existing outbox. It runs the
  checksum-qualified `pir-apm --enqueue-test-alert` through `runuser` as the unit's `User` and `Group`, so no
  root-owned WAL or SHM file is created. The command writes the outbox and exits without starting a daemon.
- The monitor host gets a copy of that binary at `/opt/pir-monitor/tools/<sha256>/pir-apm`.
- The running service's own delivery worker sends the messages: pir-monitor reads `PIR_APM_SLACK_WEBHOOK_URL`
  through its wrapper.
- The command waits until `monitor-status` shows the queue drained with a newer `last_success`. Messages that are
  not delivered stay queued in the durable outbox, and the command fails.

Production order, from the operator's checkout of the qualified revision, with the reviewed request:

```bash
D=tools/scripts/wallet-pir-deploy.py; R=(--request activation.json --request-sha256 "$(sha256sum activation.json | cut -d' ' -f1)")
$D --inventory "$INV" --state-dir "$STATE" transparent-alerts-plan "${R[@]}"
$D --inventory "$INV" --state-dir "$STATE" transparent-alerts-preflight "${R[@]}" --binary pir-apm
$D --inventory "$INV" --state-dir "$STATE" transparent-alerts-deploy "${R[@]}" --binary pir-apm
$D --inventory "$INV" --state-dir "$STATE" transparent-alerts-test "${R[@]}" --component apm
$D --inventory "$INV" --state-dir "$STATE" transparent-alerts-test "${R[@]}" --component monitor
$D --inventory "$INV" --state-dir "$STATE" transparent-alerts-status "${R[@]}"
# Back out (restores binary selection, configuration, drop-ins and processes):
$D --inventory "$INV" --state-dir "$STATE" transparent-alerts-rollback "${R[@]}"
```

The monitor host is reached through the coordinator (`"jump": "coordinator"` in the inventory). Rolling back to
shadow without changing the binary uses a new request with `alert_modes` and `service_alert_mode` set to
`shadow` and `release.binary_sha256` equal to the running binary.

Once a service is active, a Transparent maintenance restart pages for real: archive warm-up takes minutes and the
public path is not uninterrupted.

Tests: `tools/transparent/tests/test_alert_activation.py`, through
`tools/tests/operations/deploy/test_transparent_alert_activation.py` in `make check-ops-deploy`.

Configure the inventory's `exact_check` with the product's encrypted independent-answer probe.
Deployment runs it after restart and rolls back on failure. After the continuous load resumes,
verify its health and run the existing public query gate before declaring the rollout complete.
