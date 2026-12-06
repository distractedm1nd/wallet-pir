//! Autonomous full-coverage display synchronization. Disk bytes never confer authority.
use super::{
    live::{DisplayCommand, DisplayLive, DisplayPublication},
    service::DisplayRuntime,
};
use crate::transparent::source::{is_superseded, superseded, Config, Source};
use pir_pipeline::{
    consumer::{Consumer, ConsumerEngine, ConsumerPass, PeerHandover, PeerReservation},
    Input,
};
use pir_publication::records::persist;
use std::{
    collections::BTreeSet,
    path::Path,
    sync::{Arc, RwLock},
};
use transparent_shared::{
    publication::{self, Current, Error},
    tx_detail::{
        distribution::{Inventory, PREFIX, SCHEMA},
        set::MAP_FILE,
        DisplayRole,
    },
};

#[derive(Default, serde::Serialize, serde::Deserialize)]
struct Floor {
    revision: u64,
    digests: BTreeSet<String>,
}

/// Display-specific validation and activation using shared HTTPS synchronization.
pub struct Manager {
    sync: pir_pipeline::consumer::polling::SyncManager<ConsumerEngine<DisplaySync>>,
}
impl Manager {
    /// Check publisher discovery, then open the provider root. An unreachable or
    /// incompatible publisher opens no state.
    pub async fn new(
        config: Config,
        service: crate::transparent::config::ServiceConfig,
    ) -> Result<Self, Error> {
        crate::transparent::source::discover(&config).await?;
        Ok(Self {
            sync: pir_pipeline::consumer::polling::SyncManager::new(ConsumerEngine::new(
                DisplaySync::new(config, service)?,
            )),
        })
    }
    pub fn router(&self) -> axum::Router {
        self.sync.task().context().router()
    }
    pub async fn ready(&self) -> bool {
        self.sync.task().context().ready().await
    }
    /// The live provider whose router this manager serves.
    pub fn live(&self) -> DisplayLive {
        self.sync.task().context().live.clone()
    }
    pub async fn poll_once(&mut self) -> Result<serde_json::Value, Error> {
        self.sync.poll_once().await.map(ConsumerPass::into_report)
    }
    /// Synchronize until a publisher contract version mismatch, which is
    /// returned unchanged. Every other failure is retried.
    pub async fn run(self) -> Error {
        self.sync.run().await
    }
    /// [`Self::run`] until `stop`; a pass in progress finishes first.
    pub async fn run_until(self, stop: impl std::future::Future<Output = ()>) -> Option<Error> {
        self.sync.run_until(stop).await
    }
}

struct DisplaySync {
    config: Config,
    source: Source,
    live: DisplayLive,
    current: Option<Current>,
    floor: Floor,
    _lock: Arc<std::fs::File>,
    synchronization: Arc<RwLock<serde_json::Value>>,
}
impl DisplaySync {
    pub fn new(
        mut config: Config,
        service: crate::transparent::config::ServiceConfig,
    ) -> Result<Self, Error> {
        std::fs::create_dir_all(&config.directory)?;
        if !std::fs::symlink_metadata(&config.directory)?.is_dir() {
            return Err("display provider root is not a real directory".into());
        }
        config.directory = std::fs::canonicalize(&config.directory)?;
        let lock = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(config.directory.join("bootstrap.lock"))?;
        lock.try_lock()
            .map_err(|_| "another display consumer owns this directory")?;
        crate::transparent::validation::cleanup_repairs(&config.directory)?;
        let source = Source::for_product(&config, PREFIX, SCHEMA)?;
        let mut floor: Floor = match std::fs::read(config.directory.join("revocation-floor.json")) {
            Ok(bytes) => serde_json::from_slice(&bytes)?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Floor::default(),
            Err(e) => return Err(e.into()),
        };
        let revoked: BTreeSet<String> =
            match std::fs::read(config.directory.join("active.invalid.json")) {
                Ok(bytes) => serde_json::from_slice(&bytes)?,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => BTreeSet::new(),
                Err(e) => return Err(e.into()),
            };
        if !revoked.is_subset(&floor.digests) {
            floor.revision = floor
                .revision
                .max(source.observed_revision(&config.directory)?);
            floor.digests.extend(revoked);
            persist(&config.directory.join("revocation-floor.json"), &floor)?;
        }
        let lock = Arc::new(lock);
        let live = DisplayLive::new(
            DisplayRuntime::new_required(service),
            DisplayRole::Combined,
            3,
            config.directory.join("active.json"),
            Vec::new(),
            None,
        )?
        .own_source_directory(config.directory.clone(), lock.clone());
        Ok(Self {
            config,
            source,
            live,
            current: None,
            floor,
            _lock: lock,
            synchronization: Arc::new(RwLock::new(serde_json::json!({"state":"not-polled"}))),
        })
    }
    pub fn router(&self) -> axum::Router {
        let sync = self.synchronization.clone();
        let live = self.live.clone();
        self.live.router().route("/v1/provider-status", axum::routing::get(move || {
            let sync=sync.clone(); let live=live.clone(); async move {
                let status=live.command(DisplayCommand::Status).await.unwrap_or_default();
                axum::Json(serde_json::json!({"synchronization":sync.read().unwrap().clone(),
                    "artifact_validation":status["artifact_validation"],
                    "verified_publication":status["active"],"runtime_readiness":{"warm":status["warm"]},
                    "revoked_revisions":status["revoked_revisions"]}))
            }
        }))
    }

    async fn observe_publication(&mut self) -> Result<Current, Error> {
        let polled = self
            .source
            .poll(
                &self.config.directory,
                self.current.as_ref(),
                &self.config.network,
                &self.config.genesis_hash,
            )
            .await?;
        let (current, storage_error) = match polled {
            Some(value) => value,
            None => (
                self.current
                    .clone()
                    .ok_or("unchanged without an active display publication")?,
                None,
            ),
        };
        let reconciled = reconcile_serving(
            &mut self.source,
            &self.config.directory,
            &self.live,
            &mut self.floor,
            &current,
        )
        .await;
        if let Some(error) = storage_error {
            return Err(error);
        }
        reconciled?;
        // The revisions this pointer covers are already fenced. A reorg's
        // replacement follows within seconds, and those revisions stay refused
        // until a pass succeeds, so this retries after a second.
        ineligible_pointer(current)
    }
    /// Reclaim obsolete downloads even when the next publication cannot be fetched.
    async fn collect(&self) -> Result<(), Error> {
        let reply = self.live.command(DisplayCommand::Collect).await?;
        if reply["source_collection_deferred"] != false {
            return Err("display source collection deferred; download paused".into());
        }
        Ok(())
    }
    /// Whether a checked publication is actually active; saved pointers alone never count.
    pub async fn ready(&self) -> bool {
        self.live
            .command(DisplayCommand::Status)
            .await
            .is_ok_and(|s| s["active"].is_object() && s["ready"] == true)
    }
    async fn download(&mut self, current: &Current) -> Result<DisplayPublication, Error> {
        let raw = self
            .source
            .small(
                &format!("inventories/{}", current.inventory_sha256),
                16 << 20,
            )
            .await?;
        if publication::digest(&raw) != current.inventory_sha256 {
            return Err("display inventory digest mismatch".into());
        }
        let inventory: Inventory = serde_json::from_slice(&raw)?;
        inventory.validate(&self.config.network, &self.config.genesis_hash)?;
        let stage = self.config.directory.join(format!(
            "staging-{}-{}",
            current.revision,
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_nanos()
        ));
        std::fs::create_dir(&stage)?;
        // Keep a failed tree: it links only downloaded objects and is never
        // served, so the next attempt re-links them and downloads only what is
        // missing. A first download outlasts the publisher's retention of
        // superseded artifacts, so without this every retry restarts from
        // nothing. Collection bounds kept trees like any unused publication.
        async {
            let objects = crate::transparent::objects::prepare_objects(&self.config.directory)?;
            let mut transfer = std::time::Duration::ZERO;
            for artifact in &inventory.artifacts {
                let fetched = crate::transparent::objects::ensure_object(
                    &mut self.source,
                    &objects,
                    artifact,
                    &mut transfer,
                )
                .await?;
                crate::transparent::objects::stage_object(
                    &self.config.directory,
                    &stage,
                    &fetched.file,
                    artifact,
                )?;
            }
            let map: zakura_pir_protocol::transparent::shard::display::DisplayMap =
                serde_json::from_slice(&std::fs::read(stage.join(MAP_FILE))?)?;
            if map.sha256() != inventory.map_sha256
                || map.network != self.config.network
                || map.genesis_hash != self.config.genesis_hash
            {
                return Err("display map/inventory identity mismatch".into());
            }
            let tip = map.shards.last().ok_or("empty display map")?;
            if tip.end_height != current.anchor_height
                || tip.terminal_block_hash != current.anchor_hash
            {
                return Err("display anchor names another map".into());
            }
            persist(&stage.join("verified-display-inventory.json"), &inventory)?;
            crate::transparent::source::sync_tree(&stage)?;
            Ok(DisplayPublication {
                directory: stage.clone(),
                map_sha256: inventory.map_sha256,
            })
        }
        .await
    }
    async fn prepare_display(
        &mut self,
        current: Current,
        publication: DisplayPublication,
        recovery_error: Option<Error>,
    ) -> Result<PreparedDisplay, Error> {
        let directory = std::fs::canonicalize(&publication.directory)?;
        if !directory.starts_with(&self.config.directory) {
            return Err("saved display publication escapes provider root".into());
        }
        // Preparation below strictly verifies every referenced revision. Read
        // the identity-bound map here for the final chain-anchor checks rather
        // than loading and checking all tables twice on every retry.
        let map: zakura_pir_protocol::transparent::shard::display::DisplayMap =
            serde_json::from_slice(&std::fs::read(directory.join(MAP_FILE))?)?;
        if map.sha256() != publication.map_sha256
            || map.network != self.config.network
            || map.genesis_hash != self.config.genesis_hash
        {
            return Err("saved display publication identity mismatch".into());
        }
        let anchors: Vec<_> = map
            .shards
            .iter()
            .map(|shard| {
                (
                    shard.manifest_digest.clone(),
                    shard.end_height,
                    shard.terminal_block_hash.clone(),
                )
            })
            .collect();
        let status = self.live.command(DisplayCommand::Status).await?;
        let expected = status["active"]["map_sha256"]
            .as_str()
            .unwrap_or_default()
            .to_string();
        self.live
            .command(DisplayCommand::Prepare {
                expected: expected.clone(),
                publication: publication.clone(),
            })
            .await?;
        let operation = self.live.reserve_activation().await;
        Ok(PreparedDisplay {
            current,
            publication,
            expected,
            anchors,
            operation,
            recovery_error,
        })
    }
}
struct DownloadedDisplay {
    publication: DisplayPublication,
    recovery_error: Option<Error>,
}
struct PreparedDisplay {
    current: Current,
    publication: DisplayPublication,
    expected: String,
    anchors: Vec<(String, u64, String)>,
    operation: tokio::sync::OwnedMutexGuard<()>,
    recovery_error: Option<Error>,
}

impl Consumer for DisplaySync {
    type Observation = Current;
    type Candidate = Current;
    type Artifacts = DownloadedDisplay;
    type Loaded = PreparedDisplay;
    type Validation = (Current, Vec<(String, u64, String)>);
    type Authority = ();
    type Report = serde_json::Value;
    async fn settle(&mut self) -> Result<(), Error> {
        self.source.discover().await
    }
    async fn observe(&mut self) -> Result<Current, Error> {
        self.observe_publication().await
    }
    fn eligible(&self, current: &Current) -> bool {
        current.eligible()
    }
    fn keep_loaded(&self, _: &PreparedDisplay) -> bool {
        false
    }
    async fn check_serving(&mut self, _: &Current) -> Result<(), Error> {
        Ok(())
    }
    async fn select(&mut self, current: &Current) -> Result<Input<Current>, Error> {
        self.collect().await?;
        crate::transparent::validation::repair_failed(&mut self.source, &self.config.directory)
            .await;
        Ok(if self.current.as_ref() == Some(current) {
            Input::Unchanged
        } else {
            Input::Work(current.clone())
        })
    }
    async fn reserve(&mut self, _: &mut Current) -> Result<PeerReservation, Error> {
        Ok(pir_pipeline::consumer::reservations::NoPeers.reserve())
    }
    async fn obtain(&mut self, current: &Current) -> Result<DownloadedDisplay, Error> {
        match self.download(current).await {
            Ok(publication) => Ok(DownloadedDisplay {
                publication,
                recovery_error: None,
            }),
            Err(error) => {
                if self.current.is_none() {
                    if let Ok(bytes) = std::fs::read(self.config.directory.join("active.json")) {
                        if let Ok(publication) = serde_json::from_slice(&bytes) {
                            return Ok(DownloadedDisplay {
                                publication,
                                recovery_error: Some(error),
                            });
                        }
                    }
                }
                Err(error)
            }
        }
    }
    async fn load(
        &mut self,
        current: Current,
        downloaded: DownloadedDisplay,
    ) -> Result<PreparedDisplay, Error> {
        self.prepare_display(current, downloaded.publication, downloaded.recovery_error)
            .await
    }
    async fn rebind(
        &mut self,
        _: &Current,
        loaded: PreparedDisplay,
    ) -> Result<PreparedDisplay, Error> {
        Ok(loaded)
    }
    fn validate(
        &self,
        latest: &Current,
        loaded: &PreparedDisplay,
    ) -> Result<Self::Validation, Error> {
        if latest != &loaded.current {
            return Err(superseded("display candidate superseded or invalidated"));
        }
        Ok((latest.clone(), loaded.anchors.clone()))
    }
    async fn authorize(&mut self, _: &Current, checked: &Self::Validation) -> Result<(), Error> {
        let (current, anchors) = checked;
        let latest = current.clone();
        let live = self.live.clone();
        let root = self.config.directory.clone();
        let mut keep = BTreeSet::new();
        for (digest, height, hash) in anchors {
            if !self.source.anchor(&latest, *height, hash).await? {
                let revoked = revoke(
                    &root,
                    &live,
                    &mut self.floor,
                    &latest,
                    BTreeSet::from([digest.clone()]),
                );
                // The chain can change after the preceding pointer check.
                // Refresh serving authority before leaving the rejected candidate.
                let reconciled =
                    refresh_serving(&mut self.source, &root, &live, &mut self.floor, &latest).await;
                revoked?;
                reconciled?;
                return Err("display candidate has noncanonical history".into());
            }
            if self.floor.digests.contains(digest) && latest.revision <= self.floor.revision {
                return Err("display recovery requires a higher source revision".into());
            }
            keep.insert(digest.clone());
        }
        let final_current =
            refresh_serving(&mut self.source, &root, &live, &mut self.floor, current).await?;
        if final_current != latest {
            return Err(superseded("display current changed during anchor checks"));
        }
        live.restore_verified(&keep)?;
        Ok(())
    }
    async fn confirm(&mut self, _: &mut PreparedDisplay) -> Result<PeerReservation, Error> {
        Ok(pir_pipeline::consumer::reservations::NoPeers.reserve())
    }
    async fn commit(
        &mut self,
        loaded: PreparedDisplay,
        _: Self::Validation,
        _: (),
    ) -> Result<(serde_json::Value, PeerHandover), Error> {
        self.live
            .commit_checked(
                loaded.expected,
                loaded.publication.map_sha256,
                loaded.operation,
            )
            .await?;
        if let Some(error) = loaded.recovery_error {
            return Err(error);
        }
        self.collect().await?;
        self.current = Some(loaded.current.clone());
        Ok((
            serde_json::json!({"unchanged":false,"revision":loaded.current.revision,"downloaded_bytes":self.source.downloaded()}),
            pir_pipeline::consumer::reservations::NoPeers.complete(),
        ))
    }
    async fn serving_report(&mut self) -> serde_json::Value {
        serde_json::json!({"unchanged":true,"revision":self.current.as_ref().map_or(0, |current| current.revision)})
    }
    async fn pass_started(&mut self) {
        self.source.reset_budget();
        *self.synchronization.write().unwrap() = serde_json::json!({"state":"synchronizing"});
    }
    async fn pass_finished(&mut self, result: &Result<ConsumerPass<Self::Report>, Error>) {
        if result.is_err() {
            if let Err(error) = self.collect().await {
                tracing::warn!(%error, "display source collection deferred after failed synchronization");
            }
        }
        let mut status = self.synchronization.write().unwrap();
        *status = match result {
            Ok(ConsumerPass::Committed { report, .. } | ConsumerPass::Deferred { report }) => {
                serde_json::json!({"state":"synchronized","last_change":report})
            }
            Err(error) => {
                tracing::warn!(%error,"display synchronization refused");
                serde_json::json!({"state":"refused","error":error.to_string()})
            }
        };
    }
    fn terminal(&self, error: &Error) -> bool {
        crate::transparent::source::is_incompatible(error)
    }
    /// A pass that a newer publication outran, that found the publisher
    /// restarting, or that saw a withdrawn or noncanonical pointer after
    /// fencing the revisions it covers, retries after a second instead of
    /// backing off. A fenced revision stays refused until a pass succeeds.
    fn transient(&self, error: &Error) -> bool {
        is_superseded(error)
            || error
                .downcast_ref::<pir_sync_manager::DiscoveryError>()
                .is_some_and(pir_sync_manager::DiscoveryError::unavailable)
    }
}

/// `current` when it may be served, or a superseded error when a reorg has
/// withdrawn it or shown it noncanonical. Callers fence first; see
/// [`reconcile_serving`].
fn ineligible_pointer(current: Current) -> Result<Current, Error> {
    if current.eligible() {
        Ok(current)
    } else {
        Err(superseded("display source is withdrawn or noncanonical"))
    }
}

/// Fence memory first; a failed durable write must never release an orphaned answer.
fn revoke(
    root: &Path,
    live: &DisplayLive,
    floor: &mut Floor,
    current: &Current,
    digests: BTreeSet<String>,
) -> Result<(), Error> {
    // Rechecking a still-revoked predecessor must not move the recovery floor
    // up to every new canonical publication. Recovery clears the live fence,
    // so a later invalidation of the same digest still raises the floor.
    if !live.revocations_cover(&digests) || !digests.is_subset(&floor.digests) {
        floor.revision = floor.revision.max(current.revision);
    }
    floor.digests.extend(digests.iter().cloned());
    // Always fence and retry both durable writes, including after a prior error.
    let owner = live.revoke(&digests);
    let saved = persist(&root.join("revocation-floor.json"), floor);
    owner?;
    saved?;
    Ok(())
}

/// Apply every accepted source snapshot to active and retained serving views.
/// A recovered canonical pointer may omit a withdrawal the consumer missed, so
/// exact anchor checks must precede even a superseded-candidate return.
async fn reconcile_serving(
    source: &mut Source,
    root: &Path,
    live: &DisplayLive,
    floor: &mut Floor,
    current: &Current,
) -> Result<(), Error> {
    let anchors: BTreeSet<_> = live.anchors().into_iter().collect();
    if let Some(from) = current.invalidated_from {
        let digests = anchors
            .iter()
            .filter(|(_, height, _)| *height >= from)
            .map(|(digest, _, _)| digest.clone())
            .collect();
        revoke(root, live, floor, current, digests)?;
    }
    if !current.eligible() {
        let digests = anchors
            .iter()
            .filter(|(_, height, hash)| {
                *height == current.anchor_height && *hash == current.anchor_hash
            })
            .map(|(digest, _, _)| digest.clone())
            .collect();
        revoke(root, live, floor, current, digests)?;
    }
    let recorded = source.observe(root, current);
    // A storage failure cannot hide exact negative evidence from the live owner.
    let checked = async {
        for (digest, height, hash) in anchors {
            if !source.anchor(current, height, &hash).await? {
                revoke(root, live, floor, current, BTreeSet::from([digest]))?;
            }
        }
        Ok(())
    }
    .await;
    recorded?;
    checked
}

/// Read a fresh pointer and reconcile serving authority before any caller can
/// reject a superseded candidate or publish a replacement.
async fn refresh_serving(
    source: &mut Source,
    root: &Path,
    live: &DisplayLive,
    floor: &mut Floor,
    identity: &Current,
) -> Result<Current, Error> {
    let (current, storage) = source
        .poll(root, None, &identity.network, &identity.genesis_hash)
        .await?
        .ok_or("missing display current")?;
    let reconciled = reconcile_serving(source, root, live, floor, &current).await;
    if let Some(error) = storage {
        return Err(error);
    }
    reconciled?;
    Ok(current)
}

#[cfg(test)]
mod tests;
