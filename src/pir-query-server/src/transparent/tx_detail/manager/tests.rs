use super::*;
use transparent_shared::publication::Eligibility;
use transparent_shared::tx_detail::set::MAP_FILE;

fn live(root: &Path) -> DisplayLive {
    DisplayLive::new(
        DisplayRuntime::new_required(crate::transparent::config::ServiceConfig::default()),
        DisplayRole::Combined,
        3,
        root.join("active.json"),
        Vec::new(),
        None,
    )
    .unwrap()
}

fn current(revision: u64) -> Current {
    Current {
        schema: SCHEMA.into(),
        revision,
        recovery_epoch: 0,
        inventory_sha256: "11".repeat(32),
        network: "main".into(),
        genesis_hash: "22".repeat(32),
        anchor_height: 1,
        anchor_hash: "33".repeat(32),
        eligibility: Eligibility::Canonical,
        invalidated_from: None,
    }
}

fn saved(root: &Path) -> Floor {
    serde_json::from_slice(&std::fs::read(root.join("revocation-floor.json")).unwrap()).unwrap()
}

#[test]
fn repeated_invalid_history_does_not_block_a_newer_recovery_after_restart() {
    let root = tempfile::tempdir().unwrap();
    let mut floor = Floor::default();
    let digest = BTreeSet::from(["44".repeat(32)]);
    {
        let owner = live(root.path());
        revoke(root.path(), &owner, &mut floor, &current(7), digest.clone()).unwrap();
        revoke(root.path(), &owner, &mut floor, &current(8), digest.clone()).unwrap();
        assert_eq!(saved(root.path()).revision, 7);
    }
    let owner = live(root.path());
    let mut floor = saved(root.path());
    revoke(root.path(), &owner, &mut floor, &current(9), digest.clone()).unwrap();
    assert_eq!(saved(root.path()).revision, 7);
    assert!(owner.revocations_cover(&digest));

    // Successful canonical recovery releases this live fence. A subsequent
    // invalidation of the same bytes must require another newer publication.
    owner.restore_verified(&digest).unwrap();
    revoke(root.path(), &owner, &mut floor, &current(10), digest).unwrap();
    assert_eq!(saved(root.path()).revision, 10);
}

#[test]
fn a_failed_floor_write_is_retried_without_moving_its_revision() {
    let root = tempfile::tempdir().unwrap();
    let owner = live(root.path());
    let mut floor = Floor::default();
    let digest = BTreeSet::from(["44".repeat(32)]);
    let path = root.path().join("revocation-floor.json");
    std::fs::create_dir(&path).unwrap();
    assert!(revoke(root.path(), &owner, &mut floor, &current(7), digest.clone()).is_err());
    assert!(owner.revocations_cover(&digest));
    std::fs::remove_dir(path).unwrap();
    revoke(root.path(), &owner, &mut floor, &current(8), digest).unwrap();
    assert_eq!(saved(root.path()).revision, 7);
}

#[test]
fn empty_revocation_does_not_delay_recovery() {
    let root = tempfile::tempdir().unwrap();
    let owner = live(root.path());
    let mut floor = Floor::default();
    revoke(
        root.path(),
        &owner,
        &mut floor,
        &current(7),
        BTreeSet::new(),
    )
    .unwrap();
    assert_eq!(saved(root.path()).revision, 0);
    assert!(saved(root.path()).digests.is_empty());
}

#[tokio::test]
async fn failed_sync_collects_old_downloads_but_preserves_restart_inputs() {
    use pir_pipeline::consumer::polling::SyncTask;
    use std::os::unix::fs::symlink;
    let root = tempfile::tempdir().unwrap();
    let root = root.path().canonicalize().unwrap();
    let objects = root.join("objects");
    let catalog = root.join(".sources");
    std::fs::create_dir(&objects).unwrap();
    std::fs::create_dir(&catalog).unwrap();
    let stage = |n: u64| {
        let digest = format!("{n:064x}");
        let object = objects.join(&digest);
        std::fs::write(&object, b"downloaded bytes").unwrap();
        let source = catalog.join(&digest);
        std::fs::create_dir(&source).unwrap();
        std::fs::hard_link(&object, source.join("rows.bin")).unwrap();
        let directory = root.join(format!("staging-{n}-100"));
        std::fs::create_dir(&directory).unwrap();
        symlink(format!("../.sources/{digest}"), directory.join(&digest)).unwrap();
        std::fs::hard_link(&object, directory.join(MAP_FILE)).unwrap();
        std::fs::File::open(&directory)
            .unwrap()
            .set_modified(std::time::UNIX_EPOCH + std::time::Duration::from_secs(100 + n))
            .unwrap();
        directory
    };
    for n in 0..9 {
        stage(n);
    }
    let saved = root.join("staging-0-100");
    persist(
        &root.join("active.json"),
        &DisplayPublication {
            directory: saved.clone(),
            map_sha256: "44".repeat(32),
        },
    )
    .unwrap();
    let orphan = objects.join("ff".repeat(32));
    std::fs::write(&orphan, b"unused download").unwrap();
    let foreign = root.join("operator-backup");
    std::fs::create_dir(&foreign).unwrap();
    let mut sync = ConsumerEngine::new(
        DisplaySync::new(
            Config {
                publisher: "https://127.0.0.1:1".into(),
                network: "main".into(),
                genesis_hash: "22".repeat(32),
                directory: root.clone(),
                cache_bytes: 1 << 20,
                max_download_bytes: 1 << 20,
                roots: Vec::new(),
            },
            crate::transparent::config::ServiceConfig::default(),
        )
        .unwrap(),
    );
    let lock = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(root.join(".sources.lock"))
        .unwrap();
    lock.lock().unwrap();
    assert!(sync
        .context()
        .collect()
        .await
        .unwrap_err()
        .to_string()
        .contains("collection deferred"));
    assert!(orphan.exists());
    assert!(root.join("staging-1-100").exists());
    drop(lock);
    for end in [9, 12] {
        if end == 12 {
            for n in 9..12 {
                stage(n);
            }
        }
        // Discovery fails, but the failed pass must still reclaim space.
        assert!(sync.synchronize().await.is_err());
        assert_eq!(
            std::fs::read(saved.join(MAP_FILE)).unwrap(),
            b"downloaded bytes"
        );
        assert!(foreign.exists());
        assert!(!orphan.exists());
        for n in 1..end {
            let keep = n >= end - 3;
            assert_eq!(root.join(format!("staging-{n}-100")).exists(), keep);
            assert_eq!(catalog.join(format!("{n:064x}")).exists(), keep);
            assert_eq!(objects.join(format!("{n:064x}")).exists(), keep);
        }
    }
}

/// A pass that a newer publication outran, that found the publisher down, or
/// that saw a withdrawn or noncanonical pointer, retries after a second; any
/// other failure keeps the backoff.
#[tokio::test]
async fn outrun_passes_retry_quickly_and_other_failures_back_off() {
    use pir_pipeline::consumer::polling::SyncTask;
    let root = tempfile::tempdir().unwrap();
    let root = root.path().canonicalize().unwrap();
    let mut sync = ConsumerEngine::new(
        DisplaySync::new(
            Config {
                publisher: "https://127.0.0.1:1".into(),
                network: "main".into(),
                genesis_hash: "22".repeat(32),
                directory: root.clone(),
                cache_bytes: 1 << 20,
                max_download_bytes: 1 << 20,
                roots: Vec::new(),
            },
            crate::transparent::config::ServiceConfig::default(),
        )
        .unwrap(),
    );
    // Nothing answers discovery, as while the publisher restarts.
    let down = sync.synchronize().await.unwrap_err();
    assert!(sync.transient(&down));
    let loaded = PreparedDisplay {
        current: current(1),
        publication: DisplayPublication {
            directory: root.clone(),
            map_sha256: "44".repeat(32),
        },
        expected: String::new(),
        anchors: Vec::new(),
        operation: Arc::new(tokio::sync::Mutex::new(())).lock_owned().await,
        recovery_error: None,
    };
    let outrun = sync.context().validate(&current(2), &loaded).unwrap_err();
    assert!(sync.transient(&outrun));
    // A reorg fences the revisions the pointer covers, then returns this.
    // The failure backoff would leave them refused after the replacement is up.
    let mut withdrawn = current(4);
    withdrawn.eligibility = Eligibility::Withdrawn;
    withdrawn.invalidated_from = Some(withdrawn.anchor_height);
    let fenced = super::ineligible_pointer(withdrawn).unwrap_err();
    assert!(
        sync.transient(&fenced),
        "a withdrawn pointer must retry within a second"
    );
    let mut noncanonical = current(4);
    noncanonical.eligibility = Eligibility::Noncanonical;
    assert!(sync.transient(&super::ineligible_pointer(noncanonical).unwrap_err()));
    assert!(super::ineligible_pointer(current(4)).is_ok());
    for (status, quick) in [(404, true), (503, true), (500, false)] {
        let refused: Error = Box::new(pir_sync_manager::Refused(
            reqwest::StatusCode::from_u16(status).unwrap(),
        ));
        assert_eq!(sync.transient(&refused), quick, "artifact HTTP {status}");
    }
    let lock = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(root.join(".sources.lock"))
        .unwrap();
    lock.lock().unwrap();
    let deferred = sync.context().collect().await.unwrap_err();
    assert!(!sync.transient(&deferred));
}

#[tokio::test]
async fn a_failed_first_download_keeps_its_objects_for_the_next_attempt() {
    // A first download refused partway (the publisher retired an artifact)
    // leaves its tree of links. Collection after the failed pass must keep the
    // downloads, and the next attempt's tree takes them over.
    use pir_pipeline::consumer::polling::SyncTask;
    let root = tempfile::tempdir().unwrap();
    let root = root.path().canonicalize().unwrap();
    let objects = root.join("objects");
    std::fs::create_dir(&objects).unwrap();
    let object = |name: char, body: &[u8]| {
        let path = objects.join(name.to_string().repeat(64));
        std::fs::write(&path, body).unwrap();
        path
    };
    let (map, rows) = (object('a', b"map"), object('b', b"rows"));
    let attempt = |revision: u64, linked: &[&Path]| {
        let tree = root.join(format!("staging-{revision}-100"));
        std::fs::create_dir(&tree).unwrap();
        std::fs::hard_link(linked[0], tree.join(MAP_FILE)).unwrap();
        for (n, path) in linked[1..].iter().enumerate() {
            std::fs::hard_link(path, tree.join(format!("part-{n}"))).unwrap();
        }
        std::fs::File::open(&tree)
            .unwrap()
            .set_modified(std::time::UNIX_EPOCH + std::time::Duration::from_secs(revision + 1))
            .unwrap();
    };
    let mut sync = ConsumerEngine::new(
        DisplaySync::new(
            Config {
                publisher: "https://127.0.0.1:1".into(),
                network: "main".into(),
                genesis_hash: "22".repeat(32),
                directory: root.clone(),
                cache_bytes: 1 << 20,
                max_download_bytes: 1 << 20,
                roots: Vec::new(),
            },
            crate::transparent::config::ServiceConfig::default(),
        )
        .unwrap(),
    );
    attempt(0, &[&map, &rows]);
    // Discovery fails; the failed pass still runs collection.
    assert!(sync.synchronize().await.is_err());
    assert!(
        map.exists() && rows.exists(),
        "the first attempt's downloads survive"
    );
    let later = object('c', b"more");
    attempt(1, &[&map, &rows, &later]);
    assert!(sync.synchronize().await.is_err());
    assert!(map.exists() && rows.exists() && later.exists());
}
