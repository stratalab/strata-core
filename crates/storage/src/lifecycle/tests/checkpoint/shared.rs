use super::*;

pub(in crate::lifecycle::tests) fn open_runtime(
    branch: BranchId,
    backend: &'static CheckpointTestBackend,
) -> LifecycleDurableLocalRuntime<'static, CommitManualTimestampSource> {
    let mut shell = assemble_shell(branch, backend).expect("shell");
    let request =
        LifecycleRecoveryRequest::from_open_plan(shell.open_plan()).expect("recovery request");
    let outcome = LifecycleRecoveryRuntime::new(&mut shell)
        .recover(&request)
        .expect("recovery outcome");
    shell.complete_recovery(&outcome).expect("open runtime")
}

#[cfg_attr(not(feature = "perf-trace"), allow(dead_code))]
pub(in crate::lifecycle::tests) fn open_runtime_with_lifecycle_config(
    branch: BranchId,
    backend: &'static CheckpointTestBackend,
    config: LifecycleConfig,
) -> LifecycleDurableLocalRuntime<'static, CommitManualTimestampSource> {
    let mut shell = assemble_shell_with_lifecycle_config(branch, backend, config).expect("shell");
    let request =
        LifecycleRecoveryRequest::from_open_plan(shell.open_plan()).expect("recovery request");
    let outcome = LifecycleRecoveryRuntime::new(&mut shell)
        .recover(&request)
        .expect("recovery outcome");
    shell.complete_recovery(&outcome).expect("open runtime")
}

pub(in crate::lifecycle::tests) fn open_runtime_with_wal_segment_size(
    branch: BranchId,
    backend: &'static CheckpointTestBackend,
    segment_size: u64,
) -> LifecycleDurableLocalRuntime<'static, CommitManualTimestampSource> {
    let mut shell =
        assemble_shell_with_wal_segment_size(branch, backend, segment_size).expect("shell");
    let request =
        LifecycleRecoveryRequest::from_open_plan(shell.open_plan()).expect("recovery request");
    let outcome = LifecycleRecoveryRuntime::new(&mut shell)
        .recover(&request)
        .expect("recovery outcome");
    shell.complete_recovery(&outcome).expect("open runtime")
}

pub(in crate::lifecycle::tests) fn assemble_shell(
    branch: BranchId,
    backend: &'static CheckpointTestBackend,
) -> LifecycleResult<LifecycleDurableLocalShell<'static>> {
    assemble_shell_with_wal_segment_size(
        branch,
        backend,
        crate::service::WalServiceConfig::default().segment_size(),
    )
}

#[cfg_attr(not(feature = "perf-trace"), allow(dead_code))]
fn assemble_shell_with_lifecycle_config(
    branch: BranchId,
    backend: &'static CheckpointTestBackend,
    config: LifecycleConfig,
) -> LifecycleResult<LifecycleDurableLocalShell<'static>> {
    assemble_shell_with_config_and_wal_segment_size(
        branch,
        backend,
        config,
        crate::service::WalServiceConfig::default().segment_size(),
    )
}

pub(super) fn assemble_shell_with_wal_segment_size(
    branch: BranchId,
    backend: &'static CheckpointTestBackend,
    segment_size: u64,
) -> LifecycleResult<LifecycleDurableLocalShell<'static>> {
    assemble_shell_with_config_and_wal_segment_size(
        branch,
        backend,
        LifecycleConfig::default(),
        segment_size,
    )
}

fn assemble_shell_with_config_and_wal_segment_size(
    branch: BranchId,
    backend: &'static CheckpointTestBackend,
    config: LifecycleConfig,
    segment_size: u64,
) -> LifecycleResult<LifecycleDurableLocalShell<'static>> {
    assemble_shell_with_plan(
        branch,
        backend,
        StorageOpenPlan::new(
            StorageMode::DurableLocalStandard,
            LifecycleCodecId::identity(),
            RecoveryStrictness::Strict,
            config,
        )
        .expect("open plan"),
        segment_size,
    )
}

/// A shell whose recovery may return degraded health (an explicitly allowed
/// lossy fallback), so a test can read the faults a strict open refuses on.
pub(in crate::lifecycle::tests) fn assemble_lossy_shell(
    branch: BranchId,
    backend: &'static CheckpointTestBackend,
) -> LifecycleResult<LifecycleDurableLocalShell<'static>> {
    let config = LifecycleConfig::new(
        1024,
        16,
        LifecycleCloseTimeoutPolicy::ReturnTypedTimeout,
        LifecycleLossyRecoveryPolicy::ExplicitlyAllowed,
    )
    .expect("lossy lifecycle config");
    assemble_shell_with_plan(
        branch,
        backend,
        StorageOpenPlan::new(
            StorageMode::DurableLocalStandard,
            LifecycleCodecId::identity(),
            RecoveryStrictness::AllowExplicitLossyFallback,
            config,
        )
        .expect("lossy open plan"),
        crate::service::WalServiceConfig::default().segment_size(),
    )
}

fn assemble_shell_with_plan(
    branch: BranchId,
    backend: &'static CheckpointTestBackend,
    plan: StorageOpenPlan,
    segment_size: u64,
) -> LifecycleResult<LifecycleDurableLocalShell<'static>> {
    LifecycleDurableLocalShell::assemble(
        LifecycleDurableLocalOpenRequest::new(
            plan,
            DATABASE_ID,
            branch,
            CommitBranchGeneration::new(1).expect("generation"),
            BranchRuntimeConfig::default(),
            CommitRuntimeConfig::default(),
            crate::service::WalServiceConfig::new(segment_size),
        )?,
        backend,
        CommitManualTimestampSource::new(Timestamp::from_micros(9_000)),
    )
}

pub(in crate::lifecycle::tests) fn durable_batch(
    branch: BranchId,
    user_key: &'static [u8],
    value: &'static [u8],
) -> CommitBatch {
    CommitBatch::mutating(
        branch,
        vec![CommitMutation::put(
            physical_key(branch, user_key),
            value.to_vec(),
            CommitExpiry::None,
            CommitRetentionHint::Append,
        )],
        CommitValidationFacts::empty(),
        CommitBatchOptions::new(
            CommitDurabilityMode::Standard,
            CommitConflictValidationMode::Validate,
            CommitDuplicateKeyPolicy::Reject,
            CommitTimestampPolicy::RuntimeGenerated,
            CommitOrigin::StorageRuntime,
        ),
    )
}

pub(in crate::lifecycle::tests) fn generation_guard() -> CommitBranchGenerationGuard {
    CommitBranchGenerationGuard::exact(CommitBranchGeneration::new(1).expect("generation"))
}

pub(super) fn flush_request(branch: BranchId) -> FlushFrozenRequest {
    FlushFrozenRequest::new(
        branch,
        None,
        FlushTableIdentitySeed::new(format!("checkpoint-flush-{branch}")).expect("seed"),
        FlushTableObjectId::new(format!("checkpoint-object-{branch}")).expect("object"),
    )
    .expect("flush request")
}

pub(super) fn put_row(
    branch: BranchId,
    version: u64,
    user_key: &'static [u8],
    value: &'static [u8],
) -> StorageRow {
    StorageRow::put(
        physical_key(branch, user_key),
        CommitVersion::new(version),
        Timestamp::from_micros(version * 100),
        Timestamp::EPOCH,
        value.to_vec(),
    )
}

pub(in crate::lifecycle::tests) fn physical_key(
    branch: BranchId,
    user_key: &'static [u8],
) -> PhysicalKey {
    PhysicalKey::new(
        branch,
        "checkpoint",
        StorageSpaceId::engine(0x30).expect("space"),
        user_key.to_vec(),
    )
    .expect("physical key")
}

pub(in crate::lifecycle::tests) fn branch_id(byte: u8) -> BranchId {
    BranchId::from_bytes([byte; 16])
}

pub(super) fn maintenance_task_for_test(
    id: u64,
    request: MaintenanceTaskRequest,
) -> MaintenanceTask {
    MaintenanceTask::new_for_test(id, request).expect("maintenance task")
}

#[derive(Debug)]
pub(in crate::lifecycle::tests) struct CheckpointTestBackend {
    objects: Mutex<BTreeMap<ObjectName, Vec<u8>>>,
    events: Mutex<Vec<CheckpointBackendEvent>>,
    fail_list: AtomicBool,
    fail_snapshot_publish: AtomicBool,
    fail_delete: AtomicBool,
    fail_delete_call: AtomicUsize,
    delete_calls: AtomicUsize,
    fail_manifest_replace_call: AtomicUsize,
    fail_branch_catalog_replace_call: AtomicUsize,
    fail_table_manifest_replace_call: AtomicUsize,
    uncertain_table_manifest_replace_call: AtomicUsize,
    /// #3475: the publish with this call number lands its bytes, then reports
    /// its durability unconfirmed (a rename whose directory sync failed).
    landed_table_manifest_replace_call: AtomicUsize,
    landed_branch_catalog_replace_call: AtomicUsize,
    fail_table_object_create_call: AtomicUsize,
    uncertain_table_object_create_call: AtomicUsize,
    corrupt_table_object_create_call: AtomicUsize,
    uncertain_manifest_replace_call: AtomicUsize,
    pub(super) manifest_visible_then_uncertain: AtomicBool,
    /// #3671: a crash model for the database manifest. `durable_manifest` is
    /// what survives power loss: only a publish that fully succeeds (the
    /// rename AND its directory sync) replaces it. While
    /// `unconfirmed_manifest` holds `(snapshot id, n)`, the next `n` publishes
    /// of a manifest naming that snapshot install their bytes (visible) but
    /// report `VisibleDurabilityUnconfirmed`.
    durable_manifest: Mutex<Option<Vec<u8>>>,
    unconfirmed_manifest: Mutex<Option<(u64, usize)>>,
    manifest_replace_calls: AtomicUsize,
    branch_catalog_replace_calls: AtomicUsize,
    table_manifest_replace_calls: AtomicUsize,
    table_object_create_calls: AtomicUsize,
    lock_held: Arc<AtomicBool>,
    /// The next read (data or metadata) of this object deletes it and reports
    /// `NotFound` — a concurrent table-object sweep unlinking an orphan between
    /// a retry's adoption of it and the build's read of it.
    vanish_on_read: Mutex<Option<ObjectName>>,
    /// The next read (data or metadata) of this object fails `Unavailable`
    /// without touching it — a transient backend fault the callers must
    /// propagate, unlike a vanished object.
    fail_on_read: Mutex<Option<ObjectName>>,
    /// The `fail_sync_call`-th `sync_object` call fails `Unavailable`
    /// (space-reclamation contract §3.1, slice 7: a close that fails AFTER
    /// its checkpoint and retries).
    fail_sync_call: AtomicUsize,
    sync_calls: AtomicUsize,
    /// #2768: the next append to a WAL segment fails `Unavailable` BEFORE any
    /// byte lands — a clean WAL write failure (e.g. disk-full). The commit
    /// has already allocated its version, so the failure burns it while the
    /// runtime keeps running.
    fail_next_wal_append: AtomicBool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::lifecycle::tests) enum CheckpointBackendEvent {
    DatabaseRecordReplace,
    SnapshotCreate,
    TableObjectCreate,
    TableManifestReplace,
    ObjectDelete,
    ObjectList,
}

/// #3015: assemble refuses durable residue without a database manifest, so
/// tests that stage objects BEFORE opening seed the same empty manifest the
/// old fabrication used to produce.
pub(in crate::lifecycle::tests) fn seed_database_manifest(backend: &CheckpointTestBackend) {
    let manifest =
        crate::format::DatabaseManifest::new(DATABASE_ID, "identity").expect("database manifest");
    backend
        .write_object(
            &ObjectLayout::database_manifest().expect("manifest object"),
            &crate::format::encode_manifest(&manifest).expect("database manifest bytes"),
        )
        .expect("seed database manifest");
}

impl CheckpointTestBackend {
    pub(in crate::lifecycle::tests) fn new() -> Self {
        Self {
            objects: Mutex::new(BTreeMap::new()),
            events: Mutex::new(Vec::new()),
            fail_list: AtomicBool::new(false),
            fail_snapshot_publish: AtomicBool::new(false),
            fail_delete: AtomicBool::new(false),
            fail_delete_call: AtomicUsize::new(0),
            delete_calls: AtomicUsize::new(0),
            fail_manifest_replace_call: AtomicUsize::new(0),
            fail_branch_catalog_replace_call: AtomicUsize::new(0),
            fail_table_manifest_replace_call: AtomicUsize::new(0),
            uncertain_table_manifest_replace_call: AtomicUsize::new(0),
            landed_table_manifest_replace_call: AtomicUsize::new(0),
            landed_branch_catalog_replace_call: AtomicUsize::new(0),
            fail_table_object_create_call: AtomicUsize::new(0),
            uncertain_table_object_create_call: AtomicUsize::new(0),
            corrupt_table_object_create_call: AtomicUsize::new(0),
            uncertain_manifest_replace_call: AtomicUsize::new(0),
            manifest_visible_then_uncertain: AtomicBool::new(false),
            durable_manifest: Mutex::new(None),
            unconfirmed_manifest: Mutex::new(None),
            manifest_replace_calls: AtomicUsize::new(0),
            branch_catalog_replace_calls: AtomicUsize::new(0),
            table_manifest_replace_calls: AtomicUsize::new(0),
            table_object_create_calls: AtomicUsize::new(0),
            lock_held: Arc::new(AtomicBool::new(false)),
            vanish_on_read: Mutex::new(None),
            fail_on_read: Mutex::new(None),
            fail_sync_call: AtomicUsize::new(0),
            sync_calls: AtomicUsize::new(0),
            fail_next_wal_append: AtomicBool::new(false),
        }
    }

    pub(in crate::lifecycle::tests) fn vanish_object_on_next_read(&self, object: ObjectName) {
        *self.vanish_on_read.lock().expect("vanish") = Some(object);
    }

    pub(in crate::lifecycle::tests) fn replace_object_bytes(
        &self,
        object: &ObjectName,
        bytes: Vec<u8>,
    ) {
        self.objects
            .lock()
            .expect("objects")
            .insert(object.clone(), bytes);
    }

    fn take_vanish(&self, name: &ObjectName) -> bool {
        let mut vanish = self.vanish_on_read.lock().expect("vanish");
        if vanish.as_ref() == Some(name) {
            *vanish = None;
            self.objects.lock().expect("objects").remove(name);
            return true;
        }
        false
    }

    /// #3671: the next `publishes` publishes of a database manifest naming
    /// `snapshot_id` become visible but report their durability unconfirmed
    /// (a failed directory sync).
    pub(in crate::lifecycle::tests) fn fail_manifest_durability(
        &self,
        snapshot_id: u64,
        publishes: usize,
    ) {
        *self
            .unconfirmed_manifest
            .lock()
            .expect("unconfirmed manifest") = Some((snapshot_id, publishes));
    }

    /// #3671: power loss — the database manifest reverts to the last one
    /// whose publish was confirmed durable. Every other object keeps its
    /// current state (their publishes and deletes were durable).
    fn take_unconfirmed_manifest_publish(&self, bytes: &[u8]) -> bool {
        let mut unconfirmed = self.unconfirmed_manifest.lock().expect("unconfirmed");
        match (*unconfirmed, crate::format::decode_manifest(bytes)) {
            (Some((snapshot_id, left)), Ok(manifest))
                if left > 0 && manifest.snapshot_id() == Some(snapshot_id) =>
            {
                *unconfirmed = Some((snapshot_id, left - 1));
                true
            }
            _ => false,
        }
    }

    pub(in crate::lifecycle::tests) fn crash_to_durable_manifest(&self) {
        let name = crate::layout::ObjectLayout::database_manifest().expect("manifest object");
        let durable = self
            .durable_manifest
            .lock()
            .expect("durable manifest")
            .clone();
        let mut objects = self.objects.lock().expect("objects");
        match durable {
            Some(bytes) => {
                objects.insert(name, bytes);
            }
            None => {
                objects.remove(&name);
            }
        }
    }

    pub(in crate::lifecycle::tests) fn fail_object_on_next_read(&self, object: ObjectName) {
        *self.fail_on_read.lock().expect("fail on read") = Some(object);
    }

    fn take_read_fault(&self, name: &ObjectName) -> Option<BackendError> {
        let mut fault = self.fail_on_read.lock().expect("fail on read");
        if fault.as_ref() == Some(name) {
            *fault = None;
            return Some(BackendError::new(
                BackendErrorKind::Unavailable,
                "injected read failure",
            ));
        }
        None
    }

    pub(in crate::lifecycle::tests) fn fail_wal_listing(&self) {
        self.fail_list.store(true, Ordering::SeqCst);
    }

    pub(in crate::lifecycle::tests) fn fail_snapshot_publish(&self) {
        self.fail_snapshot_publish.store(true, Ordering::SeqCst);
    }

    pub(in crate::lifecycle::tests) fn fail_delete(&self) {
        self.fail_delete.store(true, Ordering::SeqCst);
    }

    pub(in crate::lifecycle::tests) fn fail_delete_on_call(&self, call: usize) {
        self.fail_delete_call.store(call, Ordering::SeqCst);
    }

    /// How many deletes of an existing object have been issued so far: the
    /// call number [`Self::fail_delete_on_call`] counts.
    pub(in crate::lifecycle::tests) fn delete_call_count(&self) -> usize {
        self.delete_calls.load(Ordering::SeqCst)
    }

    /// How many table-manifest replaces have been issued so far: the call
    /// number [`Self::fail_table_manifest_replacement_on_call`] counts.
    pub(in crate::lifecycle::tests) fn table_manifest_replace_call_count(&self) -> usize {
        self.table_manifest_replace_calls.load(Ordering::SeqCst)
    }

    /// Lose `object`, as a crash or an operator could.
    pub(in crate::lifecycle::tests) fn remove_object(&self, object: &ObjectName) {
        self.objects.lock().expect("objects").remove(object);
    }

    pub(in crate::lifecycle::tests) fn fail_manifest_replacement_on_call(&self, call: usize) {
        self.fail_manifest_replace_call
            .store(call, Ordering::SeqCst);
    }

    /// Fails the `call`th replace of the durable branch catalog, counted by
    /// [`Self::branch_catalog_replace_call_count`].
    pub(in crate::lifecycle::tests) fn fail_branch_catalog_replacement_on_call(&self, call: usize) {
        self.fail_branch_catalog_replace_call
            .store(call, Ordering::SeqCst);
    }

    /// How many branch-catalog replaces have been issued so far.
    pub(in crate::lifecycle::tests) fn branch_catalog_replace_call_count(&self) -> usize {
        self.branch_catalog_replace_calls.load(Ordering::SeqCst)
    }

    pub(in crate::lifecycle::tests) fn fail_table_manifest_replacement_on_call(&self, call: usize) {
        self.fail_table_manifest_replace_call
            .store(call, Ordering::SeqCst);
    }

    /// #3475: table-manifest publish number `call` lands, then fails.
    pub(in crate::lifecycle::tests) fn land_then_fail_table_manifest_replacement_on_call(
        &self,
        call: usize,
    ) {
        self.landed_table_manifest_replace_call
            .store(call, Ordering::SeqCst);
    }

    /// #3475: branch-catalog publish number `call` lands, then fails.
    pub(in crate::lifecycle::tests) fn land_then_fail_branch_catalog_replacement_on_call(
        &self,
        call: usize,
    ) {
        self.landed_branch_catalog_replace_call
            .store(call, Ordering::SeqCst);
    }

    pub(in crate::lifecycle::tests) fn uncertain_table_manifest_replacement_on_call(
        &self,
        call: usize,
    ) {
        self.uncertain_table_manifest_replace_call
            .store(call, Ordering::SeqCst);
    }

    /// Arms a one-shot clean failure of the next WAL segment append.
    pub(in crate::lifecycle::tests) fn fail_next_wal_append(&self) {
        self.fail_next_wal_append.store(true, Ordering::SeqCst);
    }

    pub(in crate::lifecycle::tests) fn fail_table_object_create_on_call(&self, call: usize) {
        self.fail_table_object_create_call
            .store(call, Ordering::SeqCst);
    }

    pub(in crate::lifecycle::tests) fn uncertain_table_object_create_on_call(&self, call: usize) {
        self.uncertain_table_object_create_call
            .store(call, Ordering::SeqCst);
    }

    pub(in crate::lifecycle::tests) fn corrupt_table_object_create_on_call(&self, call: usize) {
        self.corrupt_table_object_create_call
            .store(call, Ordering::SeqCst);
    }

    pub(in crate::lifecycle::tests) fn uncertain_manifest_replacement_on_call(&self, call: usize) {
        self.uncertain_manifest_replace_call
            .store(call, Ordering::SeqCst);
    }

    pub(in crate::lifecycle::tests) fn event_count(&self) -> usize {
        self.events.lock().expect("events").len()
    }

    /// Byte-level snapshot of every stored object — the write-group
    /// equivalence anchor (BS5.1) compares whole-backend state between a solo
    /// commit and a group of one.
    pub(in crate::lifecycle::tests) fn object_snapshot(&self) -> BTreeMap<ObjectName, Vec<u8>> {
        self.objects.lock().expect("objects").clone()
    }

    pub(in crate::lifecycle::tests) fn checkpoint_events(&self) -> Vec<CheckpointBackendEvent> {
        self.events
            .lock()
            .expect("events")
            .iter()
            .copied()
            .filter(|event| {
                matches!(
                    event,
                    CheckpointBackendEvent::DatabaseRecordReplace
                        | CheckpointBackendEvent::SnapshotCreate
                )
            })
            .collect()
    }

    pub(in crate::lifecycle::tests) fn events(&self) -> Vec<CheckpointBackendEvent> {
        self.events.lock().expect("events").clone()
    }

    pub(super) fn list_calls(&self) -> usize {
        self.events
            .lock()
            .expect("events")
            .iter()
            .filter(|event| matches!(event, CheckpointBackendEvent::ObjectList))
            .count()
    }

    pub(in crate::lifecycle::tests) fn delete_calls(&self) -> usize {
        self.delete_calls.load(Ordering::SeqCst)
    }

    pub(in crate::lifecycle::tests) fn manifest_replace_calls(&self) -> usize {
        self.manifest_replace_calls.load(Ordering::SeqCst)
    }

    pub(in crate::lifecycle::tests) fn sync_calls(&self) -> usize {
        self.sync_calls.load(Ordering::SeqCst)
    }

    pub(in crate::lifecycle::tests) fn fail_sync_on_call(&self, call: usize) {
        self.fail_sync_call.store(call, Ordering::SeqCst);
    }

    pub(in crate::lifecycle::tests) fn table_object_create_calls(&self) -> usize {
        self.table_object_create_calls.load(Ordering::SeqCst)
    }

    pub(in crate::lifecycle::tests) fn table_manifest_replace_calls(&self) -> usize {
        self.table_manifest_replace_calls.load(Ordering::SeqCst)
    }

    pub(in crate::lifecycle::tests) fn table_object_names(&self) -> Vec<ObjectName> {
        let objects = self.objects.lock().expect("objects");
        let mut names = objects
            .keys()
            .filter(|name| {
                name.as_str().starts_with("tables/") && !name.as_str().ends_with("/manifest")
            })
            .cloned()
            .collect::<Vec<_>>();
        names.sort();
        names
    }

    pub(in crate::lifecycle::tests) fn snapshot_objects(&self) -> Vec<ObjectName> {
        let objects = self.objects.lock().expect("objects");
        let mut snapshots = objects
            .keys()
            .filter(|name| decode_snapshot_object(objects.get(*name).expect("bytes")))
            .cloned()
            .collect::<Vec<_>>();
        snapshots.sort();
        snapshots
    }

    pub(super) fn snapshot_created_at(&self) -> Vec<Timestamp> {
        let objects = self.objects.lock().expect("objects");
        let mut timestamps = objects
            .values()
            .filter_map(|bytes| {
                decode_snapshot_container(bytes)
                    .ok()
                    .map(|container| container.header().created_at())
            })
            .collect::<Vec<_>>();
        timestamps.sort();
        timestamps
    }

    fn classify_publish(
        name: &ObjectName,
        bytes: &[u8],
        mode: PublishMode,
    ) -> CheckpointPublishKind {
        if mode == PublishMode::Replace
            && *name == ObjectLayout::database_manifest().expect("current database object")
        {
            CheckpointPublishKind::DatabaseRecord
        } else if mode == PublishMode::Replace
            && *name == ObjectLayout::branch_catalog_manifest().expect("branch catalog object")
        {
            CheckpointPublishKind::BranchCatalogRecord
        } else if mode == PublishMode::Replace
            && name.as_str().starts_with("tables/")
            && name.as_str().ends_with("/manifest")
        {
            CheckpointPublishKind::TableManifestRecord
        } else if mode == PublishMode::Create
            && name.as_str().starts_with("tables/")
            && !name.as_str().ends_with("/manifest")
        {
            CheckpointPublishKind::TableObjectCreate
        } else if mode == PublishMode::Create && decode_snapshot_container(bytes).is_ok() {
            CheckpointPublishKind::SnapshotCreate
        } else {
            CheckpointPublishKind::Other
        }
    }

    fn record_publish_event(&self, kind: CheckpointPublishKind) {
        let event = match kind {
            CheckpointPublishKind::DatabaseRecord => {
                Some(CheckpointBackendEvent::DatabaseRecordReplace)
            }
            CheckpointPublishKind::TableManifestRecord => {
                Some(CheckpointBackendEvent::TableManifestReplace)
            }
            CheckpointPublishKind::TableObjectCreate => {
                Some(CheckpointBackendEvent::TableObjectCreate)
            }
            CheckpointPublishKind::SnapshotCreate => Some(CheckpointBackendEvent::SnapshotCreate),
            CheckpointPublishKind::BranchCatalogRecord | CheckpointPublishKind::Other => None,
        };
        if let Some(event) = event {
            self.events.lock().expect("events").push(event);
        }
    }

    fn maybe_fail_publish(
        &self,
        name: &ObjectName,
        kind: CheckpointPublishKind,
    ) -> PublishResult<()> {
        match kind {
            CheckpointPublishKind::SnapshotCreate => {
                if self.fail_snapshot_publish.load(Ordering::SeqCst) {
                    return Err(PublishError::new(
                        name.clone(),
                        PublishFailureKind::FailedBeforeVisibility,
                        BackendError::new(
                            BackendErrorKind::Unavailable,
                            "injected snapshot create failure",
                        ),
                    ));
                }
            }
            CheckpointPublishKind::DatabaseRecord => {
                self.maybe_fail_database_record_publish(name)?;
            }
            CheckpointPublishKind::BranchCatalogRecord => {
                let call = self
                    .branch_catalog_replace_calls
                    .fetch_add(1, Ordering::SeqCst)
                    .saturating_add(1);
                if self.fail_branch_catalog_replace_call.load(Ordering::SeqCst) == call {
                    return Err(PublishError::precondition_failed(
                        name,
                        "injected branch catalog replace failure",
                    ));
                }
            }
            CheckpointPublishKind::TableManifestRecord => {
                self.maybe_fail_table_manifest_publish(name)?;
            }
            CheckpointPublishKind::TableObjectCreate => {
                self.maybe_fail_table_object_publish(name)?;
            }
            CheckpointPublishKind::Other => {}
        }
        Ok(())
    }

    fn maybe_fail_database_record_publish(&self, name: &ObjectName) -> PublishResult<()> {
        let call = self
            .manifest_replace_calls
            .fetch_add(1, Ordering::SeqCst)
            .saturating_add(1);
        if self.fail_manifest_replace_call.load(Ordering::SeqCst) == call {
            return Err(PublishError::precondition_failed(
                name,
                "injected current record replace failure",
            ));
        }
        if self.uncertain_manifest_replace_call.load(Ordering::SeqCst) == call {
            return Err(PublishError::new(
                name.clone(),
                PublishFailureKind::VisibilityUnknown,
                BackendError::new(
                    BackendErrorKind::Unavailable,
                    "injected current record visibility uncertainty",
                ),
            ));
        }
        Ok(())
    }

    /// #3475: whether this publish, whose bytes just landed, reports failure.
    /// The call counters were advanced by `maybe_fail_publish`.
    fn publish_lands_then_fails(&self, kind: CheckpointPublishKind) -> bool {
        let (landed, calls) = match kind {
            CheckpointPublishKind::TableManifestRecord => (
                &self.landed_table_manifest_replace_call,
                &self.table_manifest_replace_calls,
            ),
            CheckpointPublishKind::BranchCatalogRecord => (
                &self.landed_branch_catalog_replace_call,
                &self.branch_catalog_replace_calls,
            ),
            _ => return false,
        };
        let call = landed.load(Ordering::SeqCst);
        call != 0 && call == calls.load(Ordering::SeqCst)
    }

    fn maybe_fail_table_manifest_publish(&self, name: &ObjectName) -> PublishResult<()> {
        let call = self
            .table_manifest_replace_calls
            .fetch_add(1, Ordering::SeqCst)
            .saturating_add(1);
        if self.fail_table_manifest_replace_call.load(Ordering::SeqCst) == call {
            return Err(PublishError::precondition_failed(
                name,
                "injected table manifest replace failure",
            ));
        }
        if self
            .uncertain_table_manifest_replace_call
            .load(Ordering::SeqCst)
            == call
        {
            return Err(PublishError::new(
                name.clone(),
                PublishFailureKind::VisibilityUnknown,
                BackendError::new(
                    BackendErrorKind::Unavailable,
                    "injected table manifest visibility uncertainty",
                ),
            ));
        }
        Ok(())
    }

    fn maybe_fail_table_object_publish(&self, name: &ObjectName) -> PublishResult<()> {
        let call = self
            .table_object_create_calls
            .fetch_add(1, Ordering::SeqCst)
            .saturating_add(1);
        if self.fail_table_object_create_call.load(Ordering::SeqCst) == call {
            return Err(PublishError::new(
                name.clone(),
                PublishFailureKind::FailedBeforeVisibility,
                BackendError::new(
                    BackendErrorKind::Unavailable,
                    "injected table object create failure",
                ),
            ));
        }
        if self
            .uncertain_table_object_create_call
            .load(Ordering::SeqCst)
            == call
        {
            return Err(PublishError::new(
                name.clone(),
                PublishFailureKind::VisibilityUnknown,
                BackendError::new(
                    BackendErrorKind::Unavailable,
                    "injected table object visibility uncertainty",
                ),
            ));
        }
        Ok(())
    }

    fn published_bytes(&self, kind: CheckpointPublishKind, bytes: &[u8]) -> Vec<u8> {
        if kind == CheckpointPublishKind::TableObjectCreate
            && self.corrupt_table_object_create_call.load(Ordering::SeqCst)
                == self.table_object_create_calls.load(Ordering::SeqCst)
        {
            let mut corrupted = bytes.to_vec();
            if let Some(first) = corrupted.first_mut() {
                *first ^= 0xff;
            }
            return corrupted;
        }
        bytes.to_vec()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CheckpointPublishKind {
    DatabaseRecord,
    BranchCatalogRecord,
    TableManifestRecord,
    TableObjectCreate,
    SnapshotCreate,
    Other,
}

impl Backend for CheckpointTestBackend {
    fn capabilities(&self) -> BackendCapabilities {
        BackendCapabilities::from_slice(DURABLE_LOCAL_MODE_REQUIREMENTS)
    }

    fn read_object(&self, name: &ObjectName) -> BackendResult<Vec<u8>> {
        if self.take_vanish(name) {
            return Err(BackendError::new(
                BackendErrorKind::NotFound,
                "object not found",
            ));
        }
        if let Some(fault) = self.take_read_fault(name) {
            return Err(fault);
        }
        self.objects
            .lock()
            .expect("objects")
            .get(name)
            .cloned()
            .ok_or_else(|| BackendError::new(BackendErrorKind::NotFound, "object not found"))
    }

    fn read_range(&self, name: &ObjectName, range: BackendRange) -> BackendResult<Vec<u8>> {
        let bytes = self.read_object(name)?;
        let start = usize::try_from(range.offset()).unwrap_or(usize::MAX);
        let end = usize::try_from(range.end_offset().unwrap_or(u64::MAX)).unwrap_or(usize::MAX);
        Ok(bytes[start.min(bytes.len())..end.min(bytes.len())].to_vec())
    }

    fn write_object(&self, name: &ObjectName, bytes: &[u8]) -> BackendResult<BackendMetadata> {
        self.objects
            .lock()
            .expect("objects")
            .insert(name.clone(), bytes.to_vec());
        Ok(BackendMetadata::new(bytes.len() as u64, None))
    }

    fn delete_object(&self, name: &ObjectName) -> crate::backend::DeleteResult {
        self.events
            .lock()
            .expect("events")
            .push(CheckpointBackendEvent::ObjectDelete);
        let object_exists = self.objects.lock().expect("objects").contains_key(name);
        let call = if object_exists {
            self.delete_calls
                .fetch_add(1, Ordering::SeqCst)
                .saturating_add(1)
        } else {
            0
        };
        if object_exists
            && (self.fail_delete.load(Ordering::SeqCst)
                || self.fail_delete_call.load(Ordering::SeqCst) == call)
        {
            return crate::backend::failed_delete_result(
                name,
                BackendError::new(BackendErrorKind::Unavailable, "injected delete failure"),
            );
        }
        let removed = self.objects.lock().expect("objects").remove(name).is_some();
        crate::backend::durable_delete_result(name, removed)
    }

    fn list_prefix(&self, prefix: &ObjectPrefix) -> BackendResult<Vec<ObjectName>> {
        self.events
            .lock()
            .expect("events")
            .push(CheckpointBackendEvent::ObjectList);
        if self.fail_list.load(Ordering::SeqCst) {
            return Err(BackendError::new(
                BackendErrorKind::Unavailable,
                "injected list failure",
            ));
        }
        let mut names = self
            .objects
            .lock()
            .expect("objects")
            .keys()
            .filter(|name| name.as_str().starts_with(prefix.as_str()))
            .cloned()
            .collect::<Vec<_>>();
        names.sort();
        Ok(names)
    }

    fn object_metadata(&self, name: &ObjectName) -> BackendResult<BackendMetadata> {
        if self.take_vanish(name) {
            return Err(BackendError::new(
                BackendErrorKind::NotFound,
                "object not found",
            ));
        }
        if let Some(fault) = self.take_read_fault(name) {
            return Err(fault);
        }
        self.objects
            .lock()
            .expect("objects")
            .get(name)
            .map(|bytes| BackendMetadata::new(bytes.len() as u64, None))
            .ok_or_else(|| BackendError::new(BackendErrorKind::NotFound, "object not found"))
    }

    fn acquire_writer_lock(&self, name: &ObjectName) -> BackendResult<BackendWriterGuard> {
        if self.lock_held.swap(true, Ordering::SeqCst) {
            return Err(BackendError::new(
                BackendErrorKind::Unavailable,
                "writer lock already held",
            ));
        }
        Ok(BackendWriterGuard::new(
            name.clone(),
            HeldWriterLock {
                locked: Arc::clone(&self.lock_held),
            },
        ))
    }

    fn append_object(&self, name: &ObjectName, bytes: &[u8]) -> BackendResult<BackendAppend> {
        if name.as_str().starts_with("wal/")
            && self.fail_next_wal_append.swap(false, Ordering::SeqCst)
        {
            return Err(BackendError::new(
                BackendErrorKind::Unavailable,
                "injected clean WAL append failure",
            ));
        }
        let mut objects = self.objects.lock().expect("objects");
        let object = objects.entry(name.clone()).or_default();
        let start_offset = object.len() as u64;
        object.extend_from_slice(bytes);
        Ok(BackendAppend::new(
            start_offset,
            bytes.len() as u64,
            BackendMetadata::new(object.len() as u64, None),
        ))
    }

    fn sync_object(&self, _name: &ObjectName) -> crate::backend::BackendResult<()> {
        let call = self
            .sync_calls
            .fetch_add(1, Ordering::SeqCst)
            .saturating_add(1);
        if self.fail_sync_call.load(Ordering::SeqCst) == call {
            return Err(BackendError::new(
                BackendErrorKind::Unavailable,
                "injected sync failure",
            ));
        }
        Ok(())
    }

    fn publish_object(
        &self,
        name: &ObjectName,
        bytes: &[u8],
        mode: PublishMode,
    ) -> PublishResult<PublishOutcome> {
        let kind = Self::classify_publish(name, bytes, mode);
        self.record_publish_event(kind);
        self.maybe_fail_publish(name, kind)?;
        let mut objects = self.objects.lock().expect("objects");
        if mode == PublishMode::Create && objects.contains_key(name) {
            return Err(PublishError::precondition_failed(
                name,
                "object already exists",
            ));
        }
        let stored_bytes = self.published_bytes(kind, bytes);
        let byte_count = stored_bytes.len() as u64;
        objects.insert(name.clone(), stored_bytes.clone());
        if self.publish_lands_then_fails(kind) {
            return Err(PublishError::new(
                name.clone(),
                PublishFailureKind::VisibleDurabilityUnconfirmed,
                BackendError::new(
                    BackendErrorKind::Unavailable,
                    "injected: the publish landed, its directory sync failed",
                ),
            ));
        }
        if matches!(kind, CheckpointPublishKind::DatabaseRecord)
            && self.take_unconfirmed_manifest_publish(bytes)
        {
            return Err(PublishError::new(
                name.clone(),
                PublishFailureKind::VisibleDurabilityUnconfirmed,
                BackendError::new(
                    BackendErrorKind::Unavailable,
                    "manifest replacement visible, directory sync failed",
                ),
            ));
        }
        if matches!(kind, CheckpointPublishKind::DatabaseRecord)
            && crate::format::decode_manifest(bytes)
                .is_ok_and(|manifest| manifest.snapshot_id() == Some(2))
            && self
                .manifest_visible_then_uncertain
                .swap(false, Ordering::SeqCst)
        {
            return Err(PublishError::new(
                name.clone(),
                PublishFailureKind::VisibilityUnknown,
                BackendError::new(
                    BackendErrorKind::Unavailable,
                    "review: manifest visible, final durability uncertain",
                ),
            ));
        }
        if matches!(kind, CheckpointPublishKind::DatabaseRecord) {
            *self.durable_manifest.lock().expect("durable manifest") = Some(stored_bytes);
        }
        Ok(PublishOutcome::new(
            name.clone(),
            BackendMetadata::new(byte_count, None),
            PublishDurability::Durable,
        ))
    }
}

fn decode_snapshot_object(bytes: &[u8]) -> bool {
    decode_snapshot_container(bytes).is_ok()
}

struct HeldWriterLock {
    locked: Arc<AtomicBool>,
}

impl Drop for HeldWriterLock {
    fn drop(&mut self) {
        self.locked.store(false, Ordering::SeqCst);
    }
}
