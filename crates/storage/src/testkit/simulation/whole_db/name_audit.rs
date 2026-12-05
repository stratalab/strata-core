//! The durable-name audit (#3856): the store's table manifests and table
//! objects, read straight from the directory and judged against the branch
//! catalog.
//!
//! It never asks the runtime. The footprint audit counts unreferenced objects
//! through the reclaim mark (`table_object_retention_request`, then
//! `live_table_objects`), so when the mark keeps an object it should not, the
//! footprint agrees with it. #3834 left every deleted branch's manifest on
//! disk, the mark kept the branch's tables live forever, and the footprint
//! read zero. This audit decides which manifests are live from the catalog
//! itself (NAME-006), checks that every object a live manifest names is on
//! disk at its recorded size (the loss side of NAME-001), and after a clean
//! close checks that every table object on disk is named by a live manifest.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use crate::format::{
    decode_branch_catalog_manifest, decode_table_manifest, BranchCatalogStatus, TableManifest,
};
use crate::layout::{ObjectLayout, TableObjectClassification};
use crate::object::ObjectName;

/// The localfs backend's on-disk suffix for a published object.
const OBJECT_FILE_SUFFIX: &str = ".object@";

/// What the durable-name audit found, as a class.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum NameAuditFinding {
    /// A file under the store could not be listed, read or decoded.
    Unreadable,
    /// A live branch's manifest names a table object that is not on disk.
    MissingObject,
    /// A named table object's size differs from its manifest's record.
    SizeMismatch,
    /// A table manifest remains for a branch the catalog marks deleted.
    DeletedBranchManifest,
    /// A live manifest names an object the sweep has staged for deletion.
    StagedNameReferenced,
    /// After a clean close, a table object that no live manifest names.
    LeakedObject,
    /// A build adopted an existing object whose bytes differ from the bytes
    /// it built (the adoption tripwire, `lifecycle::adoption_tripwire`).
    AdoptedForeignBytes,
}

/// A failed audit: the class, and what the audit saw.
pub(super) type NameAuditFailure = (NameAuditFinding, String);

/// Audit the store at `root`; returns how many distinct table objects the
/// live manifests name, for non-vacuity. `staged` is the runtime's sweep
/// registry: no live manifest may name one of those (NAME-002). With
/// `leak_check`, every table object on disk must also be named by a live
/// manifest: the clean-close direction, which holds only once reclaim has run
/// to its fixed point with nothing deferred.
pub(super) fn audit_names(
    root: &Path,
    leak_check: bool,
    staged: &[ObjectName],
) -> Result<usize, NameAuditFailure> {
    let deleted = deleted_branches(root)?;
    let mut manifests = Vec::new();
    let mut data_objects = Vec::new();
    for name in table_files(root)? {
        match ObjectLayout::classify_table_object(&name) {
            Ok(Some(TableObjectClassification::Manifest { .. })) => manifests.push(name),
            Ok(Some(TableObjectClassification::Data { .. })) => data_objects.push(name),
            Ok(None) | Err(_) => {
                return Err((
                    NameAuditFinding::Unreadable,
                    format!("not a table manifest or table object: {name}"),
                ));
            }
        }
    }

    let mut named = BTreeSet::new();
    for name in manifests {
        let manifest = read_manifest(root, &name)?;
        if deleted.contains(manifest.branch_id().as_bytes()) {
            return Err((
                NameAuditFinding::DeletedBranchManifest,
                format!("{name} remains for a branch the catalog marks deleted (NAME-006, #3834)"),
            ));
        }
        for (object, byte_count) in named_tables(&manifest) {
            let path = object_path(root, &object);
            let on_disk = match std::fs::metadata(&path) {
                Ok(metadata) => metadata.len(),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    return Err((
                        NameAuditFinding::MissingObject,
                        format!("{name} names {object}, which is not on disk"),
                    ));
                }
                Err(error) => {
                    return Err((
                        NameAuditFinding::Unreadable,
                        format!("{}: {error}", path.display()),
                    ));
                }
            };
            if on_disk != byte_count {
                return Err((
                    NameAuditFinding::SizeMismatch,
                    format!(
                        "{name} records {object} at {byte_count} bytes; it holds {on_disk} \
                         (NAME-001)"
                    ),
                ));
            }
            named.insert(object);
        }
    }
    if let Some(object) = staged.iter().find(|object| named.contains(*object)) {
        return Err((
            NameAuditFinding::StagedNameReferenced,
            format!("a live manifest names {object}, which the sweep has staged (NAME-002)"),
        ));
    }
    if leak_check {
        if let Some(leaked) = data_objects.iter().find(|object| !named.contains(*object)) {
            return Err((
                NameAuditFinding::LeakedObject,
                format!(
                    "{leaked} survives a clean close, and no live manifest names it \
                     ({} named, {} on disk)",
                    named.len(),
                    data_objects.len()
                ),
            ));
        }
    }
    Ok(named.len())
}

/// Every table object a manifest names, owned or inherited, with the byte
/// count it records.
fn named_tables(manifest: &TableManifest) -> Vec<(ObjectName, u64)> {
    let owned = manifest.levels().iter();
    let inherited = manifest
        .inherited_layers()
        .iter()
        .flat_map(|layer| layer.levels().iter());
    owned
        .chain(inherited)
        .flat_map(|level| level.tables().iter())
        .map(|table| (table.object().clone(), table.facts().byte_count()))
        .collect()
}

/// The ids of the branches the durable branch catalog marks deleted; none
/// before the first catalog publish.
fn deleted_branches(root: &Path) -> Result<BTreeSet<[u8; 16]>, NameAuditFailure> {
    let name = ObjectLayout::branch_catalog_manifest().map_err(|error| {
        (
            NameAuditFinding::Unreadable,
            format!("catalog layout: {error:?}"),
        )
    })?;
    let path = object_path(root, &name);
    let bytes = match std::fs::read(&path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(BTreeSet::new());
        }
        Err(error) => {
            return Err((
                NameAuditFinding::Unreadable,
                format!("{}: {error}", path.display()),
            ));
        }
    };
    let catalog = decode_branch_catalog_manifest(&bytes)
        .map_err(|error| (NameAuditFinding::Unreadable, format!("{name}: {error:?}")))?;
    Ok(catalog
        .entries()
        .iter()
        .filter(|entry| entry.status() == BranchCatalogStatus::Deleted)
        .map(|entry| *entry.branch_id().as_bytes())
        .collect())
}

fn read_manifest(root: &Path, name: &ObjectName) -> Result<TableManifest, NameAuditFailure> {
    let path = object_path(root, name);
    let bytes = std::fs::read(&path).map_err(|error| {
        (
            NameAuditFinding::Unreadable,
            format!("{}: {error}", path.display()),
        )
    })?;
    decode_table_manifest(&bytes)
        .map_err(|error| (NameAuditFinding::Unreadable, format!("{name}: {error:?}")))
}

/// Every published object under `tables/`, by object name. In-progress
/// temporary files (`.tmp.`) are not objects yet and are skipped.
fn table_files(root: &Path) -> Result<Vec<ObjectName>, NameAuditFailure> {
    let prefix = ObjectLayout::table_prefix().map_err(|error| {
        (
            NameAuditFinding::Unreadable,
            format!("table layout: {error:?}"),
        )
    })?;
    let top = root.join(prefix.as_str().trim_end_matches('/'));
    let mut names = Vec::new();
    let mut pending = vec![top];
    while let Some(dir) = pending.pop() {
        let entries = match std::fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => {
                return Err((
                    NameAuditFinding::Unreadable,
                    format!("{}: {error}", dir.display()),
                ));
            }
        };
        for entry in entries {
            let entry = entry.map_err(|error| {
                (
                    NameAuditFinding::Unreadable,
                    format!("{}: {error}", dir.display()),
                )
            })?;
            let path = entry.path();
            if path.is_dir() {
                pending.push(path);
                continue;
            }
            let Some(relative) = path
                .strip_prefix(root)
                .ok()
                .and_then(Path::to_str)
                .and_then(|relative| relative.strip_suffix(OBJECT_FILE_SUFFIX))
            else {
                continue;
            };
            let name = ObjectName::new(relative).map_err(|error| {
                (
                    NameAuditFinding::Unreadable,
                    format!("{}: {error}", path.display()),
                )
            })?;
            names.push(name);
        }
    }
    names.sort();
    Ok(names)
}

fn object_path(root: &Path, name: &ObjectName) -> PathBuf {
    root.join(format!("{}{OBJECT_FILE_SUFFIX}", name.as_str()))
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::super::{pool_branch, run_whole_db_sim_classified, SimAbort, SimProfile};
    use super::{audit_names, object_path, table_files, NameAuditFinding};
    use crate::api::{
        BranchAction, BranchGeneration, BranchRequest, CommitBatch, CommitOptions,
        DiagnosticsDetail, DiagnosticsRequest, DiagnosticsScope, MaintenanceRequest,
        MaintenanceScope, MaintenanceTask, StorageBackend, StorageDurabilityPolicy,
        StorageMaintenanceSchedulingPolicy, StorageOpenOptions, StorageRuntime,
    };
    use crate::layout::{ObjectLayout, TableObjectClassification};
    use crate::lifecycle::deleted_manifest_removal_seam;
    use crate::object::ObjectName;
    use crate::testkit::recovery_oracle::workload::{generate_workload, to_commit_mutation};

    fn finding(root: &Path, leak_check: bool) -> Option<NameAuditFinding> {
        audit_names(root, leak_check, &[])
            .err()
            .map(|(finding, _)| finding)
    }

    /// Creates `branch`, commits one batch to it and flushes it, so its table
    /// manifest names one table object.
    fn populate(runtime: &mut StorageRuntime<'_>, branch: strata_core::BranchId) {
        runtime
            .branch(&BranchRequest::new(
                branch,
                BranchAction::Create,
                Some(BranchGeneration::new(1)),
            ))
            .expect("create");
        let mutations = generate_workload(0, 1).remove(0);
        let batch = CommitBatch::new(
            branch,
            mutations.iter().map(to_commit_mutation).collect(),
            CommitOptions::default(),
        )
        .expect("batch");
        runtime.commit(&batch).expect("commit");
        runtime
            .maintenance(&MaintenanceRequest::new(
                MaintenanceTask::Flush,
                MaintenanceScope::Branch(branch),
            ))
            .expect("flush");
    }

    fn delete(runtime: &mut StorageRuntime<'_>, branch: strata_core::BranchId) {
        runtime
            .branch(&BranchRequest::new(
                branch,
                BranchAction::Delete,
                Some(BranchGeneration::new(1)),
            ))
            .expect("delete");
    }

    fn inline_options() -> StorageOpenOptions {
        StorageOpenOptions::durable_local(StorageDurabilityPolicy::Always)
            .with_maintenance_scheduling_policy(
                StorageMaintenanceSchedulingPolicy::DeterministicInline,
            )
    }

    /// The #3834 regression, planted: a deleted branch's manifest left on
    /// disk. The reclaim mark counts every manifest on disk, so the footprint
    /// audit finds no debt; the durable-name audit reads the catalog itself
    /// and finds the dead manifest.
    #[test]
    fn sabotage_deleted_branch_manifest_is_caught() {
        let dir = tempfile::tempdir().expect("tmp");
        let backend = StorageBackend::local_fs(dir.path().to_path_buf());
        let mut runtime = StorageRuntime::open_with_backend(inline_options(), &backend)
            .expect("open")
            .into_runtime();
        populate(&mut runtime, pool_branch(1));
        let named = audit_names(dir.path(), false, &[]).expect("a live branch's manifest passes");
        assert!(
            named > 0,
            "the flush published no table, so the audit judged nothing"
        );

        {
            let _plant = deleted_manifest_removal_seam::skip();
            delete(&mut runtime, pool_branch(1));
        }
        assert!(
            !deleted_manifest_removal_seam::skipped(),
            "the plant ends when its guard drops"
        );

        let outcome = runtime
            .diagnostics(
                DiagnosticsRequest::new(DiagnosticsScope::Global)
                    .with_detail(DiagnosticsDetail::Audit),
            )
            .expect("footprint audit");
        assert_eq!(
            outcome.footprint().unreferenced_objects(),
            Some(0),
            "the reclaim mark keeps a dead manifest's tables, so the footprint audit \
             reports no debt"
        );
        assert_eq!(
            finding(dir.path(), false),
            Some(NameAuditFinding::DeletedBranchManifest)
        );
    }

    /// Direction control: an ordinary delete removes the manifest, and the
    /// audit passes.
    #[test]
    fn audit_passes_after_an_ordinary_delete() {
        let dir = tempfile::tempdir().expect("tmp");
        let backend = StorageBackend::local_fs(dir.path().to_path_buf());
        let mut runtime = StorageRuntime::open_with_backend(inline_options(), &backend)
            .expect("open")
            .into_runtime();
        populate(&mut runtime, pool_branch(1));
        delete(&mut runtime, pool_branch(1));
        assert_eq!(finding(dir.path(), false), None);
    }

    /// The object checks fire: a table object no manifest names fails only the
    /// leak check, a named object of the wrong size and a missing one fail
    /// every audit.
    #[test]
    fn sabotage_leaked_resized_and_missing_objects_are_caught() {
        let dir = tempfile::tempdir().expect("tmp");
        let root = dir.path();
        {
            let backend = StorageBackend::local_fs(root.to_path_buf());
            let mut runtime = StorageRuntime::open_with_backend(inline_options(), &backend)
                .expect("open")
                .into_runtime();
            populate(&mut runtime, pool_branch(1));
        }
        assert_eq!(finding(root, true), None, "a flushed store has no leak");
        let named = table_files(root)
            .expect("list")
            .into_iter()
            .find(|name| {
                matches!(
                    ObjectLayout::classify_table_object(name),
                    Ok(Some(TableObjectClassification::Data { .. }))
                )
            })
            .expect("a table object");
        let named_path = object_path(root, &named);

        let stray = named_path.with_file_name("stray.object@");
        std::fs::copy(&named_path, &stray).expect("plant a stray object");
        assert_eq!(finding(root, false), None, "a stray object is not a loss");
        assert_eq!(finding(root, true), Some(NameAuditFinding::LeakedObject));
        std::fs::remove_file(&stray).expect("remove the stray");

        let bytes = std::fs::read(&named_path).expect("read");
        let mut longer = bytes.clone();
        longer.push(0);
        std::fs::write(&named_path, &longer).expect("resize");
        assert_eq!(finding(root, false), Some(NameAuditFinding::SizeMismatch));

        std::fs::remove_file(&named_path).expect("remove");
        assert_eq!(finding(root, false), Some(NameAuditFinding::MissingObject));
    }

    /// NAME-002's check fires: a name a live manifest references, reported
    /// as staged by the sweep registry, fails the audit; a staged name no
    /// manifest references passes it.
    #[test]
    fn sabotage_staged_name_referenced_is_caught() {
        let dir = tempfile::tempdir().expect("tmp");
        let root = dir.path();
        {
            let backend = StorageBackend::local_fs(root.to_path_buf());
            let mut runtime = StorageRuntime::open_with_backend(inline_options(), &backend)
                .expect("open")
                .into_runtime();
            populate(&mut runtime, pool_branch(1));
        }
        let named = table_files(root)
            .expect("list")
            .into_iter()
            .find(|name| {
                matches!(
                    ObjectLayout::classify_table_object(name),
                    Ok(Some(TableObjectClassification::Data { .. }))
                )
            })
            .expect("a table object");
        let unnamed = ObjectName::new("tables/stray/l0000/unnamed").expect("name");
        assert_eq!(
            audit_names(root, false, &[unnamed])
                .err()
                .map(|(finding, _)| finding),
            None
        );
        assert_eq!(
            audit_names(root, false, &[named])
                .err()
                .map(|(finding, _)| finding),
            Some(NameAuditFinding::StagedNameReferenced)
        );
    }

    /// The simulator runs the audit after every step: with the #3834
    /// regression planted, a trajectory that deletes a branch holding a
    /// manifest aborts on it at that step.
    #[test]
    fn whole_db_sim_aborts_on_a_planted_deleted_branch_manifest() {
        let _plant = deleted_manifest_removal_seam::skip();
        let caught = (0..16u64).find(|&seed| {
            let dir = tempfile::tempdir().expect("tmp");
            matches!(
                run_whole_db_sim_classified(dir.path(), seed, 3, 24, SimProfile::CLASSIC),
                Err((
                    Some(SimAbort::NameAudit(NameAuditFinding::DeletedBranchManifest)),
                    _
                ))
            )
        });
        assert!(
            caught.is_some(),
            "no seed in 0..16 deleted a branch holding a manifest under the plant"
        );
    }
}
