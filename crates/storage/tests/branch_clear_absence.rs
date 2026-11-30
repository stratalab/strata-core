//! Branch clear absence guard (#3793, recovery contract D3).
//!
//! Clear swapped a branch for an empty in-memory state and wrote no WAL
//! record, fence or manifest change, so every recovery path brought the
//! cleared rows and history back (recovery contract M3). Nothing outside
//! `crates/storage` issued it, so D3 removed the operation instead of making
//! it durable. This guard scans the storage source for the vocabulary a clear
//! would reintroduce. A branch clear may come back only with a durable design
//! that every recovery path respects (principle R4): amend the recovery
//! contract, add its crash and clean-close tests, then drop its tokens here.

use std::fs;
use std::path::{Path, PathBuf};

/// Distinctive tokens of the removed operation. `clear_branch(` is matched
/// with its parenthesis so the delete path's `clear_branch_frontier` does not
/// collide.
const FORBIDDEN: &[&str] = &[
    "BranchAction::Clear",
    "BranchOperation::Cleared",
    "LifecycleBranchClearOutcome",
    "clear_branch(",
    "fn clear_branch<",
    "clear_branch_request",
    "with_clears",
];

#[test]
fn branch_clear_stays_absent() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let files = rust_files(&root);
    // An unreadable tree would scan nothing and pass vacuously.
    assert!(
        files.iter().any(|path| path.ends_with("src/lib.rs"))
            && files
                .iter()
                .any(|path| path.ends_with("src/lifecycle/branch_lifecycle.rs")),
        "the guard scanned {} files under {} and missed the crate root",
        files.len(),
        root.display()
    );
    let mut offenders: Vec<String> = Vec::new();
    for path in files {
        let text = fs::read_to_string(&path).expect("read storage source file");
        for token in FORBIDDEN {
            if text.contains(token) {
                offenders.push(format!("{}: `{token}`", path.display()));
            }
        }
    }
    assert!(
        offenders.is_empty(),
        "branch clear vocabulary appeared in storage source, but recovery \
         contract D3 removed clear because it was not durable (M3). A clear \
         may return only with a durable design every recovery path respects \
         (R4): amend the recovery contract, add its crash and clean-close \
         tests, then drop its tokens from FORBIDDEN. Offenders:\n{}",
        offenders.join("\n")
    );
}

fn rust_files(root: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    collect_rust_files(root, &mut files);
    files
}

fn collect_rust_files(dir: &Path, files: &mut Vec<PathBuf>) {
    let entries = fs::read_dir(dir)
        .unwrap_or_else(|error| panic!("read directory {}: {error}", dir.display()));
    for entry in entries {
        let path = entry
            .unwrap_or_else(|error| panic!("read an entry of {}: {error}", dir.display()))
            .path();
        if path.is_dir() {
            collect_rust_files(&path, files);
        } else if path
            .extension()
            .is_some_and(|extension| extension.eq_ignore_ascii_case("rs"))
        {
            files.push(path);
        }
    }
}
