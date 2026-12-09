//! Clean-close guard (#3772): every hub function that opens a database
//! closes it, rather than letting the handle drop. A dropped handle can leave
//! a detached background worker holding the writer lock, and the next open of
//! the directory is refused with `writer_lock` (#3694).
//!
//! `clone_flow`'s `a_clone_leaves_its_destination_free_to_open_at_once` shows
//! the failure and the fix end to end, but timing cannot catch one regressed
//! site: when every other handle is closed, the database is already settled at
//! that one drop, and the lock is released in time. This guard catches it by
//! reading the source. It is a text heuristic: it counts opens and `.close()`
//! calls per function, so it does not see a handle dropped by an early `?`.

use std::fs;
use std::path::{Path, PathBuf};

/// Functions that open a handle and keep it past the call. `StrataCoreEngine`
/// holds its handle for the whole export, on a private scratch copy that no
/// later open of a user directory waits for. It still drops the handle rather
/// than closing it, and #3893 removes this entry.
const SANCTIONED_HOLDERS: &[(&str, &str)] = &[("export.rs", "open")];

#[test]
fn every_hub_function_that_opens_a_database_closes_it() {
    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut offenders = Vec::new();
    let mut holders_seen = Vec::new();
    for file in rust_files(&src) {
        let file_name = file
            .strip_prefix(&src)
            .expect("under src")
            .to_string_lossy()
            .into_owned();
        let text = fs::read_to_string(&file).expect("read source");
        for function in functions(&text) {
            if function.opens == 0 {
                continue;
            }
            if SANCTIONED_HOLDERS.contains(&(file_name.as_str(), function.name.as_str())) {
                holders_seen.push((file_name.clone(), function.name));
            } else if function.closes < function.opens {
                offenders.push(format!(
                    "{file_name}::{} opens {} and closes {}",
                    function.name, function.opens, function.closes
                ));
            }
        }
    }
    assert!(
        offenders.is_empty(),
        "close every database the function opens, on every path, instead of \
         dropping it: {offenders:?}"
    );
    assert_eq!(
        holders_seen.len(),
        SANCTIONED_HOLDERS.len(),
        "a sanctioned holder no longer opens a database, or the scan no longer \
         sees opens; update SANCTIONED_HOLDERS. Seen: {holders_seen:?}"
    );
}

#[test]
fn the_scan_flags_a_dropped_handle_and_passes_a_closed_one() {
    let source = "\
fn dropped(path: &Path) {
    let db = open_database(path)?;
    drop(db);
}

pub(crate) fn closed(path: &Path) {
    // Database::open_local( in a comment is not an open.
    let mut db = Database::open_local(path, options)?.into_database();
    db.close()?;
}

fn open_database(path: &Path) -> Result<Database, Error> {
    Ok(Database::open_local(path, options)?.into_database())
}
";
    let counts: Vec<_> = functions(source)
        .into_iter()
        .map(|function| (function.name, function.opens, function.closes))
        .collect();
    assert_eq!(
        counts,
        [
            ("dropped".to_owned(), 1, 0),
            ("closed".to_owned(), 1, 1),
            ("open_database".to_owned(), 1, 0),
        ]
    );
}

struct Function {
    name: String,
    opens: usize,
    closes: usize,
}

/// Splits `source` at each `fn` item and counts, per function, the database
/// opens and the `.close()` calls on its code lines. Comment lines and the
/// signature line are not counted.
fn functions(source: &str) -> Vec<Function> {
    let mut functions: Vec<Function> = Vec::new();
    for line in source.lines() {
        if let Some(name) = function_name(line) {
            functions.push(Function {
                name: name.to_owned(),
                opens: 0,
                closes: 0,
            });
            continue;
        }
        let Some(function) = functions.last_mut() else {
            continue;
        };
        if line.trim_start().starts_with("//") {
            continue;
        }
        function.opens +=
            line.matches("Database::open_").count() + line.matches("open_database(").count();
        function.closes += line.matches(".close()").count();
    }
    functions
}

fn function_name(line: &str) -> Option<&str> {
    const QUALIFIERS: [&str; 6] = [
        "pub(crate) ",
        "pub(super) ",
        "pub ",
        "const ",
        "async ",
        "unsafe ",
    ];
    let mut rest = line.trim_start();
    while let Some(stripped) = QUALIFIERS.iter().find_map(|q| rest.strip_prefix(q)) {
        rest = stripped;
    }
    let rest = rest.strip_prefix("fn ")?;
    let end = rest.find(|c: char| !(c.is_alphanumeric() || c == '_'))?;
    Some(&rest[..end])
}

fn rust_files(root: &Path) -> Vec<PathBuf> {
    let mut pending = vec![root.to_owned()];
    let mut files = Vec::new();
    while let Some(dir) = pending.pop() {
        for entry in fs::read_dir(&dir).expect("read dir") {
            let path = entry.expect("dir entry").path();
            if path.is_dir() {
                pending.push(path);
            } else if path.extension().and_then(|extension| extension.to_str()) == Some("rs") {
                files.push(path);
            }
        }
    }
    files
}
