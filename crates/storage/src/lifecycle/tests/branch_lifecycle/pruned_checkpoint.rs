use super::*;
use crate::lifecycle::recovery::drop_pruned_checkpoint_rows;

/// #3800 (R4): a checkpoint row goes only when the pruner could have dropped
/// it from the manifest-recovered state: below both floors, not a tombstone,
/// with a newer value of its key below both floors in that state. Everything
/// else stays: a row with no survivor, a tombstone, a row at the floor, and
/// every row of a branch with no floor.
#[test]
fn test_checkpoint_rows_go_only_when_the_pruner_could_have_dropped_them() {
    let branch = branch_id(0x4C);
    let recovered = [
        put_row(branch, 4, b"k", b"survivor"),
        put_row(branch, 5, b"k", b"v5"),
        put_row(branch, 6, b"k", b"v6"),
        put_row(branch, 6, b"j", b"j6"),
    ];
    let delta = vec![
        put_row(branch, 1, b"k", b"pruned"),
        tombstone_row(branch, 2, b"k"),
        put_row(branch, 1, b"j", b"no-survivor"),
        put_row(branch, 5, b"m", b"at-the-floor"),
    ];
    let kept_versions = |rows: Vec<StorageRow>| -> Vec<(Vec<u8>, u64)> {
        rows.iter()
            .map(|row| {
                (
                    row.physical_key().user_key().to_vec(),
                    row.commit_version().as_u64(),
                )
            })
            .collect()
    };

    let mut pruned = owned_state_with_timestamp_coverage(
        branch,
        &recovered,
        BranchTimestampCoverage::complete_since(Timestamp::from_micros(500)),
    );
    pruned.set_retained_history_floor(Some(CommitVersion::new(5)));
    assert_eq!(
        kept_versions(drop_pruned_checkpoint_rows(&pruned, delta.clone()).expect("filter")),
        vec![(b"k".to_vec(), 2), (b"j".to_vec(), 1), (b"m".to_vec(), 5),],
        "only the superseded value below both floors goes"
    );

    let unpruned = owned_state(branch, &recovered);
    assert_eq!(
        drop_pruned_checkpoint_rows(&unpruned, delta.clone()).expect("filter"),
        delta,
        "no floor, nothing pruned"
    );
}

/// #3797, #3800: a survivor is a value of the key strictly newer than the row,
/// strictly below the version floor, and timestamped strictly before the
/// timestamp floor. A tombstone row never has one (pruning keeps tombstones).
#[test]
fn test_a_survivor_is_a_newer_value_below_both_floors() {
    let branch = branch_id(0x4D);
    let row = put_row(branch, 1, b"k", b"old");
    let floor = CommitVersion::new(5);
    let survives = |recovered: &[StorageRow], row: &StorageRow, timestamp_floor: u64| {
        let state = owned_state(branch, recovered);
        crate::commit::pruned_row_has_survivor(
            &state.capture_read_view().expect("view"),
            row,
            floor,
            Timestamp::from_micros(timestamp_floor),
        )
        .expect("probe")
    };
    assert!(survives(&[put_row(branch, 4, b"k", b"v4")], &row, 500));
    assert!(
        !survives(&[put_row(branch, 1, b"k", b"old")], &row, 500),
        "the row itself is not its survivor"
    );
    assert!(
        !survives(&[put_row(branch, 4, b"k", b"v4")], &row, 400),
        "a value at the timestamp floor is not below it"
    );
    assert!(
        !survives(&[put_row(branch, 6, b"k", b"v6")], &row, 500),
        "a value at or above the version floor is not a survivor"
    );
    assert!(
        !survives(&[tombstone_row(branch, 4, b"k")], &row, 500),
        "a newer tombstone is not a value"
    );
    assert!(
        !survives(&[put_row(branch, 4, b"j", b"j4")], &row, 500),
        "another key's value is not a survivor"
    );
    assert!(
        !survives(
            &[put_row(branch, 4, b"k", b"v4")],
            &tombstone_row(branch, 1, b"k"),
            500
        ),
        "pruning keeps tombstones"
    );
}
