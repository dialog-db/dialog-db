//! The renderer-neutral mount layer: per-level changes in, edits
//! addressed by key path out, applied by the text-log applier. The
//! batches here are written by hand, as a producer of per-level changes
//! (the engine's nested fold, or the adapter over the view's layers)
//! would send them.

use std::collections::BTreeMap;

use anyhow::Result;
use dialog_corpus::Value;
use dialog_notation::view::mount::{
    Edit, Holes, LevelBatch, LevelChange, LevelRow, LevelSnapshot, Mount, MountError, RowKey, Step,
    TextLog,
};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

fn text(value: &str) -> Value {
    Value::String(value.into())
}

fn key(value: &str) -> RowKey {
    RowKey::new([("this", Some(text(value)))])
}

fn holes(pairs: &[(&str, &str)]) -> Holes {
    pairs
        .iter()
        .map(|(name, value)| (name.to_string(), Some(text(value))))
        .collect()
}

/// A row of the first repeat under its parent.
fn row(name: &str, pairs: &[(&str, &str)], children: Vec<LevelRow>) -> LevelRow {
    LevelRow {
        repeat: 0,
        key: key(name),
        holes: holes(pairs),
        children,
    }
}

fn path(names: &[&str]) -> Vec<Step> {
    names
        .iter()
        .map(|name| Step {
            repeat: 0,
            key: key(name),
        })
        .collect()
}

fn batch(from: u64, changes: Vec<LevelChange>) -> LevelBatch {
    LevelBatch {
        from,
        to: from + 1,
        chain: None,
        changes,
    }
}

fn asserted(parents: &[&str], row: LevelRow) -> LevelChange {
    LevelChange::Asserted {
        parents: path(parents),
        row,
    }
}

fn retracted(parents: &[&str], name: &str) -> LevelChange {
    LevelChange::Retracted {
        parents: path(parents),
        repeat: 0,
        key: key(name),
    }
}

/// Two notebooks, a card under the first with two tags: the snapshot a
/// new receiver starts from, at generation 3.
fn notebooks() -> LevelSnapshot {
    LevelSnapshot {
        generation: 3,
        chain: None,
        rows: vec![
            row(
                "home",
                &[("name", "Home")],
                vec![row(
                    "card",
                    &[("title", "Buy milk")],
                    vec![
                        row("a", &[("tag", "a")], vec![]),
                        row("b", &[("tag", "b")], vec![]),
                    ],
                )],
            ),
            row("work", &[("name", "Work")], vec![]),
        ],
    }
}

/// A mount and its text log, after the snapshot.
fn mounted() -> Result<(Mount, TextLog)> {
    let mut mount = Mount::default();
    let mut log = TextLog::default();
    log.apply(&mount.snapshot(notebooks()))?;
    Ok((mount, log))
}

/// The snapshot is one clear, then each row inserted after its parent and
/// after the sibling before it, in key order.
#[dialog_common::test]
fn it_mounts_a_snapshot_in_key_order() -> Result<()> {
    let (mount, log) = mounted()?;
    assert_eq!(mount.generation(), Some(3));
    assert_eq!(
        log.render(),
        "home {name: Home}\n  card {title: Buy milk}\n    a {tag: a}\n    b {tag: b}\nwork {name: Work}\n"
    );
    Ok(())
}

/// A changed hole is one set of that hole; nothing else is sent.
#[dialog_common::test]
fn it_sets_the_holes_that_changed() -> Result<()> {
    let (mut mount, mut log) = mounted()?;
    let edits = mount.apply(batch(
        3,
        vec![LevelChange::Changed {
            parents: path(&["home"]),
            repeat: 0,
            key: key("card"),
            holes: holes(&[("title", "Buy oat milk")]),
        }],
    ))?;
    assert_eq!(
        edits,
        [Edit::Set {
            path: path(&["home", "card"]),
            holes: holes(&[("title", "Buy oat milk")]),
        }]
    );
    log.apply(&edits)?;
    assert!(log.render().contains("card {title: Buy oat milk}"));
    assert_eq!(mount.generation(), Some(4));
    Ok(())
}

/// A retract and an assert of one key under two parents in one batch is
/// one move: the row keeps its children, and only the holes that differ
/// are set.
#[dialog_common::test]
fn it_moves_a_row_between_parents_in_one_batch() -> Result<()> {
    let (mut mount, mut log) = mounted()?;
    let edits = mount.apply(batch(
        3,
        vec![
            retracted(&["home"], "card"),
            asserted(
                &["work"],
                row(
                    "card",
                    &[("title", "Buy milk")],
                    vec![
                        row("a", &[("tag", "a")], vec![]),
                        row("b", &[("tag", "b")], vec![]),
                    ],
                ),
            ),
        ],
    ))?;
    assert_eq!(
        edits,
        [Edit::Move {
            from: path(&["home", "card"]),
            to: path(&["work", "card"]),
            after: None,
        }]
    );
    log.apply(&edits)?;
    assert_eq!(
        log.render(),
        "home {name: Home}\nwork {name: Work}\n  card {title: Buy milk}\n    a {tag: a}\n    b {tag: b}\n"
    );
    Ok(())
}

/// What differs under a moved row is edited at its new path, after the
/// move.
#[dialog_common::test]
fn it_edits_what_differs_under_a_moved_row() -> Result<()> {
    let (mut mount, mut log) = mounted()?;
    let edits = mount.apply(batch(
        3,
        vec![
            retracted(&["home"], "card"),
            asserted(
                &["work"],
                row(
                    "card",
                    &[("title", "Buy bread")],
                    vec![
                        row("b", &[("tag", "b")], vec![]),
                        row("c", &[("tag", "c")], vec![]),
                    ],
                ),
            ),
        ],
    ))?;
    assert_eq!(
        edits,
        [
            Edit::Move {
                from: path(&["home", "card"]),
                to: path(&["work", "card"]),
                after: None,
            },
            Edit::Set {
                path: path(&["work", "card"]),
                holes: holes(&[("title", "Buy bread")]),
            },
            Edit::Remove {
                path: path(&["work", "card", "a"]),
            },
            Edit::Insert {
                path: path(&["work", "card", "c"]),
                after: Some(key("b")),
                holes: holes(&[("tag", "c")]),
            },
        ]
    );
    log.apply(&edits)?;
    assert_eq!(
        log.render(),
        "home {name: Home}\nwork {name: Work}\n  card {title: Buy bread}\n    b {tag: b}\n    c {tag: c}\n"
    );
    Ok(())
}

/// A move written as two batches is a remove, then an insert: the row is
/// rebuilt.
#[dialog_common::test]
fn it_rebuilds_a_row_moved_over_two_batches() -> Result<()> {
    let (mut mount, mut log) = mounted()?;
    let first = mount.apply(batch(3, vec![retracted(&["home"], "card")]))?;
    assert_eq!(
        first,
        [Edit::Remove {
            path: path(&["home", "card"])
        }]
    );
    log.apply(&first)?;
    let second = mount.apply(batch(
        4,
        vec![asserted(
            &["work"],
            row("card", &[("title", "Buy milk")], vec![]),
        )],
    ))?;
    assert!(
        matches!(second.as_slice(), [Edit::Insert { .. }]),
        "{second:?}"
    );
    log.apply(&second)?;
    assert!(
        log.render()
            .ends_with("work {name: Work}\n  card {title: Buy milk}\n")
    );
    Ok(())
}

/// A key that leaves one place while it stays at another is a plain
/// remove where it left, and a plain insert where it arrived.
#[dialog_common::test]
fn it_removes_a_row_that_stays_under_another_parent() -> Result<()> {
    let (mut mount, mut log) = mounted()?;
    log.apply(&mount.apply(batch(
        3,
        vec![asserted(
            &["work"],
            row("card", &[("title", "Buy milk")], vec![]),
        )],
    ))?)?;
    let edits = mount.apply(batch(
        4,
        vec![
            retracted(&["home"], "card"),
            asserted(&["third"], row("card", &[("title", "Buy milk")], vec![])),
            asserted(&[], row("third", &[("name", "Third")], vec![])),
        ],
    ))?;
    assert!(
        edits.iter().all(|edit| !matches!(edit, Edit::Move { .. })),
        "{edits:?}"
    );
    log.apply(&edits)?;
    assert_eq!(
        log.render(),
        "home {name: Home}\nthird {name: Third}\n  card {title: Buy milk}\nwork {name: Work}\n  card {title: Buy milk}\n"
    );
    Ok(())
}

/// A batch for another generation than the one held is refused, and the
/// mount is left as it was; a snapshot at any time replaces everything.
#[dialog_common::test]
fn it_refuses_a_batch_from_another_generation() -> Result<()> {
    let (mut mount, mut log) = mounted()?;
    let refused = mount.apply(batch(7, vec![retracted(&["home"], "card")]));
    assert!(
        matches!(
            refused,
            Err(MountError::Generation {
                held: Some(3),
                from: 7
            })
        ),
        "{refused:?}"
    );
    assert_eq!(mount.generation(), Some(3));
    let before = log.render();
    log.apply(&mount.apply(batch(3, vec![]))?)?;
    assert_eq!(log.render(), before);

    let edits = mount.snapshot(LevelSnapshot {
        generation: 0,
        chain: None,
        rows: vec![row("work", &[("name", "Work")], vec![])],
    });
    assert!(matches!(edits.first(), Some(Edit::Clear)), "{edits:?}");
    log.apply(&edits)?;
    assert_eq!(log.render(), "work {name: Work}\n");
    assert_eq!(mount.generation(), Some(0));
    Ok(())
}

/// A change under a row the mount does not hold is refused, saying
/// which path, and nothing is applied.
#[dialog_common::test]
fn it_refuses_a_change_under_a_row_it_does_not_hold() -> Result<()> {
    let (mut mount, _) = mounted()?;
    let refused = mount.apply(batch(3, vec![retracted(&["nowhere"], "card")]));
    assert!(
        matches!(&refused, Err(MountError::Missing(missing)) if *missing == path(&["nowhere", "card"])),
        "{refused:?}"
    );
    assert_eq!(mount.generation(), Some(3));
    let _: BTreeMap<String, Option<Value>> = Holes::new();
    Ok(())
}

/// A row moved under a parent the same batch inserts is moved there,
/// after the parent is inserted, and not inserted a second time.
#[dialog_common::test]
fn it_moves_a_row_under_a_parent_inserted_in_the_same_batch() -> Result<()> {
    let (mut mount, mut log) = mounted()?;
    let edits = mount.apply(batch(
        3,
        vec![
            retracted(&["home"], "card"),
            asserted(&[], row("third", &[("name", "Third")], vec![])),
            asserted(
                &["third"],
                row(
                    "card",
                    &[("title", "Buy milk")],
                    vec![
                        row("a", &[("tag", "a")], vec![]),
                        row("b", &[("tag", "b")], vec![]),
                    ],
                ),
            ),
        ],
    ))?;
    assert_eq!(
        edits,
        [
            Edit::Insert {
                path: path(&["third"]),
                after: Some(key("home")),
                holes: holes(&[("name", "Third")]),
            },
            Edit::Move {
                from: path(&["home", "card"]),
                to: path(&["third", "card"]),
                after: None,
            },
        ]
    );
    log.apply(&edits)?;
    assert_eq!(
        log.render(),
        "home {name: Home}\nthird {name: Third}\n  card {title: Buy milk}\n    a {tag: a}\n    b {tag: b}\nwork {name: Work}\n"
    );
    Ok(())
}
