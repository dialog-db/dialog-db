//! The renderer-neutral mount layer: per-level changes of a view's
//! chains in, edits addressed by key path out, applied by the text-log
//! applier. The frames here are written by hand, as a producer of
//! per-level changes (the engine's nested folds, or the adapter over
//! the view's layers) would send them: the tests read the mount's input
//! type alone, so they run unchanged over either producer.

use anyhow::Result;
use dialog_corpus::Value;
use dialog_notation::view::mount::{
    Broadcast, Chain, Edit, Frame, Holes, LevelBatch, LevelChange, LevelRow, LevelSnapshot, Mount,
    MountError, Path, RowKey, Step, TextLog,
};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

fn text(value: &str) -> Value {
    Value::String(value.into())
}

fn key(value: &str) -> RowKey {
    RowKey::new([("this", Some(text(value)))])
}

fn keys(names: &[&str]) -> Vec<RowKey> {
    names.iter().map(|name| key(name)).collect()
}

fn holes(pairs: &[(&str, &str)]) -> Holes {
    pairs
        .iter()
        .map(|(name, value)| (name.to_string(), Some(text(value))))
        .collect()
}

fn row(name: &str, pairs: &[(&str, &str)], children: Vec<LevelRow>) -> LevelRow {
    LevelRow {
        key: key(name),
        holes: holes(pairs),
        children,
    }
}

/// A path whose every step is of chain `chain`.
fn path(chain: usize, names: &[&str]) -> Path {
    names
        .iter()
        .map(|name| Step {
            chain,
            key: key(name),
        })
        .collect()
}

fn batch(chain: &str, from: u64, changes: Vec<LevelChange>) -> Broadcast {
    Broadcast::Batch(LevelBatch {
        chain: chain.into(),
        from,
        to: from + 1,
        from_lineage: None,
        lineage: Some(vec![from as u8 + 1]),
        changes,
    })
}

fn asserted(parents: &[&str], row: LevelRow) -> LevelChange {
    LevelChange::Asserted {
        parents: keys(parents),
        row,
    }
}

fn retracted(parents: &[&str], name: &str) -> LevelChange {
    LevelChange::Retracted {
        parents: keys(parents),
        key: key(name),
    }
}

/// One chain, notebooks, cards and tags.
fn notebooks() -> Result<Mount> {
    Ok(Mount::new(vec![Chain {
        id: "notebooks".into(),
        parent: None,
        shared: 0,
        order: Vec::new(),
        gathered: None,
    }])?)
}

fn card(title: &str, tags: &[&str]) -> LevelRow {
    row(
        "card",
        &[("title", title)],
        tags.iter()
            .map(|tag| row(tag, &[("tag", tag)], vec![]))
            .collect(),
    )
}

/// Two notebooks, a card under the first with two tags, at generation 3.
fn first() -> Frame {
    vec![Broadcast::Snapshot(LevelSnapshot {
        chain: "notebooks".into(),
        generation: 3,
        lineage: None,
        rows: vec![
            row(
                "home",
                &[("name", "Home")],
                vec![card("Buy milk", &["a", "b"])],
            ),
            row("work", &[("name", "Work")], vec![]),
        ],
    })]
}

fn mounted() -> Result<(Mount, TextLog)> {
    let mut mount = notebooks()?;
    let mut log = TextLog::default();
    log.apply(&mount.apply(first())?)?;
    Ok((mount, log))
}

/// A first snapshot inserts each row after its parent and after the
/// sibling before it, in key order.
#[dialog_common::test]
fn it_mounts_a_snapshot_in_key_order() -> Result<()> {
    let (mount, log) = mounted()?;
    assert_eq!(mount.generation("notebooks"), Some(3));
    assert_eq!(
        log.render(),
        "home {name: Home}\n  card {title: Buy milk}\n    a {tag: a}\n    b {tag: b}\nwork {name: Work}\n"
    );
    Ok(())
}

/// A changed hole is one set of that hole; nothing else is sent, and the
/// chain's lineage value is carried through.
#[dialog_common::test]
fn it_sets_the_holes_that_changed() -> Result<()> {
    let (mut mount, mut log) = mounted()?;
    let edits = mount.apply(vec![batch(
        "notebooks",
        3,
        vec![LevelChange::Changed {
            parents: keys(&["home"]),
            key: key("card"),
            holes: holes(&[("title", "Buy oat milk")]),
        }],
    )])?;
    assert_eq!(
        edits,
        [Edit::Set {
            path: path(0, &["home", "card"]),
            holes: holes(&[("title", "Buy oat milk")]),
        }]
    );
    log.apply(&edits)?;
    assert!(log.render().contains("card {title: Buy oat milk}"));
    assert_eq!(mount.generation("notebooks"), Some(4));
    assert_eq!(mount.lineage("notebooks"), Some(&[4][..]));
    Ok(())
}

/// A retract and an assert of one key under two parents in one frame is
/// one move: the row keeps its children.
#[dialog_common::test]
fn it_moves_a_row_between_parents_in_one_frame() -> Result<()> {
    let (mut mount, mut log) = mounted()?;
    let edits = mount.apply(vec![batch(
        "notebooks",
        3,
        vec![
            retracted(&["home"], "card"),
            asserted(&["work"], card("Buy milk", &["a", "b"])),
        ],
    )])?;
    assert_eq!(
        edits,
        [Edit::Move {
            from: path(0, &["home", "card"]),
            to: path(0, &["work", "card"]),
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

/// A row of one chain moved out of a parent of another chain removed in
/// the same frame, into a parent inserted in it: a row's view drawn
/// under a list row whose key changed. The new parent is inserted, the
/// row moved, and only then is the old parent removed, so the row is
/// there to move.
#[dialog_common::test]
fn it_moves_a_row_out_of_a_parent_removed_in_the_same_frame() -> Result<()> {
    let mut mount = sibling_chains()?;
    let mut log = TextLog::default();
    log.apply(&mount.apply(vec![
        snapshot(
            "cards",
            0,
            vec![row("t1", &[("title", "Buy milk")], vec![])],
        ),
        snapshot(
            "bold",
            0,
            vec![row("t1", &[], vec![row("ann", &[("n", "Ann")], vec![])])],
        ),
        snapshot("italic", 0, vec![]),
    ])?)?;
    let edits = mount.apply(vec![
        batch(
            "cards",
            0,
            vec![
                retracted(&[], "t1"),
                asserted(&[], row("t2", &[("title", "Buy milk")], vec![])),
            ],
        ),
        batch(
            "bold",
            0,
            vec![
                retracted(&["t1"], "ann"),
                asserted(&["t2"], row("ann", &[("n", "Ann")], vec![])),
            ],
        ),
    ])?;
    let at = |card: &str, chain: usize, name: &str| -> Path {
        vec![
            Step {
                chain: 0,
                key: key(card),
            },
            Step {
                chain,
                key: key(name),
            },
        ]
    };
    assert_eq!(
        edits,
        [
            Edit::Insert {
                path: path(0, &["t2"]),
                after: None,
                holes: holes(&[("title", "Buy milk")]),
            },
            Edit::Move {
                from: at("t1", 1, "ann"),
                to: at("t2", 1, "ann"),
                after: None,
            },
            Edit::Remove {
                path: path(0, &["t1"]),
            },
        ]
    );
    log.apply(&edits)?;
    assert_eq!(log.render(), "t2 {title: Buy milk}\n  ann {n: Ann}\n");
    Ok(())
}

/// What differs under a moved row is edited at its new path, after the
/// move.
#[dialog_common::test]
fn it_edits_what_differs_under_a_moved_row() -> Result<()> {
    let (mut mount, mut log) = mounted()?;
    let edits = mount.apply(vec![batch(
        "notebooks",
        3,
        vec![
            retracted(&["home"], "card"),
            asserted(&["work"], card("Buy bread", &["b", "c"])),
        ],
    )])?;
    assert_eq!(
        edits,
        [
            Edit::Move {
                from: path(0, &["home", "card"]),
                to: path(0, &["work", "card"]),
                after: None,
            },
            Edit::Set {
                path: path(0, &["work", "card"]),
                holes: holes(&[("title", "Buy bread")]),
            },
            Edit::Remove {
                path: path(0, &["work", "card", "a"]),
            },
            Edit::Insert {
                path: path(0, &["work", "card", "c"]),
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

/// A move written as two frames is a remove, then an insert: the row is
/// rebuilt.
#[dialog_common::test]
fn it_rebuilds_a_row_moved_over_two_frames() -> Result<()> {
    let (mut mount, mut log) = mounted()?;
    let first = mount.apply(vec![batch(
        "notebooks",
        3,
        vec![retracted(&["home"], "card")],
    )])?;
    assert_eq!(
        first,
        [Edit::Remove {
            path: path(0, &["home", "card"])
        }]
    );
    log.apply(&first)?;
    let second = mount.apply(vec![batch(
        "notebooks",
        4,
        vec![asserted(&["work"], card("Buy milk", &[]))],
    )])?;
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
    log.apply(&mount.apply(vec![batch(
        "notebooks",
        3,
        vec![asserted(&["work"], card("Buy milk", &[]))],
    )])?)?;
    let edits = mount.apply(vec![batch(
        "notebooks",
        4,
        vec![
            retracted(&["home"], "card"),
            asserted(
                &[],
                row("third", &[("name", "Third")], vec![card("Buy milk", &[])]),
            ),
        ],
    )])?;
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

/// A row moved under a parent the same frame inserts is moved there,
/// after the parent is inserted, and not inserted a second time.
#[dialog_common::test]
fn it_moves_a_row_under_a_parent_inserted_in_the_same_frame() -> Result<()> {
    let (mut mount, mut log) = mounted()?;
    let edits = mount.apply(vec![batch(
        "notebooks",
        3,
        vec![
            retracted(&["home"], "card"),
            asserted(
                &[],
                row(
                    "third",
                    &[("name", "Third")],
                    vec![card("Buy milk", &["a", "b"])],
                ),
            ),
        ],
    )])?;
    assert_eq!(
        edits,
        [
            Edit::Insert {
                path: path(0, &["third"]),
                after: Some(key("home")),
                holes: holes(&[("name", "Third")]),
            },
            Edit::Move {
                from: path(0, &["home", "card"]),
                to: path(0, &["third", "card"]),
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

/// A frame with a batch for another generation than the one held of its
/// chain is refused, and nothing of the frame is applied; a snapshot of
/// a chain at any time replaces what is held of it, keeping the rows
/// that stay.
#[dialog_common::test]
fn it_refuses_a_batch_from_another_generation() -> Result<()> {
    let (mut mount, mut log) = mounted()?;
    let refused = mount.apply(vec![batch(
        "notebooks",
        7,
        vec![retracted(&["home"], "card")],
    )]);
    assert!(
        matches!(&refused, Err(MountError::Generation { chain, held: Some(3), from: 7 }) if chain == "notebooks"),
        "{refused:?}"
    );
    assert_eq!(mount.generation("notebooks"), Some(3));
    let before = log.render();
    log.apply(&mount.apply(vec![batch("notebooks", 3, vec![])])?)?;
    assert_eq!(log.render(), before);

    let edits = mount.apply(vec![Broadcast::Snapshot(LevelSnapshot {
        chain: "notebooks".into(),
        generation: 0,
        lineage: None,
        rows: vec![row("work", &[("name", "Work")], vec![])],
    })])?;
    assert_eq!(
        edits,
        [Edit::Remove {
            path: path(0, &["home"])
        }],
        "the snapshot keeps the row that stays"
    );
    log.apply(&edits)?;
    assert_eq!(log.render(), "work {name: Work}\n");
    assert_eq!(mount.generation("notebooks"), Some(0));
    Ok(())
}

/// A batch that continues another lineage than the one held of its chain
/// is another history of the chain's rows: refused, nothing applied, and
/// the generation and lineage held unchanged. One that continues it
/// applies.
#[dialog_common::test]
fn it_refuses_a_batch_of_another_lineage() -> Result<()> {
    let (mut mount, mut log) = mounted()?;
    log.apply(&mount.apply(vec![batch("notebooks", 3, vec![])])?)?;
    let held = mount.lineage("notebooks").map(<[u8]>::to_vec);
    assert!(held.is_some(), "the mount holds a lineage");
    let before = log.render();
    let refused = mount.apply(vec![Broadcast::Batch(LevelBatch {
        chain: "notebooks".into(),
        from: 4,
        to: 5,
        from_lineage: Some(vec![0xEE]),
        lineage: Some(vec![0xEF]),
        changes: vec![retracted(&["home"], "card")],
    })]);
    assert!(
        matches!(&refused, Err(MountError::Lineage { chain }) if chain == "notebooks"),
        "{refused:?}"
    );
    assert_eq!(mount.generation("notebooks"), Some(4));
    assert_eq!(mount.lineage("notebooks").map(<[u8]>::to_vec), held);
    log.apply(&mount.apply(vec![Broadcast::Batch(LevelBatch {
        chain: "notebooks".into(),
        from: 4,
        to: 5,
        from_lineage: held,
        lineage: Some(vec![0xEF]),
        changes: vec![],
    })])?)?;
    assert_eq!(log.render(), before);
    assert_eq!(mount.generation("notebooks"), Some(5));
    Ok(())
}

/// A change under a row the mount does not hold, or of a chain it does
/// not know, is refused, and nothing is applied.
#[dialog_common::test]
fn it_refuses_a_change_under_a_row_it_does_not_hold() -> Result<()> {
    let (mut mount, _) = mounted()?;
    let refused = mount.apply(vec![batch(
        "notebooks",
        3,
        vec![retracted(&["nowhere"], "card")],
    )]);
    assert!(
        matches!(&refused, Err(MountError::Missing(missing)) if *missing == path(0, &["nowhere", "card"])),
        "{refused:?}"
    );
    let unknown = mount.apply(vec![batch("elsewhere", 0, vec![])]);
    assert!(
        matches!(&unknown, Err(MountError::UnknownChain(chain)) if chain == "elsewhere"),
        "{unknown:?}"
    );
    assert_eq!(mount.generation("notebooks"), Some(3));
    Ok(())
}

/// `[:li ?title [:b ?n] [:i ?n]]` over cards: the cards are one chain;
/// the `b`s and the `i`s are two more, each hanging from the cards and
/// sharing their first level. Each chain is a subscription of its own,
/// with its own generation.
fn sibling_chains() -> Result<Mount> {
    Ok(Mount::new(vec![
        Chain {
            id: "cards".into(),
            parent: None,
            shared: 0,
            order: Vec::new(),
            gathered: None,
        },
        Chain {
            id: "bold".into(),
            parent: Some("cards".into()),
            shared: 1,
            order: Vec::new(),
            gathered: None,
        },
        Chain {
            id: "italic".into(),
            parent: Some("cards".into()),
            shared: 1,
            order: Vec::new(),
            gathered: None,
        },
    ])?)
}

fn snapshot(chain: &str, generation: u64, rows: Vec<LevelRow>) -> Broadcast {
    Broadcast::Snapshot(LevelSnapshot {
        chain: chain.into(),
        generation,
        lineage: None,
        rows,
    })
}

/// A sibling chain's rows hang under the rows of the chain it hangs
/// from: its first level is the cards', whose holes are the cards'
/// chain's to give. Each chain holds its own generation, and a batch of
/// one is checked against that one alone.
#[dialog_common::test]
fn it_hangs_a_sibling_chain_under_its_parent_and_holds_a_generation_each() -> Result<()> {
    let mut mount = sibling_chains()?;
    let mut log = TextLog::default();
    log.apply(&mount.apply(vec![
        snapshot(
            "cards",
            0,
            vec![row("t1", &[("title", "Buy milk")], vec![])],
        ),
        snapshot(
            "bold",
            5,
            vec![row("t1", &[], vec![row("ann", &[("n", "Ann")], vec![])])],
        ),
        snapshot(
            "italic",
            9,
            vec![row("t1", &[], vec![row("bo", &[("n", "Bo")], vec![])])],
        ),
    ])?)?;
    assert_eq!(
        log.render(),
        "t1 {title: Buy milk}\n  ann {n: Ann}\n  bo {n: Bo}\n"
    );
    assert_eq!(
        (
            mount.generation("cards"),
            mount.generation("bold"),
            mount.generation("italic")
        ),
        (Some(0), Some(5), Some(9))
    );
    // The cards' generation is not the bold chain's.
    let refused = mount.apply(vec![batch("bold", 0, vec![])]);
    assert!(
        matches!(&refused, Err(MountError::Generation { chain, held: Some(5), from: 0 }) if chain == "bold"),
        "{refused:?}"
    );
    // Its rows hang under the card: retracting the card takes them.
    let edits = mount.apply(vec![batch("cards", 0, vec![retracted(&[], "t1")])])?;
    assert_eq!(
        edits,
        [Edit::Remove {
            path: path(0, &["t1"])
        }]
    );
    log.apply(&edits)?;
    assert_eq!(log.render(), "");
    Ok(())
}

/// A row that leaves one sibling repeat for the other in one frame, two
/// chains' batches of one poll, is drawn anew: the two repeats draw their
/// rows with markup of their own, and a node kept would be the first's.
#[dialog_common::test]
fn it_draws_a_row_anew_that_goes_from_one_sibling_repeat_to_the_other() -> Result<()> {
    let mut mount = sibling_chains()?;
    let mut log = TextLog::default();
    log.apply(&mount.apply(vec![
        snapshot(
            "cards",
            0,
            vec![row("t1", &[("title", "Buy milk")], vec![])],
        ),
        snapshot(
            "bold",
            0,
            vec![row("t1", &[], vec![row("ann", &[("n", "Ann")], vec![])])],
        ),
        snapshot("italic", 0, vec![]),
    ])?)?;
    let edits = mount.apply(vec![
        batch("bold", 0, vec![retracted(&["t1"], "ann")]),
        batch(
            "italic",
            0,
            vec![asserted(&["t1"], row("ann", &[("n", "Ann")], vec![]))],
        ),
    ])?;
    let card = Step {
        chain: 0,
        key: key("t1"),
    };
    assert_eq!(
        edits,
        [
            Edit::Remove {
                path: vec![
                    card.clone(),
                    Step {
                        chain: 1,
                        key: key("ann")
                    }
                ],
            },
            Edit::Insert {
                path: vec![
                    card,
                    Step {
                        chain: 2,
                        key: key("ann")
                    }
                ],
                after: None,
                holes: holes(&[("n", "Ann")]),
            }
        ]
    );
    log.apply(&edits)?;
    assert_eq!(log.render(), "t1 {title: Buy milk}\n  ann {n: Ann}\n");
    assert_eq!(
        (mount.generation("bold"), mount.generation("italic")),
        (Some(1), Some(1))
    );
    Ok(())
}

/// A card retracted takes its sibling chains' rows under it, and each
/// sibling chain's own subscription reports those rows retracted too, in
/// the same frame: in either order, the card goes once and nothing is
/// refused.
#[dialog_common::test]
fn it_takes_a_row_its_parent_chain_and_its_own_both_retract_in_one_frame() -> Result<()> {
    for card_first in [true, false] {
        let mut mount = sibling_chains()?;
        let mut log = TextLog::default();
        log.apply(&mount.apply(vec![
            snapshot(
                "cards",
                0,
                vec![row("t1", &[("title", "Buy milk")], vec![])],
            ),
            snapshot(
                "bold",
                0,
                vec![row("t1", &[], vec![row("ann", &[("n", "Ann")], vec![])])],
            ),
            snapshot("italic", 0, vec![]),
        ])?)?;
        let card = batch("cards", 0, vec![retracted(&[], "t1")]);
        let bold = batch("bold", 0, vec![retracted(&["t1"], "ann")]);
        let frame = match card_first {
            true => vec![card, bold],
            false => vec![bold, card],
        };
        let edits = mount.apply(frame)?;
        assert!(
            edits.contains(&Edit::Remove {
                path: path(0, &["t1"])
            }),
            "{edits:?}"
        );
        log.apply(&edits)?;
        assert_eq!(log.render(), "");
        assert_eq!(
            (mount.generation("cards"), mount.generation("bold")),
            (Some(1), Some(1))
        );
    }
    Ok(())
}

/// A chain must hang from one declared before it.
#[dialog_common::test]
fn it_refuses_a_chain_hanging_from_one_not_declared_before_it() -> Result<()> {
    let refused = Mount::new(vec![Chain {
        id: "bold".into(),
        parent: Some("cards".into()),
        shared: 1,
        order: Vec::new(),
        gathered: None,
    }]);
    assert!(
        matches!(&refused, Err(MountError::Hanging(chain)) if chain == "bold"),
        "{refused:?}"
    );
    Ok(())
}

/// Keys in the mount are one exactly when the engine keys the same
/// values as one (`group_key`): a number held as two numeric types is
/// one key, an absent component is no present one, and texts of other
/// lengths are other keys. And they order as the values do, where the
/// engine's bytes put a short text before a long one.
#[dialog_common::test]
fn it_keys_rows_as_the_engine_does_and_orders_them_by_value() -> Result<()> {
    use dialog_query::reduce::group_key;
    let keys: Vec<Vec<Option<Value>>> = vec![
        vec![Some(Value::UnsignedInt(10))],
        vec![Some(Value::SignedInt(10))],
        vec![Some(Value::SignedInt(-3))],
        vec![Some(Value::Float(2.5))],
        vec![None],
        vec![Some(Value::String("z".into()))],
        vec![Some(Value::String("aa".into()))],
        vec![Some(Value::String("a".into()))],
        vec![Some(Value::String("a".into())), None],
        vec![Some(Value::String("a".into())), Some(Value::UnsignedInt(1))],
    ];
    let mount = |key: &[Option<Value>]| {
        RowKey::new(
            key.iter()
                .enumerate()
                .map(|(at, value)| (["k", "j"][at], value.clone())),
        )
    };
    for left in &keys {
        for right in &keys {
            assert_eq!(
                group_key(left) == group_key(right),
                mount(left) == mount(right),
                "{left:?} and {right:?}"
            );
        }
    }
    assert_eq!(
        mount(&keys[0]),
        mount(&keys[1]),
        "10 is one key, whichever type holds it"
    );
    assert_ne!(mount(&keys[4]), mount(&keys[7]), "absent is no value");
    // The engine's bytes order `z` before `aa`; the mount's, as the values.
    let texts = [&keys[5], &keys[6], &keys[7]];
    assert!(group_key(texts[0]) < group_key(texts[1]));
    let mut ordered: Vec<RowKey> = texts.iter().map(|key| mount(key)).collect();
    ordered.sort();
    let shown: Vec<_> = ordered
        .iter()
        .map(|key| format!("{:?}", key.values()[0].1))
        .collect();
    assert_eq!(
        shown,
        [
            r#"Some(String("a"))"#,
            r#"Some(String("aa"))"#,
            r#"Some(String("z"))"#
        ]
    );
    // Numbers by value, across their types.
    let mut numbers: Vec<RowKey> = [&keys[0], &keys[2], &keys[3]]
        .iter()
        .map(|key| mount(key))
        .collect();
    numbers.sort();
    assert_eq!(numbers, [mount(&keys[2]), mount(&keys[3]), mount(&keys[0])]);
    // And a mount shows children of a snapshot in that order.
    let mut held = Mount::new(vec![Chain {
        id: "texts".into(),
        parent: None,
        shared: 0,
        order: Vec::new(),
        gathered: None,
    }])?;
    let mut log = TextLog::default();
    log.apply(&held.apply(vec![Broadcast::Snapshot(LevelSnapshot {
        chain: "texts".into(),
        generation: 0,
        lineage: None,
        rows: texts
            .iter()
            .map(|key| LevelRow {
                key: mount(key),
                holes: Default::default(),
                children: Vec::new(),
            })
            .collect(),
    })])?)?;
    assert_eq!(log.render(), "a {}\naa {}\nz {}\n");
    Ok(())
}

/// What a frame costs the mount, printed: the first snapshot of one row
/// holding `cards` rows, then one hole set and one row inserted. A
/// measurement, not a check: run it with
/// `cargo test --release -p dialog-notation --test suite mount:: -- --ignored --nocapture`.
/// It reads the clock, so it runs on native alone; on wasm the mount's
/// tests above check the same frames for what they do, not how long.
#[cfg(not(target_arch = "wasm32"))]
#[test]
#[ignore]
fn it_measures_a_first_frame_and_a_one_row_edit() -> Result<()> {
    use dialog_common::time::Instant;
    let key = |n: usize| RowKey::new([("k", Some(Value::String(format!("{n:06}"))))]);
    let holes = |n: usize| -> Holes {
        [("title".to_string(), Some(Value::String(format!("t{n}"))))]
            .into_iter()
            .collect()
    };
    for cards in [512, 10_000] {
        let mut mount = Mount::new(vec![Chain {
            id: "c".into(),
            parent: None,
            shared: 0,
            order: Vec::new(),
            gathered: None,
        }])?;
        let root = LevelRow {
            key: RowKey::new([("n", Some(Value::String("nb".into())))]),
            holes: Holes::new(),
            children: (0..cards)
                .map(|n| LevelRow {
                    key: key(n),
                    holes: holes(n),
                    children: Vec::new(),
                })
                .collect(),
        };
        let parents = vec![root.key.clone()];
        let started = Instant::now();
        mount.apply(vec![Broadcast::Snapshot(LevelSnapshot {
            chain: "c".into(),
            generation: 0,
            lineage: None,
            rows: vec![root],
        })])?;
        let first = started.elapsed();
        let mut sets = Vec::new();
        for round in 0..5 {
            let started = Instant::now();
            mount.apply(vec![Broadcast::Batch(LevelBatch {
                chain: "c".into(),
                from: round,
                to: round + 1,
                from_lineage: None,
                lineage: None,
                changes: vec![LevelChange::Changed {
                    parents: parents.clone(),
                    key: key(round as usize * 7),
                    holes: holes(round as usize),
                }],
            })])?;
            sets.push(started.elapsed());
        }
        let started = Instant::now();
        mount.apply(vec![Broadcast::Batch(LevelBatch {
            chain: "c".into(),
            from: 5,
            to: 6,
            from_lineage: None,
            lineage: None,
            changes: vec![LevelChange::Asserted {
                parents: parents.clone(),
                row: LevelRow {
                    key: key(cards + 1),
                    holes: holes(1),
                    children: Vec::new(),
                },
            }],
        })])?;
        let insert = started.elapsed();
        println!("{cards} rows: first frame {first:?}, one set {sets:?}, one insert {insert:?}");
    }
    Ok(())
}
