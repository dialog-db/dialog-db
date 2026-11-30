//! The receiving end of tree edits, without a producer: the retained tree,
//! the frames that carry edits, and the HTML mount, each given edits
//! written by hand. The mount layer that produces edits from a view's
//! changes is the next step of `design/views/plan.md`.

use anyhow::Result;
use dialog_corpus::Value;
use dialog_notation::edits::wire::{EditDecoder, EditEncoder, FrameError};
use dialog_notation::edits::{EditError, EditedTree, Refusal, TreeEdit, TreeId, TreePosition};
use dialog_notation::view::html::{HtmlHost, HtmlMount, HtmlNode};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

fn id(text: &str) -> TreeId {
    text.into()
}

fn at(parent: Option<&str>, before: Option<&str>) -> TreePosition {
    TreePosition {
        parent: parent.map(id),
        before: before.map(id),
    }
}

fn insert<V>(name: &str, parent: Option<&str>, value: V) -> TreeEdit<V> {
    TreeEdit::Insert {
        id: id(name),
        at: at(parent, None),
        value,
    }
}

fn apply<V>(tree: &mut EditedTree<V>, edits: Vec<TreeEdit<V>>) -> Result<(), EditError> {
    for edit in edits {
        tree.apply(edit)?;
    }
    Ok(())
}

/// Two shelves, a card under the first with two tags.
fn shelves() -> Vec<TreeEdit<&'static str>> {
    vec![
        insert("home", None, "Home"),
        insert("work", None, "Work"),
        insert("card", Some("home"), "Buy milk"),
        insert("a", Some("card"), "a"),
        insert("b", Some("card"), "b"),
    ]
}

/// A card moved to the other shelf, before an existing sibling, keeps
/// its children; a reorder under one parent is the same edit.
#[dialog_common::test]
fn it_moves_a_node_with_its_children_under_another_parent() -> Result<()> {
    let mut tree = EditedTree::default();
    apply(&mut tree, shelves())?;
    apply(&mut tree, vec![insert("other", Some("work"), "Call mum")])?;
    apply(
        &mut tree,
        vec![TreeEdit::Move {
            id: id("card"),
            to: at(Some("work"), Some("other")),
        }],
    )?;
    assert_eq!(
        tree.children(Some("work")).collect::<Vec<_>>(),
        ["card", "other"]
    );
    assert!(tree.children(Some("home")).next().is_none());
    assert_eq!(tree.children(Some("card")).collect::<Vec<_>>(), ["a", "b"]);
    assert_eq!(tree.parent("card"), Some("work"));
    apply(
        &mut tree,
        vec![TreeEdit::Move {
            id: id("b"),
            to: at(Some("card"), Some("a")),
        }],
    )?;
    assert_eq!(tree.children(Some("card")).collect::<Vec<_>>(), ["b", "a"]);
    Ok(())
}

/// Removing a node removes its subtree once; its children's IDs are free
/// again.
#[dialog_common::test]
fn it_removes_a_subtree_with_one_edit() -> Result<()> {
    let mut tree = EditedTree::default();
    apply(&mut tree, shelves())?;
    apply(&mut tree, vec![TreeEdit::Remove { id: id("card") }])?;
    assert!(tree.value("a").is_none());
    apply(&mut tree, vec![insert("a", Some("work"), "a again")])?;
    assert_eq!(tree.value("a"), Some(&"a again"));
    Ok(())
}

/// An edit the tree cannot apply is refused, saying why, and leaves the
/// tree as it was.
#[dialog_common::test]
fn it_refuses_an_edit_it_cannot_apply_and_keeps_the_tree() -> Result<()> {
    let mut tree = EditedTree::default();
    apply(&mut tree, shelves())?;
    let refused = |tree: &mut EditedTree<&str>, edit| match tree.apply(edit) {
        Err(error) => Ok(error.reason),
        Ok(()) => Err(anyhow::anyhow!("the edit was applied")),
    };
    assert!(matches!(
        refused(&mut tree, insert("card", Some("work"), "twice"))?,
        Refusal::Duplicate
    ));
    assert!(matches!(
        refused(&mut tree, TreeEdit::Remove { id: id("none") })?,
        Refusal::Missing
    ));
    assert!(matches!(
        refused(&mut tree, insert("x", Some("none"), "x"))?,
        Refusal::MissingParent
    ));
    assert!(matches!(
        refused(
            &mut tree,
            TreeEdit::Move {
                id: id("card"),
                to: at(Some("work"), Some("a")),
            }
        )?,
        Refusal::Anchor
    ));
    assert!(matches!(
        refused(
            &mut tree,
            TreeEdit::Move {
                id: id("card"),
                to: at(Some("a"), None),
            }
        )?,
        Refusal::Cycle
    ));
    assert_eq!(tree.parent("card"), Some("home"));
    assert_eq!(tree.children(Some("card")).collect::<Vec<_>>(), ["a", "b"]);
    assert_eq!(tree.children(None).collect::<Vec<_>>(), ["home", "work"]);
    Ok(())
}

/// A frame reuses the strings an earlier one sent, and a frame out of
/// order or cut short is refused and leaves the decoder as it was.
#[dialog_common::test]
fn it_reuses_frame_tokens_and_rejects_skips() -> Result<()> {
    let delta = vec![TreeEdit::Set {
        id: "long-existing-identifier".into(),
        value: Value::String("repeated string in the session".into()),
    }];
    let mut encoder = EditEncoder::default();
    let mut decoder = EditDecoder::default();
    let first = encoder.encode(&delta);
    let second = encoder.encode(&delta);
    assert!(second.len() < first.len());
    assert!(matches!(
        decoder.decode(&second),
        Err(FrameError::Sequence {
            expected: 0,
            actual: 1
        })
    ));
    assert!(matches!(
        decoder.decode(&first[..first.len() - 1]),
        Err(FrameError::Malformed)
    ));
    assert_eq!(decoder.decode(&first)?, delta);
    assert_eq!(decoder.decode(&second)?, delta);
    assert!(matches!(
        decoder.decode(&second),
        Err(FrameError::Sequence {
            expected: 2,
            actual: 1
        })
    ));
    let map = dialog_corpus::Composite::map([
        (Value::String("name".into()), Value::String("first".into())),
        (Value::String("name".into()), Value::String("second".into())),
    ])?;
    let moved = vec![
        TreeEdit::Set {
            id: "long-existing-identifier".into(),
            value: Value::Composite(map),
        },
        TreeEdit::Move {
            id: "card".into(),
            to: at(Some("work"), None),
        },
        TreeEdit::Remove { id: "gone".into() },
    ];
    assert_eq!(decoder.decode(&encoder.encode(&moved))?, moved);
    Ok(())
}

/// A host that numbers what it creates and records where each is put.
#[derive(Default)]
struct NativeHost {
    values: Vec<HtmlNode>,
    placed: Vec<(usize, Option<usize>, Option<usize>)>,
    removed: Vec<usize>,
}

impl HtmlHost for NativeHost {
    type Node = usize;
    fn create(&mut self, value: HtmlNode) -> Result<usize, String> {
        self.values.push(value);
        Ok(self.values.len() - 1)
    }
    fn set(&mut self, node: &usize, value: HtmlNode) -> Result<(), String> {
        *self.values.get_mut(*node).ok_or("no such node")? = value;
        Ok(())
    }
    fn place(
        &mut self,
        node: &usize,
        parent: Option<&usize>,
        before: Option<&usize>,
    ) -> Result<(), String> {
        self.placed.push((*node, parent.copied(), before.copied()));
        Ok(())
    }
    fn remove(&mut self, node: &usize) -> Result<(), String> {
        self.removed.push(*node);
        Ok(())
    }
}

fn element(tag: &str) -> Result<Value> {
    Ok(HtmlNode::Element {
        tag: tag.into(),
        attributes: Vec::new(),
        events: Vec::new(),
    }
    .encode()?)
}

/// A move places the node the host already has under its new parent:
/// nothing is created or removed, and its children stay its own.
#[dialog_common::test]
fn it_mounts_a_move_as_a_placement_of_the_same_node() -> Result<()> {
    let mut mount = HtmlMount::new(NativeHost::default());
    mount
        .apply(vec![
            insert("home", None, element("section")?),
            insert("work", None, element("section")?),
            insert("card", Some("home"), element("li")?),
            insert("title", Some("card"), Value::String("Buy milk".into())),
        ])
        .map_err(anyhow::Error::msg)?;
    let card = mount.host().placed[2].0;
    let created = mount.host().values.len();
    mount
        .apply(vec![TreeEdit::Move {
            id: id("card"),
            to: at(Some("work"), None),
        }])
        .map_err(anyhow::Error::msg)?;
    let host = mount.host();
    assert_eq!(host.values.len(), created);
    assert!(host.removed.is_empty());
    assert_eq!(host.placed.last(), Some(&(card, Some(1), None)));
    assert_eq!(host.values.get(3), Some(&HtmlNode::Text("Buy milk".into())));
    Ok(())
}
