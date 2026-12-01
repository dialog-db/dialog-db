use std::collections::BTreeMap;

use dialog_corpus::Value;
use dialog_tui::layout::{Element, Length, Rect};
use dialog_tui::mount::{Edit, Holes, Path, RowKey, Step};
use dialog_tui::theme::{Capability, Theme};
use dialog_tui::{ApplyError, Retained, TerminalMount, View};

fn key(value: &str) -> RowKey {
    RowKey::new([("id", Some(Value::String(value.to_string())))])
}

fn path(parts: &[(usize, &str)]) -> Path {
    parts
        .iter()
        .map(|(chain, value)| Step {
            chain: *chain,
            key: key(value),
        })
        .collect()
}

fn holes(values: &[(&str, &str)]) -> Holes {
    values
        .iter()
        .map(|(name, value)| {
            (
                (*name).to_string(),
                Some(Value::String((*value).to_string())),
            )
        })
        .collect()
}

fn text(holes: &Holes, name: &str) -> String {
    match holes.get(name) {
        Some(Some(Value::String(value))) => value.clone(),
        _ => String::new(),
    }
}

struct Todos;

impl View for Todos {
    fn scene(&self, rows: &Retained) -> Element {
        let lines = rows
            .rows()
            .map(|row| Element::text(format!("[ ] {}", text(row.holes, "title"))))
            .collect();
        Element::column(lines)
            .width(Length::Fill(1))
            .height(Length::Fill(1))
    }
}

#[test]
fn it_applies_mount_edits_and_paints_a_frame() -> Result<(), ApplyError> {
    let a = path(&[(0, "a")]);
    let b = path(&[(0, "b")]);
    let mut terminal = TerminalMount::new(Todos);
    terminal.apply(&[
        Edit::Insert {
            path: a.clone(),
            after: None,
            holes: holes(&[("title", "alpha")]),
        },
        Edit::Insert {
            path: b,
            after: Some(key("a")),
            holes: holes(&[("title", "beta")]),
        },
    ])?;

    assert_eq!(terminal.retained().len(), 2);
    assert_eq!(
        terminal.frame(
            Rect::new(0, 0, 20, 3),
            &Theme::new(Capability::None),
            false,
            true,
        ),
        "[ ] alpha\n[ ] beta\n\n",
    );

    terminal.apply(&[Edit::Set {
        path: a,
        holes: holes(&[("title", "renamed")]),
    }])?;
    assert!(
        terminal
            .frame(
                Rect::new(0, 0, 20, 3),
                &Theme::new(Capability::None),
                false,
                true,
            )
            .starts_with("[ ] renamed\n")
    );
    Ok(())
}

#[test]
fn a_move_keeps_the_row_and_descendant_identities() -> Result<(), ApplyError> {
    let left = path(&[(0, "left")]);
    let right = path(&[(0, "right")]);
    let card = path(&[(0, "left"), (1, "card")]);
    let tag = path(&[(0, "left"), (1, "card"), (2, "tag")]);
    let moved = path(&[(0, "right"), (1, "card")]);
    let moved_tag = path(&[(0, "right"), (1, "card"), (2, "tag")]);
    let mut terminal = TerminalMount::new(Todos);
    terminal.apply(&[
        Edit::Insert {
            path: left,
            after: None,
            holes: Holes::new(),
        },
        Edit::Insert {
            path: right,
            after: None,
            holes: Holes::new(),
        },
        Edit::Insert {
            path: card.clone(),
            after: None,
            holes: holes(&[("title", "card")]),
        },
        Edit::Insert {
            path: tag.clone(),
            after: None,
            holes: holes(&[("title", "tag")]),
        },
    ])?;
    let card_id = terminal.retained().row(&card).expect("card").id;
    let tag_id = terminal.retained().row(&tag).expect("tag").id;

    terminal.apply(&[Edit::Move {
        from: card,
        to: moved.clone(),
        after: None,
    }])?;

    assert_eq!(
        terminal.retained().row(&moved).expect("moved card").id,
        card_id
    );
    assert_eq!(
        terminal.retained().row(&moved_tag).expect("moved tag").id,
        tag_id
    );
    Ok(())
}

#[test]
fn one_bad_edit_refuses_the_whole_batch() -> Result<(), ApplyError> {
    let a = path(&[(0, "a")]);
    let missing = path(&[(0, "missing")]);
    let mut terminal = TerminalMount::new(Todos);
    terminal.apply(&[Edit::Insert {
        path: a.clone(),
        after: None,
        holes: Holes::new(),
    }])?;

    let refused = terminal.apply(&[
        Edit::Set {
            path: a.clone(),
            holes: holes(&[("title", "must not stick")]),
        },
        Edit::Remove { path: missing },
    ]);

    assert!(matches!(refused, Err(ApplyError::Missing(_))));
    assert_eq!(
        terminal.retained().row(&a).expect("original row").holes,
        &BTreeMap::new()
    );
    Ok(())
}

#[test]
fn removing_a_row_removes_its_subtree() -> Result<(), ApplyError> {
    let root = path(&[(0, "root")]);
    let child = path(&[(0, "root"), (1, "child")]);
    let mut terminal = TerminalMount::new(Todos);
    terminal.apply(&[
        Edit::Insert {
            path: root.clone(),
            after: None,
            holes: Holes::new(),
        },
        Edit::Insert {
            path: child,
            after: None,
            holes: Holes::new(),
        },
    ])?;
    terminal.apply(&[Edit::Remove { path: root }])?;
    assert!(terminal.retained().is_empty());
    Ok(())
}
