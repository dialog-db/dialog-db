use std::collections::BTreeMap;

use dialog_corpus::Value;
use dialog_notation::view::template;
use dialog_notation::{Node, parse};
use dialog_tui::TerminalMount;
use dialog_tui::layout::{Rect, layout};
use dialog_tui::mount::{
    Broadcast, Chain, Holes, LevelBatch, LevelChange, LevelRow, LevelSnapshot, Mount, RowKey, Step,
};
use dialog_tui::paint;
use dialog_tui::semantic::{self, HiccupView};
use dialog_tui::theme::{Capability, Theme};

fn node(source: &str) -> Result<Node, Box<dyn std::error::Error>> {
    let parsed = parse(source)?;
    let syntax = parsed
        .first()
        .ok_or_else(|| format!("{source:?} parsed to no syntax"))?;
    Ok(template(syntax)?)
}

fn frame(source: &str, holes: &Holes, width: u16, height: u16) -> String {
    let semantic = semantic::lower(&node(source).expect("valid template"), holes);
    let viewport = Rect::new(0, 0, width, height);
    paint::frame(
        &layout(&semantic, viewport),
        viewport,
        &Theme::new(Capability::None),
        false,
        true,
    )
}

#[test]
fn one_hiccup_list_has_a_terminal_reading() {
    let mut holes = Holes::new();
    holes.insert("title".into(), Some(Value::String("dynamic".into())));
    assert_eq!(
        frame(r#"[:ol [:li ?title] [:li "fixed"]]"#, &holes, 20, 2),
        "1. dynamic\n2. fixed\n"
    );
}

#[test]
fn a_paragraph_wraps_after_interpolation() {
    let mut holes = Holes::new();
    holes.insert("subject".into(), Some(Value::String("terminal".into())));
    assert_eq!(
        frame(
            r#"[:p "one shared " ?subject " view wraps"]"#,
            &holes,
            12,
            3,
        ),
        "one shared\nterminal\nview wraps\n"
    );
}

#[test]
fn standard_emphasis_survives_without_colour() {
    let output = frame(r#"[:strong "important"]"#, &Holes::new(), 12, 1);
    let lowered = semantic::lower(
        &node(r#"[:strong "important"]"#).expect("template"),
        &Holes::new(),
    );
    assert!(lowered.style.emphasis.bold);
    assert_eq!(output, "important\n");
}

#[test]
fn mount_frames_replace_the_visible_window_and_keep_overlapping_rows()
-> Result<(), Box<dyn std::error::Error>> {
    let mut mount = Mount::new(vec![Chain {
        id: "todos".into(),
        parent: None,
        shared: 0,
    }])?;
    let view = HiccupView::new(
        node(r#"[:section [:h1 "To do"] [:ol [:li ?title]] [:p "End"]]"#)?,
        BTreeMap::from([(vec![1, 0], 0)]),
    );
    let mut terminal = TerminalMount::new(view);
    let row = |title: &str| LevelRow {
        key: RowKey::new([("id", Some(Value::String(title.into())))]),
        holes: Holes::from([("title".into(), Some(Value::String(title.into())))]),
        children: Vec::new(),
    };
    terminal.apply(&mount.apply(vec![Broadcast::Snapshot(LevelSnapshot {
        chain: "todos".into(),
        generation: 0,
        lineage: None,
        rows: vec![row("c"), row("b")],
    })])?)?;
    let theme = Theme::new(Capability::None);
    let viewport = Rect::new(0, 0, 16, 4);
    assert_eq!(
        terminal.frame(viewport, &theme, false, true),
        "To do\n1. b\n2. c\nEnd\n",
    );
    let c = [Step {
        chain: 0,
        key: row("c").key,
    }];
    let retained_id = terminal.retained().row(&c).expect("visible c").id;

    terminal.apply(&mount.apply(vec![Broadcast::Batch(LevelBatch {
        chain: "todos".into(),
        from: 0,
        to: 1,
        lineage: None,
        changes: vec![
            LevelChange::Retracted {
                parents: Vec::new(),
                key: row("b").key,
            },
            LevelChange::Asserted {
                parents: Vec::new(),
                row: row("d"),
            },
        ],
    })])?)?;
    assert_eq!(
        terminal.frame(viewport, &theme, false, true),
        "To do\n1. c\n2. d\nEnd\n",
    );
    assert_eq!(
        terminal.retained().row(&c).expect("still visible c").id,
        retained_id
    );
    Ok(())
}
