use dialog_corpus::Value;
use dialog_notation::view::template;
use dialog_notation::{Node, parse};
use dialog_tui::layout::{Rect, layout};
use dialog_tui::mount::Holes;
use dialog_tui::paint;
use dialog_tui::semantic;
use dialog_tui::theme::{Capability, Theme};

fn node(source: &str) -> Result<Node, Box<dyn std::error::Error>> {
    let parsed = parse(source)?;
    let syntax = parsed
        .first()
        .ok_or_else(|| format!("{source:?} parsed to no syntax"))?;
    Ok(template(syntax, "tui", &dialog_tui::policies())?)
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
fn unknown_components_and_attributes_leave_the_children_visible() {
    assert_eq!(
        frame(
            r#"[:custom {:unknown "anything"} [:line "visible"]]"#,
            &Holes::new(),
            20,
            1
        ),
        "visible\n"
    );
}

#[test]
fn control_characters_in_hole_values_never_reach_the_terminal() {
    let holes = Holes::from([(
        "text".into(),
        Some(Value::String("\x1b[2J\x07x\u{009b}y".into())),
    )]);
    assert_eq!(frame("[:line ?text]", &holes, 20, 1), "[2Jxy\n");
}
