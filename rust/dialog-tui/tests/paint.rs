use dialog_tui::layout::{Element, Length, Rect, Style, layout, text_width};
use dialog_tui::paint;
use dialog_tui::theme::{Capability, Theme};

#[test]
fn wide_glyphs_occupy_the_cells_layout_reserved() {
    let tree =
        Element::row(vec![Element::text("日本語"), Element::text("!")]).width(Length::Fill(1));
    let viewport = Rect::new(0, 0, 8, 1);
    let frame = paint::frame(
        &layout(&tree, viewport),
        viewport,
        &Theme::new(Capability::None),
        false,
        true,
    );
    assert_eq!(frame, "日本語!\n");
    assert_eq!(text_width(frame.trim_end()), 7);
}

#[test]
fn a_clipping_container_keeps_descendants_inside_its_box() {
    let child = Element::text("too wide for the box");
    let tree = Element::el(child).style(Style {
        width: Length::Px(8),
        height: Length::Px(3),
        border: true,
        clip: true,
        ..Style::default()
    });
    let viewport = Rect::new(0, 0, 12, 3);
    let frame = paint::frame(
        &layout(&tree, viewport),
        viewport,
        &Theme::new(Capability::None),
        false,
        true,
    );
    assert_eq!(frame, "┌──────┐\n│too wi│\n└──────┘\n");
}

#[test]
fn semantic_colours_degrade_to_emphasis_only() {
    let tree = Element::text("selected").style(Style {
        fg: Some("accent".into()),
        emphasis: dialog_tui::layout::Emphasis {
            bold: true,
            ..Default::default()
        },
        ..Style::default()
    });
    let viewport = Rect::new(0, 0, 8, 1);
    let laid = layout(&tree, viewport);
    let colour = paint::frame(
        &laid,
        viewport,
        &Theme::new(Capability::TrueColor),
        false,
        false,
    );
    let mono = paint::frame(&laid, viewport, &Theme::new(Capability::None), false, false);
    assert!(colour.contains("38;2;"));
    assert!(!mono.contains("38;2;"));
    assert!(colour.contains("\u{1b}[0;1") && mono.contains("\u{1b}[0;1"));
}

#[test]
fn drawing_into_a_clipped_host_area_preserves_text_coordinates() {
    let viewport = Rect::new(0, 0, 10, 1);
    let laid = layout(&Element::text("a日bc"), viewport);
    let area = ratatui::layout::Rect::new(2, 0, 4, 1);
    let mut buffer = ratatui::buffer::Buffer::empty(area);
    paint::draw_in(&mut buffer, &laid, viewport, &Theme::new(Capability::None));
    let symbols: Vec<_> = buffer.content().iter().map(|cell| cell.symbol()).collect();
    assert_eq!(symbols, [" ", "b", "c", " "]);
}
