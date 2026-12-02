//! Components for Dialog views written with `display: :tui`.
//!
//! This is deliberately not a second template language. The notation still
//! decides repetition and interpolation; this module gives familiar semantic
//! elements (`ol`, `li`, `p`, headings, tables, inputs) a terminal layout.
//! Notation's `Places` supplies the association between markup and mount rows.

use dialog_corpus::Value;
use dialog_notation::Syntax;
use dialog_notation::view::places::{Places, Repeat};
use dialog_notation::view::{Attribute, Element as MarkupElement, Node, Piece, text};
use thiserror::Error;

use crate::editor::Field;
use crate::input::Control;
use crate::layout::{Element, Emphasis, Kind, Length, Style};
use crate::mount::{Holes, Step};
use crate::policy::TUI;
use crate::{Retained, View};

/// A plan whose templates were not checked under the terminal display alone.
#[derive(Debug, Error)]
#[error(
    "a terminal draws a view read under the `tui` policy alone, and this one was read under {0:?}"
)]
pub struct DisplayError(std::collections::BTreeSet<String>);

/// The checked templates and repeat placements for a terminal view.
pub struct HiccupView {
    places: Places,
}

impl HiccupView {
    /// Construct a terminal view from `Places::of` for the plan being watched.
    /// Apply edits from a mount initialized with the same places' chains.
    pub fn new(places: Places) -> Result<Self, DisplayError> {
        if places.displays().len() != 1 || !places.displays().contains(TUI) {
            return Err(DisplayError(places.displays().clone()));
        }
        Ok(Self { places })
    }

    fn repeat(&self, path: &[Step]) -> Option<&Repeat> {
        let chain = self.places.chains().get(path.last()?.chain)?;
        self.places.get(&chain.id, path.len() - 1)
    }

    fn row(
        &self,
        repeat: &Repeat,
        row: crate::Row<'_>,
        rows: &Retained,
        controls: &mut Option<&mut Vec<Control>>,
    ) -> Element {
        self.instance(&repeat.markup, &mut Vec::new(), repeat, row, rows, controls)
    }

    fn instance(
        &self,
        markup: &MarkupElement,
        place: &mut Vec<usize>,
        repeat: &Repeat,
        row: crate::Row<'_>,
        rows: &Retained,
        controls: &mut Option<&mut Vec<Control>>,
    ) -> Element {
        // Reserve in source order so control indices describe Tab order.
        let field = controls.as_ref().and_then(|_| field(markup, row.holes));
        let multiline = field.as_ref().map(|field| field.multiline);
        let marker = controls.as_deref_mut().and_then(|controls| {
            let index = controls.len();
            controls.push(Control::of(&markup.events, row, place, field)?);
            Some(index)
        });
        let mut children = Vec::new();
        for (index, child) in markup.children.iter().enumerate() {
            let nested = repeat
                .nested
                .iter()
                .filter_map(|(chain, level)| self.places.get(chain, *level))
                .find(|nested| nested.at == *place && nested.slot == index);
            if let Some(nested) = nested {
                children.extend(
                    rows.children(row.path)
                        .filter(|child| {
                            self.repeat(child.path)
                                .is_some_and(|repeat| repeat.place == nested.place)
                        })
                        .map(|child| self.row(nested, child, rows, controls)),
                );
            } else if let Node::Element(element) = child {
                place.push(index);
                children.push(self.instance(element, place, repeat, row, rows, controls));
                place.pop();
            } else {
                children.push(lower(child, row.holes));
            }
        }
        let mut element = lower_element(markup, children, row.holes);
        if let Some(multiline) = multiline {
            element.kind = Kind::Text(String::new());
            element.children.clear();
            element.style.border = true;
            element.style.width = Length::Fill(1);
            element.style.min_width = Some(3);
            let rows = if multiline {
                attribute(markup, "rows", row.holes)
                    .and_then(|rows| rows.parse::<u16>().ok())
                    .unwrap_or(3)
                    .max(1)
            } else {
                1
            };
            element.style.height = Length::Px(rows.saturating_add(2));
        }
        element.interaction = marker;
        element
    }
    pub(crate) fn scene_with_controls(
        &self,
        rows: &Retained,
        controls: &mut Option<&mut Vec<Control>>,
    ) -> Element {
        let roots = rows
            .children(&[])
            .filter_map(|row| {
                let repeat = self.repeat(row.path)?;
                repeat
                    .within
                    .is_none()
                    .then(|| self.row(repeat, row, rows, controls))
            })
            .collect();
        Element::column(roots).width(Length::Fill(1))
    }
}

impl View for HiccupView {
    fn scene(&self, rows: &Retained) -> Element {
        self.scene_with_controls(rows, &mut None)
    }
}

/// Lower a static markup subtree with its variable holes filled.
///
/// A missing or absent hole renders as empty text. Repeated markup is not a
/// hole: the caller inserts the lowered child rows at the place named by the
/// notation's plan.
pub fn lower(node: &Node, holes: &Holes) -> Element {
    match node {
        Node::Element(element) => lower_element(
            element,
            element
                .children
                .iter()
                .map(|child| lower(child, holes))
                .collect(),
            holes,
        ),
        Node::Text(text) => Element::text(text),
        Node::Value(value) => Element::text(value.to_string()),
        Node::Variable(name) => Element::text(hole_text(holes, name)),
    }
}

fn lower_element(element: &MarkupElement, children: Vec<Element>, holes: &Holes) -> Element {
    let text = || children.iter().map(element_text).collect::<String>();
    let tag = element.tag.as_str();
    let mut terminal = match tag {
        "p" | "paragraph" | "blockquote" | "figcaption" | "address" => {
            Element::paragraph(text()).width(Length::Fill(1))
        }
        "pre" | "code" | "samp" | "kbd" => Element::text(text()),
        "ol" | "numbered-list" => Element::column(numbered(children)).width(Length::Fill(1)),
        "ul" | "menu" | "list" => Element::column(bulleted(children)).width(Length::Fill(1)),
        "box" => Element::column(children).style(Style {
            width: Length::Fill(1),
            border: true,
            clip: true,
            ..Style::default()
        }),
        "li" | "line" | "row" | "tr" | "fieldset" | "hgroup" | "h1" | "h2" | "h3" | "h4" | "h5"
        | "h6" => Element::row(children).width(Length::Fill(1)),
        "table" | "thead" | "tbody" | "tfoot" | "dl" | "figure" => {
            Element::column(children).width(Length::Fill(1))
        }
        "input" => input(element, holes),
        "textarea" => Element::paragraph(attribute(element, "value", holes).unwrap_or_else(text)),
        "button" | "summary" => Element::row(children).style(Style {
            pad: crate::layout::Edges::xy(1, 0),
            emphasis: Emphasis {
                reverse: true,
                ..Emphasis::default()
            },
            ..Style::default()
        }),
        "hr" => Element::text("─").width(Length::Fill(1)),
        "br" => Element::text(""),
        "span" | "a" | "label" | "time" | "data" | "output" | "td" | "th" | "dt" | "dd"
        | "small" | "abbr" | "cite" | "q" | "dfn" | "mark" | "sub" | "sup" | "b" | "i" | "u"
        | "s" | "em" | "strong" => Element::row(children),
        _ => Element::column(children).width(Length::Fill(1)),
    };

    if matches!(
        tag,
        "h1" | "h2" | "h3" | "h4" | "h5" | "h6" | "strong" | "b" | "th"
    ) {
        terminal.style.emphasis.bold = true;
    }
    if matches!(tag, "em" | "i" | "small") {
        terminal.style.emphasis.dim = true;
    }
    if matches!(tag, "u" | "a") {
        terminal.style.emphasis.underline = true;
    }
    for (name, value) in &element.attributes {
        if let Some(value) = attribute_text(value, holes) {
            terminal.attrs.insert(name.clone(), value);
        }
    }
    terminal
}

fn numbered(children: Vec<Element>) -> Vec<Element> {
    children
        .into_iter()
        .enumerate()
        .map(|(index, child)| Element::row(vec![Element::text(format!("{}. ", index + 1)), child]))
        .collect()
}

fn bulleted(children: Vec<Element>) -> Vec<Element> {
    children
        .into_iter()
        .map(|child| Element::row(vec![Element::text("• "), child]))
        .collect()
}

fn field(element: &MarkupElement, holes: &Holes) -> Option<Field> {
    let multiline = match element.tag.as_str() {
        "textarea" => true,
        "input" => false,
        _ => return None,
    };
    let kind = attribute(element, "type", holes).unwrap_or_else(|| "text".into());
    if (!multiline && !matches!(kind.as_str(), "text" | "search" | "email" | "url" | "tel" | "password"))
        || ["disabled", "readonly"].iter().any(|flag| {
            element.attributes.iter().any(|(name, value)| name == flag && match value {
                Attribute::Variable(name) => matches!(holes.get(name), Some(Some(value)) if !matches!(value, Value::Boolean(false))),
                Attribute::Value(Syntax::Constant(Value::Boolean(false))) => false,
                _ => true,
            })
        })
    {
        return None;
    }
    let value = attribute(element, "value", holes).unwrap_or_else(|| {
        if multiline {
            element
                .children
                .iter()
                .map(|child| element_text(&lower(child, holes)))
                .collect()
        } else {
            String::new()
        }
    });
    Some(Field {
        value,
        placeholder: attribute(element, "placeholder", holes).unwrap_or_default(),
        multiline,
        secret: kind == "password",
    })
}

fn input(element: &MarkupElement, holes: &Holes) -> Element {
    let kind = attribute(element, "type", holes).unwrap_or_else(|| "text".into());
    if kind == "hidden" {
        return Element::column(Vec::new());
    }
    if matches!(kind.as_str(), "checkbox" | "radio") {
        let checked = element.attributes.iter().any(|(name, value)| {
            name == "checked" && match value {
                Attribute::Variable(name) => matches!(holes.get(name), Some(Some(value)) if !matches!(value, Value::Boolean(false))),
                _ => true,
            }
        });
        return Element::text(if checked { "[x]" } else { "[ ]" });
    }
    let value = attribute(element, "value", holes)
        .or_else(|| attribute(element, "placeholder", holes))
        .unwrap_or_default();
    let value = if kind == "password" {
        "•".repeat(value.chars().count())
    } else {
        value
    };
    Element::row(vec![Element::text(value)]).style(Style {
        min_width: Some(3),
        border: true,
        ..Style::default()
    })
}

fn element_text(element: &Element) -> String {
    match &element.kind {
        Kind::Text(text) | Kind::Paragraph(text) => text.clone(),
        _ => element.children.iter().map(element_text).collect(),
    }
}

fn hole_text(holes: &Holes, name: &str) -> String {
    holes
        .get(name)
        .and_then(Option::as_ref)
        .map(text)
        .unwrap_or_default()
}

fn attribute(element: &MarkupElement, name: &str, holes: &Holes) -> Option<String> {
    element
        .attributes
        .iter()
        .find(|(candidate, _)| candidate == name)
        .and_then(|(_, value)| attribute_text(value, holes))
}

fn attribute_text(attribute: &Attribute, holes: &Holes) -> Option<String> {
    match attribute {
        Attribute::Text(text) => Some(text.clone()),
        Attribute::Value(value) => Some(value.to_string()),
        Attribute::Variable(name) => holes.get(name)?.as_ref().map(text),
        Attribute::Parts(parts) => Some(
            parts
                .iter()
                .map(|part| match part {
                    Piece::Text(text) => text.clone(),
                    Piece::Value(value) => value.to_string(),
                    Piece::Variable(name) => hole_text(holes, name),
                })
                .collect(),
        ),
        Attribute::Present => Some(String::new()),
    }
}
