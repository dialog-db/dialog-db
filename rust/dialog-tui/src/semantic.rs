//! The terminal reading of Dialog's shared semantic Hiccup.
//!
//! This is deliberately not a second template language. The notation still
//! decides repetition and interpolation; this module gives familiar semantic
//! elements (`ol`, `li`, `p`, headings, tables, inputs) a terminal layout.
//! A host supplies the association between repeat positions and mount chains.

use std::collections::BTreeMap;

use dialog_corpus::Value;
use dialog_notation::view::{Attribute, Element as MarkupElement, Node, Piece};

use crate::layout::{Element, Emphasis, Kind, Length, Style};
use crate::mount::{Holes, Step};
use crate::{Retained, View};

/// A checked template and the chains that populate its repeated places.
pub struct HiccupView {
    template: Node,
    repeats: BTreeMap<Vec<usize>, usize>,
}

impl HiccupView {
    /// Construct a terminal view. Each repeat maps a template child-index
    /// path to an index in `Mount::chains()`. An empty path repeats the root.
    /// The caller supplies this association from the plan that opens the
    /// mount. Unmapped nodes are rendered once per enclosing row.
    pub fn new(template: Node, repeats: BTreeMap<Vec<usize>, usize>) -> Self {
        Self { template, repeats }
    }

    fn at(
        &self,
        node: &Node,
        place: &mut Vec<usize>,
        parent: &[Step],
        holes: &Holes,
        rows: &Retained,
    ) -> Vec<Element> {
        if let Some(&chain) = self.repeats.get(place) {
            rows.children(parent)
                .filter(|row| row.path.last().is_some_and(|step| step.chain == chain))
                .map(|row| {
                    let mut scope = holes.clone();
                    scope.extend(row.holes.clone());
                    self.instance(node, place, row.path, &scope, rows)
                })
                .collect()
        } else {
            vec![self.instance(node, place, parent, holes, rows)]
        }
    }

    fn instance(
        &self,
        node: &Node,
        place: &mut Vec<usize>,
        parent: &[Step],
        holes: &Holes,
        rows: &Retained,
    ) -> Element {
        let Node::Element(markup) = node else {
            return lower(node, holes);
        };
        let mut children = Vec::new();
        for (index, child) in markup.children.iter().enumerate() {
            place.push(index);
            children.extend(self.at(child, place, parent, holes, rows));
            place.pop();
        }
        lower_element(markup, children, holes)
    }
}

impl View for HiccupView {
    fn scene(&self, rows: &Retained) -> Element {
        let roots = self.at(&self.template, &mut Vec::new(), &[], &Holes::new(), rows);
        Element::column(roots).width(Length::Fill(1))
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
        "p" | "blockquote" | "figcaption" | "address" => {
            Element::paragraph(text()).width(Length::Fill(1))
        }
        "pre" | "code" | "samp" | "kbd" => Element::text(text()),
        "ol" => Element::column(numbered(children)).width(Length::Fill(1)),
        "ul" | "menu" => Element::column(bulleted(children)).width(Length::Fill(1)),
        "li" | "tr" | "fieldset" | "hgroup" | "h1" | "h2" | "h3" | "h4" | "h5" | "h6" => {
            Element::row(children).width(Length::Fill(1))
        }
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
        .map(value_text)
        .unwrap_or_default()
}

fn value_text(value: &Value) -> String {
    match value {
        Value::String(value) => value.clone(),
        Value::Entity(value) => value.to_string(),
        Value::Boolean(value) => value.to_string(),
        Value::UnsignedInt(value) => value.to_string(),
        Value::SignedInt(value) => value.to_string(),
        Value::Float(value) => value.to_string(),
        Value::Symbol(value) => value.to_string(),
        Value::Bytes(_) | Value::Record(_) | Value::Composite(_) => format!("{value:?}"),
    }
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
        Attribute::Variable(name) => holes.get(name)?.as_ref().map(value_text),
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
