//! Focus, cell hit-testing, and bound terminal events.

use std::collections::BTreeMap;

use dialog_corpus::{Cardinality, Changes, Entity, Relation, Update, Value};
use dialog_notation::view::{
    Command, Datum, Event, Field as CommandField, Input as BindingInput, typed,
};
use dialog_notation::{Error, Parameters, Syntax};
use ratatui::buffer::Buffer;
use ratatui::layout::Rect as CellRect;
use ratatui::style::{Modifier, Style};
use thiserror::Error;

use crate::editor::{Action, Draft, Field};
use crate::layout::{Kind, Laid, Rect};
use crate::paint::{draw_in, inset, term_rect};
use crate::theme::Theme;
use crate::{NodeId, Row};

/// A user action reported by a native terminal or another host.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Input {
    /// Tab, or Shift-Tab when backwards.
    Traverse {
        /// Move towards the previous control.
        backwards: bool,
    },
    /// A named key with its printable text, if any.
    Key {
        /// A key name such as `enter`, `up`, or `a`.
        code: String,
        /// The character produced by the key, if printable.
        text: Option<char>,
    },
    /// Text pasted as one action.
    Paste(String),
    /// A primary-button click at an absolute cell.
    Click {
        /// The column.
        x: u16,
        /// The row.
        y: u16,
    },
    /// A vertical mouse wheel step at an absolute cell.
    Wheel {
        /// The column.
        x: u16,
        /// The row.
        y: u16,
        /// A negative number moves up and a positive number moves down.
        lines: i16,
    },
}

/// A bound event and its typed command arguments.
#[derive(Clone, Debug, PartialEq)]
pub struct ViewEvent {
    /// The terminal event kind, such as `activate`.
    pub kind: String,
    /// The binding's named command.
    pub binding: String,
    /// The mounted row that supplied the event.
    pub row: NodeId,
    /// The element's template path within the row.
    pub element: Vec<usize>,
    /// The binding's projected values, keyed by field.
    pub fields: BTreeMap<String, Value>,
}

/// An event could not be encoded as facts.
#[derive(Debug, Error)]
#[error("invalid terminal event relation {0}")]
pub struct EventError(String);

impl ViewEvent {
    /// Build the notation assertion for the bound command. Check and
    /// apply this with the active notation declarations so the command
    /// is validated again before it is dispatched.
    pub fn assertion(&self) -> Syntax {
        let command = Syntax::Application(
            Box::new(Syntax::Reference(self.binding.clone())),
            Parameters {
                items: Vec::new(),
                terms: self
                    .fields
                    .iter()
                    .map(|(label, value)| (label.clone(), Syntax::Constant(value.clone())))
                    .collect(),
            },
        );
        Syntax::Application(
            Box::new(Syntax::Reference("assert".into())),
            Parameters {
                items: vec![command],
                terms: BTreeMap::new(),
            },
        )
    }

    /// Encode a single event under its fresh `event` entity and the host's
    /// `surface` entity. Send these changes through the outside end of
    /// `view:` with `Channel::send_changes`, then dispatch the stack.
    pub fn changes(&self, surface: Entity, event: Entity) -> Result<Changes, EventError> {
        let view = "view:".parse().map_err(|_| EventError("view:".into()))?;
        let mut changes = Changes::new();
        let mut add = |name: &str, value: Value| {
            let relation: Relation = name.parse().map_err(|_| EventError(name.into()))?;
            changes.associate(relation, event.clone(), value, Cardinality::One);
            Ok(())
        };
        add("view.terminal/surface", Value::Entity(surface))?;
        add("view.terminal/kind", Value::String(self.kind.clone()))?;
        add("view.terminal/binding", Value::String(self.binding.clone()))?;
        add(
            "view.terminal/row",
            Value::UnsignedInt(self.row.get().into()),
        )?;
        add(
            "view.terminal/element",
            Value::String(element_path(&self.element)),
        )?;
        for (name, value) in &self.fields {
            add(&format!("view.terminal.arg/{name}"), value.clone())?;
        }
        Ok(changes.into_layer(view))
    }
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct ControlId {
    row: NodeId,
    element: Vec<usize>,
}

pub(crate) struct Control {
    id: ControlId,
    bindings: Vec<Binding>,
    pub(crate) field: Option<Field>,
}

struct Binding {
    kind: String,
    name: String,
    fields: Vec<(String, Option<Argument>)>,
}

enum Argument {
    Value(Value),
    Event {
        path: Vec<String>,
        value_type: Option<String>,
    },
}

impl Control {
    pub(crate) fn of(
        events: &[Event],
        row: Row<'_>,
        place: &[usize],
        field: Option<Field>,
    ) -> Option<Self> {
        let bindings: Vec<Binding> = events
            .iter()
            .filter(|event| {
                matches!(
                    event.kind.as_str(),
                    "activate" | "key" | "scroll" | "submit"
                )
            })
            .map(|event| Binding {
                kind: event.kind.clone(),
                name: event.command.clone(),
                fields: event
                    .fields
                    .iter()
                    .map(|(name, input)| {
                        let value = match input {
                            BindingInput::Variable(field) => row
                                .holes
                                .get(field)
                                .and_then(Clone::clone)
                                .map(Argument::Value),
                            BindingInput::Value(Syntax::Constant(value)) => {
                                Some(Argument::Value(value.clone()))
                            }
                            BindingInput::Value(_) => None,
                            BindingInput::Path(path) => Some(Argument::Event {
                                path: path.clone(),
                                value_type: event
                                    .typed
                                    .iter()
                                    .find(|(label, _)| label == name)
                                    .map(|(_, word)| word.clone()),
                            }),
                        };
                        (name.clone(), value)
                    })
                    .collect(),
            })
            .collect();
        (field.is_some() || !bindings.is_empty()).then(|| Self {
            id: ControlId {
                row: row.id,
                element: place.to_vec(),
            },
            bindings,
            field,
        })
    }

    fn handles(&self, kind: &str) -> bool {
        self.bindings.iter().any(|binding| binding.kind == kind)
    }

    fn focusable(&self) -> bool {
        self.field.is_some() || self.handles("activate") || self.handles("key")
    }

    fn emit(
        &self,
        kind: &str,
        input: &Input,
        scroll: Option<i16>,
        value: Option<&str>,
    ) -> Vec<Result<ViewEvent, Error>> {
        self.bindings
            .iter()
            .filter(|binding| binding.kind == kind)
            .map(|binding| {
                let fields = binding
                    .fields
                    .iter()
                    .filter_map(|(name, argument)| {
                        let field = match argument.as_ref()? {
                            Argument::Value(value) => CommandField::Value(value.clone()),
                            Argument::Event { path, value_type } => CommandField::Read {
                                read: event_value(path, input, scroll, &self.id, value),
                                typed: value_type.clone(),
                            },
                        };
                        Some((name.clone(), field))
                    })
                    .collect();
                let fields = typed(Command {
                    name: binding.name.clone(),
                    fields,
                })?;
                Ok(ViewEvent {
                    kind: kind.into(),
                    binding: binding.name.clone(),
                    row: self.id.row,
                    element: self.id.element.clone(),
                    fields: fields.into_iter().collect(),
                })
            })
            .collect()
    }
}

fn element_path(path: &[usize]) -> String {
    path.iter()
        .map(usize::to_string)
        .collect::<Vec<_>>()
        .join(".")
}

fn event_value(
    path: &[String],
    input: &Input,
    scroll: Option<i16>,
    target: &ControlId,
    value: Option<&str>,
) -> Datum {
    let steps: Vec<&str> = path.iter().map(String::as_str).collect();
    match (steps.as_slice(), input) {
        (["detail", "row"], _) => Datum::Text(target.row.get().to_string()),
        (["detail", "element"], _) => Datum::Text(element_path(&target.element)),
        (["target" | "currentTarget", "value"], _) => {
            value.map_or(Datum::Absent, |text| Datum::Text(text.into()))
        }
        (["key"], Input::Key { code, .. }) => Datum::Text(code.clone()),
        (
            ["detail", "text"],
            Input::Key {
                text: Some(text), ..
            },
        ) => Datum::Text(text.to_string()),
        (["detail", "x"], Input::Click { x, .. } | Input::Wheel { x, .. }) => {
            Datum::Number(f64::from(*x))
        }
        (["detail", "y"], Input::Click { y, .. } | Input::Wheel { y, .. }) => {
            Datum::Number(f64::from(*y))
        }
        (["detail", "lines"], _) => {
            scroll.map_or(Datum::Absent, |lines| Datum::Number(f64::from(lines)))
        }
        (["detail", "direction"], _) => scroll.map_or(Datum::Absent, |lines| {
            Datum::Text(if lines < 0 { "up" } else { "down" }.into())
        }),
        _ => Datum::Absent,
    }
}

struct Hit {
    cells: CellRect,
    content: CellRect,
    control: usize,
    parent: Option<usize>,
}

/// The interactive regions and drawing of one displayed frame. Rebuild it
/// after applying edits or resizing before routing input for the next frame.
pub struct InputFrame {
    laid: Laid,
    viewport: Rect,
    controls: Vec<Control>,
    hits: Vec<Hit>,
}

impl InputFrame {
    pub(crate) fn new(laid: Laid, viewport: Rect, controls: Vec<Control>) -> Self {
        let mut hits = Vec::new();
        collect(&laid, term_rect(viewport), None, &mut hits);
        Self {
            laid,
            viewport,
            controls,
            hits,
        }
    }

    fn control(&self, hit: usize) -> &Control {
        &self.controls[self.hits[hit].control]
    }

    fn at(&self, x: u16, y: u16, kind: Option<&str>) -> Option<usize> {
        (0..self.hits.len()).rev().find(|&i| {
            self.hits[i].cells.contains((x, y).into())
                && kind.is_none_or(|kind| self.control(i).handles(kind))
        })
    }

    fn including_parents(&self, from: usize, kind: &str) -> Option<usize> {
        let mut at = Some(from);
        while let Some(i) = at {
            if self.control(i).handles(kind) {
                return Some(i);
            }
            at = self.hits[i].parent;
        }
        None
    }
}

fn collect(node: &Laid, clip: CellRect, parent: Option<usize>, hits: &mut Vec<Hit>) {
    if clip.is_empty() {
        return;
    }
    let rect = term_rect(node.rect);
    let cells = rect.intersection(clip);
    let mut parent = parent;
    if let Some(control) = node.interaction
        && !cells.is_empty()
    {
        let index = hits.len();
        hits.push(Hit {
            cells,
            content: inset(rect, &node.style),
            control,
            parent,
        });
        parent = Some(index);
    }
    let clip = if node.style.clip {
        inset(rect, &node.style).intersection(clip)
    } else {
        clip
    };
    if !matches!(node.kind, Kind::Text(_) | Kind::Paragraph(_)) {
        for child in &node.children {
            collect(child, clip, parent, hits);
        }
    }
}

/// Focus state for one mounted terminal view. Focus uses retained row
/// identity and survives a move of that row.
#[derive(Default)]
pub struct InputState {
    focused: Option<ControlId>,
    drafts: BTreeMap<ControlId, Draft>,
}

impl InputState {
    fn focused(&self, frame: &InputFrame) -> Option<usize> {
        (0..frame.hits.len()).find(|&i| Some(&frame.control(i).id) == self.focused.as_ref())
    }

    /// Draw the frame and show which visible control has focus.
    pub fn draw(&self, frame: &InputFrame, buffer: &mut Buffer, theme: &Theme) {
        draw_in(buffer, &frame.laid, frame.viewport, theme);
        let focused = self.focused(frame);
        for (i, hit) in frame.hits.iter().enumerate() {
            let control = frame.control(i);
            let has_focus = focused == Some(i);
            let clip = hit.cells.intersection(*buffer.area());
            if has_focus {
                let style = if control.field.is_some() {
                    Modifier::BOLD
                } else {
                    Modifier::REVERSED | Modifier::UNDERLINED
                };
                buffer.set_style(clip, Style::default().add_modifier(style));
            }
            if let Some(field) = &control.field {
                if let Some(draft) = self
                    .drafts
                    .get(&control.id)
                    .filter(|draft| draft.is_current(field))
                {
                    draft.draw(field, hit.content, clip, buffer, has_focus);
                } else {
                    Draft::new(field).draw(field, hit.content, clip, buffer, has_focus);
                }
            }
        }
    }

    /// Reconcile local drafts with a new frame. A changed source value
    /// replaces its draft. A moved row keeps its draft and selection.
    pub fn refresh(&mut self, frame: &InputFrame) {
        let fields: BTreeMap<_, _> = frame
            .controls
            .iter()
            .filter_map(|control| Some((&control.id, control.field.as_ref()?)))
            .collect();
        self.drafts
            .retain(|id, draft| fields.get(id).is_some_and(|field| draft.is_current(field)));
        if self.focused(frame).is_none() {
            self.focused = None;
        }
    }

    /// Route input in document order for Tab, by cell for mouse events,
    /// or from the focused control for keys. Unbound actions produce no
    /// events. Use [`Self::handle_checked`] to receive conversion refusals.
    pub fn handle(&mut self, frame: &InputFrame, input: Input) -> Vec<ViewEvent> {
        self.handle_checked(frame, input)
            .into_iter()
            .filter_map(Result::ok)
            .collect()
    }

    /// Route an action and report each binding's typed event or refusal.
    /// An unavailable event property or row hole leaves its field absent.
    pub fn handle_checked(
        &mut self,
        frame: &InputFrame,
        input: Input,
    ) -> Vec<Result<ViewEvent, Error>> {
        self.refresh(frame);
        let focused = self.focused(frame);
        if let Some(control) = focused.map(|hit| frame.control(hit))
            && let Some(field) = &control.field
        {
            let draft = self
                .drafts
                .entry(control.id.clone())
                .or_insert_with(|| Draft::new(field));
            match draft.handle(field, &input) {
                Action::Handled => return Vec::new(),
                Action::Submit => return control.emit("submit", &input, None, Some(draft.value())),
                Action::Pass => {}
            }
        }
        let chosen = match &input {
            Input::Traverse { backwards } => {
                let mut order: Vec<usize> = (0..frame.hits.len())
                    .filter(|&i| frame.control(i).focusable())
                    .collect();
                if *backwards {
                    order.reverse();
                }
                let next = focused
                    .and_then(|current| order.iter().position(|&i| i == current))
                    .and_then(|index| order.get(index + 1))
                    .or_else(|| order.first());
                self.focused = next.map(|&i| frame.control(i).id.clone());
                None
            }
            Input::Click { x, y } => {
                self.focused = frame.at(*x, *y, None).map(|i| frame.control(i).id.clone());
                if let Some(hit) = frame.at(*x, *y, None) {
                    let control = frame.control(hit);
                    if let Some(field) = &control.field {
                        let draft = self
                            .drafts
                            .entry(control.id.clone())
                            .or_insert_with(|| Draft::new(field));
                        draft.click(field, frame.hits[hit].content, *x, *y, focused == Some(hit));
                        return Vec::new();
                    }
                }
                frame
                    .at(*x, *y, Some("activate"))
                    .map(|i| (i, "activate", None))
            }
            Input::Wheel { x, y, lines } if *lines != 0 => frame
                .at(*x, *y, Some("scroll"))
                .map(|i| (i, "scroll", Some(*lines))),
            Input::Wheel { .. } | Input::Paste(_) => None,
            Input::Key { code, .. } => {
                let height = i16::try_from(frame.viewport.height.saturating_sub(1).max(1))
                    .unwrap_or(i16::MAX);
                let scroll = match code.as_str() {
                    "up" => Some(-1),
                    "down" => Some(1),
                    "page-up" => Some(-height),
                    "page-down" => Some(height),
                    _ => None,
                };
                let semantic = if matches!(code.as_str(), "enter" | "space") {
                    focused
                        .and_then(|i| frame.including_parents(i, "activate"))
                        .map(|i| (i, "activate", None))
                } else if let Some(lines) = scroll {
                    let hit = match focused {
                        Some(i) => frame.including_parents(i, "scroll"),
                        None => {
                            let mut scrolls = (0..frame.hits.len())
                                .filter(|&i| frame.control(i).handles("scroll"));
                            scrolls.next().filter(|_| scrolls.next().is_none())
                        }
                    };
                    hit.map(|i| (i, "scroll", Some(lines)))
                } else {
                    None
                };
                semantic.or_else(|| {
                    focused
                        .and_then(|i| frame.including_parents(i, "key"))
                        .map(|i| (i, "key", None))
                })
            }
        };
        chosen.map_or_else(Vec::new, |(i, kind, lines)| {
            frame.control(i).emit(kind, &input, lines, None)
        })
    }
}
