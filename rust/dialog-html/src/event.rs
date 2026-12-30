//! An event a page binds, and the command the keeper builds when it
//! fires (`design/views/event-bindings.md`).
//!
//! The page is given, for each event it binds, a [`Binding`]: an id the
//! mount issued, and what to read off the event, from a closed set
//! ([`Read`]). It is not given the command, its fields, or a row's
//! values. When the event fires, the page sends back a [`Fired`]: the id
//! and what it read. The mount builds the [`Command`] from the binding
//! as it stands, with the row's values as they are now
//! ([`HtmlMount::fired`](crate::HtmlMount::fired)).

use std::collections::BTreeMap;
use std::str::FromStr;

use dialog_corpus::{Entity, Value};
use dialog_notation::view::mount::Holes;
use dialog_notation::view::{Event, Input};
use dialog_notation::{Parameters, Syntax};

/// A property of an element an event reads: its `value` or whether it
/// is `checked`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "wire", derive(serde::Serialize, serde::Deserialize))]
pub enum Property {
    /// `value`.
    Value,
    /// `checked`.
    Checked,
}

/// What a page reads off an event: one of a closed set, so nothing past
/// the event is read. The notation refuses any other path where the
/// view is defined.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "wire", derive(serde::Serialize, serde::Deserialize))]
pub enum Read {
    /// A property of the event's target, `.target.value`.
    Target(Property),
    /// A property of the element the event is bound on,
    /// `.currentTarget.checked`.
    Current(Property),
    /// The key pressed, `.key`.
    Key,
    /// When the event happened, `.timeStamp`.
    Time,
    /// The value of the button that submitted a form, `.submitter.value`.
    Submitter,
    /// The value of the form's control of that name,
    /// `.currentTarget.elements.<name>.value`.
    Control(String),
    /// A path into a custom element's `event.detail`, `.detail.key`.
    Detail(Vec<String>),
}

impl Read {
    /// The read a path names, its steps after the leading `.`; none for a
    /// path outside the set.
    pub fn of(steps: &[String]) -> Option<Self> {
        let property = |name: &str| match name {
            "value" => Some(Property::Value),
            "checked" => Some(Property::Checked),
            _ => None,
        };
        let steps: Vec<&str> = steps.iter().map(String::as_str).collect();
        match steps.as_slice() {
            ["target", name] => property(name).map(Read::Target),
            ["currentTarget", name] => property(name).map(Read::Current),
            ["key"] => Some(Read::Key),
            ["timeStamp"] => Some(Read::Time),
            ["submitter", "value"] => Some(Read::Submitter),
            ["currentTarget", "elements", name, "value"] => Some(Read::Control(name.to_string())),
            ["detail", rest @ ..] => Some(Read::Detail(
                rest.iter().map(|step| step.to_string()).collect(),
            )),
            _ => None,
        }
    }
}

/// An event an element binds, as the page is given it.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "wire", derive(serde::Serialize, serde::Deserialize))]
pub struct Binding {
    /// The event's type, `click`.
    pub kind: String,
    /// The id the mount issued for this element's event. It stays the
    /// same while the element is drawn, across a `Set`, and ends with
    /// the element.
    pub binding: u32,
    /// What to read off the event, in order.
    pub reads: Vec<Read>,
    /// Whether the page sends the event back, as a [`Fired`]. One that
    /// posts nothing, `{:prevent-default true}` on `dragover`, is not
    /// sent: the page only does what the flags below say.
    pub posts: bool,
    /// What the event posts, as a digest: the command, and each of its
    /// fields with the row's value, the written one or the read it takes.
    /// The same from every host of the view, for a page that outlives its
    /// host to know whether what someone typed still goes where it did. It
    /// holds no value, though a short one could be guessed from it. None
    /// where the event posts nothing.
    #[cfg_attr(
        feature = "wire",
        serde(default, skip_serializing_if = "Option::is_none")
    )]
    pub command: Option<String>,
    /// Whether the page stops the event's default action.
    pub prevent_default: bool,
    /// Whether the page stops the event going further.
    pub stop_propagation: bool,
}

/// `parts` as 32 characters: no two lists of parts share them.
pub(crate) fn digest<'a>(parts: impl IntoIterator<Item = &'a [u8]>) -> String {
    let mut hasher = blake3::Hasher::new();
    for part in parts {
        hasher.update(&(part.len() as u64).to_le_bytes());
        hasher.update(part);
    }
    hasher.finalize().to_hex()[..32].to_string()
}

/// What `event` posts from a row holding `holes`, as [`Binding::command`]
/// says it.
pub(crate) fn posts(event: &Event, holes: &Holes) -> Option<String> {
    let name = event.command.as_ref()?;
    let mut parts = vec![name.clone().into_bytes()];
    for (label, input) in &event.fields {
        let (kind, held) = match input {
            Input::Variable(field) => match holes.get(field).cloned().flatten() {
                Some(value) => ("value", value.identity_key().to_vec()),
                None => ("none", Vec::new()),
            },
            Input::Value(Syntax::Constant(value)) => ("value", value.identity_key().to_vec()),
            Input::Value(other) => ("written", other.to_string().into_bytes()),
            Input::Path(steps) => ("read", steps.join(".").into_bytes()),
        };
        parts.extend([label.clone().into_bytes(), kind.into(), held]);
    }
    Some(digest(parts.iter().map(Vec::as_slice)))
}

/// One thing a page read off an event.
#[derive(Clone, Debug, PartialEq)]
#[cfg_attr(feature = "wire", derive(serde::Serialize, serde::Deserialize))]
pub enum Datum {
    /// Nothing there: `undefined` or `null`.
    Absent,
    /// A boolean.
    Boolean(bool),
    /// A number.
    Number(f64),
    /// A string.
    Text(String),
    /// Something that is none of those, an object.
    Unreadable,
}

/// What a page sends back when a bound event fires: the binding's id and
/// what it read, in the order of the binding's reads.
#[derive(Clone, Debug, PartialEq)]
#[cfg_attr(feature = "wire", derive(serde::Serialize, serde::Deserialize))]
pub struct Fired {
    /// The binding's id.
    pub binding: u32,
    /// What was read, one for each of the binding's reads.
    pub data: Vec<Datum>,
    /// What the binding said it posts, [`Binding::command`]: what a host
    /// that starts over knows the event by, since the binding's id was of
    /// the stream before ([`HtmlMount::posting`](crate::HtmlMount::posting)).
    /// None from a page before it said this.
    #[cfg_attr(
        feature = "wire",
        serde(default, skip_serializing_if = "Option::is_none")
    )]
    pub command: Option<String>,
}

/// A field of a command built from a binding.
#[derive(Clone, Debug, PartialEq)]
pub enum Field {
    /// A row's value, or a value written in the binding, as it is.
    Value(Value),
    /// What the page read off the event, still to be typed by the field's
    /// declared type.
    Read(Datum),
}

/// The command a fired event posts: its name, and each field that has a
/// value. A field whose row value is absent is left out.
#[derive(Clone, Debug, PartialEq)]
pub struct Command {
    /// The command's name, `todo/toggle`.
    pub name: String,
    /// Each field given, in the order the binding writes them.
    pub fields: Vec<(String, Field)>,
}

impl Command {
    /// The send this command is, as the notation writes one: `(:todo/rename!
    /// {:item item:1 :title "Oat milk"})`. A host sends it through its
    /// analyzer, which checks it against the command's claim, as it
    /// checks a send a person types.
    ///
    /// Each value is written as a constant. What the page read is written
    /// as what it is: text a string, a number a number (a whole one an
    /// integer), a boolean a boolean. A read of nothing, `undefined` or
    /// `null`, leaves its field out, so the analyzer refuses a send that
    /// misses a field its command declares; one of something else, an
    /// object, is refused here, as [`SendError::Unreadable`].
    pub fn send(&self) -> Result<Syntax, SendError> {
        let name = Entity::from_str(&format!("{}:", self.name))
            .map_err(|_| SendError::Unnamed(self.name.clone()))?;
        let mut terms = BTreeMap::new();
        for (label, field) in &self.fields {
            let value = match field {
                Field::Value(value) => value.clone(),
                Field::Read(Datum::Text(text)) => Value::String(text.clone()),
                Field::Read(Datum::Boolean(flag)) => Value::Boolean(*flag),
                Field::Read(Datum::Number(number)) => {
                    number_value(*number).ok_or_else(|| SendError::Unreadable {
                        command: self.name.clone(),
                        field: label.clone(),
                    })?
                }
                Field::Read(Datum::Absent) => continue,
                Field::Read(Datum::Unreadable) => {
                    return Err(SendError::Unreadable {
                        command: self.name.clone(),
                        field: label.clone(),
                    });
                }
            };
            terms.insert(label.clone(), Syntax::Constant(value));
        }
        Ok(Syntax::Application(
            Box::new(Syntax::Constant(Value::Entity(name))),
            Parameters {
                items: Vec::new(),
                terms,
            },
        ))
    }

    /// [`send`](Self::send) as the text a person would type:
    /// `(:todo/rename! {:item item:1 :title "Oat milk"})`, for a log or a
    /// person to read. A host sends [`send`](Self::send), the tree,
    /// never this text read again. The text reads back as the send and
    /// nothing else, or is refused as [`SendError::Unwritable`]: a value
    /// written bare that holds what ends a word or starts a comment, an
    /// entity `urn:x(1)` or `x:a;`, has no text that is this send, and
    /// neither has a send holding a list or a set, whose text reads back
    /// as a list or a set written out, not as the value sent. A host
    /// posts the tree, [`send`](Self::send), which holds either whole.
    pub fn text(&self) -> Result<String, SendError> {
        let send = self.send()?;
        let Syntax::Application(_, operand) = &send else {
            return Err(SendError::Unnamed(self.name.clone()));
        };
        let fields: Vec<String> = operand
            .terms
            .iter()
            .map(|(label, value)| format!(":{label} {value}"))
            .collect();
        let text = format!("(:{} {{{}}})", self.name, fields.join(" "));
        match dialog_notation::parse(&text) {
            Ok(read) if read == [send] => Ok(text),
            _ => Err(SendError::Unwritable {
                command: self.name.clone(),
            }),
        }
    }
}

/// A number a page read, as a value: a whole one an integer, any other
/// a float; none for one that is not finite.
fn number_value(number: f64) -> Option<Value> {
    if !number.is_finite() {
        return None;
    }
    if number.fract() == 0.0 && number.abs() < 2f64.powi(53) {
        return Some(match number < 0.0 {
            true => Value::SignedInt(number as i128),
            false => Value::UnsignedInt(number as u128),
        });
    }
    Some(Value::Float(number))
}

/// Why a command is no send.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum SendError {
    /// The page read a field as something that is no text, number or
    /// boolean: an object, or a number that is not finite.
    #[error("the page read `{field}` of {command} as no text, number or boolean")]
    Unreadable {
        /// The command.
        command: String,
        /// The field.
        field: String,
    },
    /// The command's name is no name a send is written with.
    #[error("`{0}` is no name of a command")]
    Unnamed(String),
    /// The send has no text that reads back as it: a value in it holds
    /// what ends a word or starts a comment where it is written bare.
    /// The send itself, the tree, is whole.
    #[error("{command}: a value of the send has no text that reads back as it")]
    Unwritable {
        /// The command.
        command: String,
    },
}

/// Why a fired event builds no command. Nothing is built or applied on
/// any of them.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Refused {
    /// The binding was issued and has ended: its element is gone. A
    /// click that raced a frame; an embedder may drop it quietly.
    #[error("the event's element is gone (binding {0})")]
    Stale(u32),
    /// The binding was never issued: a bug, or a message no mount sent.
    #[error("no binding {0} was issued")]
    Unknown(u32),
    /// The binding posts nothing, `{:prevent-default true}`, so no page
    /// sends it: a message no mount asked for.
    #[error("binding {0} posts nothing")]
    Silent(u32),
    /// The page read a different number of things than the binding asks.
    #[error("binding {binding} reads {reads} things, and {sent} were sent")]
    Shape {
        /// The binding.
        binding: u32,
        /// How many it reads.
        reads: usize,
        /// How many were sent.
        sent: usize,
    },
}
