//! A template: Hiccup read into a tree, and what it may make.

use dialog_corpus::Value;

use crate::Error;
use crate::syntax::Syntax;
use crate::view::policy::{Policies, Policy};

/// A part of a template.
#[derive(Clone, Debug, PartialEq)]
pub enum Node {
    /// `[:li {…} …]`.
    Element(Element),
    /// Text, as written.
    Text(String),
    /// A value other than text: a number.
    Value(Syntax),
    /// What a condition bound this variable to, or the markup of a query
    /// collected.
    Variable(String),
}

/// An element: its tag, its attributes, the events it binds and what it
/// holds.
#[derive(Clone, Debug, PartialEq)]
pub struct Element {
    /// The tag: `li` for `:li`.
    pub tag: String,
    /// The attributes, in the order written, events apart.
    pub attributes: Vec<(String, Attribute)>,
    /// The events the element binds, written `:on<type>` and lowered to
    /// `on/<type>` (`phase::view`), in the order written.
    pub events: Vec<Event>,
    /// What it holds, in order.
    pub children: Vec<Node>,
}

/// An attribute's value.
#[derive(Clone, Debug, PartialEq)]
pub enum Attribute {
    /// Text, as written.
    Text(String),
    /// A value other than text: a number.
    Value(Syntax),
    /// What a condition bound this variable to.
    Variable(String),
    /// Its parts joined, in order, as text children are:
    /// `:href ["/notebook/" ?n]`.
    Parts(Vec<Piece>),
    /// Present, with no value: `:draft true`.
    Present,
}

/// A part of a value written as a list.
#[derive(Clone, Debug, PartialEq)]
pub enum Piece {
    /// Text, as written.
    Text(String),
    /// A value other than text: a number.
    Value(Syntax),
    /// What a condition bound this variable to.
    Variable(String),
}

/// An event an element binds: its DOM type, the command it posts, and
/// what each field of the command is given. Built by the notation
/// alone, so a field added later is no break.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct Event {
    /// The event's type: `change` for `:on/change`.
    pub kind: String,
    /// The command it posts, by its name; none where it only prevents
    /// the event's default action or stops it going further,
    /// `{:prevent-default true}`.
    pub command: Option<String>,
    /// Each field of the command and what fills it.
    pub fields: Vec<(String, Input)>,
    /// Whether the page stops the event's default action:
    /// `:prevent-default true` beside the send.
    pub prevent_default: bool,
    /// Whether the page stops the event going further:
    /// `:stop-propagation true` beside the send.
    pub stop_propagation: bool,
}

/// What fills a field of the command an event posts.
#[derive(Clone, Debug, PartialEq)]
pub enum Input {
    /// What a condition bound this variable to.
    Variable(String),
    /// A value written in the binding.
    Value(Syntax),
    /// A path into the live event, `.currentTarget.checked`: its steps.
    Path(Vec<String>),
}

fn label(node: &Syntax) -> Option<&str> {
    node.as_label()
}

fn refused(why: String) -> Error {
    Error::Refused(why)
}

/// The node a template of `display` is, `[:li {:class ?s} ?title]`,
/// read under that display's policy in `policies`: its shape is the
/// notation's, and which names it holds is the display's renderer's to
/// accept ([`policy`](super::policy)).
pub fn template(tree: &Syntax, display: &str, policies: &Policies) -> Result<Node, Error> {
    let policy = policies.of(display)?;
    read(tree, Some(policy))
}

/// The node a template is, its shape alone: for a view whose display is
/// not known until it is asked, read again under that display's policy
/// where it is laid out.
pub(crate) fn shape(tree: &Syntax) -> Result<Node, Error> {
    read(tree, None)
}

fn read(tree: &Syntax, policy: Option<&dyn Policy>) -> Result<Node, Error> {
    match node(tree, policy)? {
        element @ Node::Element(_) => Ok(element),
        other => Err(refused(format!(
            "{tree} as a template: a view's markup is an element, `[:li …]`, not {other:?}"
        ))),
    }
}

/// Every variable a template holds, events included, each once, in the
/// order written.
#[cfg_attr(not(feature = "markup"), allow(dead_code))]
pub fn variables(node: &Node) -> Vec<String> {
    fn add(name: &str, into: &mut Vec<String>) {
        if !into.iter().any(|known| known == name) {
            into.push(name.to_string());
        }
    }
    fn walk(node: &Node, into: &mut Vec<String>) {
        match node {
            Node::Variable(name) => add(name, into),
            Node::Element(element) => {
                for (_, attribute) in &element.attributes {
                    match attribute {
                        Attribute::Variable(name) => add(name, into),
                        Attribute::Parts(pieces) => {
                            for piece in pieces {
                                if let Piece::Variable(name) = piece {
                                    add(name, into);
                                }
                            }
                        }
                        _ => {}
                    }
                }
                for event in &element.events {
                    for (_, input) in &event.fields {
                        if let Input::Variable(name) = input {
                            add(name, into);
                        }
                    }
                }
                for child in &element.children {
                    walk(child, into);
                }
            }
            Node::Text(_) | Node::Value(_) => {}
        }
    }
    let mut names = Vec::new();
    walk(node, &mut names);
    names
}

/// Every event a template binds, in the order written.
pub fn events(node: &Node) -> Vec<&Event> {
    fn walk<'a>(node: &'a Node, into: &mut Vec<&'a Event>) {
        if let Node::Element(element) = node {
            into.extend(&element.events);
            element.children.iter().for_each(|child| walk(child, into));
        }
    }
    let mut found = Vec::new();
    walk(node, &mut found);
    found
}

/// A part of a template, read under `policy` where there is one.
fn node(tree: &Syntax, policy: Option<&dyn Policy>) -> Result<Node, Error> {
    Ok(match tree {
        Syntax::Tuple(items) => {
            let Some((head, rest)) = items.split_first() else {
                return Err(refused(
                    "`[]` in a template: an element is `[:tag …]`".into(),
                ));
            };
            let tag = label(head)
                .ok_or_else(|| {
                    refused(format!(
                        "{tree} in a template: an element starts with its tag, `[:li …]`"
                    ))
                })?
                .to_string();
            if let Some(policy) = policy {
                policy.element(&tag, tree)?;
            }
            // A map right after the tag is the element's attributes, as in
            // Hiccup.
            let (map, children) = match rest.split_first() {
                Some((Syntax::Map(entries), children)) => (entries.as_slice(), children),
                _ => (&[][..], rest),
            };
            // A map that names a view is how a view was nested by
            // reference, `[:ul {:view :row :of ?t}]`.
            if map
                .iter()
                .any(|(key, _)| matches!(key, Syntax::Reference(name) if name == "view"))
            {
                return Err(refused(format!(
                    "{tree}: a view nested by reference is a query collected, `(todo/row _ is: \
                     (distinct ?rows))`, its variable put where it stands"
                )));
            }
            // `...` among an element's children before what is no spread
            // of rows, `[:ul ... ?rows]`: a spread of rows is read before
            // the template is, so one left here spreads nothing a page
            // can place.
            let rest = |child: &Syntax| matches!(child, Syntax::Reference(name) if name == crate::pattern::REST);
            if let Some(at) = children.iter().position(rest) {
                let next = children.get(at + 1).map(ToString::to_string);
                let spread = next.map_or_else(|| "...".into(), |next| format!("... {next}"));
                return Err(crate::view::shape::ShapeError::Malformed(spread).into());
            }
            let mut element = Element {
                tag,
                attributes: Vec::new(),
                events: Vec::new(),
                children: children
                    .iter()
                    .map(|child| node(child, policy))
                    .collect::<Result<_, _>>()?,
            };
            for (key, value) in map {
                let Syntax::Reference(name) = key else {
                    return Err(refused(format!(
                        "{key} as an attribute of [:{} …]: an attribute's name is a label",
                        element.tag
                    )));
                };
                match name.strip_prefix("on/") {
                    Some(kind) => element.events.push(event(kind, value)?),
                    None => {
                        settable(&element.tag, name)?;
                        let attribute = attribute(name, value)?;
                        if let Some(policy) = policy {
                            policy.attribute(&element.tag, name, &attribute)?;
                        }
                        element.attributes.push((name.clone(), attribute));
                    }
                }
            }
            Node::Element(element)
        }
        Syntax::Map(_) => {
            return Err(refused(format!(
                "{tree} in a template: a view nested by reference is a query collected, \
                 `(todo/row _ is: (distinct ?rows))`, its variable put where it stands"
            )));
        }
        Syntax::Application(..) if tree.applies() == Some("view") => {
            return Err(refused(format!(
                "{tree} in a template: a view is a query whose answer is markup, and one in a \
                 template is that query collected, `(todo/chip ?t is: (distinct ?chips))`, its \
                 variable put where it stands"
            )));
        }
        Syntax::Application(..)
            if matches!(
                tree.applies(),
                Some("count" | "count-distinct" | "sum" | "avg" | "min" | "max")
            ) =>
        {
            return Err(Error::Unsupported(format!(
                "{tree} in a template: a view's markup shows the values its rows hold, and an \
                 aggregate of them is no level of the engine's nested fold; count it in a query \
                 of its own and select that beside the view"
            )));
        }
        Syntax::Variable(name) => Node::Variable(name.clone()),
        Syntax::Constant(Value::String(text)) => Node::Text(text.clone()),
        Syntax::Constant(Value::Boolean(_)) => {
            return Err(Error::Unsupported(format!(
                "{tree} in a template: the design has no boolean term"
            )));
        }
        Syntax::Constant(_) => Node::Value(tree.clone()),
        other => {
            return Err(refused(format!(
                "{other} in a template: a template holds elements, text and variables"
            )));
        }
    })
}

/// An attribute's value.
///
/// A list is its parts joined, as text children are, `:href ["/n/" ?n]`,
/// and `true` is the attribute present with no value, `:draft true`:
/// both the managing agent's readings. `false` is refused: an attribute
/// that is not there is left out.
pub fn attribute(name: &str, value: &Syntax) -> Result<Attribute, Error> {
    Ok(match value {
        Syntax::Constant(Value::String(text)) => Attribute::Text(text.clone()),
        Syntax::Variable(variable) => Attribute::Variable(variable.clone()),
        Syntax::Constant(Value::Boolean(true)) => Attribute::Present,
        Syntax::Constant(Value::Boolean(false)) => {
            return Err(refused(format!(
                ":{name} false: an attribute that is not there is left out, not written `false`"
            )));
        }
        Syntax::Tuple(items) => Attribute::Parts(pieces(name, items)?),
        Syntax::Constant(_) => Attribute::Value(value.clone()),
        other => {
            return Err(refused(format!(
                ":{name} {other}: an attribute's value is text, a value, a variable, a list of \
                 those or `true`"
            )));
        }
    })
}

/// The parts of a value written as a list: text, values and variables.
fn pieces(name: &str, items: &[Syntax]) -> Result<Vec<Piece>, Error> {
    items
        .iter()
        .map(|item| match item {
            Syntax::Constant(Value::String(text)) => Ok(Piece::Text(text.clone())),
            Syntax::Variable(variable) => Ok(Piece::Variable(variable.clone())),
            Syntax::Constant(Value::Boolean(_)) => Err(refused(format!(
                ":{name}: {item} is no part of a value; its parts are text, values and variables"
            ))),
            Syntax::Constant(_) => Ok(Piece::Value(item.clone())),
            other => Err(refused(format!(
                ":{name}: {other} is no part of a value; its parts are text, values and variables"
            ))),
        })
        .collect()
}

/// Refuse an attribute name a page cannot set: a letter or `_`, then
/// letters, digits, `-`, `_` and `.`, with at most one `/` between two
/// such parts, its namespace, `:xlink/href`.
fn settable(tag: &str, name: &str) -> Result<(), Error> {
    let part = |part: &str| {
        part.chars()
            .next()
            .is_some_and(|first| first.is_ascii_alphabetic() || first == '_')
            && part
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
    };
    let parts: Vec<&str> = name.split('/').collect();
    match parts.len() <= 2 && parts.iter().all(|each| part(each)) {
        true => Ok(()),
        false => Err(refused(format!(
            "[:{tag} {{:{name} …}}]: `:{name}` is no attribute name: a letter or `_`, then \
             letters, digits, `-`, `_` and `.`, and at most one `/` between two such parts, \
             its namespace, `:xlink/href`"
        ))),
    }
}

/// The reads a page gives of an event, as paths an author writes. What
/// a path reads is posted back as a command's field and may be written
/// and synced, so a path reads the event and nothing past it: `.view` is
/// the page's window and `.target.ownerDocument` its document, from
/// which a shared view's author could post what each viewer's page
/// holds.
const READS: &str = "`.target.value`, `.currentTarget.value`, `.target.checked`, \
                     `.currentTarget.checked`, `.key`, `.timeStamp`, `.submitter.value`, \
                     `.currentTarget.elements.<name>.value`, or `.detail` and a path under it";

/// What to write in place of the path a field `label` reads, `steps`
/// its steps, where it is none of [`READS`]; none where it is one. A
/// `dataset` read gets its own answer: the value the view wrote there,
/// or the element's event's detail.
pub(crate) fn unreadable(label: &str, steps: &[String]) -> Option<String> {
    let steps: Vec<&str> = steps.iter().map(String::as_str).collect();
    match steps.as_slice() {
        ["target" | "currentTarget", "value" | "checked"]
        | ["key"]
        | ["timeStamp"]
        | ["submitter", "value"]
        | ["currentTarget", "elements", _, "value"]
        | ["detail", ..] => None,
        ["currentTarget" | "target", "dataset", name] if !name.is_empty() => Some(format!(
            "it reads `data-{name}` back off the element: where the view wrote it, say the \
             row's variable it wrote there, `{label}: ?{name}`; where the element sets it, have \
             it carry the value in its event's detail, `{label}: .detail.{name}`"
        )),
        _ => Some(format!(
            "it reads past what a page gives of an event: a field reads {READS}"
        )),
    }
}

/// Refuse a path that is none of [`READS`], `steps` its steps.
fn readable(kind: &str, label: &str, path: &str, steps: &[String]) -> Result<(), Error> {
    match unreadable(label, steps) {
        None => Ok(()),
        Some(instead) => Err(Error::EventRead(
            format!(":on{kind} {label}: `{path}`"),
            instead,
        )),
    }
}

/// `:on/<kind> (command field: term …)`, or the command beside what the
/// page does with the event, `:on/<kind> {:assert (command field: term
/// …) :prevent-default true :stop-propagation true}`, each flag false
/// where it is not said. Options with no `:assert` post nothing, and say
/// at least one flag `true`: `{:prevent-default true}` on `dragover` lets
/// a drop land without a command each time the pointer moves.
fn event(kind: &str, value: &Syntax) -> Result<Event, Error> {
    // A kind is free-form, as a custom DOM event's is, but says one.
    if kind.is_empty() {
        return Err(refused(format!(
            ":on {value}: an event names its kind, `:onclick`"
        )));
    }
    if crate::syntax::named(kind) == crate::syntax::Named::Reserved {
        return Err(Error::Reserved(format!("on/{kind}")));
    }
    if let Syntax::Map(entries) = value {
        let mut send = None;
        let (mut prevent_default, mut stop_propagation) = (false, false);
        for (key, entry) in entries {
            let flag = match entry {
                Syntax::Constant(Value::Boolean(flag)) => Some(*flag),
                _ => None,
            };
            match (key, flag) {
                (Syntax::Reference(name), _) if name == "assert" => send = Some(entry),
                (Syntax::Reference(name), Some(flag)) if name == "prevent-default" => {
                    prevent_default = flag
                }
                (Syntax::Reference(name), Some(flag)) if name == "stop-propagation" => {
                    stop_propagation = flag
                }
                _ => {
                    return Err(refused(format!(
                        ":on{kind} {value}: beside the command an event posts, `:assert`, \
                         it says `:prevent-default` and `:stop-propagation`, each `true` or \
                         `false`"
                    )));
                }
            }
        }
        let Some(send) = send else {
            if !(prevent_default || stop_propagation) {
                return Err(Error::Inert(format!(":on{kind} {value}")));
            }
            return Ok(Event {
                kind: kind.to_string(),
                command: None,
                fields: Vec::new(),
                prevent_default,
                stop_propagation,
            });
        };
        return Ok(Event {
            prevent_default,
            stop_propagation,
            ..event(kind, send)?
        });
    }
    let (Some(command), Some(operand)) = (value.applies(), value.operand()) else {
        return Err(refused(format!(
            ":on{kind} {value}: an event binds the command it posts, `(todo/toggle todo: ?t)`"
        )));
    };
    if !operand.items.is_empty() {
        return Err(refused(format!(
            ":on{kind} {value}: the command an event posts takes its fields by parameter name"
        )));
    }
    let fields = operand
        .terms
        .iter()
        .map(|(label, term)| {
            let input = match term {
                Syntax::Variable(name) => Input::Variable(name.clone()),
                // A path has a step between each two `.`, and reads only
                // what a page gives of an event (`readable`).
                Syntax::Reference(path) if path.starts_with('.') => {
                    let steps: Vec<String> = path[1..].split('.').map(str::to_string).collect();
                    if path != "." && steps.iter().any(String::is_empty) {
                        return Err(refused(format!(
                            ":on{kind}: {label}: `{path}` has an empty step: a path into the \
                             event is its steps, each after a `.`, `.target.value`"
                        )));
                    }
                    readable(kind, label, path, &steps)?;
                    Input::Path(steps)
                }
                Syntax::Constant(_) => Input::Value(term.clone()),
                other => {
                    return Err(refused(format!(
                        ":on{kind}: {label}: {other} is no variable, value or path into the event"
                    )));
                }
            };
            Ok((label.clone(), input))
        })
        .collect::<Result<_, Error>>()?;
    Ok(Event {
        kind: kind.to_string(),
        command: Some(command.to_string()),
        fields,
        prevent_default: false,
        stop_propagation: false,
    })
}

#[cfg(test)]
mod safety {
    use super::*;

    /// A template read under a policy that accepts every name: what the
    /// notation itself refuses, its shape.
    fn read(text: &str) -> Result<Node, Error> {
        template(
            &crate::parse(text)?.remove(0),
            crate::view::policy::UI,
            &crate::view::policy::for_unit_tests::policies(),
        )
    }

    /// A template of a display no renderer gave a policy for is refused
    /// as unchecked, whatever its display: none is read unchecked.
    #[test]
    fn it_refuses_a_template_of_a_display_with_no_policy() {
        for display in ["ui", "tui", "gui"] {
            let refused = template(
                &crate::parse("[:script ?x]").expect("a template").remove(0),
                display,
                &Policies::new(),
            );
            assert!(
                matches!(&refused, Err(Error::Unchecked(said)) if said == display),
                "{display}: {refused:?}"
            );
        }
    }

    /// An attribute's name is one a page can set: a letter or `_`, then
    /// letters, digits, `-`, `_` and `.`, and at most one `/` between two
    /// such parts, its namespace. One that is not is refused, naming it.
    /// (One with a `:` is an entity to the reader, and no label at all.)
    #[test]
    fn it_refuses_an_attribute_name_a_page_cannot_set() {
        for name in ["a//b", "a/", "a/b/c", "-a", "a@b"] {
            let text = format!("[:span {{:{name} \"x\"}}]");
            let refused = read(&text);
            assert!(
                matches!(&refused, Err(Error::Refused(said)) if said.contains(&format!(":{name}"))
                    && said.contains("no attribute name")),
                "{text}: {refused:?}"
            );
        }
        for name in [
            "title",
            "data-x",
            "aria-label",
            "xlink/href",
            "x.y",
            "xyz.t/name",
            "_a",
        ] {
            let text = format!("[:span {{:{name} \"x\"}}]");
            assert!(read(&text).is_ok(), "{text}: {:?}", read(&text));
        }
    }

    /// A path into the event has a step between each two `.`: one with an
    /// empty step inside it or before another is refused, naming the path
    /// as written. A bare `.`, the event itself, is outside the closed
    /// set of reads and refused there
    /// (`it_refuses_an_event_path_that_reaches_past_the_event`).
    #[test]
    fn it_refuses_an_event_path_with_an_empty_step() {
        for path in ["..x", ".a..b", ".a."] {
            let text = format!("[:button {{:on/click (todo/go todo: {path})}}]");
            let refused = read(&text);
            assert!(
                matches!(&refused, Err(Error::Refused(said)) if said.contains(&format!("`{path}`"))
                    && said.contains("empty step")),
                "{text}: {refused:?}"
            );
        }
        assert!(read("[:button {:on/click (todo/go todo: .target.value)}]").is_ok());
    }

    /// A path reads what the page posts back as a command's field, so it
    /// reads the event and nothing past it: `.view` is the page's window,
    /// and `.target.ownerDocument` its document, from which a shared
    /// view's author could post what each viewer's page holds. Only the
    /// reads a page gives are taken; the rest are refused when the view
    /// is defined, saying what to write instead. A bare `.`, the event
    /// itself, is none of them.
    #[test]
    fn it_refuses_an_event_path_that_reaches_past_the_event() {
        for path in [
            ".view.localStorage.token",
            ".target.ownerDocument.cookie",
            ".currentTarget.parentElement.innerHTML",
            ".",
        ] {
            let text = format!("[:button {{:on/click (todo/go todo: {path})}}]");
            let refused = read(&text);
            assert!(
                matches!(&refused, Err(Error::EventRead(read, instead))
                    if read.contains(&format!("`{path}`")) && instead.contains(".target.value")),
                "{text}: {refused:?}"
            );
        }
        let refused = read(
            "[:button {:data-subject ?n :on/click (todo/go todo: .currentTarget.dataset.subject)}]",
        );
        assert!(
            matches!(&refused, Err(Error::EventRead(read, instead))
                if read.contains("`.currentTarget.dataset.subject`")
                    && instead.contains("data-subject")
                    && instead.contains("the row's variable")),
            "{refused:?}"
        );
        for path in [
            ".target.value",
            ".currentTarget.value",
            ".target.checked",
            ".currentTarget.checked",
            ".key",
            ".timeStamp",
            ".submitter.value",
            ".currentTarget.elements.title.value",
            ".detail",
            ".detail.notebook",
            ".detail.cell.at",
        ] {
            let text = format!("[:button {{:on/click (todo/go todo: {path})}}]");
            assert!(read(&text).is_ok(), "{text}: {:?}", read(&text));
        }
    }

    /// A word with a `:` is read as an entity, so an event kind that
    /// holds one cannot be written (gaps row 52): it is refused saying so
    /// in the author's terms, not in the URI parser's.
    #[test]
    fn it_refuses_an_event_kind_with_a_colon_in_the_authors_terms() {
        let refused = read("[:button {:on/htmx:after-swap (todo/go todo: ?t)}]");
        assert!(
            matches!(&refused, Err(Error::Refused(said))
                if said.contains("`on/htmx:after-swap` holds a `:`")
                    && !said.contains("URI")
                    && !said.contains("relative URL")),
            "{refused:?}"
        );
    }

    /// An event's kind is free-form, as a custom DOM event's is, but
    /// says something: an empty one, `:on/`, and one under the notation's
    /// namespace are refused.
    #[test]
    fn it_refuses_an_empty_or_reserved_event_kind() {
        for kind in ["", "dialog.n", "dialog.n.x"] {
            let text = format!("[:button {{:on/{kind} (todo/go todo: ?t)}}]");
            assert!(
                matches!(read(&text), Err(Error::Refused(_) | Error::Reserved(_))),
                "{text}: {:?}",
                read(&text)
            );
        }
        for kind in ["click", "my-Event.thing", "x_y"] {
            let text = format!("[:button {{:on/{kind} (todo/go todo: ?t)}}]");
            assert!(read(&text).is_ok(), "{text}: {:?}", read(&text));
        }
    }
}
