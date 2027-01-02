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

/// The namespace an element is made in: a page makes `[:circle …]` an
/// SVG element only in the SVG namespace.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum Namespace {
    /// HTML's, the namespace of a page's own elements.
    #[default]
    Html,
    /// SVG's, `http://www.w3.org/2000/svg`.
    Svg,
}

impl Namespace {
    /// The namespace's URI, as a page names it.
    pub fn uri(&self) -> &'static str {
        match self {
            Namespace::Html => HTML_NAMESPACE,
            Namespace::Svg => SVG_NAMESPACE,
        }
    }

    /// The namespace `uri` names, where it is one a page makes elements
    /// in; `None` for any other.
    pub fn of(uri: &str) -> Option<Namespace> {
        match uri {
            HTML_NAMESPACE => Some(Namespace::Html),
            SVG_NAMESPACE => Some(Namespace::Svg),
            _ => None,
        }
    }
}

/// HTML's namespace URI.
pub const HTML_NAMESPACE: &str = "http://www.w3.org/1999/xhtml";
/// SVG's namespace URI.
pub const SVG_NAMESPACE: &str = "http://www.w3.org/2000/svg";

/// An element: its tag, its namespace, its attributes, the events it
/// binds and what it holds.
#[derive(Clone, Debug, PartialEq)]
pub struct Element {
    /// The tag: `li` for `:li`.
    pub tag: String,
    /// The namespace it is made in. `[:svg …]` and everything under it is
    /// SVG's; an element may name its namespace with `:xmlns`, as the root of
    /// a row drawn inside an `[:svg …]` of another view does; anything else
    /// is in its parent's, and a root with no `:xmlns` in HTML's. `:xmlns`
    /// is read as this, never set as an attribute.
    pub namespace: Namespace,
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
    /// A value other than text: a number, a keyword, `false`.
    Value(Syntax),
    /// What a condition bound this variable to.
    Variable(String),
    /// Its parts joined, in order, as text children are:
    /// `:href ["/notebook/" ?n]`.
    Parts(Vec<Piece>),
    /// Present, `:draft true`.
    Present,
    /// `(option ["by " ?who])`: the attribute where each of these variables
    /// has a value, and none where one has not.
    Option(Vec<String>, Box<Attribute>),
    /// `:style {:--col-w ?width :color "teal"}`: each property and its value,
    /// by the property's name. A value is text, a value, a variable or parts,
    /// or one of these that may be missing, and leaves its property out where
    /// it is.
    Style(Vec<(String, Attribute)>),
}

impl Attribute {
    /// The attribute as it is drawn where nothing it needs is missing:
    /// itself, but for what `(option …)` holds.
    pub fn shown(&self) -> &Attribute {
        match self {
            Attribute::Option(_, shown) => shown.shown(),
            other => other,
        }
    }

    /// The variables the attribute shows, in the order written.
    pub(crate) fn variables(&self) -> Vec<&str> {
        match self.shown() {
            Attribute::Variable(name) => vec![name],
            Attribute::Parts(pieces) => pieces
                .iter()
                .filter_map(|piece| match piece {
                    Piece::Variable(name) => Some(name.as_str()),
                    _ => None,
                })
                .collect(),
            Attribute::Style(properties) => properties
                .iter()
                .flat_map(|(_, value)| value.variables())
                .collect(),
            _ => Vec::new(),
        }
    }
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
    /// The variables the handler needs, `(option (:todo/note! {:note ?n}))`:
    /// the element binds it only where each has a value.
    pub needs: Vec<String>,
    /// The variables the send needs, where it is optional beside what the
    /// page does with the event, `{:assert (option SEND) :prevent-default
    /// true}`: it is posted only where each has a value.
    pub sends: Vec<String>,
    /// The variables that have a value wherever the handler is drawn: what
    /// it needs, and what an element it stands in does,
    /// `(option [:b {:onclick …} ?n])`.
    pub(crate) sure: Vec<String>,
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

/// The variables that stand plainly in `tree`, what a mark `(option …)`
/// around it leaves it out for: one marked further in is left out by itself,
/// and the rows of a spread are each their own.
pub(crate) fn needs(tree: &Syntax) -> Vec<String> {
    fn walk(tree: &Syntax, into: &mut Vec<String>) {
        match tree {
            Syntax::Variable(name) if !into.contains(name) => into.push(name.clone()),
            _ if crate::phase::option(tree).is_some()
                || crate::phase::is_data(tree)
                || crate::view::shape::spread::is_rows(tree)
                || crate::view::shape::spread::is_lifted(tree) => {}
            Syntax::Application(_, operand) => operand
                .items
                .iter()
                .chain(operand.terms.values())
                .for_each(|part| walk(part, into)),
            Syntax::Map(entries) => entries.iter().for_each(|(_, value)| walk(value, into)),
            Syntax::Tuple(items) => items.iter().for_each(|item| walk(item, into)),
            _ => {}
        }
    }
    let mut found = Vec::new();
    walk(tree, &mut found);
    found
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
    match node(tree, policy, None, &[])? {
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
                    for name in attribute.variables() {
                        add(name, into);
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

/// Whether `key`, of an element's map, names its namespace.
fn names_namespace(key: &Syntax) -> bool {
    matches!(key, Syntax::Reference(name) if name == "xmlns")
}

/// The namespace of the element `[:tag {map} …]`, written `tree`, inside
/// an element of `within`, or the template's root where that is `None`:
/// SVG's for `svg`, the one `:xmlns` names where its map writes it, and
/// `within`'s otherwise, HTML's at the root. An `:xmlns` that is no constant
/// text, or that names a namespace a page makes no element in, is refused,
/// and so is an element that would stand where a page draws none of its
/// namespace: HTML's in a drawing, and one of SVG in HTML that is no
/// `[:svg …]`. What `foreignObject` holds is SVG's too, as everything under
/// `svg` is: a display that draws SVG refuses `foreignObject`
/// (`dialog-html`'s floor), so no HTML is held in SVG.
fn namespaced(
    tag: &str,
    map: &[(Syntax, Syntax)],
    within: Option<Namespace>,
    tree: &Syntax,
) -> Result<Namespace, Error> {
    let declared = map
        .iter()
        .find(|(key, _)| names_namespace(key))
        .map(|(_, value)| match value {
            Syntax::Constant(Value::String(uri)) => Namespace::of(uri).ok_or_else(|| {
                refused(format!(
                    "{tree}: `:xmlns {value}` names a namespace a page makes no element in; \
                     a template's elements are HTML's, `{HTML_NAMESPACE}`, or SVG's, \
                     `{SVG_NAMESPACE}`"
                ))
            }),
            _ => Err(refused(format!(
                "{tree}: `:xmlns` names its namespace by its URI, written as text, \
                 `:xmlns \"{SVG_NAMESPACE}\"`, not {value}"
            ))),
        })
        .transpose()?;
    let made = match (declared, tag) {
        (Some(namespace), _) => namespace,
        (None, "svg") => Namespace::Svg,
        (None, _) => within.unwrap_or_default(),
    };
    match (within, made) {
        (Some(Namespace::Svg), Namespace::Html) => Err(refused(format!(
            "{tree}: `:xmlns \"{HTML_NAMESPACE}\"` in a drawing: everything in `[:svg …]` is \
             SVG's, and a page shows no element of HTML there"
        ))),
        (Some(Namespace::Html), Namespace::Svg) if tag != "svg" => Err(refused(format!(
            "{tree}: [:{tag} …] of SVG outside a drawing: a page draws it inside `[:svg …]` alone"
        ))),
        _ => Ok(made),
    }
}

/// A part of a template, read under `policy` where there is one, inside
/// an element of the namespace `within`, or as the template's root where
/// that is `None`. The variables `sure` have a value wherever it is drawn.
fn node(
    tree: &Syntax,
    policy: Option<&dyn Policy>,
    within: Option<Namespace>,
    sure: &[String],
) -> Result<Node, Error> {
    Ok(match tree {
        // What may be missing: the page draws no text for a variable with no
        // value, and an element is drawn where the shape has a row of it.
        _ if within.is_some()
            && let Some(shown) = crate::phase::option(tree) =>
        {
            let sure = [sure, &needs(shown)].concat();
            node(shown, policy, within, &sure)?
        }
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
            // A map right after the tag is the element's attributes, as in
            // Hiccup.
            let (map, children) = match rest.split_first() {
                Some((written @ Syntax::Map(entries), children)) => {
                    let spreads = |(key, _): &(Syntax, Syntax)| matches!(key, Syntax::Reference(name) if name == crate::pattern::REST);
                    if crate::select::is_set(written) || entries.iter().any(spreads) {
                        return Err(refused(format!(
                            "{written} in {tree}: right after the tag stand the element's \
                             attributes, each written out, `{{:title ?t}}`. To show a value made \
                             of others, name it among the conditions, `(?all = {written})`"
                        )));
                    }
                    (entries.as_slice(), children)
                }
                _ => (&[][..], rest),
            };
            let namespace = namespaced(&tag, map, within, tree)?;
            if let Some(policy) = policy {
                policy.namespace(&tag, namespace, tree)?;
                policy.element(&tag, namespace, tree)?;
            }
            // `...` among an element's children before what is no spread
            // of rows, `[:ul ... ?rows]`: a spread of rows is read before
            // the template is, so one left here spreads nothing a page
            // can place.
            if let Some(spread) = children
                .iter()
                .find(|child| crate::pattern::rest_of(child).is_some())
            {
                return Err(crate::view::shape::ShapeError::Malformed(spread.to_string()).into());
            }
            let mut element = Element {
                tag,
                namespace,
                attributes: Vec::new(),
                events: Vec::new(),
                children: children
                    .iter()
                    .map(|child| node(child, policy, Some(namespace), sure))
                    .collect::<Result<_, _>>()?,
            };
            for (key, value) in map {
                // The namespace was read above; it is no attribute.
                if names_namespace(key) {
                    continue;
                }
                let Some(name) = attribute_name(key) else {
                    return Err(refused(format!(
                        "{key} as an attribute of [:{} …]: an attribute's name is a keyword",
                        element.tag
                    )));
                };
                match name.strip_prefix("on/") {
                    Some(kind) => {
                        let mut event = event(kind, value)?;
                        event.sure.extend(sure.iter().cloned());
                        element.events.push(event);
                    }
                    None => {
                        settable(&element.tag, name)?;
                        let attribute = attribute(name, value)?;
                        if let Some(policy) = policy {
                            policy.attribute(&element.tag, namespace, name, &attribute)?;
                        }
                        element.attributes.push((name.to_string(), attribute));
                    }
                }
            }
            Node::Element(element)
        }
        Syntax::Application(..) if matches!(tree.applies(), Some("count" | "min" | "max")) => {
            return Err(Error::Unsupported(format!(
                "{tree} stands in a view's markup, which shows values: give it a name among the \
                 conditions, `(?all = {tree})`, and show `?all`"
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
                "{other} in a template: a template holds elements, text and variables, and \
                 `(option …)` around one that may be missing"
            )));
        }
    })
}

/// The name of the attribute a key of an element's map writes: `:title`,
/// read as the name `title`, or one named as a type is, `:entity` or
/// `:text`, read as the keyword, as a record's member of that name is
/// ([`crate::phase::member`]).
///
/// SVG spells some with capitals, `:viewBox`. A form that is stored keeps the
/// name as text, and only a lowercase one is read back as a name, so one with
/// capitals comes from the branch as that text. A handler is not named so,
/// `"on/Click"`: no page fires an event with capitals, and none is stored. Any
/// other keyword or value names none.
pub(crate) fn attribute_name(key: &Syntax) -> Option<&str> {
    match key {
        Syntax::Reference(name) => Some(name),
        Syntax::Constant(Value::String(name)) => {
            let lowered = name.to_ascii_lowercase();
            let is_stored_so =
                lowered != *name && crate::compile::label(&lowered) && !lowered.starts_with("on");
            is_stored_so.then_some(name)
        }
        other => other
            .as_label()
            .filter(|name| crate::phase::is_type_word(name)),
    }
}

/// An attribute's value.
///
/// A list is its parts joined, as text children are, `:href ["/n/" ?n]`,
/// and `true` is the attribute present, `:draft true`: both the managing
/// agent's readings. `(option ?note)` is the attribute where `?note` has a
/// value, and `(option ["by " ?who])` where `?who` has one. `true` and `false` are what a row's are in the same
/// attribute, which is the renderer's to say: in a page there with no value
/// and not there, or the text of either where the attribute reads one.
pub fn attribute(name: &str, value: &Syntax) -> Result<Attribute, Error> {
    Ok(match value {
        Syntax::Constant(Value::String(text)) => Attribute::Text(text.clone()),
        Syntax::Variable(variable) => Attribute::Variable(variable.clone()),
        _ if let Some(shown) = crate::phase::option(value) => {
            let needs = needs(shown);
            match attribute(name, shown)? {
                // A page leaves an attribute with no value out as it is.
                shown if needs.is_empty() || matches!(shown, Attribute::Variable(_)) => shown,
                shown => Attribute::Option(needs, Box::new(shown)),
            }
        }
        Syntax::Constant(Value::Boolean(true)) => Attribute::Present,
        Syntax::Tuple(items) => Attribute::Parts(pieces(name, items)?),
        Syntax::Constant(_) => Attribute::Value(value.clone()),
        Syntax::Map(properties) if name == "style" => Attribute::Style(style(properties)?),
        other if name == "style" => {
            return Err(refused(format!(
                ":style {other}: a style is text, or a record of its properties, \
                 `{{:--tone ?tone}}`, each value `(option …)` where it may be missing"
            )));
        }
        other => {
            return Err(refused(format!(
                ":{name} {other}: an attribute's value is text, a value, a variable, a list of \
                 those or `true`"
            )));
        }
    })
}

/// The properties of a style written as a record, `{:--col-w ?width}`, by
/// their names: a stored record holds its members so, and a page draws one
/// style before and after it is stored.
fn style(properties: &[(Syntax, Syntax)]) -> Result<Vec<(String, Attribute)>, Error> {
    let mut read = properties
        .iter()
        .map(|(key, value)| {
            // `--tone` is no name of the notation's, so what a branch holds of a
            // record gives it as the text it is stored as.
            let named = match key {
                Syntax::Constant(Value::String(name)) => Some(name.as_str()),
                key => attribute_name(key),
            };
            let property = named.filter(|name| is_property(name)).ok_or_else(|| {
                let key = attribute_name(key).map_or(key.to_string(), |name| format!(":{name}"));
                refused(format!(
                    "{key} in `:style {{…}}`: a property is named as CSS names it, \
                         `:background-color`, or is one of your own, `:--tone`"
                ))
            })?;
            let held = attribute(property, value)?;
            if matches!(
                held.shown(),
                Attribute::Style(_)
                    | Attribute::Present
                    | Attribute::Value(Syntax::Constant(Value::Boolean(_)))
            ) {
                return Err(refused(format!(
                    ":{property} {value} in `:style {{…}}`: a property's value is text, a number, \
                     a variable or a list of those, `[?width \"px\"]`"
                )));
            }
            Ok((property.to_string(), held))
        })
        .collect::<Result<Vec<_>, _>>()?;
    read.sort_by(|(one, _), (other, _)| one.cmp(other));
    Ok(read)
}

/// Whether `name` is a property's as CSS writes it: lowercase words joined by
/// `-`, or `--` and a name of the author's own.
fn is_property(name: &str) -> bool {
    match name.strip_prefix("--") {
        Some(own) => {
            !own.is_empty()
                && own
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
        }
        None => name
            .strip_prefix('-')
            .unwrap_or(name)
            .split('-')
            .all(|word| !word.is_empty() && word.chars().all(|c| c.is_ascii_lowercase())),
    }
}

/// The parts of a value written as a list: text, values and variables.
fn pieces(name: &str, items: &[Syntax]) -> Result<Vec<Piece>, Error> {
    items
        .iter()
        // A part with no value is written empty.
        .map(|item| crate::phase::option(item).unwrap_or(item))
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

/// `:on/<kind> (command {:field term :of …})`, or the command beside what the
/// page does with the event, `:on/<kind> {:assert (command field: term
/// …) :prevent-default true :stop-propagation true}`, each flag false
/// where it is not said. Options with no `:assert` post nothing, and say
/// at least one flag `true`: `{:prevent-default true}` on `dragover` lets
/// a drop land without a command each time the pointer moves.
///
/// `(option HANDLER)` is bound only where each variable it sends has a value,
/// and a field `(option ?note)` is left out of the command where it has none.
fn event(kind: &str, value: &Syntax) -> Result<Event, Error> {
    if let Some(held) = crate::phase::option(value) {
        let mut event = event(kind, held)?;
        event.needs.extend(needs(held));
        event.sure.extend(needs(held));
        return Ok(event);
    }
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
                needs: Vec::new(),
                sends: Vec::new(),
                sure: Vec::new(),
                prevent_default,
                stop_propagation,
            });
        };
        let event = event(kind, send)?;
        return Ok(Event {
            prevent_default,
            stop_propagation,
            // What the send alone needs leaves the rest of the handler.
            sends: event.needs.clone(),
            needs: Vec::new(),
            ..event
        });
    }
    let (Some(command), Some(operand)) = (value.applies(), value.operand()) else {
        return Err(refused(format!(
            ":on{kind} {value}: an event binds the command it posts, `(:todo/toggle! {{:todo ?t}})`"
        )));
    };
    if !operand.items.is_empty() {
        return Err(refused(format!(
            ":on{kind} {value}: the command an event posts takes its fields in a struct"
        )));
    }
    let fields = operand
        .terms
        .iter()
        .map(|(label, term)| {
            let input = match crate::phase::option(term).unwrap_or(term) {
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
                value @ Syntax::Constant(_) => Input::Value(value.clone()),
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
        needs: Vec::new(),
        sends: Vec::new(),
        sure: Vec::new(),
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

    /// The namespace of an element named in a template.
    fn namespaces(node: &Node, into: &mut Vec<(String, Namespace)>) {
        if let Node::Element(element) = node {
            into.push((element.tag.clone(), element.namespace));
            for child in &element.children {
                namespaces(child, into);
            }
        }
    }

    /// `[:svg …]` and everything under it is SVG's; anything else is
    /// HTML's, its parent's.
    #[test]
    fn it_makes_an_svg_and_what_it_holds_in_the_svg_namespace() -> Result<(), Error> {
        let mut found = Vec::new();
        namespaces(
            &read("[:div [:svg {:viewBox \"0 0 10 10\"} [:g [:circle {:r 4}]]] [:p \"x\"]]")?,
            &mut found,
        );
        assert_eq!(
            found,
            [
                ("div".into(), Namespace::Html),
                ("svg".into(), Namespace::Svg),
                ("g".into(), Namespace::Svg),
                ("circle".into(), Namespace::Svg),
                ("p".into(), Namespace::Html),
            ]
        );
        Ok(())
    }

    /// A template's root may name its namespace with `:xmlns`, as a row
    /// drawn inside another view's `[:svg …]` does; `:xmlns` is read as the
    /// namespace and is no attribute of the element.
    #[test]
    fn it_reads_a_roots_xmlns_as_its_namespace_and_sets_no_attribute() -> Result<(), Error> {
        let node = read(&format!(
            "[:rect {{:xmlns \"{SVG_NAMESPACE}\" :width 4}} [:title \"bar\"]]"
        ))?;
        let mut found = Vec::new();
        namespaces(&node, &mut found);
        assert_eq!(
            found,
            [
                ("rect".into(), Namespace::Svg),
                ("title".into(), Namespace::Svg)
            ]
        );
        let Node::Element(rect) = node else {
            unreachable!("a template is an element");
        };
        assert!(
            rect.attributes.iter().all(|(name, _)| name != "xmlns"),
            "{:?}",
            rect.attributes
        );
        Ok(())
    }

    /// Below the root `:xmlns` says again what an element is, as a drawing
    /// copied from a file does, and never makes one where a page shows none:
    /// HTML's in a drawing, or a shape outside one.
    #[test]
    fn it_refuses_an_xmlns_that_stands_where_a_page_shows_none() {
        for text in [
            format!("[:g {{:xmlns \"{SVG_NAMESPACE}\"}} [:rect {{:xmlns \"{SVG_NAMESPACE}\"}}]]"),
            format!("[:div [:svg {{:xmlns \"{SVG_NAMESPACE}\"}} [:rect]]]"),
            format!("[:div [:p {{:xmlns \"{HTML_NAMESPACE}\"}}]]"),
        ] {
            assert!(read(&text).is_ok(), "{text}: {:?}", read(&text));
        }
        for (text, why) in [
            (
                format!("[:svg [:p {{:xmlns \"{HTML_NAMESPACE}\"}}]]"),
                "in a drawing",
            ),
            (
                format!("[:div [:rect {{:xmlns \"{SVG_NAMESPACE}\"}}]]"),
                "outside a drawing",
            ),
        ] {
            let refused = read(&text);
            assert!(
                matches!(&refused, Err(Error::Refused(said)) if said.contains(why)),
                "{text}: {refused:?}"
            );
        }
    }

    /// An `:xmlns` that names a namespace a page makes no element in, or is
    /// no constant text, is refused where the template is read.
    #[test]
    fn it_refuses_an_xmlns_a_page_makes_no_element_in() {
        for xmlns in [
            "\"http://www.w3.org/1998/Math/MathML\"",
            "\"svg\"",
            "?ns",
            ":svg",
        ] {
            let refused = read(&format!("[:rect {{:xmlns {xmlns}}}]"));
            assert!(
                matches!(&refused, Err(Error::Refused(said)) if said.contains(":xmlns")),
                "{xmlns}: {refused:?}"
            );
        }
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
            let text = format!("[:button {{:on/click (todo/go {{:todo {path}}})}}]");
            let refused = read(&text);
            assert!(
                matches!(&refused, Err(Error::Refused(said)) if said.contains(&format!("`{path}`"))
                    && said.contains("empty step")),
                "{text}: {refused:?}"
            );
        }
        assert!(read("[:button {:on/click (todo/go {:todo .target.value})}]").is_ok());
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
            let text = format!("[:button {{:on/click (todo/go {{:todo {path}}})}}]");
            let refused = read(&text);
            assert!(
                matches!(&refused, Err(Error::EventRead(read, instead))
                    if read.contains(&format!("`{path}`")) && instead.contains(".target.value")),
                "{text}: {refused:?}"
            );
        }
        let refused = read(
            "[:button {:data-subject ?n :on/click (todo/go {:todo .currentTarget.dataset.subject})}]",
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
            let text = format!("[:button {{:on/click (todo/go {{:todo {path}}})}}]");
            assert!(read(&text).is_ok(), "{text}: {:?}", read(&text));
        }
    }

    /// A word with a `:` is read as an entity, so an event kind that
    /// holds one cannot be written (gaps row 52): it is refused saying so
    /// in the author's terms, not in the URI parser's.
    #[test]
    fn it_refuses_an_event_kind_with_a_colon_in_the_authors_terms() {
        let refused = read("[:button {:on/htmx:after-swap (todo/go {:todo ?t})}]");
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
            let text = format!("[:button {{:on/{kind} (todo/go {{:todo ?t}})}}]");
            assert!(
                matches!(read(&text), Err(Error::Refused(_) | Error::Reserved(_))),
                "{text}: {:?}",
                read(&text)
            );
        }
        for kind in ["click", "my-Event.thing", "x_y"] {
            let text = format!("[:button {{:on/{kind} (todo/go {{:todo ?t}})}}]");
            assert!(read(&text).is_ok(), "{text}: {:?}", read(&text));
        }
    }
}
