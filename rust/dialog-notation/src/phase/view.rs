//! The display macro of HTML, `view/html`: a page's view, its markup
//! and the handlers in it checked against what a page does, expanded to
//! a `concept` whose head holds its markup
//! (`design/views/differential-subscriptions.md`, §6 stages 4 and 5):
//!
//! ```clj
//! (view/html (cfg:list :todo/list ?html)
//!   (?todo :todo/title ?title)
//!   (?html = [:ul ... #{[:li {:onclick (:todo/pick! {:item ?todo})} ?title]}]))
//! ```
//!
//! Its head holds the markup itself, `[:ul …]`, or a variable a premise
//! binds to it, as here; the macro puts it under the key its driver
//! recognises, `{:html …}`, which a select reads, `(select (cfg:list
//! :todo/list {:html ?h}))`. A head written with a record is refused as
//! no markup, and a variable no premise binds to markup,
//! `Error::Unmarked`. It expands to the concept whose premise binds the
//! markup, each handler lowered to the event of a template,
//! `(concept (cfg:list :todo/list {:html ?html}) (?todo :todo/title
//! ?title) (?html = [:ul ... #{[:li {:on/click (todo/pick! item: ?todo)}
//! ?title]}]))`, which the concept's `markup` rule puts in its head, and
//! from there on it is a concept like any other: its claim is of
//! cardinality one, and its value is kept as a shape
//! ([`crate::view::shape`]) because it holds markup, not because a view
//! wrote it. A starred head is refused, `Error::StarredView`: a page is
//! one value of a subject.
//!
//! The lowered `on/<kind>` is internal: an author writes the key HTML
//! gives the event, `:onclick`, and `:on/click`, `:on-click` and
//! `:onClick` are refused (`Error::EventKey`). The command is built where
//! the event fires, from the row as it is then ([`events`]). Each command
//! a handler sends is a command the document declares, given every field
//! it declares and no other, each read off the event of a type the field
//! holds ([`Macro::check`]).
//!
//! It is a built-in macro ([`super::expand::builtin`]) and not a rule
//! about syntax: which premise binds the markup, what each handler in it
//! posts, and the types of a command's fields are nothing a pattern says,
//! and the last needs the claims the document declares.

use std::collections::{BTreeMap, BTreeSet};

use crate::Error;
use crate::syntax::{Parameters, Syntax};
use crate::written::Segment;

use super::claim::{Relations, Type};
use super::expand::Macro;
use super::{Refusal, fact_parts, formula_parts, member};

/// The word of the HTML display macro.
pub(crate) const HTML: &str = "view/html";

/// The display macro of HTML, `(view/html head attribute… premise…)`:
/// the markup checked as a page reads it, and the form a `concept`.
#[derive(Clone, Copy, Debug, Default)]
pub struct Html;

impl Macro for Html {
    fn word(&self) -> &str {
        HTML
    }

    fn expand(&self, form: &Syntax) -> Result<Syntax, Refusal> {
        let read = keyed(&spread(form)?)?;
        // Every refusal of the markup and its handlers, the head's
        // star, and markup bound twice, is said here, at check.
        inline(&read).map_err(unkeyed)?;
        let (view, markup) = lowered(&read).map_err(unkeyed)?;
        let Syntax::Application(_, operand) = view else {
            unreachable!("a form of a word is an application")
        };
        // A handler anywhere but the markup the display draws is drawn by
        // nothing.
        let stray = operand.items[1..]
            .iter()
            .enumerate()
            .filter(|(at, _)| Some(at + 1) != markup)
            .find_map(|(at, premise)| Some((at + 1, super::expand::stray_handler(premise)?)));
        if let Some((at, error)) = stray {
            return Err((vec![Segment::Item(at)], error));
        }
        // The markup stays where it is written: a concept puts a list an
        // `=` binds a field of its head to in the head (`syntax/bound`),
        // a concept written by hand as much as this.
        Ok(Syntax::Application(
            Box::new(Syntax::Reference("concept".into())),
            operand,
        ))
    }

    fn check(&self, form: &Syntax, relations: &Relations) -> Result<(), Refusal> {
        let read = keyed(&spread(form)?)?;
        match inline(&read).map_err(unkeyed)? {
            Some(view) => commands(&view, &read, relations).map_err(unkeyed),
            None => Ok(()),
        }
    }
}

/// `view`, `(view/html (?p :todo/page MARKUP) premise…)`, its head's value
/// the markup itself, `[:main …]`, or a variable a premise binds to it,
/// `?h`, with the value put under the key its driver recognises,
/// `(?p :todo/page {:html MARKUP})`, which a select reads, `(select (?p
/// :todo/page {:html ?h}))`. A head written with a record, `{:html …}`,
/// with or without other fields, is refused as a value that is no markup
/// is, showing the direct form, and so is a head that is no fact. A
/// variable no premise binds to markup, bound by nothing, to a value or
/// another variable, or only under `unless`, is refused,
/// [`Error::Unmarked`]: the view would draw nothing.
fn keyed(view: &Syntax) -> Result<Syntax, Refusal> {
    let direct = "a view's head holds its markup itself, `(view/html (?p :todo/page [:main …]) \
                  premise…)`, or a variable a premise binds to it, `(view/html (?p :todo/page \
                  ?h) premise… (?h = [:main …]))`: the macro puts it under `:html`, which a \
                  select reads, `(select (?p :todo/page {:html ?h}))`";
    let Syntax::Application(word, operand) = view else {
        return Ok(view.clone());
    };
    let head = operand.items.first();
    let parts = match head {
        Some(Syntax::Application(subject, parts)) if parts.terms.is_empty() => {
            match parts.items.as_slice() {
                [relation, value] if relation.as_label().is_some() => {
                    Some((subject, relation, value))
                }
                _ => None,
            }
        }
        _ => None,
    };
    let Some((subject, relation, value)) = parts else {
        let head = head.cloned().unwrap_or(Syntax::Blank);
        return Err((
            vec![Segment::Item(0)],
            Error::Refused(format!(
                "{head} is no head of a view: it is one relation of one subject and its markup, \
                 `(?item :grocery/row [:li ?name])`"
            )),
        ));
    };
    let at_value = vec![Segment::Item(0), Segment::Item(1)];
    match value {
        Syntax::Tuple(_) => {}
        Syntax::Variable(variable) => {
            // The markup a premise binds the variable to: one `=` among
            // the premises, after the attributes written after the head.
            let mut from = 1;
            while from + 1 < operand.items.len() && operand.items[from].as_label().is_some() {
                from += 2;
            }
            let premises = operand.items.get(from..).unwrap_or_default();
            if let Ok(None) = super::expand::formula::bound_at(variable, premises) {
                return Err((
                    at_value,
                    Error::Unmarked(
                        head.map(Syntax::to_string).unwrap_or_default(),
                        variable.clone(),
                    ),
                ));
            }
        }
        other => {
            return Err((
                at_value,
                Error::Refused(format!("{other} is no markup: {direct}")),
            ));
        }
    }
    let mut items = operand.items.clone();
    items[0] = Syntax::Application(
        subject.clone(),
        Parameters {
            items: vec![
                relation.clone(),
                Syntax::Map(vec![(Syntax::Reference("html".into()), value.clone())]),
            ],
            terms: Default::default(),
        },
    );
    Ok(Syntax::Application(
        word.clone(),
        Parameters {
            items,
            terms: operand.terms.clone(),
        },
    ))
}

/// `refusal` of a view [`keyed`], said at the view as written: the way
/// into the record the macro made, `{:html MARKUP}`, is the way into the
/// markup the head holds itself.
fn unkeyed((path, error): Refusal) -> Refusal {
    match path.as_slice() {
        [
            Segment::Item(0),
            Segment::Item(1),
            Segment::Value(0),
            rest @ ..,
        ] => (
            [&[Segment::Item(0), Segment::Item(1)][..], rest].concat(),
            error,
        ),
        _ => (path, error),
    }
}

/// `form` with each spread of rows its markup holds read as the repeat a
/// shape reads, and a repeat written `(... ROW)` refused
/// (`crate::view::shape::spread`).
fn spread(form: &Syntax) -> Result<Syntax, Refusal> {
    crate::view::shape::spread::collapsed(form).map_err(|error| (Vec::new(), error.into()))
}

/// The variable a view's head's record binds its markup to: the term
/// under `:html`.
fn html_of(value: &Syntax) -> Option<&str> {
    let Syntax::Map(entries) = value else {
        return None;
    };
    entries
        .iter()
        .find(|(key, _)| member(key) == Some("html"))
        .and_then(|(_, html)| match html {
            Syntax::Variable(name) => Some(name.as_str()),
            _ => None,
        })
}

/// Where among `premises` the one constraint that binds the field
/// `:html` of the head's record `value` to markup is, `(?html = [:ul
/// …])`; `None` where none does, or the field is no variable. A second
/// binding of it is refused as a concept's is, [`Error::BoundTwice`]
/// (`super::expand::formula::bound_at`): the view expands to that
/// concept.
pub(crate) fn markup_at(
    value: &Syntax,
    premises: &[Syntax],
) -> Result<Option<usize>, (usize, Error)> {
    match html_of(value) {
        Some(html) => super::expand::formula::bound_at(html, premises),
        None => Ok(None),
    }
}

/// `tree`, a view, with each handler of its markup the event a page
/// posts ([`events`]), where the markup is written: in its head, or in
/// the premise that binds the head's `:html` ([`markup_at`]), whose
/// index among the view's items is given beside it.
fn lowered(tree: &Syntax) -> Result<(Syntax, Option<usize>), Refusal> {
    let Syntax::Application(word, operand) = tree else {
        return Ok((tree.clone(), None));
    };
    let mut items = operand.items.clone();
    let Some(head) = items.first() else {
        return Ok((tree.clone(), None));
    };
    let mut from = 1;
    while from + 1 < items.len() && items[from].as_label().is_some() {
        from += 2;
    }
    let mut markup = None;
    match literal(head)? {
        Some(head) => items[0] = head,
        None => {
            let value = fact_parts(head).map(|(_, _, value)| value);
            let at = match value {
                Some(value) => markup_at(&value, &items[from..])
                    .map_err(|(at, error)| (vec![Segment::Item(from + at)], error))?,
                None => None,
            };
            if let Some(at) = at {
                let at = from + at;
                let place = |error| (vec![Segment::Item(at), Segment::Item(1)], error);
                if let Some((left, _, right)) = formula_parts(&items[at]) {
                    let right = crate::view::shape::spread::collapsed(right)
                        .map_err(|error| place(error.into()))?;
                    let right = events(&right).map_err(place)?;
                    items[at] = super::apply_parts(left.clone(), "=", right);
                    markup = Some(at);
                }
            }
        }
    }
    Ok((
        Syntax::Application(
            word.clone(),
            Parameters {
                items,
                terms: operand.terms.clone(),
            },
        ),
        markup,
    ))
}

/// `tree`, a view, as the view whose head holds its markup
/// ([`inlined`]); `None` for one whose markup is nowhere it is looked
/// for, which expands as it is. A starred head is refused.
fn inline(tree: &Syntax) -> Result<Option<Syntax>, Refusal> {
    let Syntax::Application(word, operand) = tree else {
        return Ok(None);
    };
    let items = &operand.items;
    let Some(head) = items.first() else {
        return Ok(None);
    };
    if let Some((_, relation, _)) = fact_parts(head)
        && relation.to_string().ends_with('*')
    {
        return Err((
            vec![Segment::Item(0)],
            Error::StarredView(relation.to_string()),
        ));
    }
    // The attributes written after the head, each a keyword and its
    // value; a premise is no keyword, a fact of several relations read
    // as the set of its facts among them.
    let mut from = 1;
    while from + 1 < items.len() && items[from].as_label().is_some() {
        from += 2;
    }
    let inlined = match literal(head)? {
        Some(head) => Some((head, items[from..].to_vec())),
        None => inlined(head, &items[from..])
            .map_err(|(at, error)| (vec![Segment::Item(from + at)], error))?,
    };
    let Some((head, premises)) = inlined else {
        return Ok(None);
    };
    let mut rewritten = vec![head];
    rewritten.extend(items[1..from].iter().cloned());
    rewritten.extend(premises);
    Ok(Some(Syntax::Application(
        word.clone(),
        Parameters {
            items: rewritten,
            terms: operand.terms.clone(),
        },
    )))
}

/// A view's `head` whose markup is written in it, `(app:main :app/page
/// {:html [:h1 "Hi"]})`, with each handler in the markup the event a page
/// posts ([`events`]); `None` for any other head. Asked of a view as its
/// author wrote it, once: what it gives is lowered.
fn literal(head: &Syntax) -> Result<Option<Syntax>, Refusal> {
    let Syntax::Application(subject, parts) = head else {
        return Ok(None);
    };
    let [relation, Syntax::Map(entries)] = parts.items.as_slice() else {
        return Ok(None);
    };
    let markup = |key: &Syntax, entry: &Syntax| {
        member(key) == Some("html") && matches!(entry, Syntax::Tuple(_))
    };
    if !parts.terms.is_empty() || !entries.iter().any(|(key, entry)| markup(key, entry)) {
        return Ok(None);
    }
    // A refusal is said at the markup, the view's head's item 0, the
    // record its item 1.
    let value = entries
        .iter()
        .enumerate()
        .map(|(at, (key, entry))| match markup(key, entry) {
            true => Ok((
                key.clone(),
                events(entry).map_err(|error| {
                    (
                        vec![Segment::Item(0), Segment::Item(1), Segment::Value(at)],
                        error,
                    )
                })?,
            )),
            false => Ok((key.clone(), entry.clone())),
        })
        .collect::<Result<_, Refusal>>()?;
    Ok(Some(Syntax::Application(
        subject.clone(),
        Parameters {
            items: vec![relation.clone(), Syntax::Map(value)],
            terms: Default::default(),
        },
    )))
}

/// A view's head with its markup in it, and the premises but the markup's.
pub(crate) type Inlined = (Syntax, Vec<Syntax>);

/// A view's `head`, `(?s :rel {:html ?h})`, and its `premises`, where its
/// markup, `(?h = MARKUP)`: the head with the markup in it, each handler
/// the event a page posts ([`events`]), and the premises but the markup's.
/// Every view is kept as a shape, one whose markup repeats nothing a shape
/// of the root level alone. `None` where the head or the markup is not of
/// a view; a refusal says the premise it is of, by its index.
pub(crate) fn inlined(
    head: &Syntax,
    premises: &[Syntax],
) -> Result<Option<Inlined>, (usize, Error)> {
    let Syntax::Application(subject, parts) = head else {
        return Ok(None);
    };
    let [relation, value] = parts.items.as_slice() else {
        return Ok(None);
    };
    if !parts.terms.is_empty() || relation.as_label().is_none() {
        return Ok(None);
    }
    let (Some(html), Syntax::Map(entries)) = (html_of(value), value) else {
        return Ok(None);
    };
    let Some(at) = markup_at(value, premises)? else {
        return Ok(None);
    };
    let Some((_, _, markup)) = formula_parts(&premises[at]) else {
        return Ok(None);
    };
    // Its spreads of rows read as the repeats a shape reads
    // (`crate::view::shape::spread`).
    let markup =
        crate::view::shape::spread::collapsed(markup).map_err(|error| (at, error.into()))?;
    let lowered = events(&markup).map_err(|error| (at, error))?;
    let value = Syntax::Map(
        entries
            .iter()
            .map(|(key, entry)| match entry {
                Syntax::Variable(name) if name == html => (key.clone(), lowered.clone()),
                _ => (key.clone(), entry.clone()),
            })
            .collect(),
    );
    let head = Syntax::Application(
        subject.clone(),
        Parameters {
            items: vec![relation.clone(), value],
            terms: Default::default(),
        },
    );
    let rest = premises
        .iter()
        .enumerate()
        .filter(|(index, _)| *index != at)
        .map(|(_, premise)| premise.clone())
        .collect();
    Ok(Some((head, rest)))
}

/// Whether every event the markup of `tree`, a view [`shaped`], binds
/// posts a command of `relations`, with every field of it and no other,
/// and fills a field an optional read may leave empty only where the
/// command declares it optional: asked once the document's commands are
/// declared. A refusal says the
/// markup as `written` holds it, `(?html = [:ul …])`, where it is a
/// premise of its own, and the head otherwise.
pub(crate) fn commands(
    tree: &Syntax,
    written: &Syntax,
    relations: &Relations,
) -> Result<(), Refusal> {
    let place = written
        .operand()
        .and_then(|operand| {
            let html = html_of(&fact_parts(operand.items.first()?)?.2)?.to_string();
            let at = operand.items.iter().position(|premise| {
                matches!(formula_parts(premise),
                    Some((Syntax::Variable(left), "=", _)) if *left == html)
            })?;
            Some(vec![Segment::Item(at), Segment::Item(1)])
        })
        .unwrap_or_else(|| vec![Segment::Item(0), Segment::Item(1), Segment::Value(0)]);
    let Some((_, _, value)) = tree
        .operand()
        .and_then(|operand| operand.items.first())
        .and_then(fact_parts)
    else {
        return Ok(());
    };
    let Syntax::Map(entries) = &value else {
        return Ok(());
    };
    let mut optional = BTreeSet::new();
    optionally(tree, false, &mut optional, &mut BTreeSet::new());
    // A variable a read binds outside any `(option …)` has a value in
    // every row, whatever else reads it optional.
    let mut required = BTreeSet::new();
    for premise in tree
        .operand()
        .map(|operand| &operand.items[1..])
        .unwrap_or_default()
    {
        let binds = fact_parts(premise).is_some()
            || formula_parts(premise).is_some_and(|(_, name, _)| name != "=");
        if binds {
            optionally(premise, false, &mut BTreeSet::new(), &mut required);
        }
    }
    optional.retain(|name| !required.contains(name));
    let premises = tree
        .operand()
        .map(|operand| &operand.items[1..])
        .unwrap_or_default();
    let mut types = super::resolve::variable_types(premises, relations);
    bound_types(premises, &mut types);
    match entries.iter().find(|(key, _)| member(key) == Some("html")) {
        Some((_, markup)) => {
            posted(markup, relations, &optional, &types).map_err(|(inside, error)| {
                let mut path = place.clone();
                path.extend(inside);
                (path, error)
            })
        }
        None => Ok(()),
    }
}

/// `types`, what the facts among `premises` type each variable as, with
/// each variable no fact types typed by what else binds it: an `=` to a
/// value written out, `(?n = "x")`, an `=` to a variable typed, `(?n =
/// ?m)`, and a formula of Dialog-DB's whose result is of one type,
/// `(?t text/length ?n)`. A variable a handler sends is checked against
/// the command's field by it ([`posted`]), so one bound so is refused
/// at check, not when the page posts it. A keyword or an entity written
/// out, and a formula whose result is of its inputs' type, `math/sum`,
/// type nothing.
fn bound_types(premises: &[Syntax], types: &mut BTreeMap<String, Type>) {
    use dialog_corpus::Value;
    use std::collections::btree_map::Entry;
    let written = |value: &Syntax| match value {
        Syntax::Constant(Value::String(_)) => Some("text"),
        Syntax::Constant(Value::Boolean(_)) => Some("boolean"),
        Syntax::Constant(Value::UnsignedInt(_)) => Some("natural"),
        Syntax::Constant(Value::SignedInt(_)) => Some("integer"),
        Syntax::Constant(Value::Float(_)) => Some("float"),
        _ => None,
    };
    let computed = |formula: &str| match formula {
        "text/concatenate" | "text/upper-case" | "text/lower-case" | "text/from" => Some("text"),
        "text/length" => Some("natural"),
        "text/like" | "boolean/and" | "boolean/or" | "boolean/not" => Some("boolean"),
        "math/floor" | "math/round" | "math/truncate" => Some("integer"),
        "float/parse" => Some("float"),
        _ => None,
    };
    loop {
        let mut learned = Vec::new();
        for premise in premises {
            let Some(parts) = formula_parts(premise) else {
                continue;
            };
            match parts {
                (Syntax::Variable(a), "=", Syntax::Variable(b)) => {
                    match (types.get(a), types.get(b)) {
                        (Some(kind), None) => learned.push((b.clone(), kind.clone())),
                        (None, Some(kind)) => learned.push((a.clone(), kind.clone())),
                        _ => {}
                    }
                }
                (Syntax::Variable(name), "=", value) | (value, "=", Syntax::Variable(name)) => {
                    if let Some(word) = written(value) {
                        learned.push((name.clone(), Type::Word(word.into())));
                    }
                }
                (_, formula, Syntax::Variable(name)) => {
                    if let Some(word) = computed(formula) {
                        learned.push((name.clone(), Type::Word(word.into())));
                    }
                }
                _ => {}
            }
        }
        let mut changed = false;
        for (name, kind) in learned {
            if let Entry::Vacant(entry) = types.entry(name) {
                entry.insert(kind);
                changed = true;
            }
        }
        if !changed {
            return;
        }
    }
}

/// Whether every event the markup a primitive `deduce` writes in its
/// head binds, `{:html [:li … {:on/change (grocery/toggle item: ?item)}
/// …]}`, the core form a view expands to, posts a command of
/// `relations` with every field of it and no other, as a view's are
/// ([`commands`]), each filled with what the field holds, as the form's
/// `:when` types it. A primitive form reads no field under `(option …)`,
/// so every field it sends has a value.
pub(crate) fn primitive_commands(tree: &Syntax, relations: &Relations) -> Result<(), Refusal> {
    fn markups<'a>(tree: &'a Syntax, into: &mut Vec<&'a Syntax>) {
        match tree {
            Syntax::Map(entries) => {
                for (key, value) in entries {
                    match (member(key), value) {
                        (Some("html"), Syntax::Tuple(_)) => into.push(value),
                        _ => markups(value, into),
                    }
                }
            }
            Syntax::Tuple(items) => items.iter().for_each(|item| markups(item, into)),
            Syntax::Application(operator, operand) => {
                markups(operator, into);
                operand
                    .items
                    .iter()
                    .chain(operand.terms.values())
                    .for_each(|item| markups(item, into));
            }
            _ => {}
        }
    }
    let mut found = Vec::new();
    markups(tree, &mut found);
    if found.is_empty() {
        return Ok(());
    }
    // What a handler sends is typed by the premises of the form's
    // `:when`, as a view's are by its premises ([`commands`]).
    let when = tree.operand().and_then(|operand| {
        operand
            .terms
            .get("when")
            .or_else(|| match operand.items.first() {
                Some(Syntax::Map(entries)) => entries
                    .iter()
                    .find(|(key, _)| key.as_label() == Some("when"))
                    .map(|(_, when)| when),
                _ => None,
            })
    });
    let premises: Vec<Syntax> = match when {
        Some(set @ Syntax::Map(entries)) if crate::select::is_set(set) => {
            entries.iter().map(|(_, premise)| premise.clone()).collect()
        }
        Some(Syntax::Tuple(items)) => items.clone(),
        _ => Vec::new(),
    };
    let mut types = super::resolve::variable_types(&premises, relations);
    bound_types(&premises, &mut types);
    for markup in found {
        posted(markup, relations, &BTreeSet::new(), &types)?;
    }
    Ok(())
}

/// The variables of `tree` read under `(option …)`, which a row may hold
/// no value of, into `optional`, and the others into `required`.
fn optionally(
    tree: &Syntax,
    under: bool,
    optional: &mut BTreeSet<String>,
    required: &mut BTreeSet<String>,
) {
    match tree {
        Syntax::Variable(name) => {
            if under {
                optional.insert(name.clone());
            } else {
                required.insert(name.clone());
            }
        }
        Syntax::Application(operator, operand) => {
            let option = match &**operator {
                Syntax::Reference(word) => word == "option",
                Syntax::Constant(dialog_corpus::Value::Entity(label)) => {
                    matches!(label.as_str(), "option" | "option:")
                }
                _ => false,
            };
            for part in operand.items.iter().chain(operand.terms.values()) {
                optionally(part, under || option, optional, required);
            }
        }
        Syntax::Map(entries) => {
            for (key, value) in entries {
                optionally(key, under, optional, required);
                optionally(value, under, optional, required);
            }
        }
        Syntax::Tuple(items) => {
            for item in items {
                optionally(item, under, optional, required);
            }
        }
        _ => {}
    }
}

/// Every event `markup` binds posts a command of `relations`, with every
/// field of it and no other, and fills a field with a variable of
/// `optional`, which a row may hold no value of, only where the command
/// declares that field optional: the page sends the command without it
/// then, and a required field would have no value to send.
fn posted(
    markup: &Syntax,
    relations: &Relations,
    optional: &BTreeSet<String>,
    types: &BTreeMap<String, Type>,
) -> Result<(), (Vec<Segment>, Error)> {
    let node = crate::view::shape(&crate::view::shape::unrepeated(markup))
        .map_err(|error| (Vec::new(), error))?;
    for event in crate::view::events(&node) {
        // An event that posts nothing, `{:prevent-default true}`, has no
        // command to check.
        let Some(command) = &event.command else {
            continue;
        };
        // A refusal of a handler is said at the handler as written.
        let at = |error| {
            (
                handler_at(markup, &event.kind, command).unwrap_or_default(),
                error,
            )
        };
        let claimed: Vec<BTreeSet<String>> = relations
            .claims(command)
            .iter()
            .filter(|claim| claim.in_channel())
            .map(|claim| match &claim.value {
                Type::Record(fields) => fields.iter().map(|(name, _)| name.clone()).collect(),
                _ => BTreeSet::new(),
            })
            .collect();
        if claimed.is_empty() {
            return Err(at(Error::Refused(format!(
                ":on{} posts {}, which is no command declared: a page posts a claim kept in the \
                 channel, `(command (:{} {{…}}) …)`",
                event.kind, command, command
            ))));
        }
        let given: BTreeSet<String> = event
            .fields
            .iter()
            .map(|(label, _)| label.clone())
            .collect();
        if let Some(claim) = relations
            .claims(command)
            .iter()
            .filter(|claim| claim.in_channel())
            .find_map(|claim| match &claim.value {
                Type::Record(fields)
                    if fields.iter().map(|(name, _)| name).collect::<BTreeSet<_>>()
                        == given.iter().collect() =>
                {
                    Some(fields)
                }
                _ => None,
            })
        {
            // What the page reads off the event is text, a number or a
            // boolean, and the send is checked against the command's
            // claim: a read the field's type holds none of is refused
            // here, not when the event fires.
            for (label, input) in &event.fields {
                let Some((_, field)) = claim.iter().find(|(field, _)| field == label) else {
                    continue;
                };
                // A value written in the send is of its own type, and a
                // variable of the type the view's premises read it as:
                // one the field holds none of is refused here, not when
                // the page posts it.
                let steps = match input {
                    crate::view::Input::Path(steps) => steps,
                    crate::view::Input::Value(value) => {
                        if field.kind.misfit(value).is_some() {
                            return Err(at(Error::EventType(
                                format!(
                                    ":on{} fills :{label} of {command} with `{value}`",
                                    event.kind
                                ),
                                constant_kind(value).to_string(),
                                field.kind.form().to_string(),
                            )));
                        }
                        continue;
                    }
                    crate::view::Input::Variable(name) => {
                        if let Some(bound) = types.get(name)
                            && !holds(&field.kind, bound)
                        {
                            return Err(at(Error::Mistyped(Box::new(crate::Mistyped {
                                write: format!(
                                    ":on{} (:{command} {{:{label} ?{name}}})",
                                    event.kind
                                ),
                                variable: format!("?{name}"),
                                declared: field.kind.form().to_string(),
                                bound: bound.form().to_string(),
                            }))));
                        }
                        continue;
                    }
                };
                let read = event_read_type(steps);
                if !read_fits(read, &field.kind) {
                    return Err(at(Error::EventType(
                        format!(
                            ":on{} fills :{label} of {command} with `.{}`",
                            event.kind,
                            steps.join(".")
                        ),
                        read.to_string(),
                        field.kind.form().to_string(),
                    )));
                }
            }
            let empty = event.fields.iter().find_map(|(label, input)| match input {
                crate::view::Input::Variable(name) if optional.contains(name) => claim
                    .iter()
                    .find(|(field, kind)| field == label && !kind.optional)
                    .map(|_| (label, name)),
                _ => None,
            });
            if let Some((label, name)) = empty {
                return Err(at(Error::Unfilled(
                    event.kind.clone(),
                    command.clone(),
                    label.clone(),
                    name.clone(),
                )));
            }
            continue;
        }
        if claimed.contains(&given) {
            continue;
        }
        let declared = &claimed[0];
        let missing: Vec<&String> = declared.difference(&given).collect();
        let extra: Vec<&String> = given.difference(declared).collect();
        let said = |names: &[&String]| {
            names
                .iter()
                .map(|name| format!(":{name}"))
                .collect::<Vec<_>>()
                .join(" ")
        };
        let why = match (missing.is_empty(), extra.is_empty()) {
            (false, true) => format!("it leaves out {}", said(&missing)),
            (true, false) => format!("it gives {}, which it declares not", said(&extra)),
            _ => format!(
                "it leaves out {} and gives {}, which it declares not",
                said(&missing),
                said(&extra)
            ),
        };
        return Err(at(Error::Refused(format!(
            ":on{} sends :{}: a handler gives every field its command declares and no other, \
             {}; {why}",
            event.kind,
            command,
            said(&declared.iter().collect::<Vec<_>>())
        ))));
    }
    Ok(())
}

/// Whether a field of type `field` holds a value of type `bound`, the
/// type a view's premises read the variable it is filled with as: one is
/// any, both are numbers, or one says no less than the other.
fn holds(field: &Type, bound: &Type) -> bool {
    let number = |kind: &Type| {
        matches!(kind, Type::Word(word)
            if matches!(crate::primitive::sized(word).0, "natural" | "integer" | "float"))
    };
    matches!(field, Type::Any)
        || matches!(bound, Type::Any)
        || (number(field) && number(bound))
        || super::claim::refines(field, bound)
        || super::claim::refines(bound, field)
}

/// What the page sends for a value written in a send: text, a number, a
/// boolean, or a keyword or entity.
fn constant_kind(value: &Syntax) -> &'static str {
    use dialog_corpus::Value;
    match value {
        Syntax::Constant(Value::String(_)) => "text",
        Syntax::Constant(Value::Boolean(_)) => "a boolean",
        Syntax::Constant(Value::UnsignedInt(_) | Value::SignedInt(_) | Value::Float(_)) => {
            "a number"
        }
        Syntax::Constant(Value::Entity(_)) => "a keyword or an entity",
        _ => "a value",
    }
}

/// What the page reads at the event path `steps`: `.checked` a boolean,
/// `.timeStamp` a number, a custom element's `.detail…` whatever JSON
/// scalar it holds, and every other read text.
fn event_read_type(steps: &[String]) -> &'static str {
    let steps: Vec<&str> = steps.iter().map(String::as_str).collect();
    match steps.as_slice() {
        [_, "checked"] => "a boolean",
        ["timeStamp"] => "a number",
        ["detail", ..] => "text, a number or a boolean",
        _ => "text",
    }
}

/// Whether a field of type `kind` holds a value the page reads as `read`
/// ([`event_read_type`]). A page reads no entity, keyword, record or
/// bytes.
fn read_fits(read: &str, kind: &Type) -> bool {
    let word = match kind {
        Type::Any => return true,
        Type::Word(word) => crate::primitive::sized(word).0,
        _ => return false,
    };
    let number = matches!(word, "natural" | "integer" | "float");
    match read {
        "text" => word == "text",
        "a boolean" => word == "boolean",
        "a number" => number,
        _ => word == "text" || word == "boolean" || number,
    }
}

/// The way inside `markup` to the handler of the event `kind` that
/// posts `command`, the first so written: an element's member by its
/// place, an attribute by its entry.
fn handler_at(markup: &Syntax, kind: &str, command: &str) -> Option<Vec<Segment>> {
    let posts = |entry: &Syntax| {
        let send = match entry {
            Syntax::Map(entries) => entries
                .iter()
                .find(|(key, _)| member(key) == Some("assert"))
                .map(|(_, send)| send),
            other => Some(other),
        };
        send.and_then(|send| match send {
            Syntax::Application(relation, _) => match &**relation {
                Syntax::Reference(name) => Some(name.as_str()),
                other => other.as_label(),
            },
            _ => None,
        }) == Some(command)
    };
    match markup {
        Syntax::Tuple(items) => items.iter().enumerate().find_map(|(index, item)| {
            let inside = match item {
                Syntax::Map(entries) if index == 1 => {
                    entries.iter().enumerate().find_map(|(at, (key, entry))| {
                        let handler = matches!(key, Syntax::Reference(name)
                            if name.strip_prefix("on/") == Some(kind));
                        (handler && posts(entry)).then(|| vec![Segment::Value(at)])
                    })
                }
                other => handler_at(other, kind, command),
            }?;
            let mut path = vec![Segment::Item(index)];
            path.extend(inside);
            Some(path)
        }),
        Syntax::Application(operator, operand) if matches!(&**operator, Syntax::Reference(word) if word == crate::pattern::REST) => {
            operand.items.iter().enumerate().find_map(|(index, item)| {
                let mut path = vec![Segment::Item(index)];
                path.extend(handler_at(item, kind, command)?);
                Some(path)
            })
        }
        _ => None,
    }
}

/// The paths into an event a handler's field may read: what a page
/// gives of an event, and nothing past it (`view::markup`, `readable`).
pub(crate) const EVENT_READS: &str = "`.target.value`, `.currentTarget.value`, \
                                      `.target.checked`, `.currentTarget.checked`, `.key`, \
                                      `.timeStamp`, `.submitter.value`, \
                                      `.currentTarget.elements.<name>.value`, and `.detail` \
                                      and a path under it";

/// `markup` with each handler in it, an attribute `:on<kind>` holding a
/// send, `(:todo/rename! {:item ?todo :title .target.value})`, or the
/// send beside what the page does with the event, `{:assert SEND
/// :prevent-default true :stop-propagation true}`, or what the page does
/// alone, posting nothing, `{:prevent-default true}`, written as the event
/// of a template, `:on/<kind> (todo/rename! item: ?todo title:
/// .target.value)`. A field is a variable of the row, a value, or a path
/// into the event of [`EVENT_READS`]. Anything else under an `on…`
/// attribute is refused: a page would run it. A repeat is looked
/// through.
fn events(markup: &Syntax) -> Result<Syntax, Error> {
    match markup {
        Syntax::Application(operator, operand) if crate::view::shape::spread::is_rows(markup) => {
            Ok(Syntax::Application(
                operator.clone(),
                Parameters {
                    items: operand.items.iter().map(events).collect::<Result<_, _>>()?,
                    terms: operand.terms.clone(),
                },
            ))
        }
        Syntax::Tuple(items) => {
            let mut lowered = Vec::with_capacity(items.len());
            for (index, item) in items.iter().enumerate() {
                lowered.push(match (index, item) {
                    (1, Syntax::Map(entries)) => Syntax::Map(
                        entries
                            .iter()
                            .map(|(key, value)| match key {
                                Syntax::Reference(name)
                                    if name.len() > 2 && name.starts_with("on") =>
                                {
                                    let kind = kind(name)?;
                                    Ok((
                                        Syntax::Reference(format!("on/{kind}")),
                                        handler(name, value)?,
                                    ))
                                }
                                _ => Ok((key.clone(), value.clone())),
                            })
                            .collect::<Result<_, Error>>()?,
                    ),
                    _ => events(item)?,
                });
            }
            Ok(Syntax::Tuple(lowered))
        }
        other => Ok(other.clone()),
    }
}

/// The kind of event a handler under `:{name}` binds, `click` of
/// `onclick`. The key is spelled as HTML spells it: the retired
/// `:on/click`, and `:on-click` and `:onClick`, which would bind a kind
/// no page fires, are refused naming the key to write
/// (`design/views/event-bindings.md`, §1). `on/<kind>` is the event of a
/// template, what this lowering writes, never what an author does.
fn kind(name: &str) -> Result<&str, Error> {
    let kind = &name[2..];
    if kind.starts_with(['/', '-']) || kind.chars().any(|c| c.is_ascii_uppercase()) {
        let instead = kind.trim_start_matches(['/', '-']).to_ascii_lowercase();
        return Err(Error::EventKey(format!(":{name}"), format!(":on{instead}")));
    }
    Ok(kind)
}

/// The event a handler under `:{name}` is, as a template writes it.
fn handler(name: &str, value: &Syntax) -> Result<Syntax, Error> {
    let refused = || {
        Error::Refused(format!(
            ":{name} {value}: a handler is a send, `:{name} (:todo/rename! {{:item ?todo :title \
             .target.value}})`, or a send under `:assert` beside `:prevent-default` and \
             `:stop-propagation`, `:{name} {{:assert (:todo/add! {{:title \
             .currentTarget.elements.title.value}}) :prevent-default true}}`"
        ))
    };
    let options = || {
        Error::Handler(
            format!(":{name} {value}"),
            format!(
                "an event's options hold the send it posts under `:assert`, and beside it only \
                 `:prevent-default` and `:stop-propagation`, each `true` or `false`, `:{name} \
                 {{:assert (:todo/add! {{:title .currentTarget.elements.title.value}}) \
                 :prevent-default true}}`"
            ),
        )
    };
    if let Syntax::Map(entries) = value {
        let mut lowered = Vec::new();
        let (mut sent, mut does) = (false, false);
        for (key, entry) in entries {
            match (member(key), entry) {
                (Some("assert"), send) if !sent => {
                    sent = true;
                    lowered.push((key.clone(), handler(name, send)?));
                }
                (
                    Some("prevent-default" | "stop-propagation"),
                    Syntax::Constant(dialog_corpus::Value::Boolean(flag)),
                ) => {
                    does |= *flag;
                    lowered.push((key.clone(), entry.clone()));
                }
                _ => return Err(options()),
            }
        }
        // Posting nothing, a handler says what the page does with the
        // event: `{:prevent-default true}` on `dragover` lets a drop land.
        if !sent && !does {
            return Err(Error::Inert(format!(":{name} {value}")));
        }
        return Ok(Syntax::Map(lowered));
    }
    let Syntax::Application(relation, operand) = value else {
        return Err(refused());
    };
    let Some(command) = relation.as_label().filter(|command| command.contains('/')) else {
        return Err(refused());
    };
    if !operand.items.is_empty() {
        return Err(refused());
    }
    for (label, term) in &operand.terms {
        match term {
            Syntax::Variable(_) | Syntax::Constant(_) => {}
            Syntax::Reference(path) if path.starts_with('.') => {
                let steps: Vec<String> = path[1..].split('.').map(str::to_string).collect();
                let instead = match steps.iter().any(String::is_empty) && path != "." {
                    true => Some(format!(
                        "it has an empty step: a path into the event is its steps, each after \
                         a `.`, and a field reads {EVENT_READS}"
                    )),
                    false => crate::view::markup::unreadable(label, &steps),
                };
                if let Some(instead) = instead {
                    return Err(Error::EventRead(
                        format!(":{name} {label}: `{path}`"),
                        instead,
                    ));
                }
            }
            other => {
                return Err(Error::Refused(format!(
                    ":{name}: {label}: {other} is no variable, value or path into the event"
                )));
            }
        }
    }
    Ok(Syntax::Application(
        Box::new(Syntax::Reference(command.to_string())),
        Parameters {
            items: Vec::new(),
            terms: operand.terms.clone(),
        },
    ))
}
