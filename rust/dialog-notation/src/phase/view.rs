//! A view is sugar for a rule whose head holds its markup, whether the
//! markup repeats a part, places the markup of another view, or neither
//! (`design/views/differential-subscriptions.md`, §6 stages 4 and 5):
//!
//! ```clj
//! (view (cfg:list :todo/list {:html ?html})
//!   (?todo :todo/title ?title)
//!   (?html = [:ul ... #{[:li {:onclick (:todo/pick! {:item ?todo})} ?title]}]))
//! ; is the view
//! (view (cfg:list :todo/list
//!         {:html [:ul ... #{[:li {:on/click (todo/pick! item: ?todo)} ?title]}]})
//!   (?todo :todo/title ?title))
//! ```
//!
//! which expands as any `view` does, to one rule, and is kept as the
//! shape of its value ([`crate::view::shape`]): a select of it answers
//! the fold of its subscription, and a view that places its markup calls
//! it. A handler is the event the page posts, written as a template
//! writes it, `:on/<kind>`: the command is built where the event fires,
//! from the row as it is then ([`events`]). Each command a handler sends
//! is a command the document declares, given every field it declares and
//! no other.

use std::collections::BTreeSet;

use crate::Error;
use crate::syntax::{Parameters, Syntax};
use crate::written::Segment;

use super::claim::{Relations, Type};
use super::{Refusal, fact_parts, formula_parts, member};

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

/// Where among `premises` the one constraint that binds `html` to markup
/// is, `(?html = [:ul …])`; `None` where there is none, or several.
fn markup_at(premises: &[Syntax], html: &str) -> Option<usize> {
    let mut found = premises.iter().enumerate().filter(|(_, premise)| {
        matches!(formula_parts(premise),
            Some((Syntax::Variable(left), "=", _)) if left == html)
    });
    match (found.next(), found.next()) {
        (Some((at, _)), None) => Some(at),
        _ => None,
    }
}

/// `tree`, a `view`, as the view whose head holds its markup
/// ([`inlined`]); `None` for any other form, which expands as it is.
pub(crate) fn shaped(tree: &Syntax) -> Result<Option<Syntax>, Refusal> {
    if tree.applies() != Some("view") {
        return Ok(None);
    }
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
    // The attributes written after the head, each a key and its value.
    let mut from = 1;
    while from + 1 < items.len() && !matches!(items[from], Syntax::Application(..)) {
        from += 2;
    }
    let Some((head, premises)) = inlined(head, &items[from..])
        .map_err(|(at, error)| (vec![Segment::Item(from + at)], error))?
    else {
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
    let Some(at) = markup_at(premises, html) else {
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
        .unwrap_or_else(|| vec![Segment::Item(0)]);
    let at = |error| (place.clone(), error);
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
    match entries.iter().find(|(key, _)| member(key) == Some("html")) {
        Some((_, markup)) => posted(markup, relations, &optional).map_err(at),
        None => Ok(()),
    }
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
) -> Result<(), Error> {
    let node = crate::view::shape(&crate::view::shape::unrepeated(markup))?;
    for event in crate::view::events(&node) {
        // An event that posts nothing, `{:prevent-default true}`, has no
        // command to check.
        let Some(command) = &event.command else {
            continue;
        };
        let claimed: Vec<BTreeSet<String>> = relations
            .claims(command)
            .iter()
            .filter(|claim| claim.command)
            .map(|claim| match &claim.value {
                Type::Record(fields) => fields.iter().map(|(name, _)| name.clone()).collect(),
                _ => BTreeSet::new(),
            })
            .collect();
        if claimed.is_empty() {
            return Err(Error::Refused(format!(
                ":on/{} posts {}, which is no command declared",
                event.kind, command
            )));
        }
        let given: BTreeSet<String> = event
            .fields
            .iter()
            .map(|(label, _)| label.clone())
            .collect();
        if let Some(claim) = relations
            .claims(command)
            .iter()
            .filter(|claim| claim.command)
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
            let empty = event.fields.iter().find_map(|(label, input)| match input {
                crate::view::Input::Variable(name) if optional.contains(name) => claim
                    .iter()
                    .find(|(field, kind)| field == label && !kind.optional)
                    .map(|_| (label, name)),
                _ => None,
            });
            if let Some((label, name)) = empty {
                return Err(Error::Unfilled(
                    event.kind.clone(),
                    command.clone(),
                    label.clone(),
                    name.clone(),
                ));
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
        return Err(Error::Refused(format!(
            ":on{} sends :{}: a handler gives every field its command declares and no other, \
             {}; {why}",
            event.kind,
            command,
            said(&declared.iter().collect::<Vec<_>>())
        )));
    }
    Ok(())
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
                                    if name.len() > 2
                                        && name.starts_with("on")
                                        && !name.starts_with("on/") =>
                                {
                                    Ok((
                                        Syntax::Reference(format!("on/{}", &name[2..])),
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
                _ => return Err(refused()),
            }
        }
        // Posting nothing, a handler says what the page does with the
        // event: `{:prevent-default true}` on `dragover` lets a drop land.
        if !sent && !does {
            return Err(Error::Refused(format!(
                ":{name} {value}: a handler posting nothing says what the page does with the \
                 event, `:{name} {{:prevent-default true}}`; one that posts holds its send \
                 under `:assert`"
            )));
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
                let steps: Vec<&str> = path[1..].split('.').collect();
                let readable = steps.iter().all(|step| !step.is_empty())
                    && matches!(
                        steps.as_slice(),
                        ["target" | "currentTarget", "value" | "checked"]
                            | ["key"]
                            | ["timeStamp"]
                            | ["submitter", "value"]
                            | ["currentTarget", "elements", _, "value"]
                            | ["detail", ..]
                    );
                if !readable {
                    return Err(Error::Refused(format!(
                        ":{name}: {label}: `{path}` is no read a page gives of an event: a field \
                         reads {EVENT_READS}"
                    )));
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
