//! A view whose markup repeats a part, or places the markup of another
//! such view, is sugar for a rule whose head holds its markup
//! (`design/views/differential-subscriptions.md`, §6 stage 4):
//!
//! ```clj
//! (view (cfg:list :todo/list {:html ?html})
//!   (?todo :todo/title ?title)
//!   (?html = [:ul (... [:li {:onclick (:todo/pick! {:item ?todo})} ?title]
//!                     key: ?todo)]))
//! ; is the view
//! (view (cfg:list :todo/list
//!         {:html [:ul (... [:li {:on/click (todo/pick! item: ?todo)} ?title]
//!                          key: ?todo)]})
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

/// The variables of `tree`.
fn names(tree: &Syntax) -> BTreeSet<String> {
    let mut found = Vec::new();
    tree.variables(&mut found);
    found.into_iter().collect()
}

/// The relation a view reads by `premise`, where it reads a view kept as
/// a shape, with the variables the read binds.
fn called(premise: &Syntax, relations: &Relations) -> Option<BTreeSet<String>> {
    let (_, relation, value) = fact_parts(premise)?;
    let name = relation.as_label()?;
    relations.view(name).then(|| names(&value))
}

/// `tree`, a `view` whose markup repeats a part or places the markup of
/// a view of `relations` kept as a shape, as the view whose head holds
/// its markup ([`inlined`]); `None` for any other form, which expands as
/// it is.
pub(crate) fn shaped(tree: &Syntax, relations: &Relations) -> Result<Option<Syntax>, Refusal> {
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
    // The attributes written after the head, each a key and its value.
    let mut from = 1;
    while from + 1 < items.len() && !matches!(items[from], Syntax::Application(..)) {
        from += 2;
    }
    let Some((head, premises)) = inlined(head, &items[from..], relations)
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
/// markup, `(?h = MARKUP)`, repeats a part or places the markup of a view
/// of `relations` kept as a shape: the head with the markup in it, each
/// handler the event a page posts ([`events`]), and the premises but the
/// markup's. `None` where it does neither; a refusal says the premise it
/// is of, by its index.
pub(crate) fn inlined(
    head: &Syntax,
    premises: &[Syntax],
    relations: &Relations,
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
    let placed = names(markup);
    let calls = premises
        .iter()
        .filter_map(|premise| called(premise, relations))
        .any(|bound| !bound.is_disjoint(&placed));
    if !crate::view::shape::repeats(markup) && !calls {
        return Ok(None);
    }
    let lowered = events(markup).map_err(|error| (at, error))?;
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

/// The short name of the relation `tree`, a view kept as a shape,
/// derives.
pub(crate) fn relation(tree: &Syntax) -> Option<&str> {
    let (_, relation, _) = fact_parts(tree.operand()?.items.first()?)?;
    relation.as_label()
}

/// Whether every event the markup of `tree`, a view [`shaped`], binds
/// posts a command of `relations`, with every field of it and no other:
/// asked once the document's commands are declared.
pub(crate) fn commands(tree: &Syntax, relations: &Relations) -> Result<(), Refusal> {
    let at = |error| (vec![Segment::Item(0)], error);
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
    match entries.iter().find(|(key, _)| member(key) == Some("html")) {
        Some((_, markup)) => posted(markup, relations).map_err(at),
        None => Ok(()),
    }
}

/// Every event `markup` binds posts a command of `relations`, with every
/// field of it and no other.
fn posted(markup: &Syntax, relations: &Relations) -> Result<(), Error> {
    let node = crate::view::shape(&crate::view::shape::unrepeated(markup))?;
    for event in crate::view::events(&node) {
        let claimed: Vec<BTreeSet<String>> = relations
            .claims(&event.command)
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
                event.kind, event.command
            )));
        }
        let given: BTreeSet<String> = event
            .fields
            .iter()
            .map(|(label, _)| label.clone())
            .collect();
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
            event.command,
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
/// :prevent-default true :stop-propagation true}`, written as the event
/// of a template, `:on/<kind> (todo/rename! item: ?todo title:
/// .target.value)`. A field is a variable of the row, a value, or a path
/// into the event of [`EVENT_READS`]. Anything else under an `on…`
/// attribute is refused: a page would run it. A repeat is looked
/// through.
fn events(markup: &Syntax) -> Result<Syntax, Error> {
    match markup {
        Syntax::Application(operator, operand) if matches!(&**operator, Syntax::Reference(word) if word == crate::pattern::REST) => {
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
        let mut sent = false;
        for (key, entry) in entries {
            match (member(key), entry) {
                (Some("assert"), send) if !sent => {
                    sent = true;
                    lowered.push((key.clone(), handler(name, send)?));
                }
                (
                    Some("prevent-default" | "stop-propagation"),
                    Syntax::Constant(dialog_corpus::Value::Boolean(_)),
                ) => lowered.push((key.clone(), entry.clone())),
                _ => return Err(refused()),
            }
        }
        if !sent {
            return Err(refused());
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
