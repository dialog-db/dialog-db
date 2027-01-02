//! The display macro of HTML, `view/html`: a page's view, its markup
//! and the handlers in it checked against what a page does, expanded to
//! a `concept` whose head holds its markup
//! (`design/views/differential-subscriptions.md`, §6 stages 4 and 5):
//!
//! ```clj
//! (view/html (cfg:list :todo/list ?html)
//!   (?todo :todo/title ?title)
//!   (?html = [:ul ... (distinct [:li {:onclick (:todo/pick! {:item ?todo})} ?title])]))
//! ```
//!
//! Its head holds the markup itself, `[:ul …]`, or a variable a premise
//! binds to it, as here; the macro puts it under the key its driver
//! recognises, `{:html …}`, which a select reads, `(select (cfg:list
//! :todo/list {:html ?h}))`. A premise may bind it by reading another
//! view, `(cfg:list :todo/all ?html)`, whose markup is then this one's.
//! A head written with a record is refused as
//! no markup, and a variable no premise binds to markup,
//! `Error::Unmarked`. It expands to the concept whose premise binds the
//! markup, each handler lowered to the event of a template,
//! `(rule (deduce (cfg:list :todo/list {:html ?html})) (?todo :todo/title
//! ?title) (?html = [:ul ... (distinct [:li {:on/click (todo/pick! {:item ?todo})}
//! ?title])]))`, which the concept's `markup` rule puts in its head, and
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

use dialog_query::type_system::Primitive;
use dialog_query::types::Type as ValueType;

use crate::Error;
use crate::syntax::{Parameters, Syntax, WHILE};
use crate::view::shape::ShapeError;
use crate::written::{Path, Segment};

use super::claim::{Claim, Relations, Type};
use super::expand::Macro;
use super::{Refusal, fact_parts, formula_parts, is_fact, member};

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
        // The markup stays where it is written: a rule puts a list an
        // `=` binds a field of its head to in the head (`syntax-bound`),
        // a rule written by hand as much as this.
        Ok(Syntax::Application(
            Box::new(Syntax::Reference(WHILE.into())),
            operand,
        ))
    }

    fn check(&self, form: &Syntax, relations: &Relations) -> Result<(), Refusal> {
        match self.refusals(form, relations).into_iter().next() {
            Some(refusal) => Err(refusal),
            None => Ok(()),
        }
    }

    fn refusals(&self, form: &Syntax, relations: &Relations) -> Vec<Refusal> {
        if let Some(refusal) = passes_none_on(form, relations) {
            return vec![refusal];
        }
        let view = spread(form)
            .and_then(|spread| keyed(&spread))
            .and_then(|read| Ok((inline(&read).map_err(unkeyed)?, read)));
        match view {
            Ok((Some(view), read)) => commands(&view, &read, relations)
                .into_iter()
                .map(unkeyed)
                .collect(),
            Ok((None, _)) => Vec::new(),
            Err(refusal) => vec![refusal],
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
/// variable a premise reads as another view's markup, `(?p :app/list ?h)`,
/// passes that view on. A variable no premise binds to markup, bound by
/// nothing, to a value or another variable, or only under `unless`, is
/// refused, [`Error::Unmarked`]: the view would draw nothing.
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
    if let Some(refused) = crate::view::shape::outermost(value) {
        return Err((at_value, refused.into()));
    }
    // The read of the view this one passes on, where it does.
    let mut passed = None;
    match value {
        Syntax::Tuple(_) => {}
        Syntax::Variable(variable) => {
            let mut bound = false;
            // The markup a premise binds the variable to: one `=` among
            // the premises, after the attributes written after the head.
            let mut from = 1;
            while from + 1 < operand.items.len() && operand.items[from].as_label().is_some() {
                from += 2;
            }
            let premises = operand.items.get(from..).unwrap_or_default();
            if let Ok(None) = super::expand::word::conclude::bound_at(variable, premises) {
                passed = passed_on(variable, premises).map(|(at, read)| (from + at, read));
            } else {
                bound = true;
            }
            if !bound && passed.is_none() {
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
    if let Some((at, read)) = passed {
        items[at] = read;
    }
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

/// The one of `premises` that reads the view whose markup `variable` is,
/// `(?s :hub/view ?v)`, by its index, as it reads the markup itself, `(?s
/// :hub/view {:html ?v})`, however it is written; `None` where another
/// premise names the variable too, since a page draws one view's markup.
fn passed_on(variable: &str, premises: &[Syntax]) -> Option<(usize, Syntax)> {
    let mut named = Vec::new();
    premises
        .iter()
        .for_each(|premise| premise.variables(&mut named));
    if named.iter().filter(|name| *name == variable).count() > 1 {
        return None;
    }
    premises.iter().enumerate().find_map(|(at, premise)| {
        let (Some(subject), relation, value) = fact_parts(premise)? else {
            return None;
        };
        relation.as_label().filter(|name| !name.ends_with('*'))?;
        match &value {
            Syntax::Variable(name) if name == variable => {}
            value if html_of(value) == Some(variable) => return Some((at, premise.clone())),
            _ => return None,
        }
        let mut read = premise.operand()?.clone();
        *read.items.get_mut(1)? = Syntax::Map(vec![(Syntax::Reference("html".into()), value)]);
        let read = Syntax::Application(Box::new(subject.clone()), read);
        Some((at, read))
    })
}

/// The refusal of `view` where it passes on ([`passed_on`]) what a page
/// doesn't draw: what no rule concludes as markup, the value of a relation of
/// another type or one that facts alone hold, and a view that comes, through
/// any others, to read this one, [`ShapeError::Recursive`], as neither would
/// have markup.
fn passes_none_on(view: &Syntax, relations: &Relations) -> Option<Refusal> {
    let operand = view.operand()?;
    let head = operand.items.first()?;
    let (_, own, Syntax::Variable(variable)) = fact_parts(head)? else {
        return None;
    };
    let premises = &operand.items[1..];
    if !matches!(
        super::expand::word::conclude::bound_at(&variable, premises),
        Ok(None)
    ) {
        return None;
    }
    let (at, read) = passed_on(&variable, premises)?;
    let (_, relation, _) = fact_parts(&read)?;
    let claims = relations.claims(relation.as_label()?);
    let markup = |claim: &Claim| {
        let held = match claim.value() {
            Type::Any => true,
            Type::Record(members) => members.iter().any(|(member, _)| member == "html"),
            _ => false,
        };
        held && relations.derived_write(&claim.the, &read).is_some()
    };
    let owned = relations.claims(own.as_label()?);
    if owned.iter().any(|own| {
        claims
            .iter()
            .any(|read| relations.reads(&read.the, &own.the))
    }) {
        let refused = ShapeError::Recursive {
            premise: premises[at].to_string(),
            relation: own.to_string(),
        };
        return Some((vec![Segment::Item(at + 1)], refused.into()));
    }
    // A name no claim declares is refused as that.
    (!claims.is_empty() && !claims.iter().any(markup)).then(|| {
        (
            vec![Segment::Item(0), Segment::Item(1)],
            Error::Unmarked(head.to_string(), variable),
        )
    })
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
/// (`super::expand::word::conclude::bound_at`): the view expands to that
/// concept.
pub(crate) fn markup_at(
    value: &Syntax,
    premises: &[Syntax],
) -> Result<Option<usize>, (usize, Error)> {
    match html_of(value) {
        Some(html) => super::expand::word::conclude::bound_at(html, premises),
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
pub(crate) fn commands(tree: &Syntax, written: &Syntax, relations: &Relations) -> Vec<Refusal> {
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
        return Vec::new();
    };
    let Syntax::Map(entries) = &value else {
        return Vec::new();
    };
    let mut optional = BTreeSet::new();
    // A variable a read binds outside any `(option …)` has a value in
    // every row, whatever else reads it optional.
    let mut required = BTreeSet::new();
    for premise in tree
        .operand()
        .map(|operand| &operand.items[1..])
        .unwrap_or_default()
    {
        optionally(premise, false, &mut optional, &mut BTreeSet::new());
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
    // Arithmetic whose operands are no one kind of number is refused at
    // the formula, before what it makes is checked where it is sent.
    let at_premises = |found: Vec<(Syntax, Error)>| -> Vec<Refusal> {
        let at = |formula: &Syntax| {
            premises
                .iter()
                .position(|premise| premise == formula)
                .map(|at| vec![Segment::Item(at + 1)])
                .unwrap_or_default()
        };
        found
            .into_iter()
            .map(|(formula, error)| (at(&formula), error))
            .collect()
    };
    let misfits = at_premises(arithmetic_misfit(premises, &[], relations));
    if !misfits.is_empty() {
        return misfits;
    }
    if let Some((_, markup)) = entries.iter().find(|(key, _)| member(key) == Some("html")) {
        let refused: Vec<Refusal> = posted(markup, relations, &optional, premises)
            .into_iter()
            .map(|(inside, error)| ([place.as_slice(), &inside].concat(), error))
            .collect();
        if !refused.is_empty() {
            return refused;
        }
    }
    // Arithmetic not of one number type is refused once what it sends is
    // checked.
    let sent = entries
        .iter()
        .find(|(key, _)| member(key) == Some("html"))
        .map(|(_, markup)| sends(markup, relations))
        .unwrap_or_default();
    at_premises(arithmetic_mixed(premises, &[], &[], &sent, relations))
}

/// What a variable a handler sends holds, as the view's premises bind
/// it ([`bound_types`]): checked against the command's field
/// ([`fits`]), so a send the field holds none of is refused at check,
/// not when the page posts it.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Bound {
    /// A value of a type: what a claim gives a fact's value or a
    /// record's member, what an election of it, `(max ?n)`, elects, or
    /// what a formula or a count makes.
    Typed(Type),
    /// The set of distinct values `(distinct ?s)` gathers: a field of
    /// `any` holds it, and no other.
    Set,
    /// A value written out, `(?n = :foo)`: of its own kind, a keyword an
    /// entity.
    Written(Syntax),
    /// A number of no kind the check can tell, what arithmetic makes of
    /// an operand read as `any`: a field of a number type or of `any`
    /// holds it, and no other.
    Number,
    /// A float no claim reads: what a quotient makes of operands of no
    /// float type, `?n / 2` (the maintainer, 2026-12-15: "it probably
    /// should be inferred as float even if it's / 2"), and arithmetic of
    /// such floats and numbers written out. A field of `float` or of `any`
    /// holds it.
    Float,
    /// A value of each of the types, two or more: what a variable read
    /// by facts of claims of different types holds, `(?p :src/any ?x)
    /// (?p :src/f ?x)` a `float`, as every one of them reads it. A field
    /// holds it where it holds a value of each.
    All(Vec<Type>),
    /// What several premises of which none reads the variable bind it to,
    /// two or more, each a tie, a formula or a fold: `(?n = ?a) (?n =
    /// ?b)`. It holds a value of each, so each is checked, and what holds
    /// of any one of them alone is not said of the variable. None of them
    /// is a `Tied` or an `All`, and they are in one order whatever order
    /// the premises are in ([`met`]).
    Tied(Vec<Bound>),
}

impl Bound {
    /// The engine's types a value of it may be of. `None` where the check
    /// cannot tell.
    fn kinds(&self) -> Option<Primitive> {
        let all = |each: Vec<Option<Primitive>>| {
            let mut told = each.into_iter().flatten();
            let first = told.next()?;
            told.try_fold(first, Primitive::meet_values)
        };
        match self {
            Bound::Typed(kind) => {
                let kind = crate::compile::kind_of(kind).ok()?;
                Some(kind.primitive_part().required())
            }
            Bound::Set => None,
            Bound::Number => Some(Primitive::NUMBERS),
            Bound::Float => Some(Primitive::singleton(ValueType::Float)),
            Bound::All(kinds) => {
                let typed = |kind: &Type| Bound::Typed(kind.clone()).kinds();
                all(kinds.iter().map(typed).collect())
            }
            Bound::Tied(each) => all(each.iter().map(Bound::kinds).collect()),
            Bound::Written(Syntax::Constant(value)) => Some(value.data_type().into()),
            Bound::Written(value) if super::is_symbol(value) => {
                Some(Primitive::singleton(ValueType::Symbol))
            }
            Bound::Written(value) => super::typed_number(value).map(|_| Primitive::NUMBERS),
        }
    }

    /// What it is, as a sentence says it of a value: `a number`, `an entity`.
    fn named(&self) -> String {
        let keyword = match self {
            Bound::Typed(Type::Keyword | Type::Enum(_)) => true,
            written => written.said() == "keyword",
        };
        let is = |kind| self.kinds() == Some(Primitive::singleton(kind));
        let numbers = |kinds: Primitive| kinds.intersect(Primitive::NUMBERS) == Some(kinds);
        match self.kinds() {
            _ if keyword => "a keyword".into(),
            Some(kinds) if numbers(kinds) => "a number".into(),
            _ if is(ValueType::String) => "a text".into(),
            _ if is(ValueType::Entity) => "an entity".into(),
            _ if is(ValueType::Boolean) => "a boolean".into(),
            _ if is(ValueType::Symbol) => "a symbol".into(),
            _ => self.said(),
        }
    }

    /// What it is, as a refusal names it: a type as a claim writes it,
    /// or the kind of a value written out.
    pub(crate) fn said(&self) -> String {
        use dialog_corpus::Value;
        match self {
            Bound::Typed(kind) => kind.form().to_string(),
            Bound::Set => "a set".into(),
            Bound::Number => "a number".into(),
            Bound::Float => "float".into(),
            Bound::All(kinds) => kinds
                .iter()
                .map(|kind| kind.form().to_string())
                .collect::<Vec<_>>()
                .join(" and "),
            Bound::Tied(each) => each
                .iter()
                .map(Bound::said)
                .collect::<Vec<_>>()
                .join(" and "),
            Bound::Written(value) => match value {
                Syntax::Constant(Value::String(_)) => "text",
                Syntax::Constant(Value::Boolean(_)) => "boolean",
                Syntax::Constant(Value::UnsignedInt(_)) => "natural",
                Syntax::Constant(Value::SignedInt(_)) => "integer",
                Syntax::Constant(Value::Float(_) | Value::Decimal(_)) => "float",
                Syntax::Constant(Value::Bytes(_)) => "bytes",
                Syntax::Constant(Value::Symbol(_)) => "symbol",
                Syntax::Constant(Value::Entity(_)) if value.as_label().is_some() => "keyword",
                Syntax::Constant(Value::Entity(_)) => "entity",
                Syntax::Tuple(_) => "a list",
                Syntax::Map(_) if crate::select::is_set(value) => "a set",
                _ if super::is_symbol(value) => "symbol",
                // `(natural 1)`.
                _ if let Some((word, _)) = super::typed_number(value) => word,
                _ => "a record",
            }
            .into(),
        }
    }
}

/// What a variable holds that several premises bind, each to one of
/// `bounds`: a value of each. The types among them are the types a
/// variable read as each holds, so a tie and a read say one thing
/// ([`super::resolve::met_types`]): each once, `any` left out, and the
/// number types kept to the narrowest. A bound that is no type stands
/// beside them. `None` of no bound.
pub(crate) fn met(bounds: Vec<Bound>) -> Option<Bound> {
    let first = bounds.first()?;
    if bounds.iter().all(|bound| bound == first) {
        return bounds.into_iter().next();
    }
    let mut kinds = Vec::new();
    // By what each is said as, and then by its form with no variable
    // named, which no name and no order changes.
    let mut others = BTreeMap::new();
    let mut open = bounds;
    while let Some(bound) = open.pop() {
        match bound {
            Bound::Typed(kind) => kinds.push(kind),
            Bound::All(several) => kinds.extend(several),
            Bound::Tied(each) => open.extend(each),
            Bound::Set | Bound::Number | Bound::Float | Bound::Written(_) => {
                let form = match &bound {
                    Bound::Written(value) => super::fold::unnamed(value).to_string(),
                    _ => String::new(),
                };
                others.insert((bound.said(), form), bound);
            }
        }
    }
    let mut kinds = super::resolve::met_types(kinds);
    if !others.is_empty() {
        kinds.retain(|kind| !matches!(kind, Type::Any));
    }
    kinds.sort_by_key(|kind| kind.form().to_string());
    let mut each: Vec<Bound> = kinds
        .into_iter()
        .map(Bound::Typed)
        .chain(others.into_values())
        .collect();
    match each.len() {
        0 | 1 => each.pop(),
        _ => Some(Bound::Tied(each)),
    }
}

/// Every way to take, for each variable among `terms`, one of what
/// `each` says it holds; a variable it says nothing of is in none. What
/// arithmetic of a variable several premises bind is checked as, and
/// makes, is what it is for every one of them.
fn choices<T: Clone>(terms: &[&Syntax], each: impl Fn(&str) -> Vec<T>) -> Vec<BTreeMap<String, T>> {
    let variables: BTreeSet<&String> = terms
        .iter()
        .filter_map(|term| match term {
            Syntax::Variable(variable) => Some(variable),
            _ => None,
        })
        .collect();
    let mut choices = vec![BTreeMap::new()];
    for variable in variables {
        let each = each(variable);
        if each.is_empty() {
            continue;
        }
        choices = choices
            .into_iter()
            .flat_map(|choice| {
                each.iter().map(move |one| {
                    let mut choice = choice.clone();
                    choice.insert(variable.clone(), one.clone());
                    choice
                })
            })
            .collect();
    }
    choices
}

/// What arithmetic takes `bound` as, one at a time: `bound`, or each of
/// what several premises bind ([`Bound::Tied`]), one value written out of
/// each kind, so a variable tied to many is taken as few. A variable tied
/// to two values that are no one value is refused where the premises are
/// read, whatever arithmetic makes of either.
fn taken(bound: &Bound) -> Vec<Bound> {
    let Bound::Tied(each) = bound else {
        return vec![bound.clone()];
    };
    let mut said = BTreeSet::new();
    each.iter()
        .filter(|one| said.insert(one.said()))
        .cloned()
        .collect()
}

/// [`formula_result`], of arithmetic with an operand several premises
/// bind ([`Bound::Tied`]) what it makes of each.
fn formula_results(
    name: &str,
    input: &Syntax,
    types: &BTreeMap<String, Bound>,
    settled: bool,
) -> Option<Bound> {
    let operands: Vec<&Syntax> = operands(input)
        .into_iter()
        .map(|(_, operand)| operand)
        .collect();
    let tied = operands.iter().any(|operand| {
        matches!(operand, Syntax::Variable(variable)
            if matches!(types.get(variable), Some(Bound::Tied(_))))
    });
    if !tied || !is_arithmetic(name) {
        return formula_result(name, input, types, settled);
    }
    let made: Option<Vec<Bound>> = choices(&operands, |variable| {
        types.get(variable).map(taken).unwrap_or_default()
    })
    .iter()
    .map(|types| formula_result(name, input, types, settled))
    .collect();
    met(made?)
}

/// How a number of any type is said, among type words
/// ([`values_made`]).
pub(crate) const NUMBER: &str = "a number";

/// The variables `premises` give a value no claim types, each with the
/// place of the premise and the word of the value's type: what a formula
/// makes, and a value written out that a variable is tied to, `(?n = 1)`.
/// Every number type is said as [`NUMBER`]. A value whose type is not known
/// is left out. What a formula reads is typed by written claims alone
/// ([`types_written`]), as a refusal rests on it.
pub(crate) fn values_made(
    premises: &[Syntax],
    relations: &Relations,
) -> Vec<(usize, String, String)> {
    use dialog_corpus::Value;
    if !premises
        .iter()
        .any(|premise| formula_parts(premise).is_some())
    {
        return Vec::new();
    }
    let types = types_written(premises, relations);
    let word = |bound: &Bound| match bound {
        Bound::Number | Bound::Float => Some(NUMBER.to_string()),
        Bound::Typed(kind) => kind.word().map(ToString::to_string),
        // A keyword is an entity.
        Bound::Written(Syntax::Constant(Value::Entity(_))) => Some("entity".to_string()),
        Bound::Written(Syntax::Constant(_)) => Some(bound.said()),
        _ => None,
    };
    premises
        .iter()
        .enumerate()
        .flat_map(|(at, premise)| {
            let made = match formula_parts(premise) {
                Some((Syntax::Variable(_), "=", Syntax::Variable(_))) => Vec::new(),
                Some(
                    (Syntax::Variable(name), "=", value) | (value, "=", Syntax::Variable(name)),
                ) => vec![(name.clone(), Bound::Written(value.clone()))],
                Some((input, formula, Syntax::Variable(name))) => {
                    formula_results(formula, input, &types, true)
                        .map(|bound| vec![(name.clone(), bound)])
                        .unwrap_or_default()
                }
                Some((_, source, Syntax::Map(output))) => source_types(source, output),
                _ => Vec::new(),
            };
            made.into_iter().map(move |(name, bound)| (at, name, bound))
        })
        .filter_map(|(at, name, bound)| {
            let word = match word(&bound)? {
                word if super::claim::number(&word) => NUMBER.to_string(),
                word => word,
            };
            Some((at, name, word))
        })
        .collect()
}

/// The number type `premise`, a formula that is no arithmetic, makes its
/// variable of, a length a natural: Dialog-DB types it so before any row,
/// where what arithmetic makes follows what it is read beside.
pub(crate) fn number_made(premise: &Syntax) -> Option<(&str, String)> {
    let (input, formula, Syntax::Variable(name)) = formula_parts(premise)? else {
        return None;
    };
    if is_arithmetic(formula) || matches!(formula, "=" | "coalesce") {
        return None;
    }
    match formula_results(formula, input, &BTreeMap::new(), true)? {
        Bound::Typed(kind) => Some((name, number(&kind)?.to_string())),
        _ => None,
    }
}

/// The type of what Dialog-DB's formula `name` gives, `is`, from
/// `input`, as the engine declares it (`dialog_query::formula`): every
/// formula a rule of the notation may name, [`crate::compile::ENGINE_FORMULAS`]
/// and `entity-from`, has one; `None` for a name that is no formula,
/// which the compile refuses, and for arithmetic whose inputs are not
/// typed yet ([`arithmetic`]) unless `settled`, once nothing else will
/// type them.
fn formula_result(
    name: &str,
    input: &Syntax,
    types: &BTreeMap<String, Bound>,
    settled: bool,
) -> Option<Bound> {
    let word = |word: &str| Some(Bound::Typed(Type::Word(word.into())));
    match name {
        // A quotient is a float whatever it divides (the maintainer,
        // 2026-12-15: "it probably should be inferred as float even if
        // it's / 2"): `3 / 2` is `1.5`. The compile divides the operands
        // read as floats ([`crate::compile`]).
        "math-quotient" => match reads_float(input, types) {
            true => word("float"),
            false => Some(Bound::Float),
        },
        "math-sum" | "math-product" | "math-modulo" | "math-difference" => {
            Some(match arithmetic(name, input, types, settled)? {
                // The difference is its inputs' kind read as a number
                // that may be below zero: of two naturals an integer, `3
                // - 5` being `-2` (`dialog_query::formula::math::Difference`).
                Arithmetic::Kind(kind)
                    if name == "math-difference" && number_kind(&kind) == "natural" =>
                {
                    Bound::Typed(Type::Word("integer".into()))
                }
                Arithmetic::Kind(kind) => Bound::Typed(Type::Word(kind)),
                Arithmetic::Float => Bound::Float,
                Arithmetic::Computed(value) => Bound::Written(Syntax::Constant(value)),
                Arithmetic::Number => Bound::Number,
            })
        }
        name if number_type_made(name).is_some() => word(number_type_made(name)?),
        // `text-like` gives the text it matched, not whether it did.
        "text-concatenate" | "text-upper-case" | "text-lower-case" | "text-like"
        | "text-suffix" | "text-from" | "position" => word("text"),
        "boolean-and" | "boolean-or" | "boolean-not" => word("boolean"),
        "entity-from" | "layer-memory" => word("entity"),
        // A member of a collection is whatever the collection holds.
        "collection-member" | "collection-concatenate" | "collection-whole" => {
            Some(Bound::Typed(Type::Any))
        }
        _ => None,
    }
}

/// The number type Dialog-DB's formula `name` makes, whatever its input is;
/// `None` for one that makes no number, or one of its operands' type.
pub(crate) fn number_type_made(name: &str) -> Option<&'static str> {
    match name {
        "math-floor" | "math-round" | "math-truncate" => Some("integer"),
        "text-length" | "text-common-suffix-length" | "collection-length" => Some("natural"),
        "float-parse" => Some("float"),
        _ => None,
    }
}

/// Each comparison among `premises`, one under `unless` too, of two sides
/// whose types are known and never ordered, a number and an entity: it holds
/// of nothing, so a rule would answer nothing and an `unless` leave nothing
/// out, and neither would say why ([`Error::Unordered`]).
///
/// Only the check of a text asks this. A stored rule that compares so runs,
/// and matches nothing, as it did.
pub(crate) fn never_ordered(premises: &[Syntax], relations: &Relations) -> Vec<(Syntax, Error)> {
    let compared: Vec<(&Syntax, &Syntax)> = premises
        .iter()
        .flat_map(|premise| {
            let unless = (premise.applies() == Some("unless")).then(|| premise.operand());
            let forms = match unless.flatten() {
                Some(operand) => operand.items.as_slice(),
                None => std::slice::from_ref(premise),
            };
            forms.iter().map(move |form| (premise, form))
        })
        .filter(|(_, form)| matches!(formula_parts(form), Some((_, "<" | "<=" | ">" | ">=", _))))
        .collect();
    if compared.is_empty() {
        return Vec::new();
    }
    let types = types_written(premises, relations);
    let side = |term: &Syntax| match term {
        Syntax::Variable(name) => types.get(name).cloned().or_else(|| {
            // What a fact is of is an entity. A comparison, `(?x > 2)`, has
            // the shape of a fact and is none: its name is no keyword.
            let of = premises.iter().filter_map(|premise| {
                let (of, relation, _) = fact_parts(premise)?;
                relation.as_label().and(of)
            });
            (of.into_iter().any(|of| of == term)).then(|| Bound::Typed(Type::Word("entity".into())))
        }),
        Syntax::Blank => None,
        written => Some(Bound::Written(written.clone())),
    };
    let mut found: Vec<(Syntax, Error)> = Vec::new();
    for (premise, form) in compared {
        let Some((left, _, right)) = formula_parts(form) else {
            continue;
        };
        let (Some(one), Some(other)) = (side(left), side(right)) else {
            continue;
        };
        let (Some(of), Some(with)) = (one.kinds(), other.kinds()) else {
            continue;
        };
        if of.is_ordered_with(with) || found.iter().any(|(refused, _)| refused == premise) {
            continue;
        }
        let said = |term: &Syntax, bound: &Bound| format!("{term} is {}", bound.named());
        let error = Error::Unordered(form.to_string(), said(left, &one), said(right, &other));
        found.push((premise.clone(), error));
    }
    found
}

/// Each formula among `premises`, one under `unless` too, whose result is a
/// value it never makes: written there, `({:of ?x} text-length "a")`, or a
/// number tied to it, `({:of ?x} text-length ?n) (?n = 3.5)`. Said as the
/// author wrote it, where Dialog-DB's inference would name variables of the
/// compile. A number arithmetic does not make is [`arithmetic_mixed`]'s. A
/// value of another kind tied to a result is
/// `super::resolve::read_as_disjoint_types`'s where the formula must hold,
/// and refused here where it is under `unless`, which that check does not
/// ask.
pub(crate) fn made_of_no_such_value(
    premises: &[Syntax],
    relations: &Relations,
) -> Vec<(Syntax, Error)> {
    let root = tied_classes(premises);
    let types = types_written(premises, relations);
    let constants: Vec<(String, &Syntax)> = premises
        .iter()
        .filter_map(|premise| match formula_parts(premise)? {
            (Syntax::Variable(tied), "=", constant @ Syntax::Constant(_))
            | (constant @ Syntax::Constant(_), "=", Syntax::Variable(tied)) => {
                Some((class_of(&root, tied), constant))
            }
            _ => None,
        })
        .collect();
    let mut found = Vec::new();
    for premise in premises {
        let negated = premise.applies() == Some("unless");
        let unless = negated.then(|| premise.operand());
        let formulas = match unless.flatten() {
            Some(operand) => operand.items.as_slice(),
            None => std::slice::from_ref(premise),
        };
        for formula in formulas {
            let Some((input, name, is)) = formula_parts(formula) else {
                continue;
            };
            let made = match (number_type_made(name), is_arithmetic(name)) {
                (Some(word), _) => Some(word.to_string()),
                (None, true) => Some(NUMBER.to_string()),
                (None, false) => match formula_result(name, input, &types, true) {
                    Some(Bound::Typed(Type::Word(word))) if word != "entity" => Some(word),
                    _ => None,
                },
            };
            let Some(made) = made else {
                continue;
            };
            let makes = |constant: &Syntax| match constant {
                Syntax::Constant(value) if numeric(value) => {
                    is_arithmetic(name)
                        || super::claim::number(&made)
                            && super::claim::as_number(&made, value).is_some()
                }
                _ => {
                    made != NUMBER
                        && !super::claim::number(&made)
                        && Type::Word(made.clone()).misfit(constant).is_none()
                }
            };
            let given: Vec<&Syntax> = match is {
                Syntax::Constant(_) => vec![is],
                Syntax::Variable(result) => {
                    let class = class_of(&root, result);
                    let asked = |constant: &Syntax| {
                        negated
                            || super::claim::number(&made)
                                && matches!(constant, Syntax::Constant(value) if numeric(value))
                    };
                    constants
                        .iter()
                        .filter(|(of, constant)| *of == class && asked(constant))
                        .map(|(_, constant)| *constant)
                        .collect()
                }
                _ => continue,
            };
            let wrong = given.into_iter().filter(|constant| !makes(constant));
            if let Some(constant) = wrong.min_by_key(|constant| constant.to_string()) {
                let made = match made.as_str() {
                    NUMBER => made,
                    word => format!("a value of the type {word}"),
                };
                let error = Error::Refused(format!(
                    "{formula} makes {made}, and `{constant}` is none, so it holds of nothing"
                ));
                found.push((premise.clone(), error));
            }
        }
    }
    found
}

/// What Dialog-DB's arithmetic makes of its operands, as the check
/// types it ([`arithmetic`]).
enum Arithmetic {
    /// A number of the type of the operands read from a claim, `natural8`
    /// of `natural8` reads, or of their kind, `natural`, `integer` or
    /// `float`, where they are read as several sizes of it.
    Kind(String),
    /// A float no operand is read from a claim as ([`Bound::Float`]).
    Float,
    /// Of numbers written out alone, the number the engine computes of
    /// them: a literal, which fits where it flows as a number written
    /// there would.
    Computed(dialog_corpus::Value),
    /// A number of no kind the check can tell: an operand is read as
    /// `any`, or as no number. A sum is a number whatever its operands.
    Number,
}

/// The operands of an arithmetic formula's `input`, by the name of its
/// place in the list, or the name it is given by.
fn operands(input: &Syntax) -> Vec<(Option<&str>, &Syntax)> {
    match input {
        Syntax::Map(entries) => entries
            .iter()
            .map(|(key, value)| (member(key), value))
            .collect(),
        Syntax::Tuple(items) => [FIRST, SECOND].into_iter().map(Some).zip(items).collect(),
        other => vec![(Some(FIRST), other)],
    }
}

/// The kind of number, `natural`, `integer` or `float`, a number type
/// word is, whatever its size.
fn number_kind(word: &str) -> &'static str {
    match crate::primitive::sized(word).0 {
        "natural" => "natural",
        "integer" => "integer",
        _ => "float",
    }
}

/// Whether `value` is a whole number that is an integer and no natural, `-1`.
fn below(value: &dialog_corpus::Value) -> bool {
    super::claim::as_number("natural", value).is_none()
        && super::claim::as_number("integer", value).is_some()
}

/// Whether `value` is a number.
fn numeric(value: &dialog_corpus::Value) -> bool {
    use dialog_corpus::Value;
    matches!(
        value,
        Value::UnsignedInt(_) | Value::SignedInt(_) | Value::Float(_) | Value::Decimal(_)
    )
}

/// What Dialog-DB's arithmetic `name` gives of `input`, its operands
/// ([`Arithmetic`]). The operands read from a claim share one kind, a
/// natural beside an integer being one too ([`computed_as`]), and
/// the result is of it, unsized, whatever size the operands were read
/// as: a number written out among them is that kind's, the engine
/// adapting it to the kind exactly (the maintainer, 2026-12-14: "We
/// want to use general inference to decide types"), and one it cannot
/// be, or operands of two kinds, are refused ([`arithmetic_misfit`]).
/// Of numbers written out alone, the number the engine computes of them,
/// which fits where it flows as a number written there does: `2 + 1.0`
/// is 3, a natural, an integer and a float. `None` while an operand is
/// not typed yet, unless `settled`; then it is a number of no kind told.
fn arithmetic(
    name: &str,
    input: &Syntax,
    types: &BTreeMap<String, Bound>,
    settled: bool,
) -> Option<Arithmetic> {
    let mut kind: Option<&'static str> = None;
    // The one type word the operands are read as, `natural8` of two
    // `natural8` reads, where they are read as one.
    let mut word: Option<Option<String>> = None;
    let mut written: Vec<(Option<&str>, &dialog_corpus::Value)> = Vec::new();
    let mut untold = false;
    for (slot, operand) in operands(input) {
        match operand {
            Syntax::Variable(variable) => match types.get(variable) {
                None if settled => untold = true,
                None => return None,
                Some(bound) if number_words(bound).is_some() => {
                    for read in number_words(bound).unwrap_or_default() {
                        let mut this = number_kind(read);
                        let mut read = read.to_string();
                        if let Some(Some(before)) = &word
                            && let Some(both) = computed_as(before, &read)
                        {
                            this = number_kind(&both);
                            word = Some(Some(both.clone()));
                            read = both;
                        } else {
                            // Two kinds are refused at the formula; what it
                            // makes is no kind the check tells.
                            untold |= kind.is_some_and(|before| before != this);
                        }
                        kind = Some(this);
                        word = match word {
                            None => Some(Some(read)),
                            Some(Some(before)) if before == read => Some(Some(before)),
                            Some(_) => Some(None),
                        };
                    }
                }
                Some(Bound::Float) => {
                    untold |= kind.is_some_and(|before| before != "float");
                    kind = Some("float");
                }
                Some(Bound::Written(Syntax::Constant(value))) if numeric(value) => {
                    written.push((slot, value));
                }
                Some(_) => untold = true,
            },
            Syntax::Constant(value) if numeric(value) => written.push((slot, value)),
            _ => untold = true,
        }
    }
    if untold {
        return Some(Arithmetic::Number);
    }
    if kind == Some("float") && !reads_float(input, types) {
        return Some(Arithmetic::Float);
    }
    if let Some(kind) = kind {
        // Of one sized type, the sum is of that type, and a number written
        // out among the operands is read as it. `-1` beside a natural makes
        // it a sum of integers.
        let word = word.flatten().unwrap_or_else(|| kind.to_string());
        let negative = word == "natural" && written.iter().any(|(_, value)| below(value));
        return Some(Arithmetic::Kind(match negative {
            true => "integer".to_string(),
            false => word,
        }));
    }
    Some(computed(name, &written).map_or(Arithmetic::Number, Arithmetic::Computed))
}

/// The variables among `premises` that hold an entity whatever claim
/// fits: a fact's subject, `?p` of `(?p :todo/title ?t)`, the name of the
/// layer a fact is read on, `?l` of `(?p :todo/title* ?t :in ?l)`, and a
/// variable `=` ties to one of these, through as many renamings as
/// there are.
fn entities(premises: &[Syntax]) -> BTreeSet<&str> {
    let mut entities = layers(premises);
    for premise in premises {
        if formula_parts(premise).is_some() {
            continue;
        }
        if let Some((Some(Syntax::Variable(subject)), _, _)) = fact_parts(premise) {
            entities.insert(subject.as_str());
        }
    }
    loop {
        let mut learned = Vec::new();
        for premise in premises {
            if let Some((Syntax::Variable(a), "=", Syntax::Variable(b))) = formula_parts(premise) {
                match (entities.contains(a.as_str()), entities.contains(b.as_str())) {
                    (true, false) => learned.push(b.as_str()),
                    (false, true) => learned.push(a.as_str()),
                    _ => {}
                }
            }
        }
        if learned.is_empty() {
            return entities;
        }
        entities.extend(learned);
    }
}

/// The variables `premises` read a fact's layer into, `(?p :todo/title*
/// ?t :in ?l)`: each an entity, the layer's name.
fn layers(premises: &[Syntax]) -> BTreeSet<&str> {
    let mut layers = BTreeSet::new();
    for premise in premises {
        let Syntax::Application(_, parts) = premise else {
            continue;
        };
        for pair in parts.items.windows(2) {
            if let [label, Syntax::Variable(variable)] = pair
                && label.as_label() == Some("in")
            {
                layers.insert(variable.as_str());
            }
        }
        if let Some(Syntax::Variable(variable)) = parts.terms.get("in") {
            layers.insert(variable.as_str());
        }
    }
    layers
}

/// Whether an operand of an arithmetic formula's `input` is read as a
/// `float`. A float of numbers written out, of naturals or integers
/// divided, or of such floats is not ([`Bound::Float`]).
fn reads_float(input: &Syntax, types: &BTreeMap<String, Bound>) -> bool {
    operands(input).into_iter().any(|(_, operand)| {
        let Syntax::Variable(variable) = operand else {
            return false;
        };
        types
            .get(variable)
            .and_then(number_words)
            .is_some_and(|words| words.contains(&"float"))
    })
}

/// The number Dialog-DB's arithmetic `name` computes of the numbers
/// `written` out, by their slots, as the engine computes it
/// (`dialog_query::formula::number::Numeric`); `None` where it gives no
/// value, a division by zero or an overflow, or the slots are not the
/// formula's.
fn computed(
    name: &str,
    written: &[(Option<&str>, &dialog_corpus::Value)],
) -> Option<dialog_corpus::Value> {
    use dialog_query::formula::number::{Number as _, Numeric};
    let slot = |wanted: &str| {
        written
            .iter()
            .find(|(slot, _)| *slot == Some(wanted))
            .and_then(|(_, value)| Numeric::try_from((*value).clone()).ok())
    };
    let of = slot(FIRST)?;
    let result = match name {
        "math-sum" => of.add(slot(SECOND)?),
        "math-difference" => of.subtract_signed(slot(SECOND)?),
        "math-product" => of.multiply(slot(SECOND)?),
        "math-modulo" => of.remainder(slot(SECOND)?),
        _ => None,
    }?;
    Some(result.into())
}

/// Whether `name` is arithmetic: Dialog-DB's formulas of numbers.
fn is_arithmetic(name: &str) -> bool {
    matches!(
        name,
        "math-sum"
            | "math-difference"
            | "math-product"
            | "math-modulo"
            | "math-quotient"
            | "math-floor"
            | "math-round"
            | "math-truncate"
    )
}

/// Each arithmetic application `tree` holds, in the named-record relation
/// form `([?x 1] math-sum ?r)`, into `into` (or `negations`
/// when under `unless`).
fn applications(tree: &Syntax, negated: bool, into: &mut Vec<Syntax>, negations: &mut Vec<Syntax>) {
    fn walk(tree: &Syntax, negated: bool, into: &mut Vec<Syntax>, negations: &mut Vec<Syntax>) {
        if tree.applies() == Some("unless") {
            for item in tree
                .operand()
                .map(|operand| &operand.items[..])
                .unwrap_or_default()
            {
                walk(item, true, into, negations);
            }
            return;
        }
        if let Some((_, name, _)) = formula_parts(tree)
            && is_arithmetic(name)
        {
            match negated {
                true => negations.push(tree.clone()),
                false => into.push(tree.clone()),
            }
            return;
        }
        match tree {
            Syntax::Application(operator, operand) => {
                walk(operator, negated, into, negations);
                for item in &operand.items {
                    walk(item, negated, into, negations);
                }
                for term in operand.terms.values() {
                    walk(term, negated, into, negations);
                }
            }
            Syntax::Map(entries) => {
                for (key, value) in entries {
                    walk(key, negated, into, negations);
                    walk(value, negated, into, negations);
                }
            }
            Syntax::Tuple(items) => {
                for item in items {
                    walk(item, negated, into, negations);
                }
            }
            _ => {}
        }
    }
    walk(tree, negated, into, negations);
}

/// Arithmetic spelled as the engine's formula it is compiled to, and the
/// premise it was written in ([`spelled_arithmetic`]).
type Spelled<'a> = (Syntax, &'a Syntax);

/// Each arithmetic formula among `premises`, and each under `unless`,
/// paired with the premise it was written in.
fn spelled_arithmetic(premises: &[Syntax]) -> (Vec<Spelled<'_>>, Vec<Spelled<'_>>) {
    let (mut holds, mut fails) = (Vec::new(), Vec::new());
    for premise in premises {
        let (mut into, mut negations) = (Vec::new(), Vec::new());
        applications(premise, false, &mut into, &mut negations);
        holds.extend(into.into_iter().map(|formula| (formula, premise)));
        fails.extend(negations.into_iter().map(|formula| (formula, premise)));
    }
    (holds, fails)
}

/// The refusal of arithmetic among `premises`, and among `unless`, what
/// must not hold beside them, whose operands are no one kind of number,
/// as the check reads them: two operands read
/// from claims of two kinds, `?n + ?f` with `?n` a natural and `?f` a
/// float, or a number written out that the operands' kind cannot hold
/// exactly, `?n + 1.5`, written in the formula or reaching
/// it through a variable, `(?k = 1.5) (?n + ?k)`, and an operand that
/// holds no number. A natural and an integer are one kind here, the
/// integers, as every natural is an integer (#1079). The engine adapts a number written
/// out to the kind of the others where it is that kind exactly, `?n +
/// 1.0` adding 1 (the maintainer, 2026-12-14: "We share one number band
/// but if two type annotations disagree that should be a compile
/// error"); the check refuses the rest, [`Error::Mistyped`], naming the
/// types the author wrote. Arithmetic is checked alike whichever way it
/// is written, by the engine's name or infix, and wherever: where it must
/// hold, under `unless`, and set against by a `!=`
/// ([`spelled_arithmetic`]), so `unless` refuses what the read outside
/// it refuses. The premise the arithmetic was written in, as written,
/// beside the refusal.
pub(crate) fn arithmetic_misfit(
    premises: &[Syntax],
    unless: &[Syntax],
    relations: &Relations,
) -> Vec<(Syntax, Error)> {
    let (holds, mut fails) = spelled_arithmetic(premises);
    let (also, more) = spelled_arithmetic(unless);
    fails.extend(also.into_iter().chain(more));
    let mut known: Vec<Syntax> = premises
        .iter()
        .filter(|premise| premise.applies() != Some("unless"))
        .cloned()
        .collect();
    known.extend(holds.iter().map(|(formula, _)| formula.clone()));
    let types = bound_types(&known, relations);
    let entities = entities(&known);
    // Each formula is a pass of its own, so which is refused does not
    // follow the order they are written in ([`refused`]).
    let mut found = Vec::new();
    for (premise, written) in holds.iter().chain(&fails) {
        let Some((input, _, _)) = formula_parts(premise) else {
            continue;
        };
        let operands: Vec<&Syntax> = operands(input)
            .into_iter()
            .map(|(_, operand)| operand)
            .collect();
        for types in choices(&operands, |variable| {
            types.get(variable).map(taken).unwrap_or_default()
        }) {
            if let Some(misfit) = misfit(premise, &known, &types, &entities) {
                found.push(((*written).clone(), misfit));
            }
        }
    }
    refused(found, |misfit| {
        [
            said_unnamed(&misfit.operand),
            misfit.declared.clone(),
            misfit.bound.clone(),
        ]
    })
    .into_iter()
    .map(|(written, misfit, quoted)| {
        let operand = match quoted.named {
            true => misfit.operand.to_string(),
            false => said_unnamed(&misfit.operand),
        };
        let error = Error::Mistyped(Box::new(crate::Mistyped {
            write: quoted.said,
            variable: operand,
            declared: misfit.declared,
            bound: misfit.bound,
            folds: false,
            whole: None,
            given: None,
        }));
        (written, error)
    })
    .collect()
}

/// `tree` as written with no variable named.
fn said_unnamed(tree: &Syntax) -> String {
    super::fold::unnamed(tree).to_string()
}

/// How a refusal names what it refuses ([`refused`]).
struct Quoted {
    /// The form refused, as its author wrote it, or how many of one form.
    said: String,
    /// Whether what is said of it may name its variables.
    named: bool,
}

/// Of `found`, each a form as written and what is refused of it, those a
/// refusal says, one for each form: by the form with no variable named and
/// then by `alike`, what is refused said with no variable named. Several alike
/// are counted, "each of 2 premises of the form `(? + ?)`", as a head fold's are
/// (`super::fold::blocked`): only the author's names, or the order they
/// are written in, would choose one of them to quote, or one place to
/// say it at, so the form beside them is no premise's.
fn refused<T: PartialEq, K: Ord>(
    found: Vec<(Syntax, T)>,
    alike: impl Fn(&T) -> K,
) -> Vec<(Syntax, T, Quoted)> {
    let mut groups: BTreeMap<(String, K), Vec<(Syntax, T)>> = BTreeMap::new();
    for (form, what) in found {
        let group = groups
            .entry((said_unnamed(&form), alike(&what)))
            .or_default();
        let one = (form, what);
        if !group.contains(&one) {
            group.push(one);
        }
    }
    // One form is refused for one thing.
    let mut said: Vec<Syntax> = Vec::new();
    groups
        .into_iter()
        .filter_map(|((unnamed, _), mut group)| {
            group.retain(|(form, _)| !said.contains(form));
            said.extend(group.iter().map(|(form, _)| form.clone()));
            let mut forms: Vec<&Syntax> = Vec::new();
            for (form, _) in &group {
                if !forms.contains(&form) {
                    forms.push(form);
                }
            }
            let (count, named) = (forms.len(), group.len() == 1);
            let (form, what) = group.into_iter().next()?;
            let refused = match count {
                1 => {
                    let said = form.to_string();
                    (form, what, Quoted { said, named })
                }
                _ => (
                    super::fold::unnamed(&form),
                    what,
                    Quoted {
                        said: format!("each of {count} premises of the form `{unnamed}`"),
                        named,
                    },
                ),
            };
            Some(refused)
        })
        .collect()
}

/// The refusal of arithmetic among `premises`, and among `unless`, what
/// must not hold beside them, whose operands and result are not read as
/// one number type ([`mixed`]), with the premise it was written in. Asked
/// after every other check of the premises and of what they write, so a
/// form refused before this narrowing is refused as it was.
pub(crate) fn arithmetic_mixed(
    premises: &[Syntax],
    unless: &[Syntax],
    writes: &[Syntax],
    sent: &[(String, Type, String)],
    relations: &Relations,
) -> Vec<(Syntax, Error)> {
    let (holds, mut fails) = spelled_arithmetic(premises);
    let (also, more) = spelled_arithmetic(unless);
    fails.extend(also.into_iter().chain(more));
    if holds.is_empty() && fails.is_empty() {
        return Vec::new();
    }
    let mut known: Vec<Syntax> = premises
        .iter()
        .filter(|premise| premise.applies() != Some("unless"))
        .cloned()
        .collect();
    known.extend(holds.iter().map(|(formula, _)| formula.clone()));
    let types = bound_types(&known, relations);
    let formulas: Vec<Spelled<'_>> = holds.iter().chain(&fails).cloned().collect();
    // A hole read both where it must hold and under `unless` is not
    // narrowed under `unless` (#1073), so it is no one type (#1071).
    let positive: Vec<super::core::Member> = known
        .iter()
        .map(|premise| super::core::Member::at(premise.clone(), Vec::new()))
        .collect();
    let mut both = super::resolve::any_reads(&positive, relations);
    let negated = super::resolve::unless_holes(premises, unless, relations);
    both.retain(|name| negated.contains(name));
    mixed(&formulas, &known, &types, writes, sent, relations, &both)
}

/// What one term of arithmetic, an operand or its result, is read as
/// ([`mixed`]).
#[derive(Clone, Debug, PartialEq)]
enum Read {
    /// One number type, as a claim declares it, or as a count or a
    /// formula other than arithmetic makes it.
    One(String),
    /// `any`, or two number types or more, `any` counted as one: each
    /// type, as a claim writes it.
    Many(Vec<String>),
    /// Numbers written out, in the formula or reaching it through
    /// variables ([`written_into`]).
    Written(Vec<dialog_corpus::Value>),
    /// What arithmetic makes and nothing else reads, of the type the
    /// arithmetic is ([`mixed`]), or what holds no number, which
    /// [`misfit`] refuses.
    Open,
}

/// The refusal of the first of `formulas`, the engine's arithmetic each
/// with the premise it was written in, whose operands and result are not
/// read as one number type, `natural`, `integer` or `float`,
/// or are not numbers written out that fit it (the maintainer,
/// 2026-12-16, "Approve narrowing"): in milestone 1 Dialog-DB computes
/// arithmetic exactly only within one number type, and exactness across
/// number types is milestone 1.2's (`design/notation-requirements.md`).
/// A term read as `any`, or as two number types (`(?p :a/n ?x) (?p
/// :a/f ?x)`), is no one type, so it is refused too. Two exceptions
/// are what the formula is: a quotient is a float whatever it divides
/// (the maintainer, 2026-12-15), so its operands are of one type and
/// its result a `float`; and a floor, a rounding or a truncation is the way from a
/// number to an integer (`dialog_query::formula::math::Floor`), so its
/// operand is of one type and its result an `integer`. What arithmetic
/// makes and no claim reads, `?r` of `([?x 1] math-sum ?r)` or
/// the term of infix inside infix, is of the type the arithmetic makes,
/// and is read so by the arithmetic it flows into. `premises` and
/// `types` are what must hold and the types they give.
fn mixed(
    formulas: &[Spelled<'_>],
    premises: &[Syntax],
    types: &BTreeMap<String, Bound>,
    writes: &[Syntax],
    sent: &[(String, Type, String)],
    relations: &Relations,
    unnarrowed: &BTreeSet<String>,
) -> Vec<(Syntax, Error)> {
    let members: Vec<super::core::Member> = premises
        .iter()
        .map(|premise| super::core::Member::at(unelected(premise), Vec::new()))
        .collect();
    let mut reads = super::resolve::number_reads(&members, relations);
    // A hole read as a fact's own value takes the type the variable's other
    // reads give it (#1071), as Dialog-DB reads it. One read as a record's
    // member or a concept's field, or that `unless` reads too, which
    // Dialog-DB does not narrow, keeps `any` beside its other types.
    let plain = super::resolve::plain_holes(premises, relations);
    // Only `float` narrows a hole for arithmetic, as it does a number tied
    // to one (`super::resolve::tied_across_number_types`). Beside another
    // type the hole keeps `any` and is refused; beside two declared types
    // `any` adds nothing, and the two are refused as such.
    let narrowed = |kinds: Vec<Type>| -> Option<Vec<Type>> {
        let held = super::resolve::held(kinds);
        match held.as_slice() {
            [Type::Word(word)] if word != "float" => None,
            _ => Some(held),
        }
    };
    let mut unnarrowed = unnarrowed.clone();
    for premise in premises {
        let read = [super::core::Member::at(premise.clone(), Vec::new())];
        let as_plain = super::resolve::plain_holes(std::slice::from_ref(premise), relations);
        unnarrowed.extend(
            super::resolve::any_reads(&read, relations)
                .into_iter()
                .filter(|name| !as_plain.contains(name)),
        );
    }
    // Variables a positive `=` ties, directly or along a chain, are one
    // value, read by every read of each: `(?p :r/f ?a) (?p :r/n ?b)
    // (?a = ?b)` reads `?a` as `float` and `natural`, as `(?p :r/f ?a)
    // (?p :r/n ?a)` does, so arithmetic of it is refused alike. Each
    // class of them is read at once, so the order the ties and the reads
    // are written in changes nothing.
    let root = tied_classes(premises);
    let mut classes: BTreeMap<String, (Vec<Type>, bool)> = BTreeMap::new();
    for name in root.keys().chain(root.values()).chain(reads.keys()) {
        let kinds = reads.get(name).cloned().unwrap_or_default();
        let hole = kinds.contains(&Type::Any) && !plain.contains(name);
        let (held, kept) = classes.entry(class_of(&root, name)).or_default();
        for kind in kinds {
            if !held.contains(&kind) {
                held.push(kind);
            }
        }
        // A hole tied to a typed read takes that type (#1071), unless it
        // is read as a member too, or `unless` reads it.
        *kept |= hole || unnarrowed.contains(name);
    }
    for (kinds, kept) in classes.values_mut() {
        if kinds.contains(&Type::Any)
            && !*kept
            && let Some(held) = narrowed(kinds.clone())
        {
            *kinds = held;
        }
        // In one order, which a refusal names them in.
        kinds.sort_by_key(|kind| kind.form().to_string());
    }
    for name in root.keys().chain(root.values()) {
        reads.entry(name.clone()).or_default();
    }
    for (name, kinds) in reads.iter_mut() {
        if let Some((held, _)) = classes.get(&class_of(&root, name)) {
            *kinds = held.clone();
        }
    }
    reads.retain(|_, kinds| !kinds.is_empty());
    // What arithmetic makes: read by the type the arithmetic is.
    let made: BTreeSet<&str> = formulas
        .iter()
        .filter_map(|(formula, _)| match formula_parts(formula)? {
            (_, name, Syntax::Variable(made)) if is_arithmetic(name) => Some(made.as_str()),
            _ => None,
        })
        .collect();
    // What each variable of arithmetic is read as: one thing, or, where
    // several premises make it or bind it, each of what they do.
    let read = |variable: &str, inferred: &BTreeMap<String, Made>| -> Vec<Read> {
        if let Some(kinds) = reads.get(variable) {
            return vec![match kinds.as_slice() {
                [Type::Word(word)] => Read::One(word.clone()),
                kinds => Read::Many(kinds.iter().map(|kind| kind.form().to_string()).collect()),
            }];
        }
        if let Some(made) = inferred.get(variable) {
            return made.words.iter().cloned().map(Read::One).collect();
        }
        if made.contains(variable) {
            // Numbers written out alone make a number: that of `1 - 10` is no
            // natural.
            return vec![match types.get(variable) {
                Some(Bound::Written(Syntax::Constant(value))) if below(value) => {
                    Read::Written(vec![value.clone()])
                }
                _ => Read::Open,
            }];
        }
        let each = types.get(variable).map(taken).unwrap_or_default();
        let mut each: Vec<Read> = each
            .iter()
            .map(|bound| match bound {
                Bound::Typed(Type::Word(word)) if super::claim::number(word) => {
                    Read::One(word.clone())
                }
                Bound::Typed(Type::Any) | Bound::Number => Read::Many(vec!["any".into()]),
                Bound::All(kinds) if kinds.iter().any(|kind| number(kind).is_some()) => {
                    Read::Many(kinds.iter().map(|kind| kind.form().to_string()).collect())
                }
                Bound::Written(Syntax::Constant(_)) => {
                    let mut constants = Vec::new();
                    written_into(variable, premises, &mut BTreeSet::new(), &mut constants);
                    // The first that does not fit is said, whatever order
                    // they reach the variable in.
                    constants.sort_by_cached_key(|constant| constant.to_string());
                    Read::Written(
                        constants
                            .into_iter()
                            .filter_map(|constant| match constant {
                                Syntax::Constant(value) if numeric(value) => Some(value.clone()),
                                _ => None,
                            })
                            .collect(),
                    )
                }
                _ => Read::Open,
            })
            .collect();
        if each.is_empty() {
            each.push(Read::Open);
        }
        each
    };
    // A quotient reads its operands as floats, so nothing it reads gives
    // them a type. One a premise types by itself, `(natural ?n)`, is of that
    // type, whether or not its relation is claimed. One that nothing types is
    // read as `any` (#1719).
    let mut said: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for premise in premises {
        if premise.applies() != Some("unless") {
            typed(premise, &mut |name, word| {
                let said = said.entry(class_of(&root, name)).or_default();
                said.insert(word.to_string());
            });
        }
    }
    let divided = |variable: &str, read: Read| -> Read {
        let any = Read::Many(vec!["any".into()]);
        if read != Read::Open && read != any {
            return read;
        }
        let said = said.get(&class_of(&root, variable));
        let mut words = said.into_iter().flatten();
        match (words.next(), words.next()) {
            (Some(word), None) if super::claim::number(word) && read == any => {
                Read::One(word.clone())
            }
            (Some(word), None) if !super::claim::number(word) => Read::Many(vec![word.clone()]),
            (Some(_), _) => read,
            (None, _) => any,
        }
    };
    // Each formula refused. Of several that make one variable one is, as
    // the one is often of the wrong type for what another makes: a natural
    // sum and an integer one of one `?r` are one mistake.
    let said = |found: Vec<(Syntax, Mismatch)>| -> Vec<(Syntax, Error)> {
        let mut makes: BTreeSet<String> = BTreeSet::new();
        let alike = |mismatch: &Mismatch| (mismatch.unnamed.clone(), mismatch.convert.clone());
        refused(found, alike)
            .into_iter()
            .filter(|(at, _, _)| match formula_parts(at) {
                Some((_, _, Syntax::Variable(made))) => makes.insert(class_of(&root, made)),
                _ => true,
            })
            .map(|(at, mismatch, quoted)| (at, mismatch.refusal(&quoted)))
            .collect()
    };
    // The type of each variable arithmetic makes and nothing reads, as
    // the arithmetic making it is, learned until nothing more is. A pass
    // over the formulas reads what the passes before it learned, and what
    // several give a variable in one is each, so no formula is asked
    // before another. One of what arithmetic makes waits for its type: a
    // natural and what turns out an integer make an integer. What is made
    // of numbers written out alone gets none, and is not waited for; what
    // is left waiting once nothing more is learned is asked as it is.
    let ties: BTreeSet<String> = made.iter().map(|made| class_of(&root, made)).collect();
    let mut constant: BTreeSet<String> = BTreeSet::new();
    loop {
        let before = constant.len();
        for (formula, _) in formulas {
            if let Some((input, name, Syntax::Variable(made))) = formula_parts(formula)
                && is_arithmetic(name)
                && operands(input).iter().all(|(_, operand)| match operand {
                    Syntax::Constant(_) => true,
                    Syntax::Variable(of) => constant.contains(&class_of(&root, of)),
                    _ => false,
                })
            {
                constant.insert(class_of(&root, made));
            }
        }
        if constant.len() == before {
            break;
        }
    }
    // Equality classes tied to a numeric constant by a positive `=`. When a
    // variable in such a class stands as an arithmetic formula's result,
    // another relation's read of it (`any` or another number type) does not
    // widen the formula's result type in the main pass (#2163); the tied
    // constant check below verifies each constant against the formula's shape.
    let tied_to_number: BTreeSet<String> = premises
        .iter()
        .filter_map(|premise| match formula_parts(premise)? {
            (Syntax::Variable(tied), "=", Syntax::Constant(value))
            | (Syntax::Constant(value), "=", Syntax::Variable(tied))
                if numeric(value) =>
            {
                Some(class_of(&root, tied))
            }
            _ => None,
        })
        .collect();
    let mut inferred: BTreeMap<String, Made> = BTreeMap::new();
    let mut waits = true;
    loop {
        let mut found = Vec::new();
        let mut learned: BTreeMap<String, Made> = BTreeMap::new();
        for (formula, written) in formulas {
            let Some((input, name, is)) = formula_parts(formula) else {
                continue;
            };
            let result_tied = matches!(
                is,
                Syntax::Variable(made) if tied_to_number.contains(&class_of(&root, made))
            );
            let mut terms: Vec<&Syntax> = operands(input)
                .into_iter()
                .map(|(_, operand)| operand)
                .collect();
            if !result_tied {
                terms.push(is);
            }
            let of = match result_tied {
                true => terms.as_slice(),
                false => &terms[..terms.len() - 1],
            };
            for reads in choices(&terms, |variable| {
                let mut each = read(variable, &inferred);
                if name == "math-quotient" {
                    each.iter_mut()
                        .filter(|read| **read != Read::Open)
                        .for_each(|read| *read = divided(variable, read.clone()));
                }
                each
            }) {
                let waiting = of.iter().any(|term| match term {
                    Syntax::Variable(of) => {
                        let class = class_of(&root, of);
                        reads.get(of) == Some(&Read::Open)
                            && ties.contains(&class)
                            && !constant.contains(&class)
                    }
                    _ => false,
                });
                if waits && waiting {
                    continue;
                }
                match shape_with(formula, &reads, result_tied.then_some(Read::Open)) {
                    Err(mismatch) => found.push(((*written).clone(), mismatch)),
                    Ok(Some((Syntax::Variable(made), word))) => {
                        learned
                            .entry(made.clone())
                            .or_default()
                            .add([word], [(*written).clone()]);
                    }
                    Ok(_) => {}
                }
            }
        }
        let mismatched = said(found);
        if !mismatched.is_empty() {
            return mismatched;
        }
        learned.retain(|made, _| !reads.contains_key(made) && !inferred.contains_key(made));
        let mut changed = !learned.is_empty();
        inferred.append(&mut learned);
        // What `=` ties to what arithmetic makes is what it makes, in
        // either direction and along a chain of ties: `(?r = ?s)` of a
        // `natural8` sum `?s` is a `natural8`, written wherever `?r` is.
        for premise in premises {
            let Some((Syntax::Variable(a), "=", Syntax::Variable(b))) = formula_parts(premise)
            else {
                continue;
            };
            for (from, to) in [(a, b), (b, a)] {
                if reads.contains_key(to) || inferred.contains_key(to) {
                    continue;
                }
                if let Some(made) = inferred.get(from) {
                    learned
                        .entry(to.clone())
                        .or_default()
                        .add(made.words.iter().cloned(), made.written.iter().cloned());
                }
            }
        }
        changed |= !learned.is_empty();
        inferred.append(&mut learned);
        if !changed && !waits {
            break;
        }
        waits = changed;
    }
    // What makes an operand is known now, so one still open is of what the
    // premises say or of nothing.
    let mut found = Vec::new();
    for (formula, written) in formulas {
        let Some((input, "math-quotient", _)) = formula_parts(formula) else {
            continue;
        };
        let terms: Vec<&Syntax> = operands(input)
            .into_iter()
            .map(|(_, operand)| operand)
            .collect();
        for reads in choices(&terms, |variable| {
            read(variable, &inferred)
                .into_iter()
                .map(|read| divided(variable, read))
                .collect()
        }) {
            if let Err(mismatch) = shape(formula, &reads) {
                found.push(((*written).clone(), mismatch));
            }
        }
    }
    let mismatched = said(found);
    if !mismatched.is_empty() {
        return mismatched;
    }
    // A number tied to what arithmetic makes, `(?y = 3.5)` of an integer
    // sum `?y`, is refused as the one written in its place is: no sum is it.
    let mut found = Vec::new();
    for (formula, written) in formulas {
        let Some((input, _, Syntax::Variable(made))) = formula_parts(formula) else {
            continue;
        };
        let operands: Vec<&Syntax> = operands(input)
            .into_iter()
            .map(|(_, operand)| operand)
            .collect();
        let class = class_of(&root, made);
        for premise in premises {
            let (tied, constant) = match formula_parts(premise) {
                Some((Syntax::Variable(tied), "=", constant @ Syntax::Constant(value)))
                | Some((constant @ Syntax::Constant(value), "=", Syntax::Variable(tied)))
                    if numeric(value) =>
                {
                    (tied, constant)
                }
                _ => continue,
            };
            if class_of(&root, tied) != class {
                continue;
            }
            let formula = super::compile::substitute(formula, made, constant);
            for reads in choices(&operands, |variable| read(variable, &inferred)) {
                if let Err(mismatch) = shape(&formula, &reads) {
                    found.push(((*written).clone(), mismatch));
                }
            }
        }
    }
    let mismatched = said(found);
    if !mismatched.is_empty() {
        return mismatched;
    }
    // What arithmetic makes, written into a field of a number type, is of
    // that type: a natural sum is no integer, and a `natural8` sum no
    // natural (the maintainer, 2026-12-16: "if it contradicts we raise it
    // at compile time"). A field of `any` takes it as it is.
    let mut fields: Vec<(String, Vec<Type>, String, Option<Syntax>)> = Vec::new();
    for write in writes {
        let member = [super::core::Member::at(write.clone(), Vec::new())];
        for (variable, kinds) in super::resolve::number_reads(&member, relations) {
            fields.push((variable, kinds, write.to_string(), Some(write.clone())));
        }
    }
    fields.extend(sent.iter().map(|(variable, kind, write)| {
        (variable.clone(), vec![kind.clone()], write.clone(), None)
    }));
    let mut found = Vec::new();
    for (variable, kinds, write, at) in fields {
        let Some(made) = inferred.get(&variable) else {
            continue;
        };
        // A send is said at the arithmetic making what it sends, where
        // one premise does; where several do, at no one of them.
        let (at, unnamed) = match (at, made.written.as_slice()) {
            (Some(at), _) => {
                let unnamed = said_unnamed(&at);
                (at, unnamed)
            }
            (None, written) => {
                let unnamed = || {
                    let unnamed = written.iter().map(super::fold::unnamed);
                    unnamed.min_by_key(Syntax::to_string)
                };
                let Some(at) = (match written {
                    [one] => Some(one.clone()),
                    _ => unnamed(),
                }) else {
                    continue;
                };
                (at, write.replace(&format!("?{variable}"), "?"))
            }
        };
        for kind in &kinds {
            let Type::Word(word) = kind else {
                continue;
            };
            for makes in made.held().filter(|made| made != word) {
                let write = Unwritten {
                    unnamed: unnamed.clone(),
                    write: write.clone(),
                    variable: variable.clone(),
                    made: makes,
                    word: word.clone(),
                };
                found.push((at.clone(), write));
            }
        }
    }
    refused(found, |write| {
        (
            write.unnamed.clone(),
            write.made.clone(),
            write.word.clone(),
        )
    })
    .into_iter()
    .map(|(at, write, quoted)| (at, write.refusal(quoted.named)))
    .collect()
}

/// Calls `found` with each variable `tree` writes a type of, wherever in it,
/// and the type: `{:k (natural ?n)}`.
fn typed(tree: &Syntax, found: &mut dyn FnMut(&str, &str)) {
    match tree {
        Syntax::Application(operator, operand) => {
            if let (Syntax::Reference(word), [Syntax::Variable(name)]) =
                (operator.as_ref(), operand.items.as_slice())
                && super::is_type_word(word)
            {
                found(name, word);
            }
            let terms = operand.terms.values();
            for part in operand.items.iter().chain(terms) {
                typed(part, found);
            }
        }
        Syntax::Map(entries) => {
            for (key, held) in entries {
                typed(key, found);
                typed(held, found);
            }
        }
        Syntax::Tuple(items) => items.iter().for_each(|item| typed(item, found)),
        Syntax::Said(form, _) => typed(form, found),
        Syntax::Variable(_) | Syntax::Blank | Syntax::Constant(_) | Syntax::Reference(_) => {}
    }
}

/// What arithmetic makes that nothing reads ([`mixed`]).
#[derive(Default)]
struct Made {
    /// The type each formula making it is of, each once: one, or several
    /// where several formulas or ties give it, and then it is of each.
    words: BTreeSet<String>,
    /// The premises it is made in, where a refusal of a send is said.
    written: Vec<Syntax>,
}

impl Made {
    /// The types a value made so holds, one of each formula's: what a
    /// variable read as each does (`super::resolve::met_types`).
    fn held(&self) -> impl Iterator<Item = String> {
        let kinds = self.words.iter().cloned().map(Type::Word).collect();
        super::resolve::met_types(kinds)
            .into_iter()
            .filter_map(|kind| kind.word().map(str::to_string))
    }

    fn add(
        &mut self,
        words: impl IntoIterator<Item = String>,
        written: impl IntoIterator<Item = Syntax>,
    ) {
        self.words.extend(words);
        for premise in written {
            if !self.written.contains(&premise) {
                self.written.push(premise);
            }
        }
    }
}

/// What arithmetic makes, written into a field of another number type.
#[derive(Clone, PartialEq)]
struct Unwritten {
    /// The write as written, and with the variable not named.
    write: String,
    unnamed: String,
    variable: String,
    /// The type the arithmetic makes, and the field's.
    made: String,
    word: String,
}

impl Unwritten {
    /// The refusal of it, naming the variable where `named`.
    fn refusal(&self, named: bool) -> Error {
        let Unwritten { made, word, .. } = self;
        let convert = match (
            crate::primitive::sized(made).0,
            crate::primitive::sized(word).0,
        ) {
            ("float", "integer") => "Convert the float into an integer with math-floor, \
                                     math-round or math-truncate"
                .to_string(),
            _ => format!("No formula converts between {made} and {word} yet (#1064)"),
        };
        let (write, variable) = match named {
            true => (&self.write, self.variable.as_str()),
            false => (&self.unnamed, ""),
        };
        Error::Unsupported(format!(
            "{write} writes ?{variable}, which arithmetic makes as {made}, into a \
             field of {word}: in milestone 1 what arithmetic makes is written only \
             into a field of the number type it makes. {convert}"
        ))
    }
}

/// Why arithmetic is of no one number type ([`shape`]).
#[derive(Clone, PartialEq)]
struct Mismatch {
    /// What the formula reads its terms as, and the same with no variable
    /// named.
    said: String,
    unnamed: String,
    /// The formula that converts between the types, where there is one.
    convert: String,
}

impl Mismatch {
    /// `say` of how a term is written, named and not.
    fn new(say: impl Fn(&dyn Fn(&Syntax) -> String) -> String, convert: String) -> Self {
        Mismatch {
            said: say(&Syntax::to_string),
            unnamed: say(&said_unnamed),
            convert,
        }
    }

    /// The refusal of it, of the formula `quoted` says.
    fn refusal(&self, quoted: &Quoted) -> Error {
        let written = &quoted.said;
        let said = match quoted.named {
            true => &self.said,
            false => &self.unnamed,
        };
        let convert = &self.convert;
        Error::Unsupported(format!(
            "{written} {said}: in milestone 1 arithmetic is computed \
             exactly only where every operand and its result are read as one number type, \
              natural, integer or float (a sized type its own), or are numbers \
              written out that fit it; a natural and an integer make an integer, a \
              quotient's result is a float, a difference of naturals an integer, and a \
              floor's, a rounding's or a truncation's an integer. \
             {convert}"
        ))
    }
}

/// The number type arithmetic of an operand read as `a` and one read as `b`
/// is computed in: the one both are, or the integers for a natural and an
/// integer, as every natural is an integer (#1079). A sized type is its own.
fn computed_as(a: &str, b: &str) -> Option<String> {
    match (a, b) {
        (a, b) if a == b => Some(a.to_string()),
        ("natural", "integer") | ("integer", "natural") => Some("integer".to_string()),
        _ => None,
    }
}

/// Of `formula`, arithmetic whose variables are read as `reads` says
/// ([`mixed`]): why it is refused where its terms are not of one number
/// type, or else its result and the type it is of, where that is told.
fn shape<'a>(
    formula: &'a Syntax,
    reads: &BTreeMap<String, Read>,
) -> Result<Option<(&'a Syntax, String)>, Mismatch> {
    shape_with(formula, reads, None)
}

fn shape_with<'a>(
    formula: &'a Syntax,
    reads: &BTreeMap<String, Read>,
    result_override: Option<Read>,
) -> Result<Option<(&'a Syntax, String)>, Mismatch> {
    let Some((input, name, is)) = formula_parts(formula) else {
        return Ok(None);
    };
    // What is no two values is refused as that, where it is compiled.
    let unlisted = super::arguments::listed(name) && super::arguments::items(name, input).is_none();
    if !is_arithmetic(name) || unlisted {
        return Ok(None);
    }
    let read = |term: &Syntax| match term {
        Syntax::Constant(value) if numeric(value) => Read::Written(vec![value.clone()]),
        Syntax::Variable(variable) => reads.get(variable).cloned().unwrap_or(Read::Open),
        _ => Read::Open,
    };
    // The refusal, said of the types that contradict, `types`, with the
    // formula that converts between them where there is one: a float
    // into an integer is a floor, a rounding or a truncation; no formula
    // converts between other number types yet (#1064).
    let convert = |types: &[&str]| {
        let base = |kind: &str| {
            types
                .iter()
                .any(|word| crate::primitive::sized(word).0 == kind)
        };
        match (types.is_empty(), base("float"), base("integer")) {
            (true, _, _) => "Write a number the type holds".to_string(),
            (false, true, true) => "Convert the float into an integer with math-floor, \
                                    math-round or math-truncate"
                .to_string(),
            (false, _, _) => format!(
                "No formula converts between {} yet (#1064)",
                types.join(" and ")
            ),
        }
    };
    // The one type of the operands, and of the result where the formula
    // makes a value of their type.
    let mut operands: Vec<(&Syntax, Read)> = operands(input)
        .into_iter()
        .map(|(_, operand)| (operand, read(operand)))
        .collect();
    let same = matches!(name, "math-sum" | "math-product" | "math-modulo");
    let result = result_override.unwrap_or_else(|| read(is));
    // How many are what the formula is computed of.
    let of = operands.len();
    if same {
        operands.push((is, result.clone()));
    }
    // A whole number written among the operands that is no natural, `-1`,
    // makes the arithmetic of a natural one of integers.
    let negative = operands[..of].iter().any(|(_, read)| match read {
        Read::Written(values) => values.iter().any(below),
        _ => false,
    });
    let mut kind: Option<(String, &Syntax)> = None;
    for (at, (operand, read)) in operands.iter().enumerate() {
        match read {
            Read::Many(kinds) => {
                let types: Vec<&str> = kinds.iter().map(String::as_str).collect();
                return Err(Mismatch::new(
                    |term| {
                        format!(
                            "reads {} as {}, no one number type",
                            term(operand),
                            kinds.join(" and ")
                        )
                    },
                    convert(&types),
                ));
            }
            Read::One(word) => {
                let word = match word.as_str() {
                    "natural" if at < of && negative => "integer",
                    word => word,
                };
                let Some((before, first)) = &kind else {
                    kind = Some((word.to_string(), operand));
                    continue;
                };
                // The result is of the type the operands are computed in.
                match computed_as(before, word).filter(|_| at < of || before == word) {
                    Some(both) if both == *before => {}
                    Some(both) => kind = Some((both, first)),
                    None => {
                        return Err(Mismatch::new(
                            |term| {
                                format!(
                                    "reads {} as {before} and {} as {word}",
                                    term(first),
                                    term(operand)
                                )
                            },
                            // What a floor makes is an integer, which
                            // computes with a natural too.
                            match (number_kind(before), number_kind(word)) {
                                ("natural", "float") | ("float", "natural") if at < of => {
                                    convert(&["integer", "float"])
                                }
                                _ => convert(&[before, word]),
                            },
                        ));
                    }
                }
            }
            Read::Written(_) | Read::Open => {}
        }
    }
    let kind = kind.map(|(word, _)| word);
    // What the formula makes, where it is not of its operands' type.
    let makes = match name {
        // A difference is of its operands' type read as a number that may
        // be below zero (`dialog_query::formula::math::Difference`): of
        // naturals an integer, `3 - 5` being `-2`.
        "math-difference" => kind.as_deref().map(|word| match number_kind(word) {
            "natural" => "integer".to_string(),
            _ => word.to_string(),
        }),
        "math-quotient" => Some("float".to_string()),
        "math-floor" | "math-round" | "math-truncate" => Some("integer".to_string()),
        _ => None,
    };
    if let Some(makes) = &makes {
        match &result {
            Read::Many(kinds) => {
                let types: Vec<&str> = kinds.iter().map(String::as_str).collect();
                return Err(Mismatch::new(
                    |term| {
                        format!(
                            "reads its result {} as {}, no one number type",
                            term(is),
                            kinds.join(" and ")
                        )
                    },
                    convert(&types),
                ));
            }
            Read::One(word) if word != makes => {
                let what = match name {
                    "math-quotient" => "a quotient",
                    "math-difference" => "a difference",
                    _ => "what it makes",
                };
                return Err(Mismatch::new(
                    |term| {
                        format!(
                            "reads its result {} as {word}, and {what} is {makes}",
                            term(is)
                        )
                    },
                    convert(&[word, makes]),
                ));
            }
            _ => {}
        }
    }
    // Each number written out fits the type it is read as.
    let fits =
        |word: &str, value: &dialog_corpus::Value| super::claim::as_number(word, value).is_some();
    // A quotient reads its operands as floats ([`crate::compile`]), so a
    // number written among them fits where it is a float's: `?n / 0.5`.
    let read_as = match name {
        "math-quotient" => kind.as_ref().map(|_| "float"),
        _ => kind.as_deref(),
    };
    // What it makes is a number of that type whatever its size: the size of
    // an operand is how it is read, so `255`, read as a `natural8`, and `1`
    // make `256`.
    let mut written_out: Vec<(&Syntax, &str, &dialog_corpus::Value)> = Vec::new();
    for (at, (operand, read)) in operands.iter().enumerate() {
        if let (Read::Written(values), Some(word)) = (read, read_as) {
            let word = match at < of {
                true => word,
                false => crate::primitive::sized(word).0,
            };
            for value in values {
                written_out.push((operand, word, value));
            }
        }
    }
    if let (Read::Written(values), Some(makes)) = (&result, &makes) {
        for value in values {
            written_out.push((is, crate::primitive::sized(makes).0, value));
        }
    }
    for (at, word, value) in written_out {
        if !fits(word, value) {
            let written = Syntax::Constant(value.clone());
            return Err(Mismatch::new(
                |term| format!("reads {} as {word}, and {written} is no {word}", term(at)),
                convert(&[]),
            ));
        }
    }
    Ok(match (makes, kind) {
        (Some(makes), _) => Some((is, makes)),
        (None, Some(kind)) => Some((is, kind)),
        (None, None) => None,
    })
}

/// An operand of arithmetic that does not fit it ([`misfit`]).
#[derive(Debug, PartialEq)]
struct Misfit {
    /// The operand, a variable or a value written out.
    operand: Syntax,
    /// What the formula reads it as.
    declared: String,
    /// What it holds.
    bound: String,
}

/// The first operand of the arithmetic `premise`, the engine's formula,
/// that does not fit it, as [`arithmetic_misfit`] says, `premises` and
/// `types` what must hold and what each operand holds of it, one of what
/// several premises bind it to ([`taken`]), `entities` the variables that
/// hold an entity.
fn misfit(
    premise: &Syntax,
    premises: &[Syntax],
    types: &BTreeMap<String, Bound>,
    entities: &BTreeSet<&str>,
) -> Option<Misfit> {
    let (input, name, _) = formula_parts(premise)?;
    if !is_arithmetic(name) {
        return None;
    }
    let refused = |operand: &Syntax, declared: &str, bound: String| {
        Some(Misfit {
            operand: operand.clone(),
            declared: declared.to_string(),
            bound,
        })
    };
    // An operand that holds no number is refused, whatever kind of
    // number the formula reads its operands as: one written out that
    // is no number, `"a"`, a list or a record, one `=` binds to such a
    // value, `(?t = "a")`, one read as a type that holds no number,
    // text or an entity, and one that is a fact's subject or the name
    // of the layer a fact is read on, an entity. A quotient reads its
    // operands as floats ([`crate::compile`]), so nothing else
    // refuses its operand; the engine refuses one of any other
    // arithmetic only where a claim types it. An operand read as a
    // number of any kind, or as `any`, is no misfit.
    let declared = if name == "math-quotient" {
        "float"
    } else {
        "number"
    };
    for (_, operand) in operands(input) {
        let bound = match operand {
            Syntax::Variable(variable) => match types.get(variable) {
                _ if entities.contains(variable.as_str()) => Some("entity".to_string()),
                Some(Bound::Typed(Type::Any) | Bound::Number | Bound::Float) | None => None,
                Some(Bound::Typed(kind)) => number(kind).is_none().then(|| kind.form().to_string()),
                Some(Bound::All(kinds)) => kinds
                    .iter()
                    .find(|kind| number(kind).is_none())
                    .map(|kind| kind.form().to_string()),
                Some(Bound::Written(Syntax::Constant(value))) if numeric(value) => None,
                Some(other @ (Bound::Written(_) | Bound::Set | Bound::Tied(_))) => {
                    Some(other.said())
                }
            },
            Syntax::Constant(value) if numeric(value) => continue,
            written if matches!(written, Syntax::Constant(_)) || super::is_composite(written) => {
                Some(Bound::Written(operand.clone()).said())
            }
            _ => continue,
        };
        if let Some(bound) = bound {
            return refused(operand, declared, bound);
        }
    }
    if !matches!(
        name,
        "math-sum" | "math-difference" | "math-product" | "math-modulo"
    ) {
        return None;
    }
    let mut kind: Option<String> = None;
    for (_, operand) in operands(input) {
        let Syntax::Variable(variable) = operand else {
            continue;
        };
        let words: Vec<String> = match types.get(variable) {
            // A float no claim reads is a float among them.
            Some(Bound::Float) => vec!["float".to_string()],
            Some(bound) => match number_words(bound) {
                Some(words) => words.into_iter().map(str::to_string).collect(),
                None => continue,
            },
            None => continue,
        };
        // One operand is read as one kind, and two of a natural and an
        // integer compute as integers.
        if let Some(other) = words
            .iter()
            .find(|word| number_kind(word) != number_kind(&words[0]))
        {
            return refused(operand, &words[0], other.clone());
        }
        for word in words {
            kind = Some(match kind {
                None => word,
                Some(before) => match computed_as(&before, &word) {
                    Some(both) => both,
                    None if number_kind(&before) == number_kind(&word) => before,
                    None => return refused(operand, &before, word),
                },
            });
        }
    }
    let word = kind?;
    let kind = number_kind(&word);
    for (_, operand) in operands(input) {
        // A number written in the formula, or each one a variable
        // bound to numbers written out alone reaches it through
        // ([`written_into`]): the engine adapts either to the
        // operands' kind alike.
        let constants = match operand {
            Syntax::Constant(_) => vec![operand],
            Syntax::Variable(variable)
                if matches!(
                    types.get(variable),
                    Some(Bound::Written(Syntax::Constant(_)))
                ) =>
            {
                let mut constants = Vec::new();
                written_into(variable, premises, &mut BTreeSet::new(), &mut constants);
                // The first unfit is said, whatever order they reach it in.
                constants.sort_by_cached_key(|constant| constant.to_string());
                constants
            }
            _ => continue,
        };
        for constant in constants {
            let Syntax::Constant(value) = constant else {
                continue;
            };
            let integer = word == "natural" && below(value);
            if numeric(value) && !integer && super::claim::as_number(kind, value).is_none() {
                return refused(operand, kind, Bound::Written(constant.clone()).said());
            }
        }
    }
    None
}

/// Into `constants`, the numbers written out among `premises` that reach
/// `variable`, a variable bound to numbers written out alone: one it is
/// equated to, `(?k = 1.5)` or `(1.5 = ?k)`, those that reach a variable
/// it is equated to, `(?j = ?k)`, through as many renamings as there are,
/// and those that reach the operands of an arithmetic formula making it,
/// `([0.5 0.5] math-sum ?k)`: the engine types such a formula
/// by its operands, not by the number it computes, so `0.5 + 0.5` is a
/// float, as `1.5` is. `seen` are the variables already followed.
fn written_into<'a>(
    variable: &str,
    premises: &'a [Syntax],
    seen: &mut BTreeSet<String>,
    constants: &mut Vec<&'a Syntax>,
) {
    if !seen.insert(variable.to_string()) {
        return;
    }
    for premise in premises {
        let Some((input, name, output)) = formula_parts(premise) else {
            continue;
        };
        let reaching = |term: &Syntax| matches!(term, Syntax::Variable(name) if name == variable);
        match (input, name, output) {
            (Syntax::Constant(_), "=", term) | (term, "=", Syntax::Constant(_))
                if reaching(term) =>
            {
                constants.push(if reaching(input) { output } else { input });
            }
            (Syntax::Variable(other), "=", term) | (term, "=", Syntax::Variable(other))
                if reaching(term) =>
            {
                written_into(other, premises, seen, constants);
            }
            // A quotient is a float, no number written out reaching
            // what it divides into.
            (input, "math-sum" | "math-difference" | "math-product" | "math-modulo", term)
                if reaching(term) =>
            {
                for (_, operand) in operands(input) {
                    match operand {
                        Syntax::Constant(_) => constants.push(operand),
                        Syntax::Variable(other) => {
                            written_into(other, premises, seen, constants);
                        }
                        _ => {}
                    }
                }
            }
            _ => {}
        }
    }
}

/// `premise`, a comparison of a variable `types` reads as a float to a
/// number written out, `(?v <= 9007199254740993)` with `?v` read from a
/// `float` field, with the number as the float nearest it
/// (`super::resolve::nearest`): the number flows into the variable's
/// type as one written into the field does (the maintainer, 2026-12-15:
/// a literal flowing into a float type takes the nearest value of that
/// type). Dialog-DB reads the number so wherever it is compared with
/// such a read, whatever form compares it, `!=` and under `unless`
/// included (`dialog_query`'s planning reads a literal through the
/// variable's type): this is only the rule's spelling, so a rule written
/// with `9007199254740993` is the rule written with its nearest float, one rule
/// by identity. `None` where it is no such comparison, or the type holds
/// the number as written.
pub(crate) fn compared_nearest(
    premise: &Syntax,
    types: &BTreeMap<String, Bound>,
) -> Option<Syntax> {
    let (left, name, right) = formula_parts(premise)?;
    if !matches!(name, "=" | "<" | "<=" | ">" | ">=") {
        return None;
    }
    let near = |variable: &Syntax, constant: &Syntax| {
        let (Syntax::Variable(variable), Syntax::Constant(_)) = (variable, constant) else {
            return None;
        };
        // Of what several premises bind it to, the one type, as of a
        // variable read as it and tied to the others.
        let bound = types.get(variable)?;
        // Arithmetic makes no number of more digits than a float holds but a
        // whole one, so what it makes is compared with the float nearest one
        // that is no whole number, as a float claim's value is.
        if matches!(bound, Bound::Number | Bound::Float)
            && matches!(constant, Syntax::Constant(dialog_corpus::Value::Decimal(_)))
        {
            let near = super::resolve::nearest(constant, &Type::Word("float".into()));
            return (near != *constant).then_some(near);
        }
        let mut kinds = match bound {
            Bound::Tied(each) => each.as_slice(),
            one => std::slice::from_ref(one),
        }
        .iter()
        .filter_map(|bound| match bound {
            Bound::Typed(kind) => Some(kind),
            _ => None,
        });
        let (Some(kind @ Type::Word(_)), None) = (kinds.next(), kinds.next()) else {
            return None;
        };
        let near = super::resolve::nearest(constant, kind);
        (near != *constant).then_some(near)
    };
    let (left, right) = match (near(left, right), near(right, left)) {
        (Some(right), _) => (left.clone(), right),
        (None, Some(left)) => (left, right.clone()),
        (None, None) => return None,
    };
    Some(Syntax::Application(
        Box::new(left),
        crate::syntax::Parameters {
            items: vec![Syntax::Reference(name.into()), right],
            terms: Default::default(),
        },
    ))
}

/// Whether any of `premises` compares a term to a number written out:
/// what [`compared_nearest`] may change, so the types are worked out only
/// where it may.
pub(crate) fn compares_a_number(premises: &[Syntax]) -> bool {
    premises.iter().any(|premise| {
        formula_parts(premise).is_some_and(|(left, name, right)| {
            matches!(name, "=" | "<" | "<=" | ">" | ">=")
                && [left, right]
                    .iter()
                    .any(|side| matches!(side, Syntax::Constant(value) if numeric(value)))
        })
    })
}

/// What each variable among `premises` holds ([`Bound`]): a fact's
/// value or a record's member by the claim it fits in `relations`, also
/// where a select's first fact elects it, `(?p :board/num* (max ?n))`; what an
/// `=` to a gather makes, `(count ?n)` a natural and `(distinct ?s)` a set;
/// and, for each variable none of these binds, what else does: an `=`
/// to a value written out, of any kind, `(?n = :foo)`, an `=` to another
/// variable bound, `(?n = ?m)`, and a formula of Dialog-DB's, whose
/// result is of the type the engine declares ([`formula_result`]). One
/// that several of these bind holds a value of each ([`met`]), as one
/// several facts read does, whatever order they are written in. A
/// variable a handler sends is checked against the command's field by
/// it ([`posted`]), so a send the field holds none of is refused at
/// check, not when the page posts it.
///
/// Nothing else binds a variable a handler may send: one read only of a
/// relation no one claim fits is refused as the check reads the fact,
/// and one bound only under `unless`, or by nothing, is refused as
/// unbound.
pub(crate) fn bound_types(premises: &[Syntax], relations: &Relations) -> BTreeMap<String, Bound> {
    types_by(premises, relations, Claim::value)
}

/// [`bound_types`] for the check of a write, by what is written of a
/// relation alone ([`Claim::written`]): a concept's definitions come in any
/// order, and more may come later, so no refusal rests on them. Each
/// variable is typed by all that `=` ties it to ([`meet_ties`]).
pub(crate) fn types_written(premises: &[Syntax], relations: &Relations) -> BTreeMap<String, Bound> {
    let read = read_beside(premises, relations);
    let (mut types, _) = types_taken(premises, relations, Claim::written, read);
    meet_ties(premises, &mut types);
    types
}

/// What the check of a write learns of `premises` beside what the claims
/// they name say: what a pattern leaves of a record, and what a premise in
/// the primitive form reads.
fn read_beside(premises: &[Syntax], relations: &Relations) -> Vec<(String, Type)> {
    let mut read = super::whole::rests(premises, relations);
    read.extend(super::resolve::primitive_reads(premises, relations));
    read
}

/// [`types_with`], with what an equality takes out of a record too,
/// `(?w = {:a ?a})`: of the type the member has in what `?w` holds, as if the
/// pattern stood where `?w` is read ([`super::resolve::taken_out`]). Beside
/// them, what the equalities take out.
///
/// Only the check of a write asks this. A rule compiles by [`bound_types`],
/// as it did, so none stored is another rule for it.
fn types_taken(
    premises: &[Syntax],
    relations: &Relations,
    typed_by: fn(&Claim) -> &Type,
    more: Vec<(String, Type)>,
) -> (BTreeMap<String, Bound>, Vec<(String, Type)>) {
    let mut taken: Vec<(String, Type)> = Vec::new();
    let mut nothing_taken: Option<BTreeMap<String, Bound>> = None;
    loop {
        let read = more.iter().chain(&taken).cloned().collect();
        let mut types = types_with(premises, relations, typed_by, read);
        // What is taken out types what a formula makes of it, which another
        // equality may take apart, so each is asked again until none says
        // more.
        let before = taken.len();
        for read in super::resolve::taken_out(premises, &types) {
            if !taken.contains(&read) {
                taken.push(read);
            }
        }
        if taken.len() == before {
            for (name, bound) in unmet(&taken, nothing_taken.unwrap_or_default()) {
                let both = types.get(&name).cloned().into_iter().chain([bound]);
                types.extend(met(both.collect()).map(|both| (name, both)));
            }
            return (types, taken);
        }
        nothing_taken.get_or_insert(types);
    }
}

/// Of `types`, what else binds a variable of `taken` where no value is of
/// that and of the type it is taken out as, `(?w = {:a ?a}) (?a = 3)` with
/// `:a` a text. A variable a claim types holds that type alone, so without
/// this a write would no longer be asked to hold the `3`.
fn unmet(
    taken: &[(String, Type)],
    mut types: BTreeMap<String, Bound>,
) -> impl Iterator<Item = (String, Bound)> {
    taken.iter().filter_map(move |(name, kind)| {
        let bound = types.get(name)?;
        // A record written out is asked of member by member.
        let record = matches!(kind, Type::Record(_) | Type::Keyed { .. })
            && matches!(bound, Bound::Written(Syntax::Map(_)));
        if record || super::resolve::fit(kind, bound) != super::resolve::Fit::Not {
            return None;
        }
        types.remove_entry(name)
    })
}

/// What the check of a write asks of each variable: all that `=` ties it to
/// ([`meet_ties`]), a relation typed by `typed_by`, and of a number every
/// float type it is read as and every type a premise makes it of too.
/// [`met`] leaves the floats out where another read is of a whole number
/// type, and what is made where any read types the variable, as what a rule
/// compiles to rests on that. But the number is of each all the same, and a
/// field of any holds it ([`unfit`]): a count read as an integer is a natural.
///
/// A refusal is by [`Claim::written`], and a warning may be by
/// [`Claim::reads`].
pub(crate) fn types_checked(
    premises: &[Syntax],
    relations: &Relations,
    typed_by: fn(&Claim) -> &Type,
) -> BTreeMap<String, Bound> {
    let read = read_beside(premises, relations);
    let (nearest, taken) = types_taken(premises, relations, typed_by, read);
    let mut types = nearest.clone();
    meet_ties(premises, &mut types);
    let root = tied_classes(premises);
    let mut numbers: BTreeMap<String, Vec<Bound>> = BTreeMap::new();
    let mut read = |name: &str, bound: Bound| {
        let held = numbers.entry(class_of(&root, name)).or_default();
        if !held.contains(&bound) {
            held.push(bound);
        }
    };
    let floats_taken = taken
        .into_iter()
        .filter(|(_, kind)| number(kind).is_some_and(|word| number_kind(word) == "float"));
    let floats_written = super::resolve::primitive_reads(premises, relations)
        .into_iter()
        .filter(|(_, kind)| number(kind).is_some_and(|word| number_kind(word) == "float"));
    for (name, kind) in super::resolve::float_reads(premises, relations, typed_by)
        .into_iter()
        .chain(floats_taken)
        .chain(floats_written)
    {
        read(&name, Bound::Typed(kind));
    }
    // What a formula or a fold makes, beside a read of the variable.
    for premise in premises {
        for (name, bound) in made(premise, relations, &nearest) {
            if number_words(&bound).is_some() && nearest.get(&name) != Some(&bound) {
                read(&name, bound);
            }
        }
    }
    // And where no claim types it.
    for (name, bound) in nearest {
        let is_float = match &bound {
            Bound::Typed(kind) => number(kind).is_some_and(|word| number_kind(word) == "float"),
            bound => *bound == Bound::Float,
        };
        if is_float {
            read(&name, bound);
        }
    }
    for (name, bound) in &mut types {
        let Some(numbers) = numbers.get(&class_of(&root, name)) else {
            continue;
        };
        let mut each: Vec<Bound> = match bound.clone() {
            Bound::All(kinds) => kinds.into_iter().map(Bound::Typed).collect(),
            Bound::Tied(each) => each,
            bound => vec![bound],
        };
        let before = each.len();
        for number in numbers {
            if !each.contains(number) {
                each.push(number.clone());
            }
        }
        if each.len() > before {
            *bound = Bound::Tied(each);
        }
    }
    types
}

/// The variables `premise` makes a value of, each with what it makes it,
/// whatever else binds the variable: what a fold in it makes, and what a
/// formula does of operands of `types`.
fn made(
    premise: &Syntax,
    relations: &Relations,
    types: &BTreeMap<String, Bound>,
) -> Vec<(String, Bound)> {
    match formula_parts(premise) {
        None => folded(premise, relations),
        Some((_, "=", _)) => Vec::new(),
        Some((input, "coalesce", Syntax::Variable(name))) => coalesced(input, types)
            .map(|bound| vec![(name.clone(), bound.clone())])
            .unwrap_or_default(),
        Some((input, formula, Syntax::Variable(name))) => {
            formula_results(formula, input, types, true)
                .map(|bound| vec![(name.clone(), bound)])
                .unwrap_or_default()
        }
        Some((_, source, Syntax::Map(output))) => source_types(source, output),
        Some(_) => Vec::new(),
    }
}

/// The variables a read of one of the engine's sources of rows binds, `(?n
/// tree-node {:kind ?kind})`, each with the type of its cell.
fn source_types(name: &str, output: &[(Syntax, Syntax)]) -> Vec<(String, Bound)> {
    let Some(cells) = crate::compile::cells(name) else {
        return Vec::new();
    };
    output
        .iter()
        .filter_map(|(key, part)| match part {
            Syntax::Variable(variable) => {
                let word = cells.get(member(key)?)?;
                let kind = Type::Word((*word).into());
                Some((variable.clone(), Bound::Typed(kind)))
            }
            _ => None,
        })
        .collect()
}

/// The places of the arguments of a formula that takes them in a list.
const FIRST: &str = "first";
const SECOND: &str = "second";

/// What a fold in a premise is read through holds, its value or its
/// identity over an empty group (`super::fold`): what its `:value` does.
fn coalesced<'a>(input: &Syntax, types: &'a BTreeMap<String, Bound>) -> Option<&'a Bound> {
    let Syntax::Map(input) = input else {
        return None;
    };
    input.iter().find_map(|(key, value)| match value {
        Syntax::Variable(source) if member(key) == Some("value") => types.get(source),
        _ => None,
    })
}

/// [`bound_types`] for the warning on a write, with a value read of a
/// concept typed by what the concept's body binds it to, as far as its
/// definitions are known here ([`Claim::reads`]). Nothing a read answers,
/// and nothing a rule compiles to, may rest on it: a concept can gain a
/// definition of another type later, from a document or a peer.
pub(crate) fn types_read(premises: &[Syntax], relations: &Relations) -> BTreeMap<String, Bound> {
    let (mut types, _) = types_taken(premises, relations, Claim::reads, Vec::new());
    meet_ties(premises, &mut types);
    types
}

/// Give each variable of `types` what every variable that positive `=`
/// ties it to holds, directly or along a chain: they are one value, so
/// each holds a value of all that binds any of them ([`met`]), at whatever
/// distance it is written (#1288).
///
/// Only the check of a write asks this. A rule compiles by what binds each
/// variable nearest, as it did, so none stored is another rule for it.
pub(crate) fn meet_ties(premises: &[Syntax], types: &mut BTreeMap<String, Bound>) {
    let root = tied_classes(premises);
    if root.is_empty() {
        return;
    }
    let tied: BTreeSet<&String> = root.keys().chain(root.values()).collect();
    let mut classes: BTreeMap<String, Vec<Bound>> = BTreeMap::new();
    for name in &tied {
        if let Some(bound) = types.get(*name) {
            let held = classes.entry(class_of(&root, name)).or_default();
            if !held.contains(bound) {
                held.push(bound.clone());
            }
        }
    }
    let classes: BTreeMap<String, Bound> = classes
        .into_iter()
        .filter_map(|(class, bounds)| Some((class, met(bounds)?)))
        .collect();
    for name in tied {
        if let Some(bound) = classes.get(&class_of(&root, name)) {
            types.insert(name.clone(), bound.clone());
        }
    }
}

fn types_by(
    premises: &[Syntax],
    relations: &Relations,
    typed_by: fn(&Claim) -> &Type,
) -> BTreeMap<String, Bound> {
    types_with(premises, relations, typed_by, Vec::new())
}

/// [`types_by`], with the variables of `more` read as the types it gives too.
fn types_with(
    premises: &[Syntax],
    relations: &Relations,
    typed_by: fn(&Claim) -> &Type,
    more: Vec<(String, Type)>,
) -> BTreeMap<String, Bound> {
    // Arithmetic written infix types what it makes as the engine's
    // formula it is compiled to does.
    let (spelled, _) = spelled_arithmetic(premises);
    let premises: &[Syntax] = &premises
        .iter()
        .cloned()
        .chain(spelled.into_iter().map(|(formula, _)| formula))
        .collect::<Vec<_>>();
    // An election reads a value of the relation's own type: the read is
    // typed as the bare variable would be.
    let elected: Vec<Syntax> = premises.iter().map(unelected).collect();
    let mut read = super::resolve::variable_types(&elected, relations, typed_by);
    for (name, kind) in more {
        let kinds = read.entry(name).or_default();
        kinds.push(kind);
        *kinds = super::resolve::met_types(std::mem::take(kinds));
    }
    let mut types: BTreeMap<String, Bound> = read
        .into_iter()
        .filter_map(|(name, mut kinds)| {
            let bound = match kinds.len() {
                0 => return None,
                1 => Bound::Typed(kinds.remove(0)),
                // The kinds of a variable several reads type are a set:
                // held in the order of their written forms, so what is
                // said of them is the same whatever order the premises
                // are in.
                _ => {
                    kinds.sort_by_key(|kind| kind.form().to_string());
                    Bound::All(kinds)
                }
            };
            Some((name, bound))
        })
        .collect();
    // What a fold makes is what the variable holds, whatever the claim of
    // a lifted fold's relation says.
    let mut folds: BTreeMap<String, Vec<Bound>> = BTreeMap::new();
    for premise in premises {
        for (name, made) in folded(premise, relations) {
            folds.entry(name).or_default().push(made);
        }
    }
    for (name, made) in folds {
        types.extend(met(made).map(|made| (name, made)));
    }
    filled_holes(premises, &mut types);
    // Once nothing more is learned, arithmetic whose operands are still
    // not typed is typed a number of no kind told, and what that types
    // learned in turn.
    let mut settled = false;
    loop {
        // What a pass learns is learned of what the passes before it did,
        // and what several premises give a variable in one pass is met, so
        // no premise is asked before another.
        let mut learned: Vec<(String, Bound)> = Vec::new();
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
                // A value written out, or a list or a record written out
                // holding variables, `(?n = [:b ?t])`: a list or a record
                // whatever its variables hold.
                (Syntax::Variable(name), "=", value) | (value, "=", Syntax::Variable(name)) => {
                    if !has_variable(value) || super::is_composite(value) {
                        learned.push((name.clone(), Bound::Written(value.clone())));
                    }
                }
                (input, "coalesce", Syntax::Variable(name)) => {
                    if let Some(kind) = coalesced(input, &types) {
                        learned.push((name.clone(), kind.clone()));
                    }
                }
                (input, formula, Syntax::Variable(name)) => {
                    if let Some(made) = formula_results(formula, input, &types, settled) {
                        learned.push((name.clone(), made));
                    }
                }
                (_, source, Syntax::Map(output)) => learned.extend(source_types(source, output)),
                _ => {}
            }
        }
        let mut given: BTreeMap<String, Vec<Bound>> = BTreeMap::new();
        for (name, bound) in learned {
            if !types.contains_key(&name) {
                given.entry(name).or_default().push(bound);
            }
        }
        let changed = !given.is_empty();
        for (name, bounds) in given {
            types.extend(met(bounds).map(|bound| (name, bound)));
        }
        if !changed {
            if settled {
                return types;
            }
            settled = true;
        }
    }
}

/// The variables positive `=` among `premises` tie, directly or along a
/// chain, each beside the one of its class it is told by ([`class_of`]).
pub(crate) fn tied_classes<'a>(
    premises: impl IntoIterator<Item = &'a Syntax>,
) -> BTreeMap<String, String> {
    let mut root: BTreeMap<String, String> = BTreeMap::new();
    for premise in premises {
        if let Some((Syntax::Variable(a), "=", Syntax::Variable(b))) = formula_parts(premise) {
            let (a, b) = (class_of(&root, a), class_of(&root, b));
            if a != b {
                root.insert(a, b);
            }
        }
    }
    root
}

/// The variable the class of `name` is told by ([`tied_classes`]):
/// `name` where nothing ties it. Which it is follows the order of the
/// ties, so it is only compared with another's, never said.
pub(crate) fn class_of(root: &BTreeMap<String, String>, name: &str) -> String {
    let mut at = name;
    while let Some(up) = root.get(at) {
        at = up;
    }
    at.to_string()
}

/// Each variable of `types` bound only as `any`, a hole, filled with the
/// types the other variables positive `=` ties it to are read as, directly
/// or along a chain (#1071): one type where they are read as one, each of
/// them where as several. Worked out for each class of tied variables at
/// once, so the order the ties are written in changes nothing.
fn filled_holes(premises: &[Syntax], types: &mut BTreeMap<String, Bound>) {
    let root = tied_classes(premises);
    if root.is_empty() {
        return;
    }
    let mut kinds: BTreeMap<String, Vec<Type>> = BTreeMap::new();
    for (name, bound) in types.iter() {
        let read: Vec<Type> = match bound {
            Bound::Typed(Type::Any) => continue,
            Bound::Typed(kind) => vec![kind.clone()],
            Bound::All(several) => several.clone(),
            _ => continue,
        };
        let held = kinds.entry(class_of(&root, name)).or_default();
        for kind in read {
            if !held.contains(&kind) {
                held.push(kind);
            }
        }
    }
    for (name, bound) in types.iter_mut() {
        if *bound != Bound::Typed(Type::Any) {
            continue;
        }
        let Some(read) = kinds.get(&class_of(&root, name)) else {
            continue;
        };
        let mut read = read.clone();
        read.sort_by_key(|kind| kind.form().to_string());
        *bound = match read.len() {
            1 => Bound::Typed(read.remove(0)),
            _ => Bound::All(read),
        };
    }
}

/// `premise`, a fact whose value, or a record member of it, elects,
/// `(max ?n)` or `(min ?n)`, with the variable in the election's place;
/// any other premise as it is.
pub(crate) fn unelected(premise: &Syntax) -> Syntax {
    fn bare(value: &Syntax) -> Syntax {
        if let Some(inner) = super::elected_variable(value) {
            return inner.clone();
        }
        match value {
            Syntax::Map(entries) => Syntax::Map(
                entries
                    .iter()
                    .map(|(key, value)| (key.clone(), bare(value)))
                    .collect(),
            ),
            other => other.clone(),
        }
    }
    let (Some((Some(_), _, value)), Syntax::Application(subject, operand)) =
        (fact_parts(premise), premise)
    else {
        return premise.clone();
    };
    let mut items = operand.items.clone();
    items[1] = bare(&value);
    Syntax::Application(
        subject.clone(),
        Parameters {
            items,
            terms: operand.terms.clone(),
        },
    )
}

/// The variables a fold in the value of the fact `premise` binds, or in
/// a record member of it, each with what it makes: `(count ?n)` a
/// natural, `(distinct ?s)` a set.
fn folded(premise: &Syntax, relations: &Relations) -> Vec<(String, Bound)> {
    fn of(value: &Syntax, into: &mut Vec<(String, Bound)>) {
        let made = [
            ("count", Bound::Typed(Type::Word("natural".into()))),
            ("distinct", Bound::Set),
        ];
        for (word, made) in made {
            if let Some(Syntax::Variable(name)) = super::wrapped(value, word) {
                into.push((name.clone(), made));
                return;
            }
        }
        if let Syntax::Map(entries) = value {
            entries.iter().for_each(|(_, value)| of(value, into));
        }
    }
    let mut found = Vec::new();
    let Some((_, relation, value)) = fact_parts(premise) else {
        return found;
    };
    // A fold already lifted reads the relation its rule derives, kept
    // under an attribute of the folds' own, its name the fold's: what it
    // derives is what the fold makes.
    let lifted = |name: &str| {
        relations
            .claims(name)
            .iter()
            .any(|claim| super::fold::is_folded(&claim.the))
    };
    // Read optional where another premise binds the subject.
    let read = super::option(&value).unwrap_or(&value);
    match (relation.as_label(), read) {
        (Some(name), Syntax::Variable(variable)) if lifted(name) => {
            if name.ends_with("/distinct") {
                found.push((variable.clone(), Bound::Set));
            } else if name.ends_with("/count") {
                found.push((variable.clone(), Bound::Typed(Type::Word("natural".into()))));
            }
        }
        _ => of(&value, &mut found),
    }
    found
}

/// Whether `tree` holds a variable: one that does is a pattern, not a
/// value written out.
fn has_variable(tree: &Syntax) -> bool {
    let mut held = Vec::new();
    tree.variables(&mut held);
    !held.is_empty()
}

/// Whether every event the markup a primitive `deduce` writes in its
/// head binds, `{:html [:li … {:on/change (grocery/toggle {:item ?item})}
/// …]}`, the core form a view expands to, posts a command of
/// `relations` with every field of it and no other, as a view's are
/// ([`commands`]), each filled with what the field holds, as the form's
/// `:when` types it. A primitive form reads no field under `(option …)`,
/// so every field it sends has a value.
pub(crate) fn primitive_commands(tree: &Syntax, relations: &Relations) -> Vec<Refusal> {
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
        return Vec::new();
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
    found
        .into_iter()
        .flat_map(|markup| posted(markup, relations, &BTreeSet::new(), &premises))
        .collect()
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

/// What each event of `markup` sends in a variable, with the type of
/// the command's field it fills and the send as written: checked as a
/// write is ([`mixed`]), so a `natural8` sum sent into a field of
/// `natural` is refused at check.
fn sends(markup: &Syntax, relations: &Relations) -> Vec<(String, Type, String)> {
    let Ok(node) = crate::view::shape(&crate::view::shape::unrepeated(markup)) else {
        return Vec::new();
    };
    let mut sent = Vec::new();
    for event in crate::view::events(&node) {
        let Some(command) = &event.command else {
            continue;
        };
        for claim in relations
            .claims(command)
            .iter()
            .filter(|claim| claim.in_channel())
        {
            let Type::Record(fields) = &claim.value else {
                continue;
            };
            for (label, input) in &event.fields {
                let crate::view::Input::Variable(name) = input else {
                    continue;
                };
                if let Some((_, field)) = fields.iter().find(|(field, _)| field == label) {
                    sent.push((
                        name.clone(),
                        field.kind.clone(),
                        format!(":on{} (:{command} {{:{label} ?{name}}})", event.kind),
                    ));
                }
            }
        }
    }
    sent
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
    premises: &[Syntax],
) -> Vec<Refusal> {
    let types = types_checked(premises, relations, Claim::written);
    let node = match crate::view::shape(&crate::view::shape::unrepeated(markup)) {
        Ok(node) => node,
        Err(error) => return vec![(Vec::new(), error)],
    };
    // Each handler is one of its own, and so is each field it fills.
    let mut refused = Vec::new();
    // How many handlers of an event that post a command are read: the
    // next is the next so written.
    let mut read: BTreeMap<(&str, &str), usize> = BTreeMap::new();
    let events = crate::view::events(&node);
    for event in &events {
        // An event that posts nothing, `{:prevent-default true}`, has no
        // command to check.
        let Some(command) = &event.command else {
            continue;
        };
        // A refusal of a handler is said at the handler as written.
        let nth = read.entry((&event.kind, command)).or_default();
        let mut written = Vec::new();
        handlers_at(markup, &event.kind, command, &[], &mut written);
        let place = written.into_iter().nth(*nth).unwrap_or_default();
        *nth += 1;
        let at = |error| (place.clone(), error);
        let claimed: Vec<BTreeSet<String>> = relations
            .claims(command)
            .iter()
            .filter(|claim| claim.in_channel())
            .map(|claim| match &claim.value {
                Type::Record(fields) => fields.iter().map(|(name, _)| name.clone()).collect(),
                _ => BTreeSet::new(),
            })
            .collect();
        if let Some(error) = relations.contested(command) {
            refused.push(at(error));
            continue;
        }
        if claimed.is_empty() {
            refused.push(at(Error::Refused(format!(
                ":on{} posts {}, which is no concept in the channel: a page posts a concept in the \
                 channel by its `!` name, `(concept :{bare} :the … :as {{…}})` sent as `(:{bare}! {{…}})`",
                event.kind,
                command,
                bare = command.trim_end_matches('!'),
            ))));
            continue;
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
                            refused.push(at(Error::EventType(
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
                        let write = format!(":on{} (:{command} {{:{label} ?{name}}})", event.kind);
                        if let Some(error) = super::resolve::unsaid(
                            &write,
                            name,
                            &field.kind,
                            &types,
                            premises,
                            relations,
                        )
                        .or_else(|| {
                            super::resolve::unheld(
                                &write,
                                &Syntax::Variable(name.clone()),
                                &field.kind,
                                &types,
                                premises,
                                relations,
                            )
                        }) {
                            refused.push(at(error));
                            continue;
                        }
                        if let Some(bound) = types.get(name)
                            && let Some(unfit) = unfit(&field.kind, bound)
                        {
                            refused.push(at(Error::Mistyped(Box::new(crate::Mistyped {
                                write,
                                variable: format!("?{name}"),
                                declared: field.kind.form().to_string(),
                                bound: unfit,
                                folds: false,
                                whole: None,
                                given: None,
                            }))));
                        }
                        continue;
                    }
                };
                let read = event_read_type(steps);
                if !read_fits(read, &field.kind) {
                    refused.push(at(Error::EventType(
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
            let empty = event
                .fields
                .iter()
                .filter_map(|(label, input)| match input {
                    // One the handler, or an element around it, is left out
                    // without is there where it is sent.
                    crate::view::Input::Variable(name)
                        if optional.contains(name) && !event.sure.contains(name) =>
                    {
                        claim
                            .iter()
                            .find(|(field, kind)| field == label && !kind.optional)
                            .map(|_| (label, name))
                    }
                    _ => None,
                });
            for (label, name) in empty {
                refused.push(at(Error::Unfilled(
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
        refused.push(at(Error::Refused(format!(
            ":on{} sends :{}: a handler gives every field its command declares and no other, \
             {}; {why}",
            event.kind,
            command,
            said(&declared.iter().collect::<Vec<_>>())
        ))));
    }
    refused
}

/// Whether a field of type `field` holds what a view's premises bind the
/// variable it is filled with to ([`Bound`]): a value of a type the
/// field holds ([`holds`]), a set where it holds any value, and a value
/// written out where the claim takes it as a write of it would be taken
/// ([`Type::misfit`]), a list or a record holding variables as much as
/// one of constants.
pub(crate) fn fits(field: &Type, bound: &Bound) -> bool {
    match bound {
        Bound::Typed(kind) => holds(field, kind),
        Bound::All(_) | Bound::Tied(_) => unfit(field, bound).is_none(),
        Bound::Set => matches!(field, Type::Any),
        Bound::Number => matches!(field, Type::Any) || number(field).is_some(),
        Bound::Float => {
            matches!(field, Type::Any)
                || number(field).is_some_and(|word| number_kind(word) == "float")
        }
        Bound::Written(value) => field.misfit(value).is_none(),
    }
}

/// What a field of type `field` does not hold of `bound` ([`fits`]), as
/// a refusal names it: of a value of several types, or that several
/// premises bind, the first it does not hold; `None` where it holds it.
///
/// A number read as several number types is one number that each of them
/// holds, so a field that holds any one of them holds it: one read as a
/// `natural` and a `natural8` fits either, and one read as an `integer` and
/// a `float` fits either. A quotient is a `float`, so it says a
/// field holds the number only where that is a `float`.
pub(crate) fn unfit(field: &Type, bound: &Bound) -> Option<String> {
    let each: Vec<Bound> = match bound {
        Bound::All(kinds) => kinds.iter().cloned().map(Bound::Typed).collect(),
        Bound::Tied(each) => each.clone(),
        bound => return (!fits(field, bound)).then(|| bound.said()),
    };
    let (numbers, others): (Vec<&Bound>, Vec<&Bound>) =
        each.iter().partition(|bound| match bound {
            Bound::Typed(kind) => number(kind).is_some(),
            bound => **bound == Bound::Float,
        });
    let held = numbers.iter().any(|bound| match bound {
        Bound::Float => number(field) == Some("float"),
        bound => fits(field, bound),
    });
    numbers
        .into_iter()
        .filter(|_| !held)
        .chain(others)
        .find_map(|bound| unfit(field, bound))
}

/// [`unfit`] of what a rule concludes. A number made by a quotient, and
/// read as another number type, has to fit as each of them there: the
/// engine concludes a whole number joined with a quotient as the float the
/// quotient made, where a select and a page match exactly (#1080).
pub(crate) fn unfit_concluded(field: &Type, bound: &Bound) -> Option<String> {
    let each: Vec<Bound> = match bound {
        Bound::All(kinds) => kinds.iter().cloned().map(Bound::Typed).collect(),
        Bound::Tied(each) => each.clone(),
        bound => return unfit(field, bound),
    };
    match each.contains(&Bound::Float) {
        true => each.iter().find_map(|bound| unfit(field, bound)),
        false => unfit(field, bound),
    }
}

/// The number type words `bound` is read as: its type's, or each of its
/// types', where every one is a number type; `None` otherwise.
fn number_words(bound: &Bound) -> Option<Vec<&str>> {
    match bound {
        Bound::Typed(kind) => Some(vec![number(kind)?]),
        Bound::All(kinds) => kinds.iter().map(number).collect(),
        _ => None,
    }
}

/// The number type word `kind` is, sized or not.
fn number(kind: &Type) -> Option<&str> {
    match kind {
        Type::Word(word) if super::claim::number(word) => Some(word),
        _ => None,
    }
}

/// The one of `kinds`, the types a variable read by several claims holds
/// a value of each of ([`super::resolve::held`]), that holds every other:
/// what one type, a concept's member, says of it, so a write of it is
/// checked as a write of the variable is ([`Bound::All`]). `None` where no
/// one holds the rest. The kinds are met before they are asked of
/// ([`super::resolve::met_types`]), so several listings are here only where
/// they have no case in common, and then neither is the one.
pub(crate) fn holding(kinds: &[Type]) -> Option<Type> {
    kinds
        .iter()
        .find(|wide| kinds.iter().all(|kind| says_of(wide, kind)))
        .cloned()
}

/// Whether a field of type `field` holds a value of type `bound`, the
/// type a view's premises read the variable it is filled with as: a
/// listing where the field lists each of its cases, whatever order either
/// lists them in; a `keyword` where it is a case of one, as every case is a
/// keyword; an `entity` where it is either, as a keyword is the entity it
/// names; and any other where one says of it what the other does
/// ([`says_of`]).
fn holds(field: &Type, bound: &Type) -> bool {
    match (field, bound) {
        (Type::Enum(listed), Type::Enum(cases)) => cases.iter().all(|case| listed.contains(case)),
        (Type::Keyword, Type::Enum(_)) => true,
        (Type::Word(word), Type::Enum(_) | Type::Keyword) if word == "entity" => true,
        (field, bound) => says_of(field, bound),
    }
}

/// Whether one of `field` and `bound` is any, a number is one of a kind
/// and size the field holds ([`super::claim::number_holds`]), or one says
/// no less than the other ([`super::claim::refines`]).
fn says_of(field: &Type, bound: &Type) -> bool {
    if let (Some(field), Some(bound)) = (number(field), number(bound)) {
        return super::claim::number_holds(field, bound);
    }
    matches!(field, Type::Any)
        || matches!(bound, Type::Any)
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
        Syntax::Constant(
            Value::UnsignedInt(_) | Value::SignedInt(_) | Value::Float(_) | Value::Decimal(_),
        ) => "a number",
        Syntax::Constant(Value::Entity(_)) => "a keyword or an entity",
        _ => "a value",
    }
}

/// What the page reads at the event path `steps`: `.checked` a boolean,
/// `.timeStamp` a float (a browser's is fractional, so a natural or an
/// integer field would refuse it when the event fires), a custom
/// element's `.detail…` whatever JSON scalar it holds, and every other
/// read text.
fn event_read_type(steps: &[String]) -> &'static str {
    let steps: Vec<&str> = steps.iter().map(String::as_str).collect();
    match steps.as_slice() {
        [_, "checked"] => "a boolean",
        ["timeStamp"] => "a float",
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
        "a float" => word == "float",
        _ => word == "text" || word == "boolean" || number,
    }
}

/// Into `found`, the ways inside `markup`, itself at `at`, to the handlers
/// of the event `kind` that post `command`, in the order they are written:
/// an element's member by its place, an attribute by its entry.
fn handlers_at(markup: &Syntax, kind: &str, command: &str, at: &[Segment], found: &mut Vec<Path>) {
    let posts = |entry: &Syntax| {
        let entry = super::option(entry).unwrap_or(entry);
        let send = match entry {
            Syntax::Map(entries) => entries
                .iter()
                .find(|(key, _)| member(key) == Some("assert"))
                .map(|(_, send)| send),
            other => Some(other),
        };
        send.and_then(|send| match super::option(send).unwrap_or(send) {
            Syntax::Application(relation, _) => match &**relation {
                Syntax::Reference(name) => Some(name.as_str()),
                other => other.as_label(),
            },
            _ => None,
        }) == Some(command)
    };
    let inside = |segment: Segment| [at, &[segment]].concat();
    match markup {
        Syntax::Tuple(items) => {
            for (index, item) in items.iter().enumerate() {
                let at = inside(Segment::Item(index));
                match item {
                    Syntax::Map(entries) if index == 1 => {
                        for (place, (key, entry)) in entries.iter().enumerate() {
                            let handler = matches!(key, Syntax::Reference(name)
                                if name.strip_prefix("on/") == Some(kind));
                            if handler && posts(entry) {
                                found.push([at.as_slice(), &[Segment::Value(place)]].concat());
                            }
                        }
                    }
                    other => handlers_at(other, kind, command, &at, found),
                }
            }
        }
        Syntax::Application(operator, operand) if matches!(&**operator, Syntax::Reference(word) if word == crate::pattern::REST || word == "option") => {
            for (index, item) in operand.items.iter().enumerate() {
                handlers_at(item, kind, command, &inside(Segment::Item(index)), found);
            }
        }
        _ => {}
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
/// of a template, `:on/<kind> (todo/rename! {:item ?todo :title
/// .target.value})`. A field is a variable of the row, a value, or a path
/// into the event of [`EVENT_READS`]. Anything else under an `on…`
/// attribute is refused: a page would run it. A repeat is looked
/// through.
pub(crate) fn events(markup: &Syntax) -> Result<Syntax, Error> {
    // The row a spread holds, `(distinct ROW)`, `(list ROW :by ?at)`, and
    // `{?at ROW}` as a list is read.
    let row = |held: &Syntax| match held {
        Syntax::Map(entries) => {
            let entries = entries.iter();
            let each = entries.map(|(key, row)| Ok((key.clone(), events(row)?)));
            each.collect::<Result<_, Error>>().map(Syntax::Map)
        }
        _ if let Some(row) = super::wrapped(held, "distinct") => {
            Ok(super::apply("distinct", vec![events(row)?]))
        }
        Syntax::Application(operator, operand)
            if held.applies() == Some(crate::primitive::LIST)
                && crate::primitive::by(held).is_some() =>
        {
            let mut operand = operand.clone();
            operand.items[0] = events(&operand.items[0])?;
            Ok(Syntax::Application(operator.clone(), operand))
        }
        _ => events(held),
    };
    match markup {
        _ if let Some(held) = super::option(markup) => {
            Ok(super::apply("option", vec![events(held)?]))
        }
        _ if let Some(rows) = crate::pattern::rest_of(markup) => {
            Ok(crate::pattern::rest(row(rows)?))
        }
        Syntax::Application(operator, operand) if crate::view::shape::spread::is_rows(markup) => {
            Ok(Syntax::Application(
                operator.clone(),
                Parameters {
                    items: operand.items.iter().map(row).collect::<Result<_, _>>()?,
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
                    (1.., _) if let Some(rows) = undotted(item) => {
                        return Err(ShapeError::Undotted(rows).into());
                    }
                    _ => events(item)?,
                });
            }
            Ok(Syntax::Tuple(lowered))
        }
        other => Ok(other.clone()),
    }
}

/// The list or the set of elements `part` of an element is, as it is written,
/// where no `...` stands before it: `(list [:li ?t] :by ?at)`, read as a tuple
/// of its rows, or `(distinct [:li ?t])`.
fn undotted(part: &Syntax) -> Option<String> {
    use crate::view::shape::spread;
    let list = match part {
        Syntax::Tuple(items) => match items.as_slice() {
            [rows] => spread::parts(rows).is_some_and(|(_, key)| key.is_some()),
            _ => false,
        },
        _ => matches!(super::wrapped(part, "distinct"), Some(Syntax::Tuple(_))),
    };
    list.then(|| part.to_string())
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
    // One left out where a value it sends is missing.
    if let Some(held) = super::option(value) {
        return Ok(super::apply("option", vec![handler(name, held)?]));
    }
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
    // What a page posts is read later, with the claims of the document it is
    // posted to, so a name only a macro's author claims would be lost.
    #[cfg(feature = "repository")]
    if crate::syntax_rules::is_marked(command) {
        return Err(Error::Posted(format!(":{command}"), String::new()));
    }
    for (label, term) in &operand.terms {
        match term {
            Syntax::Variable(_) | Syntax::Constant(_) => {}
            // `:note (option ?note)`: sent where it has a value.
            _ if matches!(super::option(term), Some(Syntax::Variable(_))) => {}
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
