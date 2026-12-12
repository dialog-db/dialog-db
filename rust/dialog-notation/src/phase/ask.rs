//! What is asked: a `select`, and a `query`, in the agreed spelling.
//! Neither is a definition of the design, so neither is expanded to a
//! core form: each fact it reads is resolved by the resolve phase
//! ([`super::resolve::body`]) and put as the engine reads it
//! ([`super::compile::engine_read`]), and the analyzer's query machinery
//! is given the `select` or the `query` over those reads.
//!
//! A query's head, `(?t :todo/card {:title ?x})`, and a use of a query,
//! are given to that machinery as it names a query, `(todo/card ?t is:
//! ?r)`: a query has no primitive form (`guide/src/definitions.md` has
//! none), and the machinery that answers one is the analyzer's.
//!
//! Three things a query says are given to that machinery as it says
//! them: a count of the rows its premises match, `(?count count ?todo)`
//! ([`counting`]); markup, `(?view :html/render […])`, each handler in
//! it resolved as a send ([`RENDER`]); and the reads of one subject in
//! one domain beside one that may be missing, read as one ([`together`]).
//!
//! An analyzer [`with_view_plans`](crate::Analyzer::with_view_plans)
//! also lowers each agreed `view` to queries of the older spelling
//! (`view_queries`): `(query (NAME S is: ?html) premises… (view ?html
//! M))`, and for its repeat `(... X)` a query of the rows,
//! `(query (NAME/rows ?by subject: ?S is: ?item) … (view ?item X))`,
//! which the first collects. A `select` of one such view, and a view's
//! read of another, is then a use of its query
//! (`Asking::fact`), so the select compiles to a
//! [`Step::View`](crate::Step::View). A handler in its markup,
//! `:onchange (:item/rename! {:item ?item :title .target.value})`, is
//! kept as the binding a page is given; its fields are row variables,
//! values, or reads of the event from a closed set.

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;

use crate::Error;
use crate::syntax::{Parameters, Syntax};
use crate::written::{Path, Segment};

use super::claim::Relations;
use super::core::Member;
use super::{Refusal, apply, formula_parts, is_fact, member, option};

mod view;
use view::viewed;
pub(crate) use view::{view_parts, view_queries};

/// Whether any part of `tree` is written as a fact or as a formula of
/// the agreed spelling.
pub(crate) fn uses_facts(tree: &Syntax) -> bool {
    if is_fact(tree) || formula_parts(tree).is_some() {
        return true;
    }
    match tree {
        Syntax::Application(operator, operand) => {
            uses_facts(operator)
                || operand.items.iter().any(uses_facts)
                || operand.terms.values().any(uses_facts)
        }
        Syntax::Tuple(items) => items.iter().any(uses_facts),
        Syntax::Map(entries) => entries
            .iter()
            .any(|(key, value)| uses_facts(key) || uses_facts(value)),
        _ => false,
    }
}

/// A `select` or a `query` in the agreed spelling, its facts resolved
/// and put as the engine reads them; `None` for one that does not use
/// it.
pub(crate) fn lower(tree: &Syntax, relations: &Relations) -> Result<Option<Syntax>, Refusal> {
    if !matches!(tree.applies(), Some("select" | "query")) || !uses_facts(tree) {
        return Ok(None);
    }
    let asking = Asking {
        relations,
        fresh: Cell::new(0),
        counts: RefCell::new(Vec::new()),
        invocations: RefCell::new(super::expand::Invocations::of(tree)),
        keys: RefCell::new(super::compile::Keys::default()),
        views: false,
    };
    let operand = tree.operand().cloned().unwrap_or_default();
    match tree.applies() {
        Some("select") => {
            // A view kept as a plan, asked alone, is asked as the query
            // its template is laid out by, and compiles to its plan.
            let asking = Asking {
                views: matches!(operand.items.as_slice(), [one] if viewed(one, relations).is_some()),
                ..asking
            };
            let mut read = asking.premises(&operand.items, 0, &Path::new())?;
            asking.uncounted("a select")?;
            // A select reports its first part. A fact of several
            // relations asked on its own reports its first relation and
            // reads them all.
            if operand.items.len() == 1
                && read.len() > 1
                && let Some(first) = read.first().cloned()
            {
                read.insert(0, first);
            }
            Ok(Some(with(apply("select", read), &operand.terms)))
        }
        _ => {
            let Some(head) = operand.items.first() else {
                return Ok(None);
            };
            if !is_fact(head) {
                let mut items = vec![head.clone()];
                items.extend(asking.premises(&operand.items, 1, &Path::new())?);
                asking.uncounted("a query whose head is no fact")?;
                return Ok(Some(with(apply("query", items), &operand.terms)));
            }
            // What follows the head and is no premise is about the
            // query: `:route/path "/todos"`.
            let mut from = 1;
            while from + 1 < operand.items.len()
                && !matches!(operand.items[from], Syntax::Application(..))
            {
                from += 2;
            }
            let mut premises = asking.premises(&operand.items, from, &Path::new())?;
            let counts = asking.counts.take();
            let (head, answer) = asking.head(head)?;
            for (at, count, counted) in counts {
                premises = counting(premises, &head, &count, &counted)
                    .map_err(|error| (at.clone(), error))?;
            }
            premises = repeats(premises, &head).map_err(|error| (Path::new(), error))?;
            premises.extend(answer);
            let mut items = vec![head];
            items.extend(premises);
            Ok(Some(with(apply("query", items), &operand.terms)))
        }
    }
}

/// `tree` with `terms` as its named parts.
fn with(mut tree: Syntax, terms: &BTreeMap<String, Syntax>) -> Syntax {
    if let Some(operand) = tree.operand_mut() {
        operand.terms = terms.clone();
    }
    tree
}

/// The fields of `read`, a read as the engine reads it.
fn fact_terms(read: &Syntax) -> BTreeMap<String, Syntax> {
    read.operand()
        .map(|operand| operand.terms.clone())
        .unwrap_or_default()
}

/// Whether a field of `terms` is read where it may be missing.
fn optional(terms: &BTreeMap<String, Syntax>) -> bool {
    terms.values().any(|term| {
        matches!(term, Syntax::Application(operator, _)
            if operator.as_label() == Some(crate::primitive::OPTIONAL))
    })
}

/// `read`, the premises as the engine reads them, with every read of a
/// subject in one domain read in one with a field of it that may be
/// missing: Dialog-DB refuses the rule that reports such a field read
/// beside another read of the subject's (`RequiredHeadFromOptional`,
/// `rust/dialog-query/src/rule/analyzer.rs:603`), and answers it read in
/// one.
fn together(read: Vec<Syntax>) -> Vec<Syntax> {
    let mut kept: Vec<Syntax> = Vec::new();
    let mut rest = read;
    while !rest.is_empty() {
        let mut first = rest.remove(0);
        if first
            .operand()
            .is_some_and(|operand| optional(&operand.terms))
        {
            let mut others = Vec::new();
            for other in std::mem::take(&mut rest) {
                match beside(&mut first, &other) {
                    Some(merged) => merged.extend(fact_terms(&other)),
                    None => others.push(other),
                }
            }
            rest = others;
            let mut earlier = Vec::new();
            for other in std::mem::take(&mut kept) {
                match beside(&mut first, &other) {
                    Some(merged) => merged.extend(fact_terms(&other)),
                    None => earlier.push(other),
                }
            }
            kept = earlier;
        }
        kept.push(first);
    }
    kept
}

/// The fields of `other`, where `read` is to be read beside them: both
/// reads of one subject in one domain, one of them of a field that may
/// be missing, and neither gathering (`(distinct ?x)` is a read of its
/// own, grouped by the rest).
fn beside<'a>(other: &'a mut Syntax, read: &Syntax) -> Option<&'a mut BTreeMap<String, Syntax>> {
    let gathers = |terms: &BTreeMap<String, Syntax>| {
        terms
            .values()
            .any(|term| super::wrapped(term, "distinct").is_some())
    };
    let (Syntax::Application(operator, operand), Syntax::Application(read_operator, read_operand)) =
        (&mut *other, read)
    else {
        return None;
    };
    let together = matches!(&**operator, Syntax::Reference(_))
        && operator == read_operator
        && operand.items == read_operand.items
        && operand.items.len() == 1
        && !gathers(&operand.terms)
        && !gathers(&read_operand.terms)
        && read_operand
            .terms
            .keys()
            .all(|key| !operand.terms.contains_key(key));
    together.then_some(&mut operand.terms)
}

/// `value`, the record a use of a query names, holding the members it
/// does not name, `{:title ?x ... _}`: a use names the members it wants
/// (`design/relations/haiku/guide.md`, "A record is read by naming the
/// members you want"), as a read of a stored record does. A set, an
/// entry `{?k ?v}` and a record that says what takes the rest are as
/// written.
fn open(value: Syntax) -> Syntax {
    let Syntax::Map(mut entries) = value else {
        return value;
    };
    let named = !entries.is_empty()
        && entries.iter().all(|(key, _)| {
            member(key).is_some()
                && !matches!(key, Syntax::Reference(name) if name == crate::pattern::REST)
        });
    if named {
        entries.push((
            Syntax::Reference(crate::pattern::REST.into()),
            Syntax::Blank,
        ));
    }
    Syntax::Map(entries)
}

/// What `(distinct x)` or `(option x)` holds, or `x` itself.
fn bare(written: &Syntax) -> Syntax {
    super::wrapped(written, "distinct")
        .or_else(|| option(written))
        .cloned()
        .unwrap_or_else(|| written.clone())
}

struct Asking<'a> {
    relations: &'a Relations,
    fresh: Cell<usize>,
    /// Each count a query's premises say, `(?count count ?todo)`, where
    /// it is written: the variable it binds and the one it counts.
    counts: RefCell<Vec<(Path, String, String)>>,
    /// The names the entities of the handlers of the whole form are
    /// derived into, none a variable of the form has: two premises of
    /// markup each derive theirs apart.
    invocations: RefCell<super::expand::Invocations>,
    /// The keys of its reads of an entry at any key, each its own
    /// ([`super::compile::Keys`]).
    keys: RefCell<super::compile::Keys>,
    /// Whether a read of a view kept as a plan, `(?p :todo/page {:html
    /// ?h})`, is a call of the query its template is laid out by: in a
    /// select of that read alone, and in a view's own lowering
    /// ([`view_queries`]).
    views: bool,
}

/// The attribute of the standard library's relation of markup: `(?view
/// :html/render [:article …])` binds `?view` to the markup, which a
/// query builds and nothing stores.
pub(crate) const RENDER: &str = "dialog.html/render";

/// `premises`, a query's premises as the engine reads them, with the
/// count `(?count count ?counted)` among them said as the analyzer's
/// query machinery counts: the reads that name `?counted` are the rows
/// counted, together, each of a value of `?counted` once, `(is ?count
/// (count (distinct ?counted (and READ…))))`; what they say of the
/// variables of `head`, the rest of their terms left out, is what each
/// count is of, read beside the premises that do not name `?counted`.
/// So a group with nothing counted has the count 0:
///
/// ```clj
/// (query (?list :list/remaining ?count)
///   (?list :list/item {_ ?todo}) (?todo :todo/status :todo) (?count count ?todo))
/// ; is asked as
/// (query (list/remaining ?list is: ?count)
///   (app.list ?list entry: (… _ …))
///   (is ?count (count (distinct ?todo (and (app.list ?list entry: (… ?todo …))
///                                          (app.todo ?todo status: …))))))
/// ```
fn counting(
    premises: Vec<Syntax>,
    head: &Syntax,
    count: &str,
    counted: &str,
) -> Result<Vec<Syntax>, Error> {
    let names = |tree: &Syntax| {
        let mut names = Vec::new();
        tree.variables(&mut names);
        names
    };
    let grouped: Vec<String> = names(head)
        .into_iter()
        .filter(|name| name != count)
        .collect();
    let (rows, mut kept): (Vec<Syntax>, Vec<Syntax>) = premises
        .into_iter()
        .partition(|premise| names(premise).iter().any(|name| name == counted));
    if rows.is_empty() {
        return Err(Error::Refused(format!(
            "(?{count} count ?{counted}) counts ?{counted}, and no premise reads it"
        )));
    }
    for row in &rows {
        let group = blanked(row, &grouped);
        if names(&group).iter().any(|name| grouped.contains(name)) && !kept.contains(&group) {
            kept.push(group);
        }
    }
    kept.push(apply(
        "is",
        vec![
            Syntax::Variable(count.to_string()),
            apply(
                "count",
                vec![apply(
                    "distinct",
                    vec![
                        Syntax::Variable(counted.to_string()),
                        apply(crate::expand::query::AND, rows),
                    ],
                )],
            ),
        ],
    ));
    Ok(kept)
}

/// `premises`, a query's premises as the analyzer's query machinery reads
/// them, with each repeat in its markup, `(... X)`, said as that
/// machinery repeats: `X` is built once for each row the premises that
/// only it names match, beside the rest (`design/relations/haiku/
/// guide.md`, "Pages": "`(... X)` repeats `X` once per row the premises
/// match; with none it is omitted"). Those premises are taken out of the
/// query's and given to the repeat, `(... X READ)`, `READ` one of them
/// or `(and READ…)`; the rest of the markup is built once.
///
/// ```clj
/// (?list :list/entry {:todo ?todo :title ?title})
/// (?view :html/render [:ul (... [:li ?title])])
/// ; is asked as
/// (is ?view [:ul (... [:li ?title] (list/entry ?list is: {:todo ?todo :title ?title ... _}))])
/// ```
fn repeats(premises: Vec<Syntax>, head: &Syntax) -> Result<Vec<Syntax>, Error> {
    /// Premises, each with its place among them.
    type Numbered = Vec<(usize, Syntax)>;
    let names = |tree: &Syntax| {
        let mut names = Vec::new();
        tree.variables(&mut names);
        names
    };
    let mut premises = premises;
    let mut at = 0;
    while at < premises.len() {
        let premise = premises[at].clone();
        let Some([view, markup]) = (premise.applies() == Some("is"))
            .then(|| premise.operand().map(|operand| operand.items.as_slice()))
            .flatten()
            .and_then(|items| <&[Syntax; 2]>::try_from(items).ok())
        else {
            at += 1;
            continue;
        };
        let mut found = Vec::new();
        repeated_in(markup, &mut found)?;
        if found.is_empty() {
            at += 1;
            continue;
        }
        // What the markup names outside its repeats, the head and the
        // variable it binds are given by the query's own rows.
        let mut outside = names(head);
        outside.extend(names(view));
        outside.extend(names(&without_repeats(markup)));
        let mut rewritten = markup.clone();
        for repeated in found {
            let own: Vec<String> = names(&repeated)
                .into_iter()
                .filter(|name| !outside.contains(name))
                .collect();
            let (reads, kept): (Numbered, Numbered) = premises
                .iter()
                .cloned()
                .enumerate()
                .filter(|(index, _)| *index != at)
                .partition(|(_, premise)| names(premise).iter().any(|name| own.contains(name)));
            if reads.is_empty() {
                return Err(Error::Refused(format!(
                    "(... {repeated}) repeats once per row, and no premise but the markup's names \
                     what it holds"
                )));
            }
            let reads: Vec<Syntax> = reads.into_iter().map(|(_, read)| read).collect();
            let read = match reads.as_slice() {
                [one] => one.clone(),
                _ => apply(crate::expand::query::AND, reads),
            };
            rewritten = replace_repeat(&rewritten, &repeated, &read);
            let position = kept.iter().filter(|(index, _)| *index < at).count();
            let mut rest: Vec<Syntax> = kept.into_iter().map(|(_, premise)| premise).collect();
            rest.insert(position, premise.clone());
            premises = rest;
            at = position;
        }
        premises[at] = apply("is", vec![view.clone(), rewritten]);
        at += 1;
    }
    Ok(premises)
}

/// Each `X` of a repeat `(... X)` in `markup`; a repeat inside another is
/// a later step.
pub(crate) fn repeated_in(markup: &Syntax, found: &mut Vec<Syntax>) -> Result<(), Error> {
    match markup {
        Syntax::Application(operator, operand) if matches!(&**operator, Syntax::Reference(word) if word == crate::pattern::REST) =>
        {
            let [repeated] = operand.items.as_slice() else {
                return Err(Error::Refused(format!(
                    "{markup}: a repeat holds the markup it repeats, `(... [:li ?title])`"
                )));
            };
            let mut inner = Vec::new();
            repeated_in(repeated, &mut inner)?;
            if !inner.is_empty() {
                return Err(Error::Unsupported(format!(
                    "{markup} repeats markup that repeats: a repeat inside another is a later \
                     step"
                )));
            }
            found.push(repeated.clone());
            Ok(())
        }
        Syntax::Application(_, operand) => {
            for item in &operand.items {
                repeated_in(item, found)?;
            }
            Ok(())
        }
        Syntax::Tuple(items) => items.iter().try_for_each(|item| repeated_in(item, found)),
        Syntax::Map(entries) => entries
            .iter()
            .try_for_each(|(_, value)| repeated_in(value, found)),
        _ => Ok(()),
    }
}

/// `markup` with each repeat in it taken out.
pub(crate) fn without_repeats(markup: &Syntax) -> Syntax {
    match markup {
        Syntax::Application(operator, _) if matches!(&**operator, Syntax::Reference(word) if word == crate::pattern::REST) => {
            Syntax::Blank
        }
        Syntax::Application(operator, operand) => Syntax::Application(
            operator.clone(),
            Parameters {
                items: operand.items.iter().map(without_repeats).collect(),
                terms: operand.terms.clone(),
            },
        ),
        Syntax::Tuple(items) => Syntax::Tuple(items.iter().map(without_repeats).collect()),
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, value)| (key.clone(), without_repeats(value)))
                .collect(),
        ),
        other => other.clone(),
    }
}

/// `markup` with the repeat of `repeated` given what it repeats over,
/// `(... X READ)`.
fn replace_repeat(markup: &Syntax, repeated: &Syntax, read: &Syntax) -> Syntax {
    match markup {
        Syntax::Application(operator, operand)
            if matches!(&**operator, Syntax::Reference(word) if word == crate::pattern::REST)
                && operand.items.as_slice() == std::slice::from_ref(repeated) =>
        {
            Syntax::Application(
                operator.clone(),
                Parameters {
                    items: vec![repeated.clone(), read.clone()],
                    terms: Default::default(),
                },
            )
        }
        Syntax::Application(operator, operand) => Syntax::Application(
            operator.clone(),
            Parameters {
                items: operand
                    .items
                    .iter()
                    .map(|item| replace_repeat(item, repeated, read))
                    .collect(),
                terms: operand.terms.clone(),
            },
        ),
        Syntax::Tuple(items) => Syntax::Tuple(
            items
                .iter()
                .map(|item| replace_repeat(item, repeated, read))
                .collect(),
        ),
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, value)| (key.clone(), replace_repeat(value, repeated, read)))
                .collect(),
        ),
        other => other.clone(),
    }
}

/// `tree` with every variable but those of `kept` written `_`.
fn blanked(tree: &Syntax, kept: &[String]) -> Syntax {
    match tree {
        Syntax::Variable(name) if !kept.contains(name) => Syntax::Blank,
        Syntax::Application(operator, operand) => Syntax::Application(
            Box::new(blanked(operator, kept)),
            Parameters {
                items: operand
                    .items
                    .iter()
                    .map(|item| blanked(item, kept))
                    .collect(),
                terms: operand
                    .terms
                    .iter()
                    .map(|(label, term)| (label.clone(), blanked(term, kept)))
                    .collect(),
            },
        ),
        Syntax::Tuple(items) => {
            Syntax::Tuple(items.iter().map(|item| blanked(item, kept)).collect())
        }
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, value)| (blanked(key, kept), blanked(value, kept)))
                .collect(),
        ),
        other => other.clone(),
    }
}

impl Asking<'_> {
    /// Refuse the first count the premises said, where `what` has nothing
    /// a count is grouped by: a count is of the rows a query's premises
    /// match, for each answer of its head, a fact ([`counting`]).
    fn uncounted(&self, what: &str) -> Result<(), Refusal> {
        match self.counts.borrow().first() {
            None => Ok(()),
            Some((at, count, counted)) => Err((
                at.clone(),
                Error::Unsupported(format!(
                    "(?{count} count ?{counted}) in {what}: a count is of the rows a query's \
                     premises match, for each answer of its head, `(query (?l :list/size ?n) … \
                     (?n count ?t))`"
                )),
            )),
        }
    }

    /// A variable of the asking's own, `?record[1]`: tagged as the reader
    /// never reads, so it is none of the author's.
    fn fresh(&self, what: &str) -> String {
        let next = self.fresh.get() + 1;
        self.fresh.set(next);
        crate::syntax::tagged(what, &next.to_string())
    }

    /// The premises among `items` from `from`, as the analyzer reads
    /// them.
    fn premises(&self, items: &[Syntax], from: usize, base: &Path) -> Result<Vec<Syntax>, Refusal> {
        let mut read = Vec::new();
        for (index, item) in items.iter().enumerate().skip(from) {
            let at = super::joined(base, [Segment::Item(index)]);
            if let Some((Syntax::Variable(count), "count", Syntax::Variable(counted))) =
                formula_parts(item)
            {
                // What `unless` holds matches no row, so nothing in it is
                // counted: a count there would count the query's rows.
                if !base.is_empty() {
                    return Err((
                        at,
                        Error::Unsupported(format!(
                            "(?{count} count ?{counted}) inside `unless`: a count is of the \
                             rows a query's premises match, and what `unless` holds matches \
                             none"
                        )),
                    ));
                }
                self.counts
                    .borrow_mut()
                    .push((at, count.clone(), counted.clone()));
                continue;
            }
            if let Some(rendered) = self.render(item, &at)? {
                read.extend(rendered);
                continue;
            }
            if is_fact(item) {
                for one in super::read::split(item, &at)? {
                    read.push(self.fact(&one)?);
                }
            } else if let Some((left, "!=", right)) = formula_parts(item) {
                // What holds where `=` does not: the notation's own.
                read.push(Syntax::Application(
                    Box::new(Syntax::Reference("!=".into())),
                    Parameters {
                        items: vec![left.clone()],
                        terms: BTreeMap::from([("is".into(), right.clone())]),
                    },
                ));
            } else if formula_parts(item).is_some() || super::typed(item).is_some() {
                let member = Member::at(item.clone(), at);
                let (premise, _) = super::resolve::premise(&member, self.relations)?;
                let lowered = super::compile::engine_premise(&premise)
                    .map_err(|error| (member.written(&[]), error))?;
                read.push(lowered);
            } else if item.applies() == Some("unless")
                && let Some(operand) = item.operand()
            {
                let inner = self.premises(&operand.items, 0, &at)?;
                read.push(with(apply("unless", inner), &operand.terms));
            } else {
                read.push(item.clone());
            }
        }
        Ok(together(read))
    }

    /// What `item`, written at `at`, is asked as where it is a fact of
    /// the relation of markup, [`RENDER`]: `(?view :html/render
    /// [:article …])` binds `?view` to the markup, each handler in it
    /// resolved as a send and kept as data ([`super::handler`]), and the
    /// derivations of the handlers' entities read beside it. `None` for
    /// anything else.
    fn render(&self, item: &Syntax, at: &Path) -> Result<Option<Vec<Syntax>>, Refusal> {
        let Some((Some(subject), relation, markup)) = super::fact_parts(item) else {
            return Ok(None);
        };
        let member = Member::at(item.clone(), at.clone());
        let Some(name) = relation.as_label() else {
            return Ok(None);
        };
        let rendered = self
            .relations
            .claims(name)
            .iter()
            .any(|claim| claim.the == RENDER);
        if !rendered {
            return Ok(None);
        }
        let Syntax::Variable(_) = subject else {
            return Err((
                member.written(&[]),
                Error::Refused(format!(
                    "{item} renders markup as {subject}: what `:{name}` binds is a variable, \
                     `(?view :{name} [:article …])`"
                )),
            ));
        };
        // A send a handler holds is the fact of its invocation, and the
        // derivation of that entity is read beside the markup, as the
        // expansion writes a view's ([`super::expand::sends`]).
        let mut derivations = Vec::new();
        let markup = super::expand::sends(
            &markup,
            &mut self.invocations.borrow_mut(),
            &mut derivations,
        );
        let markup = super::resolve::markup(&markup, &member, self.relations)?;
        let mut read = Vec::new();
        for derivation in derivations {
            let (derivation, _) =
                super::resolve::premise(&Member::at(derivation, at.clone()), self.relations)?;
            read.push(
                super::compile::engine_premise(&derivation)
                    .map_err(|error| (member.written(&[]), error))?,
            );
        }
        let markup =
            super::handler::encoded(&markup).map_err(|error| (member.written(&[]), error))?;
        read.push(apply("is", vec![subject.clone(), markup]));
        Ok(Some(read))
    }

    /// A fact of one relation read, as the analyzer reads it.
    fn fact(&self, member: &Member) -> Result<Syntax, Refusal> {
        if self.views
            && let Some((subject, query, html)) = viewed(&member.form, self.relations)
        {
            return Ok(Syntax::Application(
                Box::new(Syntax::Reference(query.to_string())),
                Parameters {
                    items: vec![subject.clone()],
                    terms: BTreeMap::from([("is".into(), html.clone())]),
                },
            ));
        }
        match super::resolve::body(member, self.relations)? {
            Ok(fact) => {
                let fact = self.keys.borrow_mut().apart(&fact);
                super::compile::engine_read(&fact).map_err(|error| (member.written(&[]), error))
            }
            Err(Some(query)) => {
                let Syntax::Application(subject, operand) = &member.form else {
                    return Ok(member.form.clone());
                };
                let value = open(operand.items.get(1).cloned().unwrap_or(Syntax::Blank));
                Ok(Syntax::Application(
                    Box::new(Syntax::Reference(query)),
                    Parameters {
                        items: vec![(**subject).clone()],
                        terms: BTreeMap::from([("is".into(), value)]),
                    },
                ))
            }
            Err(None) => Ok(member.form.clone()),
        }
    }

    /// The head a query in the agreed spelling is asked by, and what it
    /// adds to its premises to answer it: `(query (?t :todo/card {:title
    /// ?x}) …)` is `(query (todo/card ?t is: ?r) … (is ?r {:title ?x}))`.
    fn head(&self, head: &Syntax) -> Result<(Syntax, Vec<Syntax>), Refusal> {
        let refused = || {
            (
                vec![Segment::Item(0)],
                Error::Refused(format!(
                    "{head} is no head of a query: it is one relation of one subject, `(?t \
                     :todo/card {{:title ?x}})`"
                )),
            )
        };
        let Syntax::Application(subject, operand) = head else {
            return Err(refused());
        };
        let [relation, value] = operand.items.as_slice() else {
            return Err(refused());
        };
        let name = relation.as_label().ok_or_else(refused)?.to_string();
        let mut terms = BTreeMap::new();
        let mut answer = Vec::new();
        match value {
            Syntax::Map(entries) => {
                let record = Syntax::Variable(self.fresh("record"));
                let entries = entries
                    .iter()
                    .map(|(key, member_value)| {
                        let key = match member(key) {
                            Some(name) if super::is_type_word(name) => super::keyword(name),
                            _ => key.clone(),
                        };
                        (key, bare(member_value))
                    })
                    .collect();
                answer.push(apply("is", vec![record.clone(), Syntax::Map(entries)]));
                terms.insert("is".to_string(), record);
            }
            value => {
                terms.insert("is".to_string(), bare(value));
            }
        }
        Ok((
            Syntax::Application(
                Box::new(Syntax::Reference(name)),
                Parameters {
                    items: vec![(**subject).clone()],
                    terms,
                },
            ),
            answer,
        ))
    }
}
