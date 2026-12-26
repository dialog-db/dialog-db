//! What is asked: a `select` in the agreed spelling. It is no
//! definition of the design, so it is not expanded to a core form: each
//! fact it reads is resolved by the resolve phase
//! ([`super::resolve::body`]) and put as the engine reads it
//! ([`super::compile::engine_read`]), and the select is given to the
//! analyzer over those reads.
//!
//! The reads of one subject in one domain beside one that may be
//! missing are read as one ([`together`]).

use std::cell::RefCell;
use std::collections::BTreeMap;

use crate::Error;
use crate::syntax::{Parameters, Syntax};
use crate::written::{Path, Segment};

use super::claim::Relations;
use super::core::Member;
use super::{Refusal, apply, formula_parts, is_fact};

/// Whether `item` is a primitive resolver fact, `(_ claim/one {:the … :of … :is …})`.
fn is_resolver(item: &Syntax) -> bool {
    matches!(super::primitive::Fact::read(item), Ok(Some(_)))
}

/// Whether any premise in `items` asks a supplied formula (`syntax/read`,
/// `syntax/expand`, `syntax/analyze`).
fn asks_supplied(items: &[Syntax]) -> bool {
    items.iter().any(|item| {
        formula_parts(item).is_some_and(|(_, name, _)| crate::supplied::NAMES.contains(&name))
    })
}

/// Lowers an infix supplied formula `({:text ?s} syntax/read {:at ?n :tree ?t})`
/// in a `select` into the internal keyword-headed application the supplied
/// evaluator reads (`(:syntax.read text: ?s at: ?n tree: ?t)`).
fn supplied_formula(
    tree: &Syntax,
    input: &Syntax,
    supplied: &str,
    output: &Syntax,
) -> Result<Syntax, Error> {
    let field_name = |key: &Syntax| -> Option<String> {
        match key {
            Syntax::Constant(dialog_corpus::Value::String(text)) => Some(text.clone()),
            other => super::member(other)
                .map(str::to_string)
                .or_else(|| match other {
                    Syntax::Reference(name) if name != crate::pattern::REST => Some(name.clone()),
                    _ => None,
                }),
        }
    };
    let (Syntax::Map(inputs), Syntax::Map(outputs)) = (input, output) else {
        return Err(Error::Refused(format!(
            "{tree}: `{supplied}` takes a record of inputs and gives a record of outputs, \
             `({{:text ?s}} syntax/read {{:at ?n :tree ?t}})`"
        )));
    };
    let mut parts = BTreeMap::new();
    for (key, value) in inputs.iter().chain(outputs.iter()) {
        let name = field_name(key).ok_or_else(|| {
            Error::Refused(format!(
                "{tree} gives `{supplied}` a key {key} that is not a field name"
            ))
        })?;
        parts.insert(name, value.clone());
    }
    let keyword = Syntax::Constant(dialog_corpus::Value::Entity(
        dialog_corpus::Entity::try_from(format!("{}:", crate::supplied::keyword(supplied)))
            .map_err(|err| Error::Refused(format!("{tree}: {err}")))?,
    ));
    Ok(Syntax::Application(
        Box::new(keyword),
        Parameters {
            items: Vec::new(),
            terms: parts,
        },
    ))
}

/// A `select` in the agreed spelling, its facts resolved and lowered
/// directly to `(rule (report head) premise…)`; `None` for any form that
/// is not a `select`.
pub(crate) fn lower(tree: &Syntax, relations: &Relations) -> Result<Option<Syntax>, Refusal> {
    if tree.applies() != Some("select") {
        return Ok(None);
    }
    let items = tree.operand().map_or(&[][..], |operand| &operand.items);
    let members = members(items)?;
    let premises: Vec<&Syntax> = members.iter().map(|member| &member.form).collect();
    if let Some((at, error)) = super::optional::unsaid(&premises, relations) {
        return Err((members[at].written(&[]), error));
    }
    let lowered = lowered(tree, relations)?;
    if let Some((at, error)) = super::optional::unbound(&premises, &[]) {
        return Err((members[at].written(&[]), error));
    }
    reported(items)?;
    Ok(lowered)
}

/// What must hold together among `items`, a select's parts, each fact of
/// several relations as one a relation.
fn members(items: &[Syntax]) -> Result<Vec<Member>, Refusal> {
    let mut members = Vec::new();
    for (index, item) in items.iter().enumerate() {
        let at = vec![Segment::Item(index)];
        if is_fact(item) {
            members.extend(super::read::split(item, &at)?);
        } else if item.applies() != Some("unless") {
            members.push(Member::at(item.clone(), at));
        }
    }
    Ok(members)
}

/// Refuse a first part, which a select reports, that may have no value to
/// report.
fn reported(items: &[Syntax]) -> Result<(), Refusal> {
    let Some(first) = items.first().filter(|first| is_fact(first)) else {
        return Ok(());
    };
    let at = vec![Segment::Item(0)];
    let may_be_absent = |member: &Member| {
        super::fact_parts(&member.form).is_some_and(|(_, _, value)| super::option(&value).is_some())
    };
    if !super::read::split(first, &at)?.iter().all(may_be_absent) {
        return Ok(());
    }
    Err((
        at,
        Error::Refused(format!(
            "{first} is what this select reports, and it may have no value to report: write what \
             always holds of the subject first, `(?p :app/name _ :app/nick (option ?nick))`"
        )),
    ))
}

/// [`lower`], of a select whose reads say which values may be missing.
fn lowered(tree: &Syntax, relations: &Relations) -> Result<Option<Syntax>, Refusal> {
    let asking = Asking {
        relations,
        keys: RefCell::new(super::compile::Keys::default()),
    };
    let mut operand = tree.operand().cloned().unwrap_or_default();
    if !operand.terms.is_empty() {
        return Err((
            Path::new(),
            Error::Refused(format!(
                "{tree} has named parts: a select takes a fact and its premises"
            )),
        ));
    }
    let Some(first) = operand.items.first() else {
        return Err((
            Path::new(),
            Error::Refused(format!(
                "{tree} asks nothing: write `(select (?t :rel ?v) …)`"
            )),
        ));
    };
    if !is_fact(first) && !is_resolver(first) {
        return Err((vec![Segment::Item(0)], Error::Unknown(first.to_string())));
    }
    // A select asking a supplied formula (`syntax/read`, `syntax/expand`)
    // cannot store its shape as a `concept` (Dialog-DB refuses a stored
    // rule holding a supplied formula), so an undeclared single-relation
    // fact head `(?c :cell/form {:at ?n …})` projects the row from what
    // the premises bind.
    let mut projected = if asks_supplied(&operand.items[1..])
        && let Some((Some(subject), relation, value)) = super::fact_parts(first)
        && let Some(name) = relation.as_label()
        && relations.claims(name).is_empty()
    {
        Some(Syntax::Application(
            Box::new(Syntax::Reference(crate::select::ROW.into())),
            Parameters {
                items: vec![subject.clone()],
                terms: BTreeMap::from([("is".into(), value)]),
            },
        ))
    } else {
        None
    };
    // A type written on a `_` in the first part is held to its claim as
    // written, before the `_` is named, so that no refusal of it says a
    // name the author did not write.
    if projected.is_none()
        && let Some(first) = operand.items.first().filter(|first| is_fact(first))
        && types_a_blank(first)
    {
        for member in super::read::split(first, &vec![Segment::Item(0)])? {
            super::resolve::body(&member, relations, super::resolve::Unmarked::Memory)?;
        }
    }
    // A select reports its first part, and a report holds a value in each
    // field: a `_` in the value of a fact reported, `(select (?p :a/f32
    // _))`, is a variable of its own, which the report keeps and the
    // author asked nothing of. A `_` subject is left as it is: a read of
    // no one subject, which an election in it elects across.
    if projected.is_none()
        && let Some(Syntax::Application(_, fact)) =
            operand.items.first_mut().filter(|first| is_fact(first))
        && let Some(value) = fact.items.get_mut(1)
    {
        let mut blanks = 0;
        *value = unblanked(value, &mut blanks);
    }
    // A fact of several relations is reported as each relation and the
    // value it matched (A5): every part of a pattern the fact writes is
    // named, so that the row can say the whole value it matched, and
    // the row is the notation's own, a field a relation.
    let mut row = if projected.is_none() {
        match operand.items.first() {
            Some(first) if !reports_a_group(&operand.items) => {
                asking.row(first, &super::joined(&Path::new(), [Segment::Item(0)]))?
            }
            _ => None,
        }
    } else {
        None
    };
    if let Some(row) = &row {
        operand.items[0] = row.named.clone();
        for (at, taken) in row.taken.iter().enumerate() {
            operand.items.insert(1 + at, taken.clone());
        }
    }
    let check_from = usize::from(projected.is_some());
    let checked = &operand.items[check_from..];
    // Arithmetic whose operands are no one kind of number is refused at
    // the formula, as in a rule (`super::resolve::resolve`).
    if let Some((formula, error)) = super::view::arithmetic_misfit(checked, &[], relations) {
        let at = checked
            .iter()
            .position(|item| *item == formula)
            .map(|at| vec![Segment::Item(at + check_from)])
            .unwrap_or_default();
        return Err((at, error));
    }
    if let Some((tie, error)) = super::resolve::tied_across_number_types(checked, relations) {
        let at = checked
            .iter()
            .position(|item| *item == tie)
            .map(|at| vec![Segment::Item(at + check_from)])
            .unwrap_or_default();
        return Err((at, error));
    }
    // A read of no declared type whose variable a number is tied to is
    // read through the type the other reads give it, as in a rule (#1071).
    operand.items = super::resolve::hole_lenses(&operand.items, relations);
    let checked = &operand.items[check_from..];
    // A number tied to a variable read as a number type that cannot hold
    // it, as in a rule (#1078).
    if let Some((tie, error)) =
        super::resolve::tied_to_what_its_read_cannot_hold(checked, relations)
    {
        let at = checked
            .iter()
            .position(|item| *item == tie)
            .map(|at| vec![Segment::Item(at + check_from)])
            .unwrap_or_default();
        return Err((at, error));
    }
    // One value read as two types no value is of, as in a rule.
    if let Some((read, error)) = super::resolve::read_as_disjoint_types(checked, relations) {
        let at = checked
            .iter()
            .position(|item| *item == read)
            .map(|at| vec![Segment::Item(at + check_from)])
            .unwrap_or_default();
        return Err((at, error));
    }
    // Arithmetic not of one number type, as in a rule.
    if let Some((formula, error)) = super::view::arithmetic_mixed(checked, &[], &[], &[], relations)
    {
        let at = checked
            .iter()
            .position(|item| *item == formula)
            .map(|at| vec![Segment::Item(at + check_from)])
            .unwrap_or_default();
        return Err((at, error));
    }
    // Close equalities across the select's head and premises: refuses a
    // variable tied to two constants or a self-held list, and substitutes
    // constants that are no number tied through variables; a number stays
    // an `=` compared by its value, as in a deduce.
    let no_optional = std::collections::BTreeSet::new();
    if let Some(report) = &mut projected {
        let (closed_head, closed_body) =
            super::closure::closed_select(report, &operand.items[1..], &no_optional)
                .map_err(|error| (Path::new(), error))?;
        *report = closed_head;
        operand.items.truncate(1);
        operand.items.extend(closed_body);
    } else if let Some(row) = &mut row {
        let (closed_head, closed_body) =
            super::closure::closed_select(&row.report, &operand.items, &no_optional)
                .map_err(|error| (Path::new(), error))?;
        row.report = closed_head;
        operand.items = closed_body;
    } else if operand.items.len() > 1 {
        let (closed_head, closed_body) =
            super::closure::closed_select(&operand.items[0], &operand.items[1..], &no_optional)
                .map_err(|error| (Path::new(), error))?;
        operand.items = std::iter::once(closed_head).chain(closed_body).collect();
    }
    let checked = &operand.items[check_from..];
    // A number written out that a comparison sets against a variable read
    // as a float is that float type's nearest value, as in a rule.
    if super::view::compares_a_number(checked) {
        let types = super::view::bound_types(checked, relations);
        for item in &mut operand.items[check_from..] {
            if let Some(near) = super::view::compared_nearest(item, &types) {
                *item = near;
            }
        }
    }
    let mut read = asking.premises(&operand.items, check_from, &Path::new())?;
    // A select reports its first part. A fact of several relations asked
    // on its own reports each relation and reads them all. A fact
    // reported beside other premises is read too, as every other fact of
    // a select is: `(select (?b :board/name ?n) (?b :board/score* ?x))`
    // reads both and reports the name, and writing the report again as a
    // premise reads it once more, which answers the same.
    if let Some(report) = projected {
        read.insert(0, report);
    } else if let Some(row) = row {
        read.insert(0, row.report);
    } else if (operand.items.len() == 1
        || operand
            .items
            .first()
            .is_some_and(|first| is_fact(first) || is_resolver(first)))
        && !reports_a_group(&operand.items)
        && read.len() > 1
        && let Some(first) = read.first().cloned()
    {
        read.insert(0, first);
    }
    let Some((head, premises)) = read.split_first() else {
        return Err((
            Path::new(),
            Error::Refused(format!(
                "{tree} asks nothing: write `(select (?t :rel ?v) …)`"
            )),
        ));
    };
    let mut items = Vec::with_capacity(1 + premises.len().max(1));
    items.push(apply("report", vec![head.clone()]));
    if premises.is_empty() {
        items.push(head.clone());
    } else {
        items.extend(premises.iter().cloned());
    }
    Ok(Some(apply("rule", items)))
}

/// `tree`, a fact's value, with a `_` that is the value, or a member of
/// a record it is, a variable of its own, named so no author can write
/// it ([`crate::syntax::unwritten`]), `blanks` counting them. A `_`
/// inside any other value, a list or a set, is part of that value.
fn unblanked(tree: &Syntax, blanks: &mut usize) -> Syntax {
    let mut fresh = || {
        *blanks += 1;
        Syntax::Variable(format!("_[{blanks}]"))
    };
    if let Some(named) = named_blank(tree, &mut fresh) {
        return named;
    }
    match tree {
        // The tree of the empty set holds a `_` that is no blank.
        set if crate::select::is_set(set) => set.clone(),
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, value)| match super::member(key) {
                    // A member that may be missing is left as written: with
                    // no name it is refused wherever it is read.
                    Some(_) if super::option(value).is_some() => (key.clone(), value.clone()),
                    Some(_) => (key.clone(), unblanked(value, blanks)),
                    None => (
                        key.clone(),
                        named_blank(value, &mut || {
                            *blanks += 1;
                            Syntax::Variable(format!("_[{blanks}]"))
                        })
                        .unwrap_or_else(|| value.clone()),
                    ),
                })
                .collect(),
        ),
        other => other.clone(),
    }
}

/// Whether `tree`, a fact or a part of one, holds a `_` within a type,
/// `(text _)`, `([:a] _)` or `(option _)`.
fn types_a_blank(tree: &Syntax) -> bool {
    match tree {
        Syntax::Application(_, operand) => {
            named_blank(tree, &mut || Syntax::Blank).is_some()
                || operand.items.iter().any(types_a_blank)
        }
        Syntax::Map(entries) if !crate::select::is_set(tree) => {
            entries.iter().any(|(_, value)| types_a_blank(value))
        }
        _ => false,
    }
}

/// `value` with its `_` named by `fresh`, where it is a `_`: written bare,
/// typed, `(text _)` or `([:a] _)`, or one that may be missing,
/// `(option _)`. `None` for any other value.
fn named_blank(value: &Syntax, fresh: &mut dyn FnMut() -> Syntax) -> Option<Syntax> {
    if *value == Syntax::Blank {
        return Some(fresh());
    }
    let inner = super::option(value).or(super::written_type(value).map(|(_, inner)| inner))?;
    let named = named_blank(inner, fresh)?;
    let Syntax::Application(operator, operand) = value else {
        return None;
    };
    Some(Syntax::Application(
        operator.clone(),
        Parameters {
            items: vec![named],
            terms: operand.terms.clone(),
        },
    ))
}

/// The field a row of several relations says the relation at `at` of
/// the fact under: `r0`, `r1`, in the order the fact writes them.
pub(crate) fn row_field(at: usize) -> String {
    format!("r{at}")
}

/// `value`, a pattern a fact's relation is matched by, with each part
/// it does not name named, at any depth: a blank, the members of a map it
/// does not name (a map in a fact is open, a record or a dictionary) and
/// the items of a list `...` takes. `fresh` names each. Taken apart from
/// the whole value by an equality, which is closed, it matches what the
/// fact would. A set and a constant are left as they are.
fn named_pattern(value: &Syntax, fresh: &mut dyn FnMut() -> Syntax) -> Syntax {
    let dots =
        |part: &Syntax| matches!(part, Syntax::Reference(symbol) if symbol == crate::pattern::REST);
    match value {
        Syntax::Blank => fresh(),
        // A map in a fact is open, a record or a dictionary alike, at any
        // depth: the members it does not name are taken by `...`.
        Syntax::Map(entries) if !crate::select::is_set(value) => {
            let mut named: Vec<(Syntax, Syntax)> = entries
                .iter()
                .filter(|(key, _)| !dots(key))
                .map(|(key, member)| (key.clone(), named_pattern(member, fresh)))
                .collect();
            let rest = match entries.iter().find(|(key, _)| dots(key)) {
                Some((_, Syntax::Variable(rest))) => Syntax::Variable(rest.clone()),
                _ => fresh(),
            };
            named.push((Syntax::Reference(crate::pattern::REST.into()), rest));
            Syntax::Map(named)
        }
        Syntax::Tuple(items) => {
            let mut named = Vec::with_capacity(items.len() + 1);
            let mut at = 0;
            while at < items.len() {
                let item = &items[at];
                if let Some(run) = crate::pattern::rest_of(item) {
                    named.push(crate::pattern::rest(match run {
                        Syntax::Variable(run) => Syntax::Variable(run.clone()),
                        Syntax::Blank => fresh(),
                        // A pattern each of those items matches, named
                        // as any pattern is: what names a part of it
                        // takes a list.
                        other => named_pattern(other, fresh),
                    }));
                    // The items written after the run are the last of
                    // the list, each named as the first are.
                    at += 1;
                    continue;
                }
                named.push(named_pattern(item, fresh));
                at += 1;
            }
            Syntax::Tuple(named)
        }
        other => other.clone(),
    }
}

/// Whether `items`, a select's, report a fold of a group another
/// premise binds (`super::fold`): `(?b :fold-… ?n)` first, and the fold
/// read optionally among the premises, its identity standing for a
/// group of none. The report is then said of what the premises bind,
/// and not read, or a group of none would have no row.
fn reports_a_group(items: &[Syntax]) -> bool {
    let relation = |item: &Syntax| {
        super::fact_parts(item).and_then(|(_, relation, _)| relation.as_label().map(str::to_string))
    };
    let Some((first, rest)) = items.split_first() else {
        return false;
    };
    let Some(name) = relation(first).filter(|name| name.starts_with("fold-")) else {
        return false;
    };
    rest.iter().any(|item| {
        relation(item).as_deref() == Some(name.as_str())
            && super::fact_parts(item)
                .is_some_and(|(_, _, value)| super::wrapped(&value, "option").is_some())
    })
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

/// A select's first part, a fact of several relations, as its row
/// reports it.
struct Row {
    /// The fact, each relation written with a pattern or `_` read whole
    /// into a variable of its own.
    named: Syntax,
    /// The row, of the notation's own relation, a field for each relation
    /// ([`row_field`]) holding what the relation matched.
    report: Syntax,
    /// For each relation written with a pattern, the pattern taken apart
    /// from the value read whole, every part of it named
    /// ([`named_pattern`]): `(?w = {:a 1 ... ?r})`.
    taken: Vec<Syntax>,
}

struct Asking<'a> {
    relations: &'a Relations,
    /// The keys of its reads of an entry at any key, each its own
    /// ([`super::compile::Keys`]).
    keys: RefCell<super::compile::Keys>,
}

impl Asking<'_> {
    /// The premises among `items` from `from`, as the analyzer reads
    /// them.
    fn premises(&self, items: &[Syntax], from: usize, base: &Path) -> Result<Vec<Syntax>, Refusal> {
        let mut read = Vec::new();
        for (index, item) in items.iter().enumerate().skip(from) {
            let at = super::joined(base, [Segment::Item(index)]);
            if let Some((Syntax::Variable(count), "count", Syntax::Variable(counted))) =
                formula_parts(item)
            {
                // A count is a read's term, or a field of a concept
                // grouped by the rest of its record.
                return Err((
                    at,
                    Error::Unsupported(format!(
                        "(?{count} count ?{counted}) in a select: a count is a read's term, \
                         `(?l :list/item* (count ?{count}))`, binding ?{count} to how many \
                         items ?l has, or a field of a concept, `(concept (?l :list/size {{:n \
                         (count ?t)}}) (?l :list/item* ?t))`"
                    )),
                ));
            }
            if is_fact(item) {
                for one in super::read::split(item, &at)? {
                    read.push(self.fact(&one)?);
                }
            } else if let Some((input, supplied, output)) = formula_parts(item)
                && crate::supplied::NAMES.contains(&supplied)
            {
                let lowered = supplied_formula(item, input, supplied, output)
                    .map_err(|error| (at.clone(), error))?;
                read.push(lowered);
            } else if formula_parts(item).is_some() || super::typed(item).is_some() {
                let member = Member::at(item.clone(), at);
                let (premise, _) = super::resolve::premise(
                    &member,
                    self.relations,
                    super::resolve::Unmarked::Memory,
                )?;
                let lowered = super::compile::engine_premise(&premise)
                    .map_err(|error| (member.written(&[]), error))?;
                read.push(lowered);
            } else if item.applies() == Some("unless")
                && let Some(operand) = item.operand()
            {
                if !operand.terms.is_empty() || operand.items.is_empty() {
                    return Err((
                        at,
                        Error::Refused(format!("{item}: `unless` takes a premise")),
                    ));
                }
                let inner = self.premises(&operand.items, 0, &at)?;
                read.push(apply("unless", inner));
            } else {
                return Err((at, Error::Unknown(item.to_string())));
            }
        }
        Ok(together(read))
    }

    /// Where `first`, a select's first part, is a fact of several
    /// relations, the [`Row`] reporting it. `None` for any other part,
    /// and for a fact one of whose relations gathers or folds, which is
    /// reported by its first relation.
    fn row(&self, first: &Syntax, at: &Path) -> Result<Option<Row>, Refusal> {
        let Some(relations) = super::read::several(first) else {
            return Ok(None);
        };
        let Syntax::Application(subject, _) = first else {
            return Ok(None);
        };
        let mut count = 0;
        let mut fresh = || {
            count += 1;
            Syntax::Variable(crate::syntax::tagged("matched", &count.to_string()))
        };
        let subject = match &**subject {
            Syntax::Blank => fresh(),
            other => other.clone(),
        };
        let mut items = Vec::with_capacity(relations.len() * 2);
        let mut fields = BTreeMap::new();
        let mut taken = Vec::new();
        for (index, relation) in relations.iter().enumerate() {
            let Some(operand) = relation.operand() else {
                return Ok(None);
            };
            let [name, value] = operand.items.as_slice() else {
                return Ok(None);
            };
            let member = |value: Syntax| Member {
                form: Syntax::Application(
                    Box::new(subject.clone()),
                    Parameters {
                        items: vec![name.clone(), value],
                        terms: BTreeMap::new(),
                    },
                ),
                at: at.clone(),
                pair: Some(index),
                made: false,
            };
            // A keyed entry's map is its key and value, no record. A
            // pattern is taken apart as the claim reads it, a member that
            // may be missing by the type the claim gives it.
            let resolved = super::resolve::body(
                &member(value.clone()),
                self.relations,
                super::resolve::Unmarked::Memory,
            )?;
            let entry = matches!(resolved.the, super::primitive::The::Entry { .. });
            // A relation written with a pattern is read whole, into a
            // variable of its own, and the pattern taken apart from that
            // value, every part of it named: the row says the value the
            // pattern matched.
            let mut take = |value: &Syntax, resolved: Option<&Syntax>| match value {
                Syntax::Blank => fresh(),
                Syntax::Map(_) | Syntax::Tuple(_) => {
                    let whole = fresh();
                    let written = match resolved {
                        Some(resolved @ (Syntax::Map(_) | Syntax::Tuple(_))) => resolved,
                        _ => value,
                    };
                    let pattern = named_pattern(written, &mut fresh);
                    taken.push(Syntax::Application(
                        Box::new(whole.clone()),
                        Parameters {
                            items: vec![Syntax::Reference("=".into()), pattern],
                            terms: BTreeMap::new(),
                        },
                    ));
                    whole
                }
                other => named_blank(other, &mut fresh).unwrap_or_else(|| other.clone()),
            };
            let value = match (entry, value) {
                // A keyed entry's map is its key and its value: the value
                // is said as any relation's is, a blank or a pattern in it
                // taken whole; the key as written.
                (true, Syntax::Map(entries)) => {
                    let one = entries.len() == 1;
                    Syntax::Map(
                        entries
                            .iter()
                            .map(|(key, held)| {
                                let resolved = one.then_some(&resolved.is);
                                (key.clone(), take(held, resolved))
                            })
                            .collect(),
                    )
                }
                (true, other) => other.clone(),
                (false, value) => take(value, Some(&resolved.is)),
            };
            let fact = super::resolve::body(
                &member(value.clone()),
                self.relations,
                super::resolve::Unmarked::Memory,
            )?;
            let reported = super::compile::engine_reported(&fact)
                .map_err(|error| (member(value.clone()).written(&[]), error))?;
            let Some(reported) = reported else {
                return Ok(None);
            };
            fields.insert(row_field(index), reported);
            items.push(name.clone());
            items.push(value);
        }
        let named = Syntax::Application(
            Box::new(subject.clone()),
            Parameters {
                items,
                terms: BTreeMap::new(),
            },
        );
        let report = Syntax::Application(
            Box::new(Syntax::Reference(crate::select::ROW.into())),
            Parameters {
                items: vec![subject],
                terms: fields,
            },
        );
        Ok(Some(Row {
            named,
            report,
            taken,
        }))
    }

    /// A fact of one relation read, as the analyzer reads it.
    fn fact(&self, member: &Member) -> Result<Syntax, Refusal> {
        let fact = super::resolve::body(member, self.relations, super::resolve::Unmarked::Memory)
            .map_err(|(at, error)| match error {
            // A select's head of no subject reports nothing, whatever
            // it reads: that is what is wrong with it, before what it
            // elects.
            Error::ElectsOne(form, ..)
                if member.at.as_slice() == [Segment::Item(0)]
                    && matches!(
                        super::fact_parts(&member.form),
                        Some((Some(Syntax::Blank), ..))
                    ) =>
            {
                let said = format!("{form} is reported of no entity");
                (at, Error::Refused(said))
            }
            error => (at, error),
        })?;
        let fact = self.keys.borrow_mut().apart(&fact);
        super::compile::engine_read(&fact).map_err(|error| (member.written(&[]), error))
    }
}
