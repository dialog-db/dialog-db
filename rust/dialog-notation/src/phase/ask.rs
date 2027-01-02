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
use crate::primitive::QUASIQUOTE;
use crate::supplied;
use crate::syntax::{ASK, Parameters, Syntax};
use crate::written::{Path, Segment};

use super::claim::Relations;
use super::core::Member;
use super::resolve::{AnyLayer, Stands};
use super::{Refusal, Refusals, apply, formula_parts, is_fact};

/// Whether `item` is a primitive resolver fact, `(_ claim-one {:the … :of … :is …})`.
fn is_resolver(item: &Syntax) -> bool {
    matches!(super::primitive::Fact::read(item), Ok(Some(_)))
}

/// Whether `form`, which stands by itself in a text, asks for the facts it
/// fits: it is a fact with a subject. One of a command says a variable or `_`
/// too: with neither, it was written to send the command.
pub(crate) fn stands_alone(form: &Syntax) -> bool {
    let sends = || {
        let (_, relation, _) = super::fact_parts(form)?;
        Some(relation.as_label()?.ends_with('!') && !super::core::open(form))
    };
    is_fact(form) && !super::subjectless(form) && sends() != Some(true) || is_resolver(form)
}

/// Whether `form` is a condition that is no fact, which shows nothing by itself:
/// a formula, a type or an `unless`. What a name is the first part of is a use
/// of that, and a pick that says what a fact does not is no form at all.
pub(crate) fn shows_nothing(form: &Syntax) -> bool {
    let named =
        matches!(form, Syntax::Application(first, _) if matches!(**first, Syntax::Reference(_)));
    let pick = |name: &str| super::primitive::Selector::of(name).is_some();
    !named && formula_parts(form).is_some_and(|(_, name, _)| !pick(name))
        || super::typed(form).is_some()
        || form.applies() == Some("unless")
}

/// The fact that `form`, as [`crate::rule::take`] leaves it, asks for by itself,
/// where that says neither a variable nor `_`: all it asks is whether it holds.
#[cfg(feature = "repository")]
pub(crate) fn whether(form: &Syntax) -> Option<&Syntax> {
    let asked = form.operand().filter(|_| form.applies() == Some(ASK))?;
    match asked.items.as_slice() {
        [fact] if is_fact(fact) && !super::core::open(fact) => Some(fact),
        _ => None,
    }
}

/// Whether any premise in `items` asks a supplied formula (`syntax-read`,
/// `syntax-expand`, `syntax-analyze`).
pub(crate) fn asks_supplied(items: &[Syntax]) -> bool {
    items.iter().any(|item| {
        asks_stored(item)
            || formula_parts(item)
                .is_some_and(|(_, name, _)| crate::supplied::NAMES.contains(&name))
    })
}

/// The variable that holds the form a pattern in a select's head finds.
fn found_form() -> Syntax {
    Syntax::Variable(crate::syntax::tagged("matched", "form"))
}

/// Whether `item` asks for the form of a definition the branch stores,
/// `(?def :syntax ?form)`.
pub(crate) fn asks_stored(item: &Syntax) -> bool {
    super::fact_parts(item)
        .is_some_and(|(_, relation, _)| relation.as_label() == Some(crate::supplied::SYNTAX))
}

/// `(?def :syntax ?form)` as the application the supplied resolver is read
/// by, `(:syntax-stored {:of ?def :is ?form})`.
///
/// A form in the place of `?form` says which definitions are asked for.
/// `` `(rule (_ :todo/toggle! _) ... _) `` is a pattern, read as one of
/// `:syntax-form` is: `_` and `... _` take anything, and a variable takes
/// what stands there ([`supplied::asked`]).
fn stored_definition(tree: &Syntax) -> Result<Syntax, Error> {
    if super::applied_layer(tree).is_some() {
        return Err(Error::Refused(format!(
            "{tree} names a layer: `:syntax` gives the form of a definition, which is one in \
             every layer"
        )));
    }
    let shape = || {
        Error::Refused(format!(
            "{tree}: `:syntax` gives a definition's form to a variable, `(?def :syntax ?form)`, \
             or finds those a pattern fits, `` (?def :syntax `(rule (_ :todo/toggle! _) ... \
             _)) ``"
        ))
    };
    let Some((Some(of), _, asked)) = super::fact_parts(tree) else {
        return Err(shape());
    };
    let mut terms = BTreeMap::from([("of".to_string(), of.clone())]);
    if let Some(pattern) = super::wrapped(&asked, QUASIQUOTE) {
        supplied::asked::read(pattern)?;
        let found = (supplied::parts(pattern).into_iter().enumerate())
            .map(|(at, name)| (super::keyword(&supplied::part(at)), Syntax::Variable(name)))
            .collect::<Vec<_>>();
        terms.insert("like".into(), Syntax::Constant(pattern.value()?));
        if !found.is_empty() {
            terms.insert("found".into(), Syntax::Map(found));
        }
    } else if matches!(asked, Syntax::Variable(_) | Syntax::Blank) {
        terms.insert("is".into(), asked.clone());
    } else {
        return Err(shape());
    }
    Ok(Syntax::Application(
        Box::new(super::keyword(crate::supplied::STORED)),
        Parameters {
            items: Vec::new(),
            terms,
        },
    ))
}

/// Lowers an infix supplied formula `({:text ?s} syntax-read {:at ?n :tree ?t})`
/// in a `select` into the internal keyword-headed application the supplied
/// evaluator reads (`(:syntax.read {:text ?s :at ?n :tree ?t})`).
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
             `({{:text ?s}} syntax-read {{:at ?n :tree ?t}})`"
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
        dialog_corpus::Entity::try_from(format!("{supplied}:"))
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
/// is not a `select`. One with several problems is refused with each of
/// them ([`Refusals`]).
pub(crate) fn lower(tree: &Syntax, relations: &Relations) -> Result<Option<Syntax>, Refusals> {
    if tree.applies() != Some(ASK) {
        return Ok(None);
    }
    let items = tree.operand().map_or(&[][..], |operand| &operand.items);
    let (members, unread) = members(items);
    let premises: Vec<&Syntax> = members.iter().map(|member| &member.form).collect();
    let premise = |(at, error): (usize, Error)| (members[at].written(&[]), error);
    let unsaid = super::optional::unsaid(&premises, relations);
    let mut places = Places::default();
    let lowered = lowered(tree, relations, &mut places).map_err(|found| places.written(found));
    let said = unsaid.into_iter().map(premise).chain(unread).collect();
    let lowered = Refusals::beside(said, lowered)?;
    let unbound = super::optional::unbound(&premises, &[]);
    Refusals::gathered(unbound.into_iter().map(premise).collect())?;
    Ok(lowered)
}

/// Where each part of a select was written, as its reading adds parts to
/// those it was written with and leaves parts out: for each part read, the
/// place of the one it stands for, and whether it is that one, and not made
/// for a part of it. None is moved while it is empty.
#[derive(Default)]
struct Places(Vec<(usize, bool)>);

impl Places {
    /// Those of `parts` parts as written, `taken` made for the first and
    /// standing after it.
    fn taking(parts: usize, taken: usize) -> Self {
        let made = std::iter::repeat_n((0, false), taken);
        let first = std::iter::once((0, true));
        Places(
            first
                .chain(made)
                .chain((1..parts).map(|at| (at, true)))
                .collect(),
        )
    }

    /// Those of the parts left, in order, each at its place among these.
    fn left(&self, left: impl IntoIterator<Item = usize>) -> Self {
        Places(
            left.into_iter()
                .filter_map(|at| self.0.get(at).copied())
                .collect(),
        )
    }

    /// `refusals`, whose ways are into the parts read, by the ways into the
    /// parts written.
    fn written(&self, refusals: Refusals) -> Refusals {
        refusals.placed(&|mut way| {
            let Some(Segment::Item(at)) = way.first() else {
                return way;
            };
            match self.0.get(*at) {
                Some((written, true)) => way[0] = Segment::Item(*written),
                Some((written, false)) => way = vec![Segment::Item(*written)],
                None => {}
            }
            way
        })
    }
}

/// What must hold together among `items`, a select's parts, each fact of
/// several relations as one a relation, and the refusal of each that is no
/// such fact.
fn members(items: &[Syntax]) -> (Vec<Member>, Vec<Refusal>) {
    let mut members = Vec::new();
    let mut unread = Vec::new();
    for (index, item) in items.iter().enumerate() {
        // What a select says an answer is, is no premise.
        if index == 0 && super::is_composite(item) {
            continue;
        }
        let at = vec![Segment::Item(index)];
        if is_fact(item) {
            match super::read::split(item, &at) {
                Ok(each) => members.extend(each),
                Err(refusal) => unread.push(refusal),
            }
        } else if item.applies() != Some("unless") {
            members.push(Member::at(item.clone(), at));
        }
    }
    (members, unread)
}

/// [`lower`], of a select whose reads say which values may be missing, a
/// refusal's way being into the parts the select is read as, each written
/// where `places` says.
fn lowered(
    tree: &Syntax,
    relations: &Relations,
    places: &mut Places,
) -> Result<Option<Syntax>, Refusals> {
    let mut operand = tree.operand().cloned().unwrap_or_default();
    let layers = AnyLayer::of(&operand.items);
    for item in &mut operand.items {
        place(item, &layers, relations);
    }
    let asking = Asking {
        relations,
        keys: RefCell::new(super::compile::Keys::default()),
        layers: RefCell::new(layers),
    };
    if !operand.terms.is_empty() {
        return Err((
            Path::new(),
            Error::Refused(format!(
                "{tree} is applied to a struct: a question is a fact, `(?t :rel ?v)`"
            )),
        )
            .into());
    }
    let Some(first) = operand.items.first().cloned() else {
        return Err((
            Path::new(),
            Error::Refused(format!("{tree} asks nothing: write a fact, `(?t :rel ?v)`")),
        )
            .into());
    };
    let answered = super::answer::head(tree).is_some();
    if !answered && !is_fact(&first) && !is_resolver(&first) {
        let error = Error::Unknown(first.to_string());
        return Err((vec![Segment::Item(0)], error).into());
    }
    // `(?def :syntax ?form)` reports what it asks, so the head is
    // a premise too.
    let asks_itself = usize::from(asks_stored(&first));
    if asks_itself > 0 {
        operand.items.insert(1, first);
    }
    let first = &operand.items[0];
    // A head's row is of what the premises bind. So is the row of a fact that
    // finds stored forms by a pattern, `(?def :syntax `(app/x ?y))`: it is read
    // by a supplied formula, which no stored rule may hold.
    let mut projected = if answered {
        super::answer::row(tree)
    } else if asks_supplied(&operand.items[1..])
        && let Some((Some(subject), relation, mut value)) = super::fact_parts(first)
        && let Some(name) = relation.as_label()
        && relations.claims(name).is_empty()
        && relations.contested(name).is_none()
    {
        // What a pattern finds is reported as the form it is.
        if asks_itself > 0 && !matches!(value, Syntax::Variable(_) | Syntax::Blank) {
            value = found_form();
        }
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
        let typed = super::read::split(first, &vec![Segment::Item(0)]).and_then(|members| {
            members
                .iter()
                .try_for_each(|member| super::resolve::body(member, relations).map(drop))
        });
        if let Err(refusal) = typed {
            return Err(asking.beside(vec![refusal], &operand.items, 0));
        }
    }
    // A select reports its first part, and a report holds a value in each
    // field: a `_` in the value of a fact reported, `(?p :a/f
    // _)`, is a variable of its own, which the report keeps and the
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
                match asking.row(first, &super::joined(&Path::new(), [Segment::Item(0)])) {
                    Ok(row) => row,
                    Err(refusal) => return Err(asking.beside(vec![refusal], &operand.items, 0)),
                }
            }
            _ => None,
        }
    } else {
        None
    };
    let taken = row.as_ref().map_or(asks_itself, |row| row.taken.len());
    *places = Places::taking(operand.items.len() - asks_itself, taken);
    if let Some(row) = &row {
        operand.items[0] = row.named.clone();
        for (at, taken) in row.taken.iter().enumerate() {
            operand.items.insert(1 + at, taken.clone());
        }
    }
    // The report of a group is no read of what it reports: the premises bind
    // that, and are checked as those of a rule are.
    let check_from = usize::from(projected.is_some() || reports_a_group(&operand.items));
    let checked: Vec<Syntax> = (operand.items[check_from..].iter())
        // A pattern of a definition reads nothing it names.
        .filter(|item| !asks_stored(item))
        .cloned()
        .collect();
    let checked = checked.as_slice();
    // What the premises say together, as in a rule: the checks of
    // `super::resolve::resolve`, what the first to refuse refuses said.
    let checks: [&dyn Fn() -> Vec<(Syntax, Error)>; 9] = [
        // Arithmetic whose operands are no one kind of number.
        &|| super::view::arithmetic_misfit(checked, &[], relations),
        &|| super::resolve::tied_across_number_types(checked, relations),
        // A number tied to a variable read as a number type that cannot
        // hold it (#1078).
        &|| super::resolve::tied_to_what_its_read_cannot_hold(checked, relations),
        // Nor may one tied so make an `unless` leave nothing out.
        &|| super::resolve::tied_to_what_no_unless_holds(checked, relations),
        // A formula whose result is a value it never makes.
        &|| super::view::made_of_no_such_value(checked, relations),
        // One value read as two types no value is of.
        &|| super::resolve::read_as_disjoint_types(checked, relations),
        // A comparison of two values never before or after one another.
        &|| super::view::never_ordered(checked, relations),
        // A choice on its own that lists what its variable never holds.
        &|| super::resolve::lists_what_no_read_holds(checked, relations),
        // Arithmetic not of one number type.
        &|| super::view::arithmetic_mixed(checked, &[], &[], &[], relations),
    ];
    for check in checks {
        let refused: Vec<Refusal> = check()
            .into_iter()
            .map(|(form, error)| {
                let at = operand.items.iter().skip(check_from);
                let at = at.zip(check_from..).find(|(item, _)| **item == form);
                let way = at.map(|(_, at)| vec![Segment::Item(at)]);
                (way.unwrap_or_default(), error)
            })
            .collect();
        if !refused.is_empty() {
            return Err(asking.beside(refused, &operand.items, check_from));
        }
    }
    // Close equalities across the select's head and premises: refuses a
    // variable tied to two constants or a self-held list, and substitutes
    // constants that are no number tied through variables; a number stays
    // an `=` compared by its value, as in a deduce.
    let no_optional = std::collections::BTreeSet::new();
    let closed = |head: &Syntax, body: &[Syntax]| {
        super::closure::closed_select(head, body, &no_optional).map_err(|errors| {
            let refused = errors.into_iter().map(|error| (Path::new(), error));
            asking.beside(refused.collect(), &operand.items, check_from)
        })
    };
    if let Some(row) = &mut row {
        let (closed_head, closed_body) = closed(&row.report, &operand.items)?;
        row.report = closed_head;
        *places = places.left(closed_body.iter().map(|(at, _)| *at));
        operand.items = closed_body.into_iter().map(|(_, item)| item).collect();
    } else if projected.is_some() || operand.items.len() > 1 {
        let head = projected.as_ref().unwrap_or(&operand.items[0]);
        let (closed_head, mut closed_body) = closed(head, &operand.items[1..])?;
        // `(?x = "s")` alone leaves nothing to read: its answer is there.
        if projected.is_some() && closed_body.is_empty() {
            closed_body.push((0, super::answer::holding()?));
        }
        let left = closed_body.iter().map(|(at, _)| at + 1);
        *places = places.left(std::iter::once(0).chain(left));
        match &mut projected {
            Some(report) => *report = closed_head,
            None => operand.items[0] = closed_head,
        }
        operand.items.truncate(1);
        operand
            .items
            .extend(closed_body.into_iter().map(|(_, item)| item));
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
    let read_from = usize::from(projected.is_some());
    let mut read = asking.premises(&operand.items, read_from, &Path::new(), Side::Holds)?;
    // A select of one fact reports it, each relation of it where it is of
    // several, and reads them all.
    if let Some(report) = projected {
        // The head asked, the first of its kind, gives the form reported.
        let stored = super::keyword(crate::supplied::STORED);
        let head = read.iter_mut().find_map(|premise| match premise {
            Syntax::Application(asked, operand) if **asked == stored => Some(&mut operand.terms),
            _ => None,
        });
        if let Some(terms) = head.filter(|_| asks_itself > 0) {
            terms.entry("is".into()).or_insert_with(found_form);
        }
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
            Error::Refused(format!("{tree} asks nothing: write a fact, `(?t :rel ?v)`")),
        )
            .into());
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

/// Put `item`, a part of a select, in the layer it is read in where that is
/// any ([`AnyLayer::placed`]), and so each premise of an `unless`.
fn place(item: &mut Syntax, layers: &AnyLayer, relations: &Relations) {
    if let Some(placed) = layers.placed(item, relations) {
        *item = placed;
    } else if item.applies() == Some("unless")
        && let Some(operand) = item.operand_mut()
    {
        for item in &mut operand.items {
            place(item, layers, relations);
        }
    }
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
/// `(text _)`, `(#[:a] _)` or `(option _)`.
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
/// typed, `(text _)` or `(#[:a] _)`, or one that may be missing,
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

/// `value`, a pattern as its claim reads it, with each number typed by its
/// member, `{:n (integer 4)}`, read at a variable of that type, `{:n (integer
/// ?v)}`, and in `ties` the `(?v = 4)` that says the number: a member is
/// compared as the claim reads it (#1592), and a number alone is of its own
/// type.
fn numbers_tied(
    value: &Syntax,
    fresh: &mut dyn FnMut() -> Syntax,
    ties: &mut Vec<Syntax>,
) -> Syntax {
    if let Some((word, number)) = super::typed_number(value) {
        let place = fresh();
        ties.push(Syntax::Application(
            Box::new(place.clone()),
            Parameters {
                items: vec![Syntax::Reference("=".into()), number.clone()],
                terms: BTreeMap::new(),
            },
        ));
        return apply(word, vec![place]);
    }
    match value {
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, member)| (key.clone(), numbers_tied(member, fresh, ties)))
                .collect(),
        ),
        other => other.clone(),
    }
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
    /// What the select writes `:in _`, or in a layer nothing else of it names.
    layers: RefCell<AnyLayer>,
}

/// Which premises of a select are read.
#[derive(Clone, Copy)]
enum Side {
    /// Those that must hold.
    Holds,
    /// Those under `unless`, which must not.
    Unless,
}

impl Asking<'_> {
    /// `refused`, one at least, of the select whose parts are `items`, with
    /// that of each premise among them from `from` that is refused by
    /// itself. Of a part one of `refused` is about, it alone is said.
    fn beside(&self, refused: Vec<Refusal>, items: &[Syntax], from: usize) -> Refusals {
        let mut others = match self.premises(items, from, &Path::new(), Side::Holds) {
            Ok(_) => Vec::new(),
            Err(refusals) => refusals.into_iter().collect(),
        };
        others.retain(|(at, _)| refused.iter().all(|(said, _)| at.first() != said.first()));
        let mut refused = refused.into_iter().chain(others);
        let first = refused.next().expect("one refusal at least");
        Refusals::of(first, refused)
    }

    /// The premises among `items` from `from`, as the analyzer reads
    /// them, or the refusal of each that is refused: what must hold, or what
    /// must not, as `side` says.
    fn premises(
        &self,
        items: &[Syntax],
        from: usize,
        base: &Path,
        side: Side,
    ) -> Result<Vec<Syntax>, Refusals> {
        let mut read = Vec::new();
        let mut refused = Vec::new();
        for (index, item) in items.iter().enumerate().skip(from) {
            let at = super::joined(base, [Segment::Item(index)]);
            match self.premise(item, at, side) {
                Ok(premises) => read.extend(premises),
                Err(refusals) => refused.extend(refusals),
            }
        }
        Refusals::gathered(refused)?;
        Ok(read)
    }

    /// `item`, written at `at`, as the premises the analyzer reads it as:
    /// one for each relation of a fact.
    fn premise(&self, item: &Syntax, at: Path, side: Side) -> Result<Vec<Syntax>, Refusals> {
        if let Some((Syntax::Variable(count), "count", Syntax::Variable(counted))) =
            formula_parts(item)
        {
            return Err((
                at,
                Error::Unsupported(format!(
                    "(?{count} count ?{counted}) in a select: a count is said by `=`, \
                     `(?{count} = (count ?{counted}))`, or in a rule's head, `(rule (deduce (?l \
                     :list/size (count ?t))) (?l :list/item* ?t))`"
                )),
            )
                .into());
        }
        if asks_stored(item) {
            let lowered = stored_definition(item).map_err(|error| (at, error))?;
            return Ok(vec![lowered]);
        }
        if is_fact(item) {
            let mut read = Vec::new();
            let mut refused = Vec::new();
            for one in super::read::split(item, &at)? {
                match self.fact(&one, side) {
                    Ok(fact) => read.push(fact),
                    Err(refusal) => refused.push(refusal),
                }
            }
            Refusals::gathered(refused)?;
            Ok(read)
        } else if let Some((input, supplied, output)) = formula_parts(item)
            && crate::supplied::NAMES.contains(&supplied)
        {
            let lowered = supplied_formula(item, input, supplied, output)
                .map_err(|error| (at.clone(), error))?;
            Ok(vec![lowered])
        } else if formula_parts(item).is_some() || super::typed(item).is_some() {
            let member = Member::at(item.clone(), at);
            let (premise, _) = super::resolve::premise(&member, self.relations)?;
            let lowered = super::compile::engine_premise(&premise)
                .map_err(|error| (member.written(&[]), error))?;
            Ok(vec![lowered])
        } else if item.applies() == Some("unless")
            && let Some(operand) = item.operand()
        {
            if !operand.terms.is_empty() {
                return Err((
                    at,
                    Error::Refused(format!("{item}: `unless` takes a premise")),
                )
                    .into());
            }
            // A fact of several relations is one premise: its relations do
            // not hold together.
            let premise = super::negated::one(item).map_err(|error| (at.clone(), error))?;
            let read = self.absent(premise, super::joined(&at, [Segment::Item(0)]))?;
            Ok(vec![apply("unless", vec![read])])
        } else {
            Err((at, Error::Unknown(item.to_string())).into())
        }
    }

    /// `item`, a premise of `unless` written at `at`, as the one read the
    /// analyzer negates.
    fn absent(&self, item: &Syntax, at: Path) -> Result<Syntax, Refusals> {
        let reads = self.premise(item, at.clone(), Side::Unless)?;
        if is_fact(item) {
            let members = super::read::split(item, &at)?;
            let premises = members
                .iter()
                .map(|member| {
                    super::resolve::premise(member, self.relations).map(|(premise, _)| premise)
                })
                .collect::<Result<Vec<_>, _>>()?;
            super::resolve::held_together(&members, &premises)?;
        }
        super::compile::one_read(reads).map_err(|error| (at, error).into())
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
            let resolved = super::resolve::body(&member(value.clone()), self.relations)?;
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
                    let mut ties = Vec::new();
                    let written = numbers_tied(written, &mut fresh, &mut ties);
                    taken.append(&mut ties);
                    let pattern = named_pattern(&written, &mut fresh);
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
            let fact = super::resolve::body(&member(value.clone()), self.relations)?;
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
    fn fact(&self, member: &Member, side: Side) -> Result<Syntax, Refusal> {
        let mut fact =
            super::resolve::body(member, self.relations).map_err(|(at, error)| match error {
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
        let stands = match side {
            Side::Holds => Stands::Holds,
            Side::Unless => Stands::Unless,
        };
        self.layers.borrow_mut().name(&mut fact, member, stands)?;
        match side {
            Side::Holds => super::compile::engine_asked(&self.keys.borrow_mut().apart(&fact)),
            Side::Unless => super::compile::asked_absent(&fact),
        }
        .map_err(|error| (member.written(&[]), error))
    }
}
