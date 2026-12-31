//! What a pattern after `:syntax` asks of a definition.
//!
//! A pattern is written as the form of a definition is, and a definition may
//! be written in several ways that are stored as one. So a pattern is read by
//! its parts: a fact of several relations is a fact of each, but under `unless`,
//! where they do not hold together and are one part, in any order; and an `=` that
//! ties a variable is also read with the tied value in the variable's place.
//! A part that no stored definition is given as is refused, saying how it is
//! written, since finding nothing would say that there is no such definition.

use std::collections::BTreeMap;

use dialog_corpus::Value;
use dialog_query::formula::name::short;

use crate::Error;
use crate::compile::{ENGINE_FORMULAS, cells};
use crate::pattern::{REST, parts, rest, rest_of};
use crate::phase::claim::bare;
use crate::phase::expand::SHAPES;
use crate::phase::primitive::{CONSTRAINTS, Selector};
use crate::phase::{
    apply, member, member_key, members, option, relation_name, wrapped, written_type,
};
use crate::primitive::{QUASIQUOTE, QUOTE};
use crate::select::is_set;
use crate::supplied::html;
use crate::syntax::{Parameters, Syntax, tagged};

/// One reading of a pattern.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Asked {
    /// What the form is to be.
    pub(crate) of: Of,
    /// The variables an `=` ties, each with what it is tied to and what
    /// stands in its place in [`of`](Self::of).
    pub(crate) tied: Vec<(String, Syntax)>,
}

/// What a form is to be.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Of {
    /// Any form this fits: `_`, `?form`, `(refusal ?why)`.
    Form(Syntax),
    /// One of a word and its parts: `(rule part…)`, in any order, and
    /// `(concept NAME :key value…)`, in any order after the first.
    Parts { word: Syntax, parts: Vec<Syntax> },
    /// A rule by its sets, `(deduce {:when #{…} :assert #{…}})`.
    Sets {
        word: Syntax,
        entries: Vec<(String, Entry)>,
        /// Whether it may have others, `... _`.
        open: bool,
    },
}

/// What stands under a key of `(deduce {…})`.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Entry {
    /// `:when ?premises`.
    Whole(Syntax),
    /// `:when #{…}`, its members in any order.
    Set(Vec<Syntax>),
}

/// How many `=` a pattern may hold: each is read in two ways.
const TIES: usize = 6;

/// The readings of `pattern`. A form fits the pattern where it fits one.
///
/// A definition may hold a `...` of its own, `(?p :person/tags #{... ?tag})`,
/// where a pattern's takes whatever is there. So a pattern with one inside a
/// fact is read both ways.
pub(crate) fn read(pattern: &Syntax) -> Result<Vec<Asked>, Error> {
    let written = made(&html::rule(pattern)?.structured());
    keyed(pattern, &written)?;
    let readings = |tree: &Syntax| {
        let mut of = of(tree)?;
        of.each(&mut |tree| *tree = kept(tree, false));
        tied(pattern, of)
    };
    let found = readings(&written);
    let mut mentioned = Vec::new();
    written.mentioned(&mut mentioned);
    let mut entries = Vec::new();
    of_entries(&written, &mut entries);
    let uses = |of: &[String], name: &String| of.iter().filter(|held| *held == name).count();
    if let Some(name) = (entries.iter()).find(|name| uses(&entries, name) != uses(&mentioned, name))
    {
        return Err(Error::Unsupported(format!(
            "{pattern}: `?{name}` is the entries `{{... ?{name}}}` takes in one place and one \
             thing in another; give the two a name each"
        )));
    }
    let once = |name: &String| mentioned.iter().filter(|held| *held == name).count() == 1;
    let literal = in_form(&written, &once);
    if literal == written {
        return found;
    }
    match (found, readings(&literal)) {
        (Ok(mut found), Ok(more)) => {
            found.extend(more);
            Ok(found)
        }
        (Err(_), Ok(more)) => Ok(more),
        (found, Err(_)) => found,
    }
}

/// `pattern` with what a macro makes of several facts, `` `(?t :todo/done true
/// :todo/title ?x) ``, as it is stored: a set of them.
fn made(pattern: &Syntax) -> Syntax {
    let mut pattern = within(pattern, &made);
    if let Syntax::Application(_, operand) = &mut pattern
        && let [name, template] = operand.items.as_mut_slice()
        && name.as_label().map(bare) == Some("syntax-expansion")
        && let Some(Syntax::Application(subject, made)) = wrapped(template, QUASIQUOTE)
        && made.items.first().and_then(Syntax::as_label).is_some()
        && let Ok(each) = facts(template, subject, &made.items)
        && each.len() > 1
    {
        *template = apply(QUASIQUOTE, vec![crate::phase::set(each)]);
    }
    pattern
}

/// Refuses a variable among the names of a record's keys, `{:a ?a ?key ?b}`:
/// which key it is held to is not known.
fn keyed(pattern: &Syntax, tree: &Syntax) -> Result<(), Error> {
    match tree {
        Syntax::Application(operator, operand) => {
            keyed(pattern, operator)?;
            (operand.items.iter()).try_for_each(|item| keyed(pattern, item))
        }
        Syntax::Tuple(items) => items.iter().try_for_each(|item| keyed(pattern, item)),
        Syntax::Map(entries) => {
            let named = |(key, _): &&(Syntax, Syntax)| matches!(key, Syntax::Variable(_));
            if entries.len() > 1 && entries.iter().any(|entry| named(&entry)) {
                return Err(Error::Unsupported(format!(
                    "{pattern}: {tree} has a variable for one of several keys; write the keys \
                     you know and `... _` for the others"
                )));
            }
            (entries.iter()).try_for_each(|(_, value)| keyed(pattern, value))
        }
        _ => Ok(()),
    }
}

/// The variables of `tree` that take entries of a record, `{... ?x}`, once for
/// each place.
fn of_entries(tree: &Syntax, names: &mut Vec<String>) {
    match tree {
        Syntax::Application(operator, operand) => {
            of_entries(operator, names);
            operand
                .items
                .iter()
                .for_each(|item| of_entries(item, names));
        }
        Syntax::Tuple(items) => items.iter().for_each(|item| of_entries(item, names)),
        Syntax::Map(entries) => entries.iter().for_each(|entry| match entry {
            (Syntax::Reference(key), Syntax::Variable(name)) if key == REST => {
                names.push(name.clone());
            }
            (_, value) => of_entries(value, names),
        }),
        _ => {}
    }
}

/// What a `...` and an `(option x)` that a definition holds are kept as while
/// it is matched, each of which a pattern reads as more than what it is.
pub(crate) const KEPT_REST: &str = "~...";
pub(crate) const KEPT_OPTION: &str = "~option";

/// What a set of a pattern is read as where its members are each one of the
/// definition's, in any order: its members, and a `... x` that takes the rest
/// last.
pub(crate) const KEPT_SET: &str = "~set";

/// `tree` with each of its parts as `each` has it.
pub(crate) fn within(tree: &Syntax, each: &dyn Fn(&Syntax) -> Syntax) -> Syntax {
    match tree {
        Syntax::Application(operator, operand) => Syntax::Application(
            Box::new(each(operator)),
            Parameters {
                items: operand.items.iter().map(each).collect(),
                terms: (operand.terms.iter())
                    .map(|(name, term)| (name.clone(), each(term)))
                    .collect(),
            },
        ),
        Syntax::Map(entries) => Syntax::Map(
            (entries.iter())
                .map(|(key, value)| (key.clone(), each(value)))
                .collect(),
        ),
        Syntax::Tuple(items) => Syntax::Tuple(items.iter().map(each).collect()),
        other => other.clone(),
    }
}

/// `tree`, a structured one, as it is matched: a key that is text is the name it
/// is, and an `(option x)` is what it is, under a key and as a part, where a
/// pattern of a form says that the part may be missing. So is a
/// `... x` of a definition `given`; a pattern says that one as `'... x`.
/// `stored::kept::said` takes it back.
pub(crate) fn kept(tree: &Syntax, given: bool) -> Syntax {
    let each = |tree: &Syntax| kept(tree, given);
    let dots = match given {
        true => rest_of(tree),
        false => wrapped(tree, QUOTE).and_then(rest_of),
    };
    if let Some(held) = dots.filter(|held| **held != Syntax::Blank) {
        return apply(KEPT_REST, vec![each(held)]);
    }
    if let Some(held) = option(tree) {
        return apply(KEPT_OPTION, vec![each(held)]);
    }
    match tree {
        Syntax::Map(entries) if !is_set(tree) => Syntax::Map(
            (entries.iter())
                .map(|(key, value)| {
                    let key = match key {
                        // Any text is a name of its own, `"two words"` too:
                        // so a pattern has it, which comes as a value.
                        Syntax::Constant(Value::String(name)) if name != REST => member_key(name),
                        Syntax::Reference(name) if given && name == REST => {
                            Syntax::Reference(KEPT_REST.into())
                        }
                        key => key.clone(),
                    };
                    let value = match option(value) {
                        // `(option _)` of a pattern is of a key that a form may
                        // lack.
                        Some(Syntax::Blank) if !given => value.clone(),
                        _ => each(value),
                    };
                    (key, value)
                })
                .collect(),
        ),
        tree => within(tree, &each),
    }
}

/// `pattern` with each `...` inside its facts one that the definition holds.
/// One a variable of its own follows, one that is written `once`, stays: it
/// takes what stands there whichever it is.
fn in_form(pattern: &Syntax, once: &dyn Fn(&String) -> bool) -> Syntax {
    let part = |tree: &Syntax| in_part(tree, once);
    match pattern {
        Syntax::Application(operator, operand) => {
            let items = operand.items.iter().map(|item| match item {
                Syntax::Map(entries) if members(item).is_none() => Syntax::Map(
                    (entries.iter())
                        .map(|(key, value)| (key.clone(), within(value, &part)))
                        .collect(),
                ),
                item => part(item),
            });
            Syntax::Application(
                operator.clone(),
                Parameters {
                    items: items.collect(),
                    terms: operand.terms.clone(),
                },
            )
        }
        other => other.clone(),
    }
}

/// [`in_form`], of one part.
fn in_part(part: &Syntax, once: &dyn Fn(&String) -> bool) -> Syntax {
    if let Some(each) = rest_of(part) {
        return rest(in_part(each, once));
    }
    for word in ["deduce", "assert", "retract", "unless"] {
        if let Some(held) = wrapped(part, word) {
            return apply(word, vec![in_part(held, once)]);
        }
    }
    within(part, &|item| match rest_of(item) {
        Some(_) => item.clone(),
        None => literal(item, once),
    })
}

fn literal(tree: &Syntax, once: &dyn Fn(&String) -> bool) -> Syntax {
    let each = |tree: &Syntax| literal(tree, once);
    let takes = |held: &Syntax| match held {
        Syntax::Blank => true,
        Syntax::Variable(name) => once(name),
        _ => false,
    };
    if let Some(held) = rest_of(tree) {
        return match takes(held) {
            true => tree.clone(),
            false => apply(KEPT_REST, vec![each(held)]),
        };
    }
    if let Some(held) = members(tree).filter(|held| !held.is_empty()) {
        let (rests, mut held): (Vec<_>, Vec<_>) =
            (held.into_iter().map(&each)).partition(|member| rest_of(member).is_some());
        let mut names = Vec::new();
        held.iter().for_each(|member| member.mentioned(&mut names));
        // One whose members are all written out is one value, as any other.
        if rests.len() < 2 && !names.is_empty() {
            held.extend(rests);
            return apply(KEPT_SET, held);
        }
    }
    match tree {
        Syntax::Map(entries) => Syntax::Map(
            (entries.iter())
                .map(|(key, value)| match key {
                    Syntax::Reference(name) if name == REST && !takes(value) => {
                        (Syntax::Reference(KEPT_REST.into()), each(value))
                    }
                    key => (key.clone(), each(value)),
                })
                .collect(),
        ),
        tree => within(tree, &each),
    }
}

fn of(pattern: &Syntax) -> Result<Of, Error> {
    let (operator, items) = match pattern {
        Syntax::Blank | Syntax::Variable(_) => return Ok(Of::Form(pattern.clone())),
        Syntax::Application(operator, operand) => (&**operator, operand.items.as_slice()),
        _ => return Err(no_form(pattern)),
    };
    let word = operator.clone();
    let of_parts = || {
        let parts = all(items, true)?;
        says_something(pattern, &parts)?;
        Ok(Of::Parts {
            word: word.clone(),
            parts,
        })
    };
    match operator {
        Syntax::Blank | Syntax::Variable(_) => of_parts(),
        Syntax::Reference(name) => match name.as_str() {
            "rule" => {
                if items.iter().map(conclusions).sum::<usize>() > 1 {
                    return Err(Error::Unsupported(format!(
                        "{pattern}: a rule that deduces several facts, in a `(deduce …)` each or \
                         several relations in one, is stored as one rule for each; ask for one of \
                         them at a time"
                    )));
                }
                let parts = of_parts()?;
                concludes(pattern, &parts)?;
                Ok(parts)
            }
            "concept" => Ok(Of::Parts {
                word,
                parts: claim(pattern, items)?,
            }),
            "refusal" => Ok(Of::Form(pattern.clone())),
            "deduce" | "induce" => sets(pattern, word, items),
            _ => Err(no_form(pattern)),
        },
        _ => Err(no_form(pattern)),
    }
}

/// How many facts `part` of a rule concludes: one a relation of a `(deduce
/// FACT)`, and none for any other part.
fn conclusions(part: &Syntax) -> usize {
    if part.applies() != Some("deduce") {
        return 0;
    }
    let fact = part.operand().and_then(|operand| operand.items.first());
    let several = fact.and_then(crate::phase::read::several);
    // `(?t :todo/tag ?tag ... _)` names one relation.
    let named = |fact: &Syntax| {
        let relation = fact.operand().and_then(|operand| operand.items.first());
        relation.is_some_and(|relation| relation.as_label().is_some())
    };
    several.map_or(1, |facts| facts.into_iter().filter(named).count().max(1))
}

fn no_form(pattern: &Syntax) -> Error {
    Error::Unsupported(format!(
        "{pattern}: no definition is given as such a form. One is `(rule (deduce FACT) \
         premise…)`, a macro too, `(rule premise… (assert FACT) (retract FACT))`, `(view/html \
         HEAD premise…)`, or `(concept :todo/title :the app.todo/title :as text)`"
    ))
}

/// Refuses a rule `pattern` that none fits for what its `parts` say of a
/// conclusion: every rule has one, a `deduce` or what it writes, and never both.
fn concludes(pattern: &Syntax, parts: &Of) -> Result<(), Error> {
    let Of::Parts { parts, .. } = parts else {
        return Ok(());
    };
    let each = |part: &'_ Syntax| rest_of(part).unwrap_or(part).clone();
    let any = |words: &[&str]| {
        let is = |part: Syntax| part.applies().is_some_and(|word| words.contains(&word));
        parts.iter().map(each).any(is)
    };
    let open = |part: Syntax| matches!(part, Syntax::Blank | Syntax::Variable(_));
    let (deduces, writes) = (any(&["deduce"]), any(&["assert", "retract"]));
    if deduces && writes {
        return Err(Error::Unsupported(format!(
            "{pattern}: a rule has a `(deduce …)`, or an `(assert …)` or a `(retract …)`, and \
             never both"
        )));
    }
    if !deduces && !writes && !parts.iter().map(each).any(open) {
        return Err(Error::Unsupported(format!(
            "{pattern}: every rule has a `(deduce …)`, an `(assert …)` or a `(retract …)`; write \
             one, or `... _`"
        )));
    }
    Ok(())
}

/// The parts `items` of a rule are. Those of a set of the primitive form are
/// not `worded`: the set's key says whether they are concluded.
fn all(items: &[Syntax], worded: bool) -> Result<Vec<Syntax>, Error> {
    let mut all = Vec::new();
    for item in items {
        all.extend(part(item, worded)?);
    }
    for part in &all {
        parts::check(part).map_err(|error| Error::SetPattern(part.to_string(), error))?;
    }
    several(all)
}

/// `all`, where which part a member of the form is in goes by the pattern
/// alone: two `... x` that may both hold it are refused.
fn several(all: Vec<Syntax>) -> Result<Vec<Syntax>, Error> {
    let rests: Vec<&Syntax> = all.iter().filter(|part| rest_of(part).is_some()).collect();
    if let Err(error) = parts::parts(&rests) {
        let said: Vec<String> = rests.iter().map(ToString::to_string).collect();
        return Err(Error::SetPattern(said.join(" "), error));
    }
    Ok(all)
}

/// Refuses a `... x` of `parts` that says nothing, `(rule ... (assert _) ...
/// _)`: it takes none as well as several, so with `... _` beside it each form
/// fits.
fn says_something(pattern: &Syntax, parts: &[Syntax]) -> Result<(), Error> {
    let each = |part: &Syntax| {
        rest_of(part)
            .filter(|held| **held != Syntax::Blank)
            .cloned()
    };
    let open = parts
        .iter()
        .any(|part| rest_of(part) == Some(&Syntax::Blank));
    for held in parts.iter().filter_map(each) {
        let mut names = Vec::new();
        held.mentioned(&mut names);
        if open && names.is_empty() {
            return Err(Error::Unsupported(format!(
                "{pattern}: `... {held}` beside `... _` is of none as well, and so says nothing; \
                 write `{held} ... _` for a form that has one"
            )));
        }
    }
    Ok(())
}

/// The parts one written `item` is.
fn part(item: &Syntax, worded: bool) -> Result<Vec<Syntax>, Error> {
    let as_is = || Ok(vec![item.clone()]);
    if matches!(item, Syntax::Reference(name) if name == REST) {
        return Ok(vec![rest(Syntax::Blank)]);
    }
    if let Some(each) = rest_of(item) {
        return match part(each, worded)?.as_slice() {
            [one] if equality(one).is_none() => Ok(vec![rest(one.clone())]),
            _ => Err(Error::Unsupported(format!(
                "{item}: what stands after `...` is one fact, of one relation, or one formula"
            ))),
        };
    }
    let (operator, items) = match item {
        Syntax::Blank | Syntax::Variable(_) => return as_is(),
        Syntax::Application(operator, operand) => (&**operator, operand.items.as_slice()),
        _ => return Err(no_part(item)),
    };
    if written_type(item).is_some() || is_shape(operator, items) {
        return as_is();
    }
    if let (Syntax::Reference(word), [held]) = (operator, items)
        && matches!(word.as_str(), "deduce" | "assert" | "retract" | "unless")
    {
        if word != "unless" && !worded {
            return Err(Error::Unsupported(format!(
                "{item}: the sets of `(deduce {{…}})` and `(induce {{…}})` hold facts, and their \
                 keys say which are concluded"
            )));
        }
        let held = match (rest_of(held), members(held)) {
            (Some(_), _) => vec![held.clone()],
            // The primitive form of a fact of several relations.
            (None, Some(facts)) if word == "unless" => {
                let facts = facts.into_iter().map(|fact| part(fact, false));
                facts.collect::<Result<Vec<_>, _>>()?.concat()
            }
            _ => part(held, false)?,
        };
        return match held.as_slice() {
            // What does not hold together is one part.
            [_, _, ..] if word == "unless" => {
                Ok(vec![apply(word, vec![Syntax::Tuple(held.clone())])])
            }
            held => Ok((held.iter())
                .map(|fact| apply(word, vec![fact.clone()]))
                .collect()),
        };
    }
    // `(unless A B)` is stored as an `unless` of each.
    if matches!(operator, Syntax::Reference(word) if word == "unless") && items.len() > 1 {
        let each = items
            .iter()
            .map(|held| part(&apply("unless", vec![held.clone()]), false));
        return Ok(each.collect::<Result<Vec<_>, _>>()?.concat());
    }
    match items {
        [Syntax::Reference(name), fact] if Selector::of(short(name)).is_some() => {
            Ok(vec![Syntax::Application(
                Box::new(operator.clone()),
                Parameters {
                    items: vec![Syntax::Reference(short(name).into()), fact.clone()],
                    terms: BTreeMap::new(),
                },
            )])
        }
        [Syntax::Reference(name), output] => formula(operator, name, output)
            .map_or_else(|| Err(no_part(item)), |part| Ok(vec![part])),
        // Of any shape: `(_ ... _)`, `(?word ?fact)`.
        [_] if matches!(operator, Syntax::Blank | Syntax::Variable(_)) => as_is(),
        [first, _, ..] if relates(first) => facts(item, operator, items),
        _ => Err(no_part(item)),
    }
}

/// Whether `operator` asks what kind of part a macro's variable holds,
/// `(list ?x)`.
fn is_shape(operator: &Syntax, items: &[Syntax]) -> bool {
    matches!((operator, items), (Syntax::Reference(word), [_]) if SHAPES.contains(&word.as_str()))
}

fn no_part(item: &Syntax) -> Error {
    let sent = |operator: &Syntax| operator.as_label().is_some_and(relation_name);
    Error::Unsupported(match item {
        Syntax::Application(operator, _) if sent(operator) => format!(
            "{item}: a command is stored with the entity it is sent as, so write that too, `(_ \
             :todo/toggle! {{…}})`"
        ),
        _ => format!(
            "{item}: no part of a definition is stored so. A part is a fact, `(?item :todo/done \
             true)`, a formula or a comparison, `(?a boolean-not ?b)`, `(?n > 3)`, or an \
             `(unless …)`, `(assert …)` or `(retract …)` of a fact. What a macro makes is stored, \
             and not its use"
        ),
    })
}

/// Whether `first` may stand where a fact names its relation.
fn relates(first: &Syntax) -> bool {
    matches!(first, Syntax::Blank | Syntax::Variable(_))
        || first.as_label().is_some_and(|name| name != "in")
}

/// `(input name output)` where the engine has it, one input alone bare.
fn formula(input: &Syntax, name: &str, output: &Syntax) -> Option<Syntax> {
    let name = short(name);
    let inputs = (ENGINE_FORMULAS.iter())
        .find_map(|(known, inputs)| (*known == name).then_some(*inputs))
        .or_else(|| (name == "entity-from").then_some(&["of"][..]));
    if inputs.is_none() && !CONSTRAINTS.contains(&name) && cells(name).is_none() {
        return None;
    }
    let input = match (inputs, input) {
        (Some([one]), Syntax::Map(entries)) => match entries.as_slice() {
            [(key, value)] if member(key) == Some(one) => value,
            _ => input,
        },
        _ => input,
    };
    Some(Syntax::Application(
        Box::new(input.clone()),
        Parameters {
            items: vec![Syntax::Reference(name.to_string()), output.clone()],
            terms: BTreeMap::new(),
        },
    ))
}

/// The fact of each relation `item` names, `(?t :todo/title ?x :todo/done
/// true)`, each with the layer it says and what it lets be, `... _`.
fn facts(item: &Syntax, subject: &Syntax, items: &[Syntax]) -> Result<Vec<Syntax>, Error> {
    let odd = || {
        Error::Unsupported(format!(
            "{item}: a fact is written `(?item :todo/title ?title)`, and with a layer `(?item \
             :todo/title ?title :in :session)`"
        ))
    };
    let mut pairs = Vec::new();
    let mut after = Vec::new();
    let mut at = 0;
    while at < items.len() {
        let here = &items[at];
        match items.get(at + 1) {
            _ if rest_of(here).is_some() && at + 1 == items.len() => after.push(here.clone()),
            Some(layer) if here.as_label() == Some("in") && after.is_empty() => {
                after.extend([here.clone(), layer.clone()]);
            }
            Some(value) if after.is_empty() && relates(here) => match rest_of(value) {
                // `(?t :todo/title ... _)`: of any value.
                Some(_) if pairs.is_empty() && at + 2 == items.len() => {
                    return Ok(vec![item.clone()]);
                }
                Some(_) => return Err(odd()),
                None => pairs.push([here.clone(), value.clone()]),
            },
            _ => return Err(odd()),
        }
        at += 2;
    }
    let fact = |pair: [Syntax; 2]| {
        Syntax::Application(
            Box::new(subject.clone()),
            Parameters {
                items: pair.into_iter().chain(after.iter().cloned()).collect(),
                terms: BTreeMap::new(),
            },
        )
    };
    match pairs.is_empty() {
        true => Err(odd()),
        false => Ok(pairs.into_iter().map(fact).collect()),
    }
}

/// The parts of a concept: its name, and each key with its value.
fn claim(pattern: &Syntax, items: &[Syntax]) -> Result<Vec<Syntax>, Error> {
    let mut parts = Vec::new();
    let mut left = items.iter();
    while let Some(item) = left.next() {
        if rest_of(item).is_some() || parts.is_empty() {
            parts.push(item.clone());
            continue;
        }
        let known = matches!(item, Syntax::Blank | Syntax::Variable(_))
            || matches!(item.as_label(), Some("the" | "as"));
        let Some(value) = left
            .next()
            .filter(|value| known && rest_of(value).is_none())
        else {
            return Err(Error::Unsupported(format!(
                "{pattern}: a concept is given as `(concept :todo/title :the app.todo/title :as \
                 text)`"
            )));
        };
        parts.push(Syntax::Tuple(vec![item.clone(), value.clone()]));
    }
    several(parts)
}

/// `(deduce {:when #{…} …})` by its sets.
fn sets(pattern: &Syntax, word: Syntax, items: &[Syntax]) -> Result<Of, Error> {
    let entries = match items {
        [Syntax::Map(entries)] if members(&items[0]).is_none() => entries,
        [Syntax::Blank | Syntax::Variable(_)] => return Ok(Of::Form(pattern.clone())),
        [any] if rest_of(any) == Some(&Syntax::Blank) => return Ok(Of::Form(pattern.clone())),
        _ => {
            return Err(Error::Unsupported(format!(
                "{pattern}: `{word}` is given its sets, `({word} {{:when #{{premise…}} :assert \
                 #{{fact…}}}})`; a rule by its parts is `(rule (deduce FACT) premise…)`"
            )));
        }
    };
    let writes = word == Syntax::Reference("induce".into());
    let mut open = false;
    let mut read = Vec::new();
    for (key, value) in entries {
        if matches!(key, Syntax::Reference(name) if name == REST) {
            if *value != Syntax::Blank {
                return Err(Error::Unsupported(format!(
                    "{pattern}: `... {value}` among the keys of `{word}`; write `... _`"
                )));
            }
            open = true;
            continue;
        }
        let name = match member(key) {
            Some("names") => {
                return Err(Error::Unsupported(format!(
                    "{pattern}: a search does not ask which concepts a macro says of its own; write \
                     `... _` for `:names`"
                )));
            }
            Some(name @ ("when" | "assert")) => name,
            Some(name @ ("retract" | "on")) if writes => name,
            _ => {
                return Err(Error::Unsupported(format!(
                    "{pattern}: `{word}` is given no key {key}; its keys are `:when` and \
                     `:assert`, and those of an `induce` also `:retract` and `:on`"
                )));
            }
        };
        let entry = match members(value) {
            // The relations that fire it, by their names.
            Some(written) if name == "on" => Entry::Set(written.into_iter().cloned().collect()),
            Some(written) => {
                let written: Vec<Syntax> = written.into_iter().cloned().collect();
                let parts = all(&written, false)?;
                says_something(pattern, &parts)?;
                Entry::Set(parts)
            }
            _ if name == "on" || matches!(value, Syntax::Blank | Syntax::Variable(_)) => {
                Entry::Whole(value.clone())
            }
            _ => {
                return Err(Error::Unsupported(format!(
                    "{pattern}: `:{name}` is a set, `#{{… ... _}}`"
                )));
            }
        };
        read.push((name.to_string(), entry));
    }
    Ok(Of::Sets {
        word,
        entries: read,
        open,
    })
}

impl Of {
    /// `each` of what is matched.
    fn each(&mut self, each: &mut dyn FnMut(&mut Syntax)) {
        match self {
            Of::Form(tree) => each(tree),
            Of::Parts { word, parts } => {
                each(word);
                parts.iter_mut().for_each(each);
            }
            Of::Sets { entries, .. } => {
                for (_, entry) in entries {
                    match entry {
                        Entry::Whole(tree) => each(tree),
                        Entry::Set(parts) => parts.iter_mut().for_each(&mut *each),
                    }
                }
            }
        }
    }

    /// Its lists of parts.
    fn lists(&mut self) -> Vec<&mut Vec<Syntax>> {
        match self {
            Of::Form(_) => Vec::new(),
            Of::Parts { parts, .. } => vec![parts],
            Of::Sets { entries, .. } => (entries.iter_mut())
                .filter_map(|(_, entry)| match entry {
                    Entry::Set(parts) => Some(parts),
                    Entry::Whole(_) => None,
                })
                .collect(),
        }
    }
}

/// The two sides of `(a = b)`.
fn equality(part: &Syntax) -> Option<(&Syntax, &Syntax)> {
    match part {
        Syntax::Application(left, operand) => match operand.items.as_slice() {
            [Syntax::Reference(name), right] if name == "=" => Some((left, right)),
            _ => None,
        },
        _ => None,
    }
}

/// The readings of `of`: with each `=` as it is written, since a definition
/// may keep one, and with the value it ties in the place of its variable,
/// since most are stored so.
fn tied(pattern: &Syntax, mut of: Of) -> Result<Vec<Asked>, Error> {
    let mut found = Vec::new();
    for (list, parts) in of.lists().into_iter().enumerate() {
        for (at, part) in parts.iter().enumerate() {
            if equality(part).is_some() {
                found.push((list, at));
            }
        }
    }
    let mut readings = vec![Asked {
        of: of.clone(),
        tied: Vec::new(),
    }];
    if found.len() > TIES {
        return Err(Error::Unsupported(format!(
            "{pattern}: more than {TIES} `=`; write what a variable equals in its place"
        )));
    }
    // From the last, so that one taken out moves none that is left.
    for (list, at) in found.into_iter().rev() {
        let mut more = Vec::new();
        for reading in &readings {
            more.extend(in_place(pattern, reading, list, at)?);
        }
        readings.extend(more);
    }
    Ok(readings)
}

/// `reading` with the `=` at `at` of its list `list` left out, and what it
/// ties in the place of the variable; `None` where nothing is left to tie.
fn in_place(
    pattern: &Syntax,
    reading: &Asked,
    list: usize,
    at: usize,
) -> Result<Option<Asked>, Error> {
    let mut reading = reading.clone();
    let mut lists = reading.of.lists();
    let part = lists[list].remove(at);
    let names = |tree: &Syntax| {
        let mut held = Vec::new();
        tree.variables(&mut held);
        held
    };
    let elsewhere = |lists: &[&mut Vec<Syntax>], name: &String| {
        (lists.iter().flat_map(|parts| parts.iter())).any(|part| names(part).contains(name))
    };
    let sides = equality(&part).map(|(left, right)| [(left, right), (right, left)]);
    let tie = (sides.into_iter().flatten()).find_map(|(one, other)| match one {
        Syntax::Variable(name) if !names(other).contains(name) && elsewhere(&lists, name) => {
            Some((name.clone(), other.clone()))
        }
        _ => None,
    });
    let Some((name, value)) = tie else {
        // One tied by another `=` says no more of the other's variable.
        return match reading.tied.is_empty() {
            true => Err(Error::Unsupported(format!(
                "{pattern}: `{part}` ties no variable another part of the pattern has. Most \
                 definitions are stored with what a variable equals in its place, so write it \
                 there"
            ))),
            false => Ok(None),
        };
    };
    let value = held(&value, &mut 0, reading.tied.len());
    let given = BTreeMap::from([(name.clone(), value.clone())]);
    let put = |tree: &mut Syntax| *tree = crate::pattern::replaced(tree, &given);
    (lists.iter_mut())
        .flat_map(|parts| parts.iter_mut())
        .for_each(put);
    reading.tied.iter_mut().for_each(|(_, tree)| put(tree));
    reading.tied.push((name, value));
    Ok(Some(reading))
}

/// `value` with a variable for each `_`, so that what stands there is one
/// thing in each place the value is put, and is told of the variable tied.
fn held(value: &Syntax, count: &mut usize, tie: usize) -> Syntax {
    if wrapped(value, QUOTE).is_some() {
        return value.clone();
    }
    match value {
        Syntax::Blank => {
            *count += 1;
            Syntax::Variable(tagged("tied", &format!("{tie}-{count}")))
        }
        Syntax::Application(operator, operand) => Syntax::Application(
            Box::new(held(operator, count, tie)),
            Parameters {
                items: (operand.items.iter())
                    .map(|item| held(item, count, tie))
                    .collect(),
                terms: operand.terms.clone(),
            },
        ),
        Syntax::Tuple(items) => {
            Syntax::Tuple(items.iter().map(|item| held(item, count, tie)).collect())
        }
        Syntax::Map(entries) => Syntax::Map(
            (entries.iter())
                .map(|(key, value)| (key.clone(), held(value, count, tie)))
                .collect(),
        ),
        other => other.clone(),
    }
}
