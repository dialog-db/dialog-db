//! What is said of a form, `@key value` among its parts, as facts about
//! each definition the form gives ([`relate`]).
//!
//! A form is analyzed without it: what is said of a form is no part of
//! what the form is, so two forms that differ in it alone are one
//! definition ([`take`]). Once the form is compiled, a fact is written
//! for each value and each definition the form came to, on the entity the
//! definition goes by: a rule's, a concept's, or a claim's
//! ([`crate::StoredClaim`]).
//!
//! `@my/name v` is a fact a document may write, and is checked and
//! compiled as `(assert (<definition> :my/name v))` is. `@name v` is a
//! fact of `dialog.meta/name`, which the engine alone writes
//! ([`Meta`]): `dialog.` is closed to what a document or a rule writes. Said
//! of a claim, it is one more name the claim is stored under.
//! It and `@description "…"` are the only keys with no namespace: what
//! is written under any other could not be taken back by a document. A name
//! is read by [`called`].

use std::collections::{BTreeMap, BTreeSet};

use dialog_corpus::{Cardinality, Entity, Relation, Value};
use dialog_query::{Statement, Update};

use crate::analyze::Analyzer;
use crate::diagnostic::Diagnostic;
use crate::syntax::{Parameters, Said};
use crate::written::{Path, Segment};
use crate::{Error, Step, Syntax};

/// A fact of the relations [`META`](dialog_corpus::tree::META) holds, about a definition: what a key
/// with no namespace says, `@name :todo/card`. Written as the engine's
/// own ([`Update::record`]), and kept beside every other value of the
/// relation, so two forms that give one rule two names leave it both.
#[derive(Debug, Clone, PartialEq)]
pub struct Meta {
    /// The relation, `dialog.meta/name`.
    pub the: Relation,
    /// The definition.
    pub of: Entity,
    /// What is said of it.
    pub is: Value,
}

impl Statement for Meta {
    fn assert(self, update: &mut impl Update) {
        update.record(self.the, self.of, self.is, Cardinality::Many);
    }

    fn retract(self, update: &mut impl Update) {
        update.unrecord(self.the, self.of, self.is);
    }
}

/// What is said of each of the forms `trees`, by the form, taken off it;
/// and a refusal of each relation said of a form inside another, which
/// gives no definition of its own.
pub(crate) fn take(trees: &mut [Syntax]) -> (BTreeMap<usize, Vec<Said>>, Vec<Diagnostic>) {
    let mut relations = BTreeMap::new();
    let mut misplaced = Vec::new();
    for (at, tree) in trees.iter_mut().enumerate() {
        // What stands inside an uninstall, or inside a retract of a
        // definition, defines nothing here: `phase::document` refuses it.
        if crate::phase::document::of_definition(tree) {
            continue;
        }
        if let Syntax::Said(form, said) = tree {
            relations.insert(at, std::mem::take(said));
            *tree = std::mem::replace(&mut **form, Syntax::Blank);
        }
        let mut open = vec![&*tree];
        let said = relations.get(&at).into_iter().flatten();
        open.extend(said.flat_map(|said: &Said| &said.values));
        while let Some(part) = open.pop() {
            match part {
                _ if crate::phase::ask::asks_stored(part) && says(part) => {
                    misplaced.push(Diagnostic::refused(
                        Some(part.clone()),
                        way(at, tree, relations.get(&at), part),
                        Error::Unsupported(format!(
                            "{part}: what is said of a definition, `@name :todo/toggled`, is a \
                             fact of its entity and no part of its form: ask for it beside the \
                             pattern, `(?def :meta/name :todo/toggled)`, by a concept, `(concept \
                             :meta/name :the dialog.meta/name :as any)`"
                        )),
                    ));
                }
                Syntax::Said(form, said) => {
                    for said in said {
                        misplaced.push(Diagnostic::refused(
                            Some(part.clone()),
                            way(at, tree, relations.get(&at), part),
                            Error::MisplacedSaid(format!("@{}", said.key)),
                        ));
                        open.extend(&said.values);
                    }
                    open.push(form);
                }
                Syntax::Application(operator, operand) => {
                    open.push(operator);
                    open.extend(&operand.items);
                    open.extend(operand.terms.values());
                }
                Syntax::Map(entries) => {
                    open.extend(entries.iter().flat_map(|(key, value)| [key, value]));
                }
                Syntax::Tuple(items) => open.extend(items),
                _ => {}
            }
        }
    }
    (relations, misplaced)
}

/// The names `@name` says of the form `tree`, each the entity it is kept as.
#[cfg(feature = "repository")]
pub(crate) fn names(tree: &Syntax) -> Vec<Entity> {
    let Syntax::Said(_, said) = tree else {
        return Vec::new();
    };
    let names = said.iter().filter(|said| said.key == "name");
    let names = names.flat_map(|said| &said.values);
    names
        .filter_map(|node| match typed("name", node, false) {
            Ok(Value::Entity(name)) => Some(name),
            _ => None,
        })
        .collect()
}

/// Whether anything is said of a form inside `tree`.
fn says(tree: &Syntax) -> bool {
    match tree {
        Syntax::Said(..) => true,
        Syntax::Application(operator, operand) => {
            says(operator) || operand.items.iter().chain(operand.terms.values()).any(says)
        }
        Syntax::Map(entries) => entries.iter().any(|(key, value)| says(key) || says(value)),
        Syntax::Tuple(items) => items.iter().any(says),
        _ => false,
    }
}

/// The way to the first node alike `part` in the form `tree` at `at` or among
/// the values said of it.
fn way(at: usize, tree: &Syntax, said: Option<&Vec<Said>>, part: &Syntax) -> Path {
    let within = |mut path: Path, inside: Path| {
        path.extend(inside);
        path
    };
    if let Some(inside) = tree.locate(part) {
        return within(vec![Segment::Item(at)], inside);
    }
    said.into_iter()
        .flatten()
        .enumerate()
        .find_map(|(relation, said)| {
            said.values.iter().enumerate().find_map(|(of, value)| {
                let start = vec![Segment::Item(at), Segment::Said(relation, of)];
                value.locate(part).map(|inside| within(start, inside))
            })
        })
        .unwrap_or_else(|| vec![Segment::Item(at)])
}

/// The rules of the document's own that `steps` install, by the form of
/// each: none a fold is derived by, which the notation adds.
pub(crate) fn rules(steps: &[Step]) -> impl Iterator<Item = Entity> + '_ {
    let folded = format!("{}.", crate::phase::fold::FOLDED);
    steps.iter().filter_map(move |step| match step {
        Step::Deduce(rule) => {
            let derived = rule
                .conclusion()
                .with()
                .iter()
                .any(|(_, field)| field.the().to_string().starts_with(&folded));
            (!derived).then(|| rule.this())
        }
        Step::Induce(rule) => Some(rule.this()),
        Step::Shaped(shaped) => shaped.rule().map(|rule| rule.this()),
        _ => None,
    })
}

/// The facts `relations` say of the definitions the forms gave, `defined`,
/// each with the form it is of, and a refusal of each that cannot be
/// written: a relation said of a form that gives no definition, a value
/// that is none, and whatever an `assert` of the fact is refused for,
/// with the definitions `analyzer` has. A form in `refused` is left out.
/// `claims` are the claims among the definitions, as they are stored: a
/// name said of one is one more it is stored under.
pub(crate) fn relate(
    relations: &BTreeMap<usize, Vec<Said>>,
    defined: &BTreeMap<usize, BTreeSet<Entity>>,
    claims: &BTreeMap<Entity, Value>,
    refused: &BTreeSet<usize>,
    analyzer: &Analyzer,
) -> (Vec<(usize, Step)>, Vec<Diagnostic>) {
    let mut steps = Vec::new();
    let mut diagnostics = Vec::new();
    // The facts an `assert` writes, and the value each is of.
    let mut asserts = Vec::new();
    let mut origins: Vec<(usize, Path)> = Vec::new();
    for (&at, said) in relations {
        if refused.contains(&at) {
            continue;
        }
        let entities = defined.get(&at);
        for (relation, said) in said.iter().enumerate() {
            let path = |of| vec![Segment::Item(at), Segment::Said(relation, of)];
            let Some(entities) = entities.filter(|entities| !entities.is_empty()) else {
                diagnostics.push(Diagnostic::refused(
                    said.values.first().cloned(),
                    path(0),
                    Error::MisplacedSaid(format!("@{}", said.key)),
                ));
                continue;
            };
            let own = !said.key.contains('/');
            for (of, value) in said.values.iter().enumerate() {
                if !own {
                    for entity in entities {
                        origins.push((at, path(of)));
                        // A claim of several values is named with its star.
                        asserts.push(assert(entity, &said.key, value));
                    }
                    continue;
                }
                let claim = entities.iter().any(|entity| claims.contains_key(entity));
                match crate::form::said_key(&said.key)
                    .and_then(|the| Ok((relation_of(&the)?, typed(&said.key, value, claim)?)))
                {
                    Ok((the, is)) => steps.extend(entities.iter().map(|entity| {
                        let said = match (claims.get(entity), &is) {
                            (Some(claim), Value::Entity(name)) if said.key == "name" => Meta {
                                the: dialog_query::the!("dialog.concept/value").into(),
                                of: name.clone(),
                                is: claim.clone(),
                            },
                            _ => Meta {
                                the: the.clone(),
                                of: entity.clone(),
                                is: is.clone(),
                            },
                        };
                        (at, Step::Relate(said))
                    })),
                    Err(error) => {
                        diagnostics.push(Diagnostic::refused(Some(value.clone()), path(of), error));
                    }
                }
            }
        }
    }
    if asserts.is_empty() {
        return (steps, diagnostics);
    }
    // A copy judges them: they define nothing, and nothing of them is
    // kept.
    let mut judge = analyzer.clone();
    let analysis = judge.analyze_forms(&asserts);
    let origin = |at: usize| origins.get(at).cloned();
    for diagnostic in analysis.refusals() {
        let (Some(Segment::Item(of)), Some(error)) =
            (diagnostic.path.first(), diagnostic.refusal.clone())
        else {
            continue;
        };
        if let Some((_, path)) = origin(*of)
            && !diagnostics.iter().any(|said| said.path == path)
        {
            diagnostics.push(Diagnostic::refused(diagnostic.form.clone(), path, error));
        }
    }
    for (tree, of) in analysis.analyzed.iter().zip(&analysis.origin) {
        let Some((at, path)) = origin(*of) else {
            continue;
        };
        match crate::compile::compiled_with(tree, judge.shapes()) {
            Ok(compiled) => steps.extend(compiled.into_iter().map(|step| (at, step))),
            Err(error) if !diagnostics.iter().any(|said| said.path == path) => {
                diagnostics.push(Diagnostic::refused(Some(tree.clone()), path, error));
            }
            Err(_) => {}
        }
    }
    (steps, diagnostics)
}

/// Put each of `facts` among `steps`, whose forms `forms` are, after what
/// its form came to: a rule the document defines and then retracts leaves
/// nothing said of it.
pub(crate) fn place(steps: &mut Vec<Step>, forms: &mut Vec<usize>, facts: Vec<(usize, Step)>) {
    if facts.is_empty() {
        return;
    }
    // Where the steps of each form end, and the greatest form up to each
    // step: a form that came to no step has its facts before the first step
    // of a later one.
    let ends: BTreeMap<usize, usize> = (1..).zip(&*forms).map(|(end, form)| (*form, end)).collect();
    let mut greatest = 0;
    let upto: Vec<usize> = forms
        .iter()
        .map(|form| {
            greatest = greatest.max(*form);
            greatest
        })
        .collect();
    let mut placed: Vec<(usize, usize, Step)> = facts
        .into_iter()
        .map(|(at, step)| {
            let first_later = || upto.partition_point(|form| *form <= at);
            let to = ends.get(&at).copied().unwrap_or_else(first_later);
            (to, at, step)
        })
        .collect();
    placed.sort_by_key(|(to, at, _)| (*to, *at));
    let mut placed = placed.into_iter().peekable();
    let mut own = std::mem::take(steps).into_iter().zip(std::mem::take(forms));
    for at in 0.. {
        while let Some((_, form, step)) = placed.next_if(|(to, ..)| *to == at) {
            steps.push(step);
            forms.push(form);
        }
        let Some((step, form)) = own.next() else {
            break;
        };
        steps.push(step);
        forms.push(form);
    }
}

/// `(assert (entity :the value))`.
fn assert(entity: &Entity, the: &str, value: &Syntax) -> Syntax {
    let applied = |operator, items| {
        let terms = BTreeMap::new();
        Syntax::Application(Box::new(operator), Parameters { items, terms })
    };
    let fact = applied(
        Syntax::Constant(Value::Entity(entity.clone())),
        vec![crate::phase::keyword(the), value.clone()],
    );
    applied(Syntax::Reference("assert".into()), vec![fact])
}

fn relation_of(the: &str) -> Result<Relation, Error> {
    the.parse()
        .map_err(|error: dialog_corpus::DialogCorpusError| {
            Error::InvalidRelation(error.to_string())
        })
}

/// What `@name` takes, as a refusal says it.
pub(crate) const NAME_TAKES: &str = "a keyword, `@name :app/greet`";

/// The name `is` says, `app/greet` of the keyword `:app/greet`: the entity
/// a keyword is kept as, or the symbol an effect's name was kept as while
/// it was part of its body.
pub(crate) fn called(is: &Value) -> Option<String> {
    match is {
        Value::Entity(name) => name.to_string().strip_suffix(':').map(str::to_string),
        Value::Symbol(name) => Some(name.as_str().to_string()),
        _ => None,
    }
}

/// The value `node` gives the relation `@key` of the notation's own:
/// `@name` takes a keyword, which is kept as the entity `app/greet:`, and
/// `@description` a text. The name of a claim, `claims`, is another short
/// name of it, so it is one a claim may have.
fn typed(key: &str, node: &Syntax, claims: bool) -> Result<Value, Error> {
    let is = constant(node)?;
    let short = |name: &str| {
        crate::phase::claim::bare(name) == name && !crate::phase::claim::attribute_shape(name)
    };
    if key == "name" && claims && called(&is).is_some_and(|name| !short(&name)) {
        return Err(Error::SaidType(
            key.to_string(),
            "a short name on a concept, with no `*` and no `!`, `@name :todo/title`",
            node.to_string(),
        ));
    }
    let takes = match (key, &is) {
        ("name", Value::Entity(_)) if called(&is).is_some() => return Ok(is),
        ("description", Value::String(_)) => return Ok(is),
        ("name", _) => NAME_TAKES,
        _ => "a text, `@description \"…\"`",
    };
    Err(Error::SaidType(key.to_string(), takes, node.to_string()))
}

/// The value `node` is: nothing binds a variable here.
fn constant(node: &Syntax) -> Result<Value, Error> {
    crate::compile::value(&crate::primitive::term(node)?, None)?.ok_or_else(|| {
        Error::Refused(format!(
            "{node} is no value: what is said of a form is written whole, and nothing binds a \
             variable in it"
        ))
    })
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;

    /// Each fact stands after every step of its form, or, where the form
    /// came to none, before the first of a later form; and the facts of a
    /// form keep their order.
    #[dialog_common::test]
    fn it_places_each_fact_after_what_its_form_came_to() {
        let entity = |name: String| name.parse::<Entity>().expect("an entity");
        let fact = |at: usize, of: usize| {
            let the = "dialog.meta/name".parse().expect("a relation");
            let (of, is) = (entity(format!("fact:{of}")), Value::Boolean(true));
            (at, Step::Relate(Meta { the, of, is }))
        };
        let placed = |own: &[usize], facts: &[usize]| -> Vec<String> {
            let mut forms = own.to_vec();
            let mut steps: Vec<Step> = (0..own.len())
                .map(|at| Step::Unrule(entity(format!("step:{at}"))))
                .collect();
            let facts = facts.iter().enumerate().map(|(of, at)| fact(*at, of));
            place(&mut steps, &mut forms, facts.collect());
            assert_eq!(steps.len(), forms.len());
            let steps = steps.iter().zip(forms).map(|(step, at)| match step {
                Step::Relate(meta) => format!("{at} {}", meta.of),
                Step::Unrule(rule) => format!("{at} {rule}"),
                step => panic!("{step:?}"),
            });
            steps.collect()
        };
        assert_eq!(
            placed(&[1, 1, 3], &[1, 3, 0, 2, 4, 1]),
            [
                "0 fact:2", "1 step:0", "1 step:1", "1 fact:0", "1 fact:5", "2 fact:3", "3 step:2",
                "3 fact:1", "4 fact:4",
            ]
        );
        assert_eq!(placed(&[], &[1, 0]), ["0 fact:1", "1 fact:0"]);
        assert_eq!(placed(&[2, 0], &[]), ["2 step:0", "0 step:1"]);
    }
}
