//! Checking a document against a database: a name it uses and does not
//! claim is the claim the database holds by that name.
//!
//! [`check_on`] and [`check_forms_on`] are [`check`] and [`check_forms`]
//! with that added. Where a name is looked for:
//!
//! - The document's own claim comes first, and a name it claims is not
//!   asked for. A document that claims every name it uses reads nothing.
//! - Every other name is asked for, all of them together, whether or not
//!   the analyzer was told a claim of it by an earlier document: what a
//!   document means does not turn on which documents a session read before.
//! - One claim, or several a use can tell apart by type: used. Several it
//!   cannot: the use is refused with the claims to choose from
//!   ([`Error::Contested`](crate::Error::Contested)).
//! - A concept no claim is written for is found by the rules that define it:
//!   they derive into the relation its name makes, `concept.todo/card` of
//!   `:todo/card*`. Two definitions, whoever wrote them, are of one relation.
//!   A claim of the name under another relation beside it leaves the name
//!   open; one written for that relation says what it holds.
//!
//! What is found is which relation a name means, and of a concept nothing
//! more. The shape its definitions give is not taken, so a rule that reads it
//! is one rule, whichever definitions have arrived.
//!
//! What applying the document reads first, whatever the names come to, is
//! read beside the names: the index of the rules, and what the entities
//! it writes hold. What the name alone says to read next, every fact of a
//! relation or where a rule is stored, can wait one round trip more the
//! first time a replica uses the name (`tests/evaluation_trips.rs`).
//!
//! Only text checked anew looks a name up. What is compiled holds the
//! relation in full, so no stored rule, standing query or document already
//! applied changes with what the database comes to call a claim.
//!
//! What a peer wrote and cannot be used is set aside and said, and
//! everything else resolves as if it were not there
//! ([`Checked::set_aside`](crate::Checked::set_aside)).

use std::collections::{BTreeMap, BTreeSet};
use std::pin::pin;

use dialog_corpus::tree::{CLAIM_VALUE, META_NAME};
use dialog_corpus::{Entity, Value};
use dialog_query::Term;
use dialog_query::attribute::query::DynamicAttributeQuery;
use dialog_query::attribute::query::all::AttributeQueryAll;
use dialog_query::error::EvaluationError;
use dialog_query::rule::statement::{derives_attr, on_attr, on_entity, source_attr};
use futures_util::future::{Either, join, join_all, join3, select, try_join, try_join_all};

use crate::analyze::Analyzer;
use crate::check::{Checked, check, check_forms};
use crate::claimed::{self, SetAside, Taken};
use crate::compile::Step;
use crate::declare::Declaration;
use crate::diagnostic::Diagnostic;
use crate::live::Reader;
use crate::parse::parse_document;
use crate::phase::claim::{Cardinality, Claim, INFERRED, Type, attribute_shape, bare};
use crate::store::Read;
use crate::syntax::Syntax;
use crate::written::Segment;

/// [`check`] of `text` against `store`: a name it uses and does not claim
/// is what `store` holds under it. See the [module docs](self).
pub async fn check_on<S: Read<E>, E: Reader>(
    analyzer: &Analyzer,
    store: &S,
    text: &str,
    env: &E,
) -> Result<Checked, EvaluationError> {
    against(analyzer, store, text, env, check).await
}

/// [`check_forms`] of `text` against `store`, as [`check_on`] is of
/// [`check`].
pub async fn check_forms_on<S: Read<E>, E: Reader>(
    analyzer: &Analyzer,
    store: &S,
    text: &str,
    env: &E,
) -> Result<Checked, EvaluationError> {
    against(analyzer, store, text, env, check_forms).await
}

async fn against<S: Read<E>, E: Reader>(
    analyzer: &Analyzer,
    store: &S,
    text: &str,
    env: &E,
    check: fn(&Analyzer, &str) -> Checked,
) -> Result<Checked, EvaluationError> {
    let trees = parse_document(text).trees;
    let wanted = wanted(&trees, analyzer);
    let (held, ()) = join(
        held(wanted.keys().cloned().collect(), store, env),
        ahead(&trees, &wanted, store, env),
    )
    .await;
    let held = held?;
    // What the database holds is given to a copy: the analyzer is told of
    // nothing by a check, and none of it is the document's to land.
    let mut supplied = (!held.claims.is_empty()).then(|| analyzer.clone());
    let mut taken = Vec::new();
    let mut definitions = held.definitions;
    for (name, claims) in held.claims {
        let Some(analyzer) = &mut supplied else { break };
        if let Some(rules) = definitions.remove(&name) {
            analyzer.relations_mut().defined_by(&name, rules);
        }
        for concept in claims.iter().filter(|claim| claim.concept) {
            analyzer.relations_mut().derives(concept);
        }
        for claim in analyzer.relations_mut().supply(&name, claims) {
            if let Ok(stored) = claimed::StoredClaim::of(&claim) {
                taken.push(Taken {
                    name: claim.name.clone(),
                    this: stored.this,
                    claim: claim.line(),
                });
            }
        }
    }
    let mut checked = check(supplied.as_ref().unwrap_or(analyzer), text);
    for aside in held.set_aside.iter().take(WARNED) {
        let path = wanted
            .get(&aside.name)
            .map(|at| vec![Segment::Item(*at)])
            .unwrap_or_default();
        let mut warning = Diagnostic::warned(None, path, aside.to_string());
        warning.span = warning.place(&checked.written);
        checked.diagnostics.push(warning);
    }
    if let Some(more @ 1..) = held.set_aside.len().checked_sub(WARNED) {
        let message = format!(
            "{more} more names in the database that name no claim this document could use are set \
             aside"
        );
        checked
            .diagnostics
            .push(Diagnostic::warned(None, Vec::new(), message));
    }
    checked.taken = taken;
    checked.set_aside = held.set_aside;
    Ok(checked)
}

/// What a store holds under some names.
#[derive(Default)]
struct Held {
    claims: BTreeMap<String, Vec<Claim>>,
    /// The retraction of each rule a concept of the name is defined by.
    definitions: BTreeMap<String, Vec<String>>,
    set_aside: Vec<SetAside>,
}

/// What the primary of `store` holds under each of `names`, all of them read
/// together. Another layer's claims, a session's among them, are not looked
/// at: what a document means does not turn on which session reads it.
async fn held<S: Read<E>, E: Reader>(
    names: Vec<String>,
    store: &S,
    env: &E,
) -> Result<Held, EvaluationError> {
    let Some(primary) = primary() else {
        return Ok(Held::default());
    };
    let primary = &primary;
    let named = names.iter().filter_map(|name| {
        let query = values_of(name)?.with_layer(Term::from(primary.clone()));
        Some(async move {
            let rows = store.read(query, &[], env).await?.rows;
            let values: Vec<Value> = rows.into_iter().map(|row| row.is).collect();
            Ok::<_, EvaluationError>((name, values))
        })
    });
    // A concept no claim is written for keeps its rows under a relation of
    // its own name, so its rules say it is there: nothing else is stored of
    // it, and nothing is left of it once they are retracted.
    let concepts = names.iter().filter_map(|name| {
        let on = on_entity(&concept_of(name).parse().ok()?)?;
        let index = AttributeQueryAll::new(
            Term::from(dialog_query::Relation::from(derives_attr())),
            Term::var("of"),
            Term::Constant(Value::Entity(on)),
            Term::var("cause"),
        )
        .with_layer(Term::from(primary.clone()));
        Some(async move {
            let rows = store.read(index, &[], env).await?.rows;
            let rules: BTreeSet<Entity> = rows.into_iter().map(|row| row.of).collect();
            let bodies = rules.into_iter().map(|rule| async move {
                let body = AttributeQueryAll::new(
                    Term::from(dialog_query::Relation::from(source_attr())),
                    Term::from(rule.clone()),
                    Term::var("is"),
                    Term::var("cause"),
                )
                .with_layer(Term::from(primary.clone()));
                let rows = store.read(body, &[], env).await?.rows;
                let many = rows.iter().filter_map(|row| match &row.is {
                    Value::Bytes(body) => concept_in(name, &rule, body),
                    _ => None,
                });
                let many: BTreeSet<bool> = many.collect();
                Ok::<_, EvaluationError>((rule, many))
            });
            Ok::<_, EvaluationError>((name, try_join_all(bodies).await?))
        })
    });
    let (named, concepts) = try_join(try_join_all(named), try_join_all(concepts)).await?;
    let mut held = Held::default();
    for (name, rules) in concepts {
        // Several definitions of one concept are one relation.
        let mut found: BTreeSet<bool> = BTreeSet::new();
        for (rule, many) in rules {
            if !many.is_empty() {
                let rules = held.definitions.entry(name.clone()).or_default();
                rules.push(format!("(retract {rule})"));
            }
            found.extend(many);
        }
        for many in found {
            // Which relation the name means, and not what its definitions
            // give: a rule that reads it is the same rule whichever of them
            // are here.
            let concept = match many {
                true => Claim::inferred(&format!("{name}*"), Type::Any, Cardinality::Many),
                false => Claim::inferred(name, Type::Any, Cardinality::One),
            };
            held.claims.entry(name.clone()).or_default().push(concept);
        }
    }
    for (name, values) in named {
        // In the order of the claims' entities, whichever came first.
        let values: BTreeMap<Entity, Value> = values
            .into_iter()
            .filter_map(|value| Some((claimed::entity(&value).ok()?, value)))
            .collect();
        for (this, value) in &values {
            let read = claimed::read(name, this, value);
            match read {
                // The relation of a concept is what its rules say it is, and
                // a claim of it that a peer wrote says nothing: a rule that
                // reads the concept is one rule whether the claim is here.
                Ok(claim) if claim.the == concept_of(name) => {
                    let claims = held.claims.entry(name.clone()).or_default();
                    if claims.iter().all(|claim| !claim.concept) {
                        claims.push(claim.shaped(Type::Any));
                    }
                }
                Ok(claim) => held.claims.entry(name.clone()).or_default().push(claim),
                Err(why) => held.set_aside.push(SetAside {
                    name: name.clone(),
                    this: this.clone(),
                    why,
                }),
            }
        }
    }
    Ok(held)
}

/// The relation a concept called `name` keeps its rows under where no claim
/// is written for it.
fn concept_of(name: &str) -> String {
    format!("{INFERRED}.{name}")
}

/// Whether the rule `body`, stored as `of`, derives into the concept
/// `name`, and if so whether a subject may have several values of it.
/// `None` too of what is no rule: it answers nothing, so it defines none.
fn concept_in(name: &str, of: &Entity, body: &[u8]) -> Option<bool> {
    let rule = dialog_query::DeductiveRule::decode(body).ok()?;
    if !rule.stored_as(of) {
        return None;
    }
    let the = concept_of(name);
    rule.conclusion()
        .with()
        .iter()
        .find(|(_, attribute)| attribute.the().to_string() == the)
        .map(|(_, attribute)| attribute.cardinality() == dialog_query::Cardinality::Many)
}

/// How many of the names set aside are warned of one by one: a peer may
/// have written any number. [`Checked::set_aside`](crate::Checked::set_aside)
/// has them all.
const WARNED: usize = 8;

/// How many entities a document writes are read ahead. A document of more
/// waits for the rest as it is applied, one round trip together.
const AHEAD: usize = 64;

/// Read what applying `trees` reads whatever `wanted` comes to, so that it
/// is there once the names are: one entry of each index a write looks its
/// rules up in, and one fact of each entity the document writes or asks
/// about. Nothing is read of a document that wants no name.
///
/// What it answers is not used, a failure neither: whatever needs the same
/// blocks reads them again, and says what is wrong with them.
async fn ahead<S: Read<E>, E: Reader>(
    trees: &[Syntax],
    wanted: &BTreeMap<String, usize>,
    store: &S,
    env: &E,
) {
    // The relation a name comes to is not known yet, so the entry asked for
    // is the name's own: it is by the entries that are there.
    let Some(on) = wanted
        .keys()
        .find_map(|name| on_entity(&name.parse().ok()?))
    else {
        return;
    };
    // What the document claims itself is asked for when it is applied
    // ([`standing`]).
    let claims = trees.iter().filter_map(|tree| {
        let form = match tree {
            Syntax::Said(form, _) => form,
            form => form,
        };
        (form.applies() == Some("claim")).then_some(())?;
        let stored = claimed::StoredClaim::of(&Claim::read(form).ok()?).ok()?;
        values_of(&stored.name)
    });
    let claims = join_all(claims.map(|query| async move {
        let _ = store.read(query, &[], env).await;
    }));
    join(warm([on], subjects(trees), store, env), claims).await;
}

/// The layer claims are stored in and looked up in.
fn primary() -> Option<Entity> {
    dialog_repository::MEMORY.parse().ok()
}

/// Every claim stored under the short name `name`.
fn values_of(name: &str) -> Option<AttributeQueryAll> {
    Some(AttributeQueryAll::new(
        Term::from(CLAIM_VALUE.parse::<dialog_query::Relation>().ok()?),
        Term::from(claimed::called(name)?),
        Term::var("is"),
        Term::var("cause"),
    ))
}

/// Read the entries of the rules' indexes for each of `on`, and one fact of
/// each of `written`, all together: what a commit and an answer read first.
/// What it answers is dropped, as is a failure.
async fn warm<S: Read<E>, E: Reader>(
    on: impl IntoIterator<Item = Entity>,
    written: BTreeSet<Entity>,
    store: &S,
    env: &E,
) {
    let rules = on.into_iter().flat_map(|on| {
        [on_attr(), derives_attr()].map(|index| {
            AttributeQueryAll::new(
                Term::from(dialog_query::Relation::from(index)),
                Term::var("of"),
                Term::Constant(Value::Entity(on.clone())),
                Term::var("cause"),
            )
        })
    });
    let entities = written.into_iter().take(AHEAD).filter_map(|of| {
        Some(AttributeQueryAll::new(
            Term::from(META_NAME.parse::<dialog_query::Relation>().ok()?),
            Term::from(of),
            Term::var("is"),
            Term::var("cause"),
        ))
    });
    let reads = rules.into_iter().chain(entities);
    join_all(reads.map(|query| async move {
        let _ = store.read(query, &[], env).await;
    }))
    .await;
}

/// What `@description` and the comment above a form say of it.
const META_DESCRIPTION: &str = "dialog.meta/description";

/// What a document says of claims that the database holds already, so it is
/// not written again.
#[derive(Debug, Default)]
pub(crate) struct Standing {
    /// The claims, each by its entity and its short name.
    pub(crate) claims: BTreeSet<(Entity, String)>,
    /// What is said of a claim beside it: another name, `@name`, and a
    /// description.
    pub(crate) said: Vec<crate::Meta>,
}

/// The claims `checked` makes, and what it says of them, that the primary of
/// `store` holds, where a document writes them: a claim is named by what it
/// says, so one that is there need not be written again, and a document
/// that claims what is claimed already and only reads changes nothing.
///
/// They are asked for together, and beside them what applying the document
/// and answering its selects read first, so that asking makes no round trip
/// of its own (`tests/evaluation_trips.rs`). One the document also retracts is not
/// asked for, nor is one held where the read fails: both are written.
pub(crate) async fn standing<S: Read<E>, E: Reader>(
    checked: &Checked,
    store: &S,
    env: &E,
) -> Standing {
    let retracted: BTreeSet<&Entity> = checked
        .steps()
        .iter()
        .filter_map(|step| match step {
            Step::Unrule(of) => Some(of),
            _ => None,
        })
        .collect();
    let claims: Vec<_> = checked
        .declarations()
        .iter()
        .filter_map(|declaration| match declaration {
            Declaration::Claim(claim) if !retracted.contains(&claim.stored.this) => Some(claim),
            _ => None,
        })
        .collect();
    // A document that says all it means, and claims nothing, asks nothing
    // here. One whose names were looked up asks what is read by the relations
    // they came to, which nothing could ask before: together, so that the
    // lookup is paid for.
    if claims.is_empty() && checked.taken.is_empty() {
        return Standing::default();
    }
    let Some(primary) = primary() else {
        return Standing::default();
    };
    let primary = &primary;
    let held = join_all(claims.iter().map(|claim| async move {
        let stored = &claim.stored;
        // What a session layer holds goes with the session.
        let values = values_of(&stored.name)?.with_layer(Term::from(primary.clone()));
        let values = store.read(values, &[], env).await.ok()?.rows;
        let holds = values.iter().any(|fact| fact.is == stored.value);
        holds.then(|| (stored.this.clone(), stored.name.clone()))
    }));
    let said: Vec<&crate::Meta> = checked
        .steps()
        .iter()
        .filter_map(|step| match step {
            Step::Relate(said) => {
                let of = match said.the.as_str() == CLAIM_VALUE {
                    true => claimed::entity(&said.is).ok()?,
                    false => said.of.clone(),
                };
                (claimed::is_claim(&of) && !retracted.contains(&of)).then_some(said)
            }
            _ => None,
        })
        .collect();
    let all = &said;
    let said = join_all(said.iter().map(|&said| async move {
        // A claim is read by each of its names, and has one description: the
        // one that is read, and not each that is stored. One that lost to a
        // later one is written again.
        let one = said.the.as_str() == META_DESCRIPTION;
        let query = DynamicAttributeQuery::new(
            Term::from(dialog_query::Relation::from(said.the.clone())),
            Term::from(said.of.clone()),
            Term::var("is"),
            Term::var("cause"),
            Some(match one {
                true => dialog_query::Cardinality::One,
                false => dialog_query::Cardinality::Many,
            }),
        )
        .with_layer(Term::from(primary.clone()));
        let held = store.read(query, &[], env).await.ok()?.rows;
        held.iter()
            .any(|fact| match one {
                // Where the document says two of one claim, either stands:
                // to write the other would change them at each evaluation.
                true => all.iter().any(|other| {
                    (&other.the, &other.of, &other.is) == (&said.the, &said.of, &fact.is)
                }),
                false => fact.is == said.is,
            })
            .then(|| said.clone())
    }));
    let written = checked
        .steps()
        .iter()
        .filter_map(|step| match step {
            Step::Assert(facts) | Step::Retract(facts) => Some(facts.this.clone()),
            // A rule is looked for where it is stored.
            Step::Deduce(rule) => Some(rule.this()),
            Step::Induce(rule) => Some(rule.this()),
            _ => None,
        })
        .collect();
    let asked = checked.steps().iter().filter_map(|step| match step {
        Step::Query(query) => Some(query.scans()),
        _ => None,
    });
    let asked: Vec<AttributeQueryAll> = asked.flatten().take(AHEAD).collect();
    // The rules of each relation the document claims or, where it claims
    // nothing, reads.
    let mut on: BTreeSet<Entity> = claims
        .iter()
        .take(AHEAD)
        .filter_map(|claim| on_entity(&claim.claim.the.parse().ok()?))
        .collect();
    if claims.is_empty() {
        on.extend(asked.iter().filter_map(|query| match query.the() {
            Term::Constant(Value::Symbol(the)) => on_entity(the),
            _ => None,
        }));
    }
    let asked = join_all(asked.into_iter().map(|query| store.begin(query, env)));
    let ahead = join(warm(on, written, store, env), asked);
    // What a commit reads first whatever it writes, asked beside the rest: a
    // document that says nothing new does not wait for it.
    let writes = checked.steps().iter().any(writes);
    let commit = match writes || !claims.is_empty() {
        true => store.begin_commit(env),
        false => Box::pin(async {}),
    };
    let answered = pin!(join3(held, said, ahead));
    let (claims, said) = match select(answered, commit).await {
        Either::Left(((claims, said, _), commit)) => {
            let stands =
                claims.iter().all(Option::is_some) && said.iter().all(Option::is_some) && !writes;
            if !stands {
                commit.await;
            }
            (claims, said)
        }
        Either::Right(((), answered)) => {
            let (claims, said, _) = answered.await;
            (claims, said)
        }
    };
    Standing {
        claims: claims.into_iter().flatten().collect(),
        said: said.into_iter().flatten().collect(),
    }
}

/// Whether `step` writes, whatever is said of a claim aside, which is
/// written only where it does not stand.
fn writes(step: &Step) -> bool {
    !matches!(
        step,
        Step::Query(_) | Step::Subscribed(_) | Step::Shaped(_) | Step::Relate(_)
    )
}

/// The entities `trees` write or ask for facts of by their own name, each
/// once.
fn subjects(trees: &[Syntax]) -> BTreeSet<Entity> {
    let mut found = BTreeSet::new();
    let mut open: Vec<&Syntax> = trees
        .iter()
        .filter(|tree| matches!(tree.applies(), Some("assert" | "retract" | "select")))
        .collect();
    while let Some(part) = open.pop() {
        if let Syntax::Application(operator, operand) = part {
            // `(x:1 :todo/title "milk")`: the subject is what is applied.
            let subjects = [Some(&**operator), operand.items.first()];
            for subject in subjects.into_iter().flatten() {
                if let Syntax::Constant(Value::Entity(of)) = subject
                    && subject.as_label().is_none()
                {
                    found.insert(of.clone());
                }
            }
            open.extend(&operand.items);
        }
    }
    found
}

/// The short names `trees` use as relations and do not claim, each with the
/// first form that uses it: with no star and no `!`, as a claim's name is
/// stored. A form of a word a document defined uses what the word's rules
/// write too.
fn wanted(trees: &[Syntax], analyzer: &Analyzer) -> BTreeMap<String, usize> {
    let mut found: BTreeMap<String, usize> = BTreeMap::new();
    let mut claimed: BTreeSet<String> = BTreeSet::new();
    let rules = analyzer.syntax_rules();
    let mut words: BTreeSet<&str> = BTreeSet::new();
    for (at, tree) in trees.iter().enumerate() {
        let form = match tree {
            Syntax::Said(form, _) => form,
            form => form,
        };
        if form.applies() == Some("claim") {
            let head = form.operand().and_then(|operand| operand.items.first());
            if let Some(Syntax::Application(name, _)) = head
                && let Some(name) = name.as_label()
            {
                claimed.insert(bare(name).to_string());
            }
        }
        let mut open = vec![tree];
        while let Some(part) = open.pop() {
            let mut used = |name: &str| {
                let name = bare(name);
                if !name.is_empty() && !attribute_shape(name) {
                    found.entry(name.to_string()).or_insert(at);
                }
            };
            match part {
                Syntax::Application(operator, operand) => {
                    let items = operand.items.as_slice();
                    if let Some(name) = operator.as_label() {
                        used(name);
                    } else if let Syntax::Reference(word) = &**operator {
                        // A word given a relation by its name, `(retract
                        // (effect :todo/toggle! …))`.
                        let names = items.iter().filter_map(Syntax::as_label);
                        names.filter(|name| name.contains('/')).for_each(&mut used);
                        if let Some(clauses) = rules.definition(word)
                            && words.insert(word)
                        {
                            open.extend(clauses.iter().flat_map(|rule| rule.templates()));
                        }
                    }
                    // `(?t :todo/title ?x :todo/done ?d :in :session)`: a
                    // relation stands before each value.
                    if !matches!(&**operator, Syntax::Reference(_)) {
                        for name in items.iter().step_by(2).filter_map(Syntax::as_label) {
                            if name != "in" && operator.as_label().is_none() {
                                used(name);
                            }
                        }
                    }
                    open.push(operator);
                    open.extend(items);
                    open.extend(operand.terms.values());
                }
                Syntax::Map(entries) => {
                    for (key, value) in entries {
                        // What a send's entity is derived from names its
                        // relation as a value.
                        if crate::phase::member(key) == Some("relation")
                            && let Some(name) = value.as_label()
                        {
                            used(name);
                        }
                        open.push(key);
                        open.push(value);
                    }
                }
                Syntax::Tuple(items) => open.extend(items),
                Syntax::Said(form, said) => {
                    for said in said.iter().filter(|said| said.key.contains('/')) {
                        used(&said.key);
                    }
                    open.push(form);
                    open.extend(said.iter().flat_map(|said| &said.values));
                }
                _ => {}
            }
        }
    }
    found.retain(|name, _| !claimed.contains(name));
    found
}
