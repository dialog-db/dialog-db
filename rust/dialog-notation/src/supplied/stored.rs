//! `syntax-stored`: the definitions a branch stores, each as the form an
//! author would write. A document asks it as `(?def :syntax ?form)` in a
//! `select`.
//!
//! ```clj
//! (select (?def :syntax ?form)
//!   (?def :dialog.rule/trigger ?on))
//! ```
//!
//! | stored | its form |
//! |---|---|
//! | an effect | `(effect HEAD premise… (assert FACT) (retract FACT))` |
//! | a rule | `(assert HEAD premise…)` |
//! | a macro | the same, over `:syntax-form` |
//! | a claim | `(claim :todo/title :the app.todo/title :as text)`, one for each short name it has |
//!
//! A stored rule names each relation in full and no variable, so its
//! relations are called by the claims the branch stores and its variables
//! come back as `?0`, `?1`. A form is given only where it says the same
//! definition: it is expanded, resolved and compiled by those claims, as it
//! would be if it were applied, and what comes out has to be stored under the
//! same entity. Where the author's spelling does not come to that, or the
//! branch claims none of a relation it names, the form given is the primitive
//! one, `(induce {…})` or `(deduce {…})`, which names every relation in full.
//!
//! A body that does not read, or reads as another definition than the entity
//! it is stored under, was not written by this release or was made up. Its
//! row says so, `(refusal "why")`, so that it can be found and retracted, and
//! the rows of the others stand.
//!
//! What is said of a definition beside its body, its `@name` and its
//! description, is facts of its entity, and no part of the form.

use std::collections::{BTreeMap, BTreeSet};

use dialog_corpus::selector::Constrained;
use dialog_corpus::tree::CLAIM_VALUE;
use dialog_corpus::{Entity, Fact as Stored, Relation, Selector, Value};
use dialog_query::definition::syntax::SyntaxRule;
use dialog_query::error::EvaluationError;
use dialog_query::rule::statement::source_attr;
use dialog_query::supplied::{Facts, Output, Selected, SyntaxStored};
use dialog_query::{DeductiveRule, InductiveRule};

use crate::claimed;
use crate::compile::Step;
use crate::phase::claim::{Claim, Field, Relations, Type, bare};
use crate::phase::primitive::{Definition, Fact, Premise, Selector as Pick, The};
use crate::phase::{self, Core, Kind, apply, keyword, member, option, written_type};
use crate::syntax::{Parameters, Syntax};
use crate::syntax_rules;
use crate::{Error, primitive};

/// `syntax-stored`: the definitions stored, read through the query.
#[derive(Debug)]
pub struct Definitions;

impl SyntaxStored for Definitions {
    fn stored<'s>(&'s self, of: Option<&'s Entity>, facts: &'s dyn Facts) -> Selected<'s> {
        Box::pin(async move {
            let source = Selector::new().the(source_attr());
            let bodies = match of {
                Some(of) if claimed::is_claim(of) => Vec::new(),
                Some(of) => facts.select(source.of(of.clone())).await?,
                None => facts.select(source).await?,
            };
            // An entity that is no definition is asked nothing more of.
            if bodies.is_empty() && of.is_some_and(|of| !claimed::is_claim(of)) {
                return Ok(Vec::new());
            }
            let claims = Claims::of(facts.select(claims()?).await?);
            let mut rows = Vec::new();
            let mut read = BTreeSet::new();
            for body in bodies {
                // One definition kept in two layers is one.
                if read.insert((body.of.clone(), body.is.reference())) {
                    let form = claims.definition(&body);
                    rows.push(row(&body.of, form));
                }
            }
            for (this, form) in claims.forms() {
                if of.is_none_or(|of| *of == this) {
                    rows.push(row(&this, Ok(form)));
                }
            }
            Ok(rows)
        })
    }
}

/// The facts that are claims.
fn claims() -> Result<Selector<Constrained>, EvaluationError> {
    let the: Relation = CLAIM_VALUE
        .parse()
        .map_err(|error| EvaluationError::Store(format!("{CLAIM_VALUE}: {error}")))?;
    Ok(Selector::new().the(the))
}

/// The row of the definition `of`: its form, or why it has none.
fn row(of: &Entity, form: Result<Syntax, Error>) -> Output {
    let refusal = |error: Error| {
        let why = Syntax::Constant(Value::String(error.to_string()));
        apply("refusal", vec![why])
    };
    let is = form
        .and_then(|form| form.value())
        .or_else(|error| refusal(error).value())
        .unwrap_or_else(|_| Value::String("it has no form".into()));
    vec![("of", Value::Entity(of.clone())), ("is", is)]
}

/// The claims a branch stores.
struct Claims {
    /// What each name means by them.
    relations: Relations,
    /// The names of each relation, `todo/title` of `app.todo/title`.
    names: BTreeMap<String, BTreeSet<String>>,
    /// Each claim, by its entity.
    stored: Vec<(Entity, Claim)>,
}

impl Claims {
    /// Those `facts` are. One that reads as no claim is left out: a check
    /// that meets its name warns of it.
    fn of(facts: Vec<Stored>) -> Claims {
        let mut stored: BTreeMap<(String, Entity), Claim> = BTreeMap::new();
        for fact in facts {
            let name = Syntax::Constant(Value::Entity(fact.of.clone()));
            if let (Some(name), Ok(this)) = (name.as_label(), claimed::entity(&fact.is))
                && let Ok(claim) = claimed::read(name, &this, &fact.is)
            {
                stored.insert((name.to_string(), this), claim);
            }
        }
        let mut relations = Relations::new();
        let mut names: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        let mut by_name: BTreeMap<&str, Vec<Claim>> = BTreeMap::new();
        for ((name, _), claim) in &stored {
            by_name.entry(name).or_default().push(claim.clone());
        }
        for (name, claims) in by_name {
            for claim in &claims {
                let called = names.entry(claim.the.clone()).or_default();
                called.insert(name.to_string());
            }
            relations.supply(name, claims);
        }
        Claims {
            relations,
            names,
            stored: stored
                .into_iter()
                .map(|((_, this), claim)| (this, claim))
                .collect(),
        }
    }

    /// Each claim as a document writes it, by each short name it has, or by
    /// its relation where it has none.
    fn forms(&self) -> Vec<(Entity, Syntax)> {
        let short = |claim: &Claim| bare(&claim.name) != claim.the;
        let named: BTreeSet<&Entity> = (self.stored.iter())
            .filter(|(_, claim)| short(claim))
            .map(|(this, _)| this)
            .collect();
        self.stored
            .iter()
            .filter(|(this, claim)| short(claim) || !named.contains(this))
            .filter_map(|(this, claim)| Some((this.clone(), line(claim)?)))
            .collect()
    }

    /// The form of the definition whose body `stored` is.
    fn definition(&self, stored: &Stored) -> Result<Syntax, Error> {
        match &stored.is {
            Value::Bytes(body) => self.rule(&stored.of, body),
            value => self.about_syntax(&stored.of, value),
        }
    }

    /// The form of a rule or an effect.
    fn rule(&self, of: &Entity, body: &[u8]) -> Result<Syntax, Error> {
        let shown = match InductiveRule::read(body) {
            Ok(rule) if rule.stored_as(of) => {
                let induce = rule.descriptor().induce;
                let mut shown = phase::engine::shown(
                    Kind::Induce,
                    &induce.when,
                    &induce.unless,
                    &induce.assert,
                    &induce.retract,
                )?;
                if let Some(on) = &rule.label().trigger {
                    let on = keyword(&on.to_string());
                    shown.keys.push(("on".into(), on));
                }
                shown
            }
            Ok(_) => return Err(misplaced(of)),
            Err(unread) => match DeductiveRule::read(body) {
                Ok(rule) if rule.stored_as(of) => {
                    let rule = rule
                        .definition()
                        .ok_or_else(|| Error::Refused(format!("{of} is a rule with no form")))?
                        .deduce;
                    phase::engine::shown(
                        Kind::Deduce,
                        &rule.when,
                        &rule.unless,
                        &rule.assert,
                        &[],
                    )?
                }
                Ok(_) => return Err(misplaced(of)),
                Err(_) => {
                    return Err(Error::Refused(format!(
                        "the body stored under {of} does not read: {unread}"
                    )));
                }
            },
        };
        let written = [Types::Claimed, Types::Written]
            .into_iter()
            .filter_map(|types| self.authored(&shown, types))
            .find(|form| self.says(form, of));
        Ok(written.unwrap_or_else(|| shown.form()))
    }

    /// The form of a macro.
    fn about_syntax(&self, of: &Entity, value: &Value) -> Result<Syntax, Error> {
        let rule = SyntaxRule::read(of, value)
            .map_err(|error| Error::Refused(format!("what is stored under {of}: {error}")))?;
        let told = syntax_rules::told([&rule])?
            .pop()
            .ok_or_else(|| misplaced(of))?;
        let claims: Vec<Syntax> = (self.stored.iter())
            .filter_map(|(_, claim)| line(claim))
            .collect();
        let written = self.concluding(&told).filter(|form| {
            expanded(form)
                .and_then(|core| syntax_rules::stored(&core.form(), &claims).ok())
                .is_some_and(|stored| stored.entity() == of)
        });
        Ok(written.unwrap_or(told))
    }

    /// Whether `form`, applied where the branch holds these claims, is the
    /// one definition `of`.
    fn says(&self, form: &Syntax, of: &Entity) -> bool {
        let compiled = expanded(form)
            .and_then(|core| phase::resolve::resolve_written(&core, &self.relations).ok())
            .and_then(|resolved| phase::compile(&resolved.primitive).ok());
        match compiled.as_ref().map(|compiled| compiled.steps.as_slice()) {
            Some([Step::Deduce(rule)]) => rule.this() == *of,
            Some([Step::Induce(rule)]) => rule.this() == *of,
            _ => false,
        }
    }

    /// `(deduce {:when #{…} :assert #{HEAD}})` as `(assert HEAD …)`.
    fn concluding(&self, told: &Syntax) -> Option<Syntax> {
        let core = Core::read(told).ok()??;
        let [head] = core.assert.as_slice() else {
            return None;
        };
        let premises = core.when.iter().map(|premise| premise.form.clone());
        let unless =
            (core.unless.iter()).map(|premise| apply("unless", vec![premise.form.clone()]));
        let mut items = vec![head.form.clone()];
        items.extend(premises.chain(unless));
        Some(apply("assert", items))
    }

    /// `shown` as its author would write it, or `None` where a part of it has
    /// no such spelling.
    fn authored(&self, shown: &Definition, types: Types) -> Option<Syntax> {
        let mut premises = Vec::new();
        for premise in &shown.when {
            premises.push(self.premise(premise, types)?);
        }
        for premise in &shown.unless {
            premises.push(apply("unless", vec![self.premise(premise, types)?]));
        }
        let facts = |facts: &[Fact], role| -> Option<Vec<Syntax>> {
            (facts.iter())
                .map(|fact| self.fact(fact, role, types))
                .collect()
        };
        match shown.kind {
            Kind::Deduce => {
                let mut items = vec![several(facts(&shown.assert, Role::Conclude)?)?];
                items.extend(premises);
                Some(apply("assert", items))
            }
            Kind::Induce => {
                let on = shown.key("on")?.as_label()?;
                // The head is the premise the effect is triggered by.
                let head = (shown.when.iter()).position(|premise| {
                    matches!(premise, Premise::Fact(fact)
                        if matches!(&fact.the, The::Attribute(the) if the == on))
                })?;
                premises[..=head].rotate_right(1);
                for (word, written) in [("assert", &shown.assert), ("retract", &shown.retract)] {
                    let written = facts(written, Role::Write)?;
                    premises.extend(written.into_iter().map(|fact| apply(word, vec![fact])));
                }
                Some(apply("effect", premises))
            }
            Kind::Assert | Kind::Retract => None,
        }
    }

    fn premise(&self, premise: &Premise, types: Types) -> Option<Syntax> {
        match premise {
            Premise::Fact(fact) => self.fact(fact, Role::Read, types),
            premise => Some(premise.form()),
        }
    }

    /// `(?todo :todo/status ?s :in :session)`: the fact by the short name of
    /// its relation, its layer said where leaving it out says another.
    fn fact(&self, fact: &Fact, role: Role, types: Types) -> Option<Syntax> {
        let The::Attribute(the) = &fact.the else {
            return None;
        };
        if fact.deduced.is_some() {
            return None;
        }
        let star = match fact.selector {
            Pick::One => "",
            Pick::Many => "*",
            Pick::Max | Pick::Min => return None,
        };
        // A name that means more than one relation says none.
        let called = |name: &&String| self.relations.contested(name).is_none();
        let names = self.names.get(the)?;
        let name = (names.iter().filter(|name| *name != the))
            .chain(names.get(the))
            .find(called)?;
        let layer = fact.layer.as_label();
        let sent = layer == Some(primitive::CHANNEL);
        let bang = if sent { "!" } else { "" };
        let is = match types {
            Types::Written => fact.is.clone(),
            Types::Claimed => {
                let claim = self.relations.claims(&format!("{name}{star}")).first()?;
                untyped(&fact.is, &claim.value)
            }
        };
        let mut items = vec![keyword(&format!("{name}{star}{bang}")), is];
        let unsaid = match role {
            Role::Conclude => fact.layer == Syntax::Blank,
            Role::Read | Role::Write => layer == Some(primitive::MEMORY),
        };
        if !unsaid && !sent {
            items.extend([keyword("in"), fact.layer.clone()]);
        }
        Some(Syntax::Application(
            Box::new(fact.of.clone()),
            Parameters {
                items,
                terms: BTreeMap::new(),
            },
        ))
    }
}

/// What a fact is in the definition that holds it.
#[derive(Clone, Copy)]
enum Role {
    /// A premise.
    Read,
    /// What a rule concludes.
    Conclude,
    /// What an effect asserts or retracts.
    Write,
}

/// Which types a form writes on its variables and numbers.
#[derive(Clone, Copy)]
enum Types {
    /// Those its claims do not say.
    Claimed,
    /// Each one stored.
    Written,
}

fn misplaced(of: &Entity) -> Error {
    Error::Refused(format!("what is stored under {of} is another definition"))
}

/// `claim` as a document writes it.
fn line(claim: &Claim) -> Option<Syntax> {
    crate::parse(&claim.line()).ok()?.pop()
}

/// `is` with each type its claim, of the type `kind`, says already left out:
/// `(text ?n)` of a `text` is `?n`.
fn untyped(is: &Syntax, kind: &Type) -> Syntax {
    if let Some(inner) = option(is) {
        return apply("option", vec![untyped(inner, kind)]);
    }
    if let Some((word, inner)) = written_type(is)
        && (kind.word() == Some(word) || (*kind == Type::Any && word == "any"))
    {
        return inner.clone();
    }
    match (is, kind) {
        (Syntax::Map(entries), Type::Record(fields)) if !crate::select::is_set(is) => Syntax::Map(
            entries
                .iter()
                .map(|(key, value)| {
                    let field = member(key)
                        .and_then(|name| fields.iter().find(|(field, _)| field == name));
                    let value = match field {
                        Some((_, Field { kind, .. })) => untyped(value, kind),
                        None => value.clone(),
                    };
                    (key.clone(), value)
                })
                .collect(),
        ),
        _ => is.clone(),
    }
}

/// One fact of each relation of `facts`, `(?t :todo/title ?x :todo/done ?d)`,
/// where all are of one subject and say no layer.
fn several(facts: Vec<Syntax>) -> Option<Syntax> {
    let mut facts = facts.into_iter();
    let first = facts.next()?;
    facts.try_fold(first, |mut all, next| {
        let (Syntax::Application(of, held), Syntax::Application(other, more)) = (&mut all, next)
        else {
            return None;
        };
        if **of != *other || held.items.len() % 2 != 0 || more.items.len() != 2 {
            return None;
        }
        held.items.extend(more.items);
        Some(all)
    })
}

/// The one core form `form` comes to by Dialog's own words.
fn expanded(form: &Syntax) -> Option<Core> {
    phase::expand(form).ok()?
}
