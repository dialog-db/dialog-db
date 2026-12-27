//! `syntax-stored`: the definitions a branch stores, each as the form an
//! author would write. A document asks it as `(?def :syntax ?form)` in a
//! `select`.
//!
//! ```clj
//! (select (?def :syntax ?form)
//!   (?def :meta/name :todo/toggled))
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
//!
//! # Asking for some
//!
//! ```clj
//! (select (?def :syntax `(effect (_ :todo/toggle! _) ... _)))
//! (select (?def :syntax '(assert (?t :todo/loud ?x) (?t :todo/title ?x))))
//! ```
//!
//! A backtick is a pattern, read as one of `:syntax-form` is. `_` and `... _`
//! take anything, and a variable takes what stands there: a stored variable
//! and a `_` as well as a constant. `'_` and `'... _` take a `_` and a `...`
//! of the form alone.
//! Premises fit in any order ([`ways`]), without `... _` every one is said,
//! and a relation is found by its short name or its full one.
//!
//! `'` is the form as it is written, and finds the one definition it is: by
//! its entity, so what its variables are called and the order of its premises
//! make no difference, and a `_` or a `...` in it is part of the form.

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
use crate::pattern::every::every;
use crate::pattern::{
    Binding, Bindings, Order, REST, bounded, burn, matches_in, replaced, rest_of, row_key,
};
use crate::phase::claim::{Claim, Field, Relations, Type, bare};
use crate::phase::expand::FORM_WORK;
use crate::phase::primitive::{Definition, Fact, Premise, Selector as Pick, The};
use crate::phase::{self, Core, Kind, apply, keyword, member, option, written_type};
use crate::supplied::{EXACTLY, PATTERN, part, parts};
use crate::syntax::{Parameters, Syntax};
use crate::syntax_rules;
use crate::{Error, data, primitive};

/// `syntax-stored`: the definitions stored, read through the query.
#[derive(Debug)]
pub struct Definitions;

impl SyntaxStored for Definitions {
    fn stored<'s>(
        &'s self,
        of: Option<&'s Entity>,
        like: Option<&'s Value>,
        facts: &'s dyn Facts,
    ) -> Selected<'s> {
        Box::pin(async move {
            let like = like.map(Like::read).transpose()?;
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
            let like = match like {
                None => Wanted::Every,
                Some(Like::Pattern(written)) => Wanted::Fitting {
                    called: claims.spelled(&written),
                    written,
                },
                Some(Like::Exactly(form)) => Wanted::One(claims.entity(&form)),
            };
            let mut rows = Vec::new();
            let mut read = BTreeSet::new();
            for body in bodies {
                // One definition kept in two layers is one.
                if like.may_be(&body.of) && read.insert((body.of.clone(), body.is.reference())) {
                    rows.extend(like.rows(&body.of, claims.definition(&body)));
                }
            }
            for (this, form) in claims.forms() {
                if of.is_none_or(|of| *of == this) && like.may_be(&this) {
                    rows.extend(like.rows(&this, Ok(form)));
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

/// What a definition asked for is to be like, as [`super::like`] says it.
enum Like {
    /// `` `(effect (_ :todo/toggle! _) ... _) ``: a pattern its form fits.
    Pattern(Syntax),
    /// `'(effect …)`: the definition that form is.
    Exactly(Syntax),
}

impl Like {
    fn read(value: &Value) -> Result<Like, EvaluationError> {
        let read = || {
            let items = data::items(value).ok()??;
            let [Value::String(how), form] = items.as_slice() else {
                return None;
            };
            let form = Syntax::try_from(form).ok()?;
            match how.as_str() {
                PATTERN => Some(Like::Pattern(form.structured())),
                EXACTLY => Some(Like::Exactly(form)),
                _ => None,
            }
        };
        read().ok_or_else(|| EvaluationError::Store(format!("{value:?} is like no definition")))
    }
}

/// Each way `form` fits `pattern`, as what it holds where the pattern has a
/// variable, by the variable's place among its [`parts`]: none where it does
/// not fit, and each once.
///
/// What follows the head of a rule or an effect fits in any order. A stored
/// body keeps its premises in an order of its own, which the author of a
/// pattern does not know and which means nothing. A form with more ways than
/// one form may cost ([`FORM_WORK`]) gives those found by then.
fn ways(form: &Syntax, pattern: &Syntax) -> Vec<Value> {
    let ordered = || Vec::from_iter(found(form, pattern));
    let (Some((word, given)), Some((wanted_word, wanted))) = (body(form), body(pattern)) else {
        return ordered();
    };
    let rests = Vec::from_iter((1..wanted.len()).filter(|at| rest_of(&wanted[*at]).is_some()));
    let rest = match rests.as_slice() {
        _ if word != wanted_word || given.len() < wanted.len() - rests.len() => return Vec::new(),
        [] if given.len() > wanted.len() => return Vec::new(),
        [] => wanted.len(),
        [rest] => *rest,
        _ => return ordered(),
    };
    // What each part written alone may take, by itself.
    let mut may_take = Vec::new();
    for part in (1..wanted.len()).filter(|at| *at != rest) {
        let fits = |at: &usize| {
            matches_in(&given[*at], &wanted[part], Bindings::new(), Order::Written).is_some()
        };
        may_take.push(Vec::from_iter((1..given.len()).filter(fits)));
    }
    let mut seen = BTreeSet::new();
    let mut all = Vec::new();
    let mut taken = Vec::with_capacity(may_take.len());
    each_choice(&may_take, &mut taken, &mut |taken| {
        let others = (1..given.len()).filter(|at| !taken.contains(at));
        let (before, after) = taken.split_at(rest - 1);
        let order = (before.iter().copied())
            .chain(others)
            .chain(after.iter().copied());
        let items = std::iter::once(0).chain(order).map(|at| given[at].clone());
        if let Some(way) = found(&apply(word, items.collect()), pattern)
            && seen.insert(way.reference())
        {
            all.push(way);
        }
    });
    all
}

/// The word of a rule or an effect, or of a pattern of one, and its parts,
/// the head first.
fn body(form: &Syntax) -> Option<(&str, &[Syntax])> {
    match (form.applies()?, &form.operand()?.items) {
        (word @ ("effect" | "assert"), items) if !items.is_empty() => Some((word, items)),
        _ => None,
    }
}

/// Calls `with` with each choice of one member for each of `may_take`, none
/// chosen twice, until the budget of the run it is in is spent.
fn each_choice(may_take: &[Vec<usize>], taken: &mut Vec<usize>, with: &mut impl FnMut(&[usize])) {
    let Some(members) = may_take.get(taken.len()) else {
        return with(taken);
    };
    for member in members {
        if !burn(1) {
            return;
        }
        if !taken.contains(member) {
            taken.push(*member);
            each_choice(may_take, taken, with);
            taken.pop();
        }
    }
}

/// What `form` holds where `pattern` has a variable, its parts in the order
/// written.
fn found(form: &Syntax, pattern: &Syntax) -> Option<Value> {
    let way = every(form, pattern, Order::Written).ok()?.pop()?;
    let mut found = Vec::new();
    for (at, name) in parts(pattern).iter().enumerate() {
        let value = match way.get(&row_key(name)).or_else(|| way.get(name)) {
            Some(Binding::One(tree)) => tree.value().ok()?,
            Some(Binding::Many(trees) | Binding::Set(trees)) => {
                let values = trees.iter().map(|tree| tree.value());
                data::tuple(values.collect::<Result<Vec<_>, _>>().ok()?).ok()?
            }
            Some(Binding::Row(entries)) => {
                let entries = (entries.iter())
                    .map(|(label, tree)| Ok((label.clone(), tree.value()?)))
                    .collect::<Result<Vec<_>, Error>>();
                data::map(entries.ok()?).ok()?
            }
            Some(Binding::Nothing) | None => continue,
        };
        found.push((part(at), value));
    }
    data::map(found).ok()
}

/// The definitions asked for.
enum Wanted {
    Every,
    /// Those whose form fits the pattern, as it is written and with its
    /// relations called as the forms given call them.
    Fitting {
        written: Syntax,
        called: Syntax,
    },
    /// The one, or none where the form asked for is no definition here.
    One(Option<Entity>),
}

impl Wanted {
    /// Whether the definition `of` may be one, its form not read yet.
    fn may_be(&self, of: &Entity) -> bool {
        match self {
            Wanted::One(one) => one.as_ref() == Some(of),
            Wanted::Every | Wanted::Fitting { .. } => true,
        }
    }

    /// The rows of the definition `of`: its form, or why it has none, beside
    /// what stands where a pattern has a variable, one for each way the form
    /// fits it. A pattern may ask for those with no form, `(refusal ?why)`.
    fn rows(&self, of: &Entity, form: Result<Syntax, Error>) -> Vec<Output> {
        let form = form.unwrap_or_else(|error| {
            let why = Syntax::Constant(Value::String(error.to_string()));
            apply("refusal", vec![why])
        });
        let found = match self {
            Wanted::Fitting { written, called } => {
                // A primitive form names each relation in full, as data.
                let pattern = match form.applies() {
                    Some("induce" | "deduce") => written,
                    _ => called,
                };
                let form = form.structured();
                bounded(FORM_WORK, || ways(&form, pattern)).0
            }
            Wanted::Every | Wanted::One(_) => {
                Vec::from_iter(data::map(Vec::<(String, Value)>::new()))
            }
        };
        let is = form
            .value()
            .unwrap_or_else(|_| Value::String("it has no form".into()));
        let row = |found| {
            vec![
                ("of", Value::Entity(of.clone())),
                ("is", is.clone()),
                ("found", found),
            ]
        };
        found.into_iter().map(row).collect()
    }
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
                    phase::engine::shown(Kind::Deduce, &rule.when, &rule.unless, &rule.assert, &[])?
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
            .map(|form| numbered(&form))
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
        let written = self
            .concluding(&told)
            .filter(|form| self.compiled_macro(form).as_ref() == Some(of));
        Ok(written.unwrap_or(told))
    }

    /// `pattern` with each relation called as the forms given call it, so that
    /// a relation is found by any of its names, the full one among them.
    fn spelled(&self, pattern: &Syntax) -> Syntax {
        let each = |part: &Syntax| self.spelled(part);
        match pattern {
            Syntax::Constant(_) => (pattern.as_label())
                .and_then(|label| {
                    let name = bare(label);
                    let the = match (self.names.get_key_value(name), self.relations.claims(name)) {
                        (Some((the, _)), _) => the,
                        (None, [claim, others @ ..])
                            if others.iter().all(|other| other.the == claim.the) =>
                        {
                            &claim.the
                        }
                        _ => return None,
                    };
                    let marks = &label[name.len()..];
                    Some(keyword(&format!("{}{marks}", self.called(the)?)))
                })
                .unwrap_or_else(|| pattern.clone()),
            Syntax::Application(operator, operand) => Syntax::Application(
                Box::new(each(operator)),
                Parameters {
                    items: operand.items.iter().map(each).collect(),
                    terms: (operand.terms.iter())
                        .map(|(label, term)| (label.clone(), each(term)))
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

    /// The name the forms given call the relation `the` by: a short one that
    /// means it alone, or the relation in full.
    fn called(&self, the: &str) -> Option<&String> {
        let names = self.names.get(the)?;
        (names.iter().filter(|name| *name != the))
            .chain(names.get(the))
            .find(|name| self.relations.contested(name).is_none())
    }

    /// The entity of the one definition `form` is, applied where the branch
    /// holds these claims.
    fn entity(&self, form: &Syntax) -> Option<Entity> {
        if form.applies() == Some("claim") {
            let claim = Claim::read(form).ok()?;
            return claimed::StoredClaim::of(&claim)
                .ok()
                .map(|stored| stored.this);
        }
        self.compiled(form).or_else(|| self.compiled_macro(form))
    }

    /// The entity of the macro `form` is.
    fn compiled_macro(&self, form: &Syntax) -> Option<Entity> {
        let claims: Vec<Syntax> = (self.stored.iter())
            .filter_map(|(_, claim)| line(claim))
            .collect();
        let stored = syntax_rules::stored(form, &claims).ok()?;
        Some(stored.entity().clone())
    }

    /// Whether `form`, applied where the branch holds these claims, is the
    /// one definition `of`.
    fn says(&self, form: &Syntax, of: &Entity) -> bool {
        self.compiled(form).as_ref() == Some(of)
    }

    /// The entity of the rule or the effect `form` is.
    fn compiled(&self, form: &Syntax) -> Option<Entity> {
        let core = phase::expand(form).ok()??;
        let resolved = phase::resolve::resolve_written(&core, &self.relations).ok()?;
        match phase::compile(&resolved.primitive).ok()?.steps.as_slice() {
            [Step::Deduce(rule)] => Some(rule.this()),
            [Step::Induce(rule)] => Some(rule.this()),
            _ => None,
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
                // A rule written so concludes one relation.
                let [head] = shown.assert.as_slice() else {
                    return None;
                };
                let mut items = vec![self.fact(head, Role::Conclude, types)?];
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
        let name = self.called(the)?;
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
                // A record in a fact is open, said or not.
                .filter(|(key, value)| {
                    !matches!((key, value), (Syntax::Reference(key), Syntax::Blank) if key == REST)
                })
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

/// `form` with the variables the engine numbers, `?~0`, named as a text can,
/// `?0`.
fn numbered(form: &Syntax) -> Syntax {
    let named = parts(form);
    let given = named
        .iter()
        .filter_map(|name| {
            let number = name.strip_prefix('~')?.to_string();
            (!named.contains(&number)).then(|| (name.clone(), Syntax::Variable(number)))
        })
        .collect();
    replaced(form, &given)
}
