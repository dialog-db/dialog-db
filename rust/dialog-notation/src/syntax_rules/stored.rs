//! A rule about syntax as a branch stores it, and back.
//!
//! What is stored is the rule in its primitive form, a
//! [`Definition`] with every relation resolved, whose value names the
//! entity it stands under. [`stored`] makes that of a rule as its author
//! writes it, with the claims that say which attribute each relation is.
//! [`told`] gives the forms [`Rules::of`](super::Rules::of) takes for
//! rules that were read from a branch: each rule, and a claim for each
//! relation of an author's that one of them names, called by its attribute
//! or by a spelling of it.
//!
//! ```clj
//! (concept :app-do/part :the app.do.form/part :as any)
//! (deduce {:when   #{(?f :syntax-form `(app/do ?part))}
//!          :assert #{(?f :app-do/part* ?part)}})
//! ; is stored as
//! (deduce {:version "1"
//!          :when   #{(_ dialog/claim-one {:the :dialog.syntax/form :of ?0
//!                                  :is `(app/do ?1)})}
//!          :assert #{(_ dialog/claim-many {:the :app.do.form/part :of ?0 :is ?1})}})
//! ```
//!
//! A pattern and a template are stored as they are written. What a name in a
//! template means is stored beside them, by the claim of the rule's author:
//!
//! ```clj
//! (concept :app/greeting :the demo.app/greeting :as text)
//! (deduce {:when   #{(?f :syntax-form `(app/greet ?who ?text))}
//!          :assert #{(?f :syntax-expansion*
//!                        `(assert (?who :app/greeting ?text)))}})
//! ; is stored with
//! :names {app/greeting #{{:the :demo.app/greeting :many false :type text}}}
//! ```
//!
//! So the rule means one thing wherever it is used, and two authors who claim
//! one name as two relations wrote two rules. A name the author claims nowhere
//! is what the form that uses the rule means by it. The parts of a call
//! written with names, `(app/do {:name ?n})`, are the call of a map, which is
//! how the reader gives `(app/do {:name ?n})` too.
//!
//! What stands between two parts, a formula, a comparison or a pick, is stored
//! by its full name, `dialog/math-sum`, and told by the short one. In a pattern
//! or a template it is syntax, and stays as it is written.
//!
//! What the stored form has no words for is refused by name, before
//! anything is stored: a claim of a type other than `any`, a variable key
//! in a map's pattern, a key written as text where a name can stand, a
//! test of what kind of node a part is
//! (`(list ?x)`, `(keyword ?x)`), and what is said of a rule beside its body.
//! The rule's `@name` is no part of the rule and is left out: two rules that
//! differ in it alone are one, and it is a fact about that rule's entity.

use dialog_common::{Arrange as _, Gather as _};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use dialog_corpus::{Composite, Entity, Value};
use dialog_query::definition::syntax::SyntaxRule;
use dialog_query::definition::{Definition, Member, Pick, Premise, The};
use dialog_query::formula::name::{NAMESPACE, short};

use dialog_repository::SyntaxRules;

use super::ahead;
use super::approval::Approvals;

use super::engine::{Expanded, Gathered, Rules};
use super::lower::Conclusion;
use super::names::{self, NAMES};
use super::reading::{Reading, Readings};
use super::{Eval, lower};
use crate::form::{Form, Part};
use crate::live::Reader;
use crate::pattern::REST;
use crate::pattern::optional::WRITTEN;
use crate::phase::claim::{Claim, Relations, in_head};
use crate::phase::expand::SHAPES;
use crate::phase::{self, member};
use crate::primitive::{QUASIQUOTE, QUOTE, TYPES};
use crate::syntax::{Parameters, Syntax, number};
use crate::{Error, read};

/// The domain the relations of syntax are kept under.
const KEPT: &str = "dialog.syntax/";

/// The rule `rule` is, as it is stored, the relations it names by what
/// `claims` say of them.
///
/// The value reads back as the rule: one that would not is refused here,
/// and so is one the driver refuses.
pub fn stored(rule: &Syntax, claims: &[Syntax]) -> Result<SyntaxRule, Error> {
    stored_by(rule, claims, &claimed_by(claims))
}

/// [`stored`], where a document that writes `rule` is not refused for the names
/// its templates write ([`misnamed`]).
pub(crate) fn saved(rule: &Syntax, claims: &[Syntax]) -> Result<SyntaxRule, Error> {
    let relations = claimed_by(claims);
    match misnamed(rule, &relations) {
        Some(error) => Err(error),
        None => stored_by(rule, claims, &relations),
    }
}

/// The relations `claims` say.
fn claimed_by(claims: &[Syntax]) -> Relations {
    let mut relations = Relations::new();
    let read = claims.iter().filter_map(|claim| Claim::read(claim).ok());
    read.for_each(|claim| relations.declare(claim));
    relations
}

/// Whether `premise` reads a form by a pattern after a backtick.
fn reads_syntax(premise: &Syntax) -> bool {
    premise.operand().is_some_and(|operand| {
        (operand.items.iter()).any(|part| part.applies() == Some(QUASIQUOTE))
    })
}

/// `rule`, a rule about syntax, with the mark taken off each key its patterns
/// say may be left out, `:a (option ?a)`, where an equality of its own
/// premises names a variable of what the key holds, `(?a = :tui)`: such a premise holds of no form without
/// the key, so the rule asks for it. Said of the pattern, it stands when the
/// equality is closed away.
fn asking(rule: &Syntax) -> Syntax {
    fn held(tree: &Syntax, named: &BTreeSet<String>) -> Syntax {
        if tree.applies() == Some(QUOTE) {
            return tree.clone();
        }
        if let Some(inner) = phase::option(tree) {
            let mut within = Vec::new();
            inner.variables(&mut within);
            if within.iter().any(|name| named.contains(name)) {
                return held(inner, named);
            }
        }
        let each = |part: &Syntax| held(part, named);
        match tree {
            Syntax::Application(operator, operand) => Syntax::Application(
                Box::new(each(operator)),
                Parameters {
                    items: operand.items.iter().map(each).collect(),
                    terms: operand
                        .terms
                        .iter()
                        .map(|(label, term)| (label.clone(), each(term)))
                        .collect(),
                },
            ),
            Syntax::Map(entries) => Syntax::Map(
                entries
                    .iter()
                    .map(|(key, value)| (each(key), each(value)))
                    .collect(),
            ),
            Syntax::Tuple(items) => Syntax::Tuple(items.iter().map(each).collect()),
            other => other.clone(),
        }
    }
    let asked = |premises: &mut dyn Iterator<Item = &mut Syntax>| {
        let premises: Vec<&mut Syntax> = premises.collect();
        // A run a left out key would hold is there, of no part.
        let mut unlike = BTreeSet::new();
        for premise in &premises {
            phase::closure::unlike_a_part(premise, false, &mut unlike);
        }
        let named: BTreeSet<String> = premises
            .iter()
            .filter_map(|premise| phase::closure::equated(premise))
            .flat_map(|(this, is)| [this, is])
            .filter_map(|side| match side {
                Syntax::Variable(name) if !unlike.contains(name) => Some(name.clone()),
                _ => None,
            })
            .gather();
        for premise in premises {
            if premise.applies() != Some("unless") && reads_syntax(premise) {
                *premise = held(premise, &named);
            }
        }
    };
    let mut rule = rule.clone();
    let Syntax::Application(_, operand) = &mut rule else {
        return rule;
    };
    let when = match operand.items.as_mut_slice() {
        [] => operand.terms.get_mut("when"),
        [Syntax::Map(entries)] => entries
            .iter_mut()
            .find(|(key, _)| key.as_label() == Some("when"))
            .map(|(_, when)| when),
        [_, premises @ ..] => {
            asked(&mut premises.iter_mut());
            None
        }
    };
    if let Some(Syntax::Map(members)) = when {
        asked(&mut members.iter_mut().map(|(_, member)| member));
    }
    rule
}

/// `rule` with what its equalities tie put in its place, as a rule over data
/// is stored ([`phase::closure`]), so one rule about syntax is one rule
/// however its author wrote it.
pub(super) fn one_spelling(rule: &Syntax) -> Result<Syntax, Error> {
    // What is said of the rule, its `@name`, is kept around it.
    if let Syntax::Said(form, said) = rule {
        return Ok(Syntax::Said(Box::new(one_spelling(form)?), said.clone()));
    }
    let rule = &asking(rule);
    let written_out = rule.operand().is_some_and(|operand| {
        operand.items.is_empty() || matches!(operand.items[0], Syntax::Map(_))
    });
    let closed = match written_out {
        true => phase::closure::closed_core(rule),
        false => phase::closure::closed_deduce(rule),
    };
    closed.map_err(|errors| match errors.into_iter().next() {
        Some(error) => error,
        None => Error::Refused(format!("{rule}: its equalities cannot hold together")),
    })
}

/// [`stored`], the names its templates write by what `relations` say of them:
/// those its author's document has, claimed there or before it.
pub(super) fn stored_by(
    rule: &Syntax,
    claims: &[Syntax],
    relations: &Relations,
) -> Result<SyntaxRule, Error> {
    let rule = &one_spelling(rule)?;
    let read = lower::read(rule, &phase::Words::new())?;
    let read = by_author(read, relations);
    let stored = defined(&read, &attributes(claims)).map_err(|error| match error {
        Error::Refused(why) => Error::Refused(format!("{rule}: {why}")),
        error => error,
    })?;
    // Its author knows the rule by what it says, and not by its entity.
    let forms = told([&stored]).map_err(|error| match error {
        Error::Unsupported(_) => Error::Unsupported(format!(
            "{rule}: a rule about syntax that says what no text does once stored, such as a variable \
             or a blank after `'`, is not stored yet"
        )),
        error => error,
    })?;
    Rules::of(&forms)?;
    Ok(stored)
}

/// The entity each of `rules` is stored under, where `claims` say what the
/// relations it names are kept under. `None` for one with no stored form.
pub(super) fn entities<'a>(
    rules: impl IntoIterator<Item = &'a lower::Read>,
    claims: &[String],
) -> Vec<Option<Entity>> {
    let claims: Vec<Syntax> = claims.iter().filter_map(|claim| one(claim).ok()).collect();
    let kept = attributes(&claims);
    rules
        .into_iter()
        .map(|rule| Some(defined(rule, &kept).ok()?.entity().clone()))
        .collect()
}

/// `read`, with the claims `relations` have of the names its templates write
/// where it does not say them itself.
pub(super) fn by_author(mut read: lower::Read, relations: &Relations) -> lower::Read {
    if read.core.key(NAMES).is_none() {
        read.names = names::of_author(&read.core, relations);
    }
    read
}

/// Why `rule` is refused for the relations its templates name: one that
/// neither it nor `relations` claim ([`names::unclaimed`]), or one claimed by
/// a name no document may declare ([`names::unspelled`]).
pub(super) fn misnamed(rule: &Syntax, relations: &Relations) -> Option<Error> {
    // One that does not read is refused for that.
    let mut read = lower::read(rule, &phase::Words::new()).ok()?;
    if let Some(said) = names::said(&read.core).ok()? {
        read.names = said;
    }
    names::unspelled(&read, relations).or_else(|| names::unclaimed(&read, relations))
}

/// `rule` with what `relations` say of the names its templates write said in it,
/// where they say anything.
pub(super) fn saying_names(rule: &Syntax, relations: &Relations) -> Result<Syntax, Error> {
    let read = by_author(lower::read(rule, &phase::Words::new())?, relations);
    if read.names.is_empty() || read.core.key(NAMES).is_some() {
        return Ok(rule.clone());
    }
    let mut core = read.core;
    core.keys.push((NAMES.into(), names::form(&read.names)));
    Ok(match rule {
        Syntax::Said(_, said) => Syntax::Said(Box::new(core.form()), said.clone()),
        _ => core.form(),
    })
}

/// The rule `read` is, as it is stored, and not whether the driver reads it.
pub(super) fn defined(read: &lower::Read, kept: &Kept) -> Result<SyntaxRule, Error> {
    let core = &read.core;
    if let Some((key, form)) = core.keys.iter().find(|(key, _)| key != NAMES) {
        return Err(unsupported(form, &format!("the key `:{key}`")));
    }
    let mut when = Vec::new();
    for member in &core.when {
        when.push(premise(&member.form, kept)?);
    }
    for member in core.unless.iter().flatten() {
        when.push(list(vec![symbol("unless")?, premise(&member.form, kept)?])?);
    }
    let mut concluded = Vec::new();
    for member in &core.assert {
        concluded.push(premise(&member.form, kept)?);
    }
    let body = map(vec![("when", set(when)?), ("assert", set(concluded)?)])?;
    let value = list(vec![symbol("deduce")?, body])?;
    let mut definition = Definition::read(&value).map_err(refused)?;
    if let Definition::Deduce(rule) = &mut definition {
        rule.names = names::stored(&read.names)?;
    }
    SyntaxRule::new(&definition).map_err(refused)
}

fn refused(error: impl std::fmt::Display) -> Error {
    Error::Refused(error.to_string())
}

/// The forms [`Rules::of`](super::Rules::of) takes for `rules`: the claims
/// of the relations of authors' that they name, then the rules, in order.
pub fn told<'a>(rules: impl IntoIterator<Item = &'a SyntaxRule>) -> Result<Vec<Syntax>, Error> {
    let mut claims = BTreeSet::new();
    let mut told = Vec::new();
    for rule in rules {
        for (the, _) in named(rule.definition()) {
            if !the.starts_with(KEPT) {
                claims.insert(format!("(concept :{} :the {the} :as any)", short_of(&the)));
            }
        }
        told.push(form(rule)?);
    }
    claims
        .iter()
        .map(|claim| one(claim))
        .chain(told.into_iter().map(Ok))
        .collect()
}

/// What forms come to by the rules a branch stores.
#[derive(Clone, Debug)]
pub struct Compiled {
    /// What each form comes to, or why it is refused, in the order given.
    pub forms: Vec<Result<Expanded, Error>>,
    /// The rules an operator of theirs leads to that took no part, each with
    /// why: a form may lack what they say, which its author is to be told.
    pub unread: BTreeMap<Entity, String>,
}

/// What `forms` come to by the rules `rules` finds: those of each word applied
/// in them, then those of each word applied in what they come to, until no
/// word is new.
///
/// A rule the driver refuses takes no part, as one that cannot be read does
/// not, and the others do. Of rules it refuses only beside each other the
/// newer takes none. An error is a read that failed.
///
/// Two rules that conclude different forms of one form are warned of unless
/// `approvals` has them, by the entities they are stored under.
/// An approval that a rule makes, and that the author of the form did not write,
/// is among what the form comes to: a caller has to refuse it, as
/// [`check`](super::check()) does.
pub async fn expand_stored<E: Reader>(
    forms: &[Syntax],
    rules: &mut SyntaxRules,
    approvals: &Approvals<'_>,
    env: &E,
) -> Result<Compiled, Error> {
    let evaluated = evaluate(forms, rules, approvals, env).await?;
    let mut words = BTreeSet::new();
    forms.iter().for_each(|form| applied(form, &mut words));
    let made = evaluated.forms.iter().flatten();
    made.flat_map(|expanded| &expanded.forms)
        .for_each(|form| applied(form, &mut words));
    let mut unread = evaluated.refused;
    for word in &words {
        for (entity, error) in rules.unread(word) {
            unread
                .entry(entity.clone())
                .or_insert_with(|| error.to_string());
        }
    }
    let by = &evaluated.by.0;
    Ok(Compiled {
        forms: (evaluated.forms.into_iter())
            .map(|form| Ok(form?.shown(by)))
            .collect(),
        unread,
    })
}

/// What [`evaluate`] gives.
pub(super) struct Evaluated {
    /// What each form comes to.
    pub(super) forms: Vec<Result<Expanded, Error>>,
    /// The rules they were evaluated by, each told by the entity it is stored
    /// under, and what these concluded of which form.
    pub(super) by: (Arc<Rules>, Gathered),
    /// The rules the driver refuses, each with why.
    pub(super) refused: BTreeMap<Entity, String>,
}

/// [`expand_stored`], with the rules that made what the forms come to.
///
/// The rules of every word the forms can come to are read once, where that is
/// known to give what [`by_steps`] does ([`ahead`]).
pub(super) async fn evaluate<E: Reader>(
    forms: &[Syntax],
    rules: &mut SyntaxRules,
    approvals: &Approvals<'_>,
    env: &E,
) -> Result<Evaluated, Error> {
    match ahead::evaluated(forms, rules, approvals, env).await? {
        Some(evaluated) => Ok(evaluated),
        None => by_steps(forms, rules, approvals, env).await,
    }
}

/// [`evaluate`], the rules of a word read once a form is known to come to one
/// that applies it, and all of them read again beside them.
pub(super) async fn by_steps<E: Reader>(
    forms: &[Syntax],
    rules: &mut SyntaxRules,
    approvals: &Approvals<'_>,
    env: &E,
) -> Result<Evaluated, Error> {
    let mut words = BTreeSet::new();
    forms.iter().for_each(|form| applied(form, &mut words));
    let readings = Readings::of(env);
    let mut alone = BTreeMap::new();
    loop {
        rules
            .take(words.iter().map(String::as_str), env)
            .await
            .map_err(|error| Error::Read(error.to_string()))?;
        let Reading {
            rules: together,
            mut refused,
            ..
        } = readings.read(rules.rules().collect(), &mut alone)?;
        let (given, gathered) = match together.expand_gathered(forms, approvals, env).await {
            // Whoever wrote it, a rule that does not end about these forms
            // takes no part, and what the others say of them stands.
            Err(Error::Unsettled(rule, why))
                if rules.rules().any(|held| *held.entity() == rule)
                    && !matches!(alone.get(&rule), Some(Some(_))) =>
            {
                alone.insert(rule, Some(why));
                continue;
            }
            expanded => expanded?,
        };
        let known = words.len();
        given
            .iter()
            .flatten()
            .flat_map(|expanded| &expanded.forms)
            .for_each(|form| applied(form, &mut words));
        if words.len() == known {
            refused
                .extend((alone.into_iter()).filter_map(|(entity, error)| Some((entity, error?))));
            return Ok(Evaluated {
                forms: given,
                by: (together, gathered),
                refused,
            });
        }
    }
}

/// Why the driver refuses rules beside each other.
struct Refusal {
    error: Error,
    /// How many claims stand before the rules, which the places of the error
    /// count.
    claims: usize,
    /// The place among the rules of the one the error is said of, where it is
    /// of one.
    said_of: Option<usize>,
}

/// `rules` read by the driver together.
fn beside_each_other(rules: &[&SyntaxRule]) -> Result<Rules, Refusal> {
    let forms = told(rules.iter().copied()).map_err(|error| Refusal {
        error,
        claims: 0,
        said_of: None,
    })?;
    let claims = forms.len() - rules.len();
    let mut said_of = None;
    match Rules::of_at(&forms, Eval::chosen(), &mut said_of) {
        Ok(read) => Ok(read.told_as(rules.iter().map(|rule| rule.entity().clone()).collect())),
        Err(error) => Err(Refusal {
            error,
            claims,
            said_of: said_of.and_then(|place| place.checked_sub(claims)),
        }),
    }
}

/// `rules`, the oldest first, read by the driver, without those it refuses:
/// each it refuses by itself, noted in `alone`, and the newest of those it
/// refuses beside each other, given with why.
///
/// The driver reads them all once where it refuses none, once more for each
/// it refuses beside others, and each by itself where one is refused for
/// itself. Where a refusal does not say which rules it is of, halving finds the
/// rule, in as many more reads as the count of rules halves.
pub(super) fn together(
    rules: Vec<&SyntaxRule>,
    alone: &mut BTreeMap<Entity, Option<String>>,
) -> Result<(Rules, BTreeMap<Entity, String>), Error> {
    let is_read = |rule: &SyntaxRule, alone: &BTreeMap<Entity, Option<String>>| {
        !matches!(alone.get(rule.entity()), Some(Some(_)))
    };
    let mut kept: Vec<&SyntaxRule> = rules;
    kept.retain(|rule| is_read(rule, alone));
    let mut refused = BTreeMap::new();
    loop {
        let Refusal {
            error,
            claims,
            mut said_of,
        } = match beside_each_other(&kept) {
            Ok(rules) => return Ok((rules, refused)),
            Err(refusal) => refusal,
        };
        let (newest, why) = match error {
            // A refusal names the forms it is about by their places, the
            // claims first.
            Error::Together(places, _, why) => {
                let mut among: Vec<usize> = (places.iter())
                    .filter_map(|place| place.checked_sub(claims))
                    .filter(|at| *at < kept.len())
                    .collect();
                among.arrange();
                (among.pop(), beside(&kept, &among, &why))
            }
            error => {
                let mut read = false;
                for rule in &kept {
                    if !alone.contains_key(rule.entity()) {
                        let by_itself = told([*rule]).and_then(|forms| Rules::of(&forms));
                        let error = by_itself
                            .err()
                            .map(|error| as_stored(rule, error.to_string()));
                        alone.insert(rule.entity().clone(), error);
                        read = true;
                    }
                }
                let before = kept.len();
                kept.retain(|rule| is_read(rule, alone));
                if read && kept.len() < before {
                    continue;
                }
                // Nothing says which rules it is about: a rule goes that is
                // refused beside those before it, which are not without it,
                // and what comes after has no part in that.
                let (mut read, mut refusal) = (0, None);
                let mut unread = kept.len();
                while unread - read > 1 {
                    let half = read + (unread - read) / 2;
                    match beside_each_other(&kept[..half]) {
                        Ok(_) => read = half,
                        Err(why) => (unread, refusal) = (half, Some(why)),
                    }
                }
                let why = match refusal {
                    Some(refusal) => {
                        said_of = refusal.said_of;
                        refusal.error.to_string()
                    }
                    None => error.to_string(),
                };
                (unread.checked_sub(1), why)
            }
        };
        // Where a refusal names no rule of these, the newest of all goes.
        let Some(newest) = newest.or(kept.len().checked_sub(1)) else {
            return Err(Error::Refused(why));
        };
        // What is said may be of another rule than the one that goes: one that
        // tests a part is refused for what a newer one passes it.
        let of = said_of.filter(|at| *at != newest).map(|at| kept[at]);
        let newest = kept.remove(newest);
        let why = match of {
            Some(older) => of_another(older, &why),
            None => as_stored(newest, why),
        };
        refused.insert(newest.entity().clone(), why);
    }
}

/// `why` a rule takes no part, said of the rule `rule` itself as it is stored.
/// There its variables are numbered, so where one is named the rule is quoted
/// as it stands there: it is not what its author wrote.
pub(super) fn as_stored(rule: &SyntaxRule, why: String) -> String {
    let numbered = why
        .split('?')
        .skip(1)
        .any(|name| name.starts_with(|first: char| first.is_ascii_digit()));
    match form(rule).ok().filter(|_| numbered) {
        Some(form) => format!("stored, this rule is {form}, and of that: {why}"),
        None => why,
    }
}

/// `why` a rule takes no part, where it is said of the older rule `other`.
fn of_another(other: &SyntaxRule, why: &str) -> String {
    let entity = other.entity();
    match form(other) {
        Ok(form) => format!("beside {entity}, which is {form}, and of that: {why}"),
        Err(_) => format!("beside {entity}, and of that: {why}"),
    }
}

/// Why a rule takes no part beside those of `kept` at `among`.
fn beside(kept: &[&SyntaxRule], among: &[usize], why: &str) -> String {
    let others: Vec<String> = among
        .iter()
        .map(|at| kept[*at].entity().to_string())
        .collect();
    match others.is_empty() {
        true => why.to_string(),
        false => format!("beside {}: {why}", others.join(" and ")),
    }
}

/// Every word with a domain that `form` applies, at any depth: one a rule may
/// take.
pub(super) fn applied(form: &Syntax, words: &mut BTreeSet<String>) {
    match form {
        Syntax::Application(operator, operand) => {
            match &**operator {
                Syntax::Reference(word) if word.contains('/') => {
                    words.insert(word.clone());
                }
                operator => applied(operator, words),
            }
            for part in operand.items.iter().chain(operand.terms.values()) {
                applied(part, words);
            }
        }
        Syntax::Map(entries) => {
            for (key, value) in entries {
                applied(key, words);
                applied(value, words);
            }
        }
        Syntax::Tuple(items) => items.iter().for_each(|item| applied(item, words)),
        Syntax::Said(form, _) => applied(form, words),
        _ => {}
    }
}

/// The rule as the driver reads it, which is refused where it does not say
/// the same rule: a value may hold what no text says.
pub(super) fn form(rule: &SyntaxRule) -> Result<Syntax, Error> {
    let Definition::Deduce(deduce) = rule.definition() else {
        return Err(Error::Refused(format!(
            "{} concludes nothing",
            rule.entity()
        )));
    };
    let unread = || Error::Unsupported(format!("{} has no written form", rule.entity()));
    let written = Definition::Deduce(deduce.clone())
        .write()
        .map_err(|_| unread())?;
    let parts = items(&written).ok_or_else(unread)?;
    let [_, Value::Composite(body)] = parts.as_slice() else {
        return Err(unread());
    };
    let mut text = String::from("(deduce {");
    let mut ties = Vec::new();
    // The premises are last, so that what a number of either is tied by is
    // among them.
    for key in ["assert", "when"] {
        let Some(Value::Composite(members)) = body.first(&Value::String(key.into())) else {
            return Err(unread());
        };
        let mut written = Vec::new();
        for member in members.items() {
            let member = tied(&member, &mut ties)?;
            written.push(fact(&member).ok_or_else(unread)?);
        }
        if key == "when" {
            written.append(&mut ties);
        }
        let members = written.join("\n    ");
        text.push_str(&format!(":{key} #{{{members}}}\n  "));
    }
    text.push_str("})");
    let mut form = one(&text)?;
    let names = names::read(&deduce.names)?;
    if let (false, Some(operand)) = (names.is_empty(), form.operand_mut()) {
        operand.terms.insert(NAMES.into(), names::form(&names));
    }
    Ok(form)
}

/// `value`, of a member of a stored rule, with a variable of its own in the
/// place of each number with a type, and in `ties` the premise that ties the
/// one to the other: `(integer 4)` is `(integer ?held0)` beside
/// `(?held0 = 4)`. The stored form alone says the two as one, and stores this
/// as it. What is quoted is data.
fn tied(value: &Value, ties: &mut Vec<String>) -> Result<Value, Error> {
    let Value::Composite(held) = value else {
        return Ok(value.clone());
    };
    if let Some([opens, of]) = items(value).as_deref() {
        match word(opens) {
            Some(QUOTE | QUASIQUOTE) => return Ok(value.clone()),
            Some(_) if of.data_type().is_number() => {
                let name = format!("?held{}", ties.len());
                let number = Syntax::Constant(of.clone()).printed()?;
                ties.push(format!("({name} = {number})"));
                return list(vec![opens.clone(), symbol(&name)?]);
            }
            _ => {}
        }
    }
    each(held, &mut |part| tied(part, ties))
}

/// The one form `text` says.
fn one(text: &str) -> Result<Syntax, Error> {
    match read(text)?.as_slice() {
        [form] => Syntax::try_from(form),
        _ => Err(Error::Refused(format!("{text} is not one form"))),
    }
}

/// Whether `part` is a name alone after a backtick.
fn names(part: &Syntax) -> bool {
    let quoted = (part.operand()).filter(|_| part.applies() == Some(QUASIQUOTE));
    quoted.is_some_and(|quoted| matches!(quoted.items.as_slice(), [Syntax::Reference(_)]))
}

fn unsupported(form: &Syntax, what: &str) -> Error {
    Error::Unsupported(format!(
        "{form}: {what} of a rule about syntax is not stored yet"
    ))
}

/// Each relation `rule` names, with whether it is read or concluded as one
/// of several values.
fn named(rule: &Definition) -> BTreeSet<(String, bool)> {
    let Definition::Deduce(rule) = rule else {
        return BTreeSet::new();
    };
    let read = rule.when.iter().filter_map(|member| match member {
        Member::Holds(Premise::Fact(fact)) | Member::Unless(Premise::Fact(fact)) => {
            Some((&fact.the, fact.pick))
        }
        Member::Holds(Premise::Gathered(read)) | Member::Unless(Premise::Gathered(read)) => {
            Some((&read.the, read.pick))
        }
        _ => None,
    });
    let concluded = rule.assert.iter().map(|write| (&write.the, write.pick));
    read.chain(concluded)
        .filter_map(|(the, pick)| match the {
            The::Relation(relation) => Some((relation.to_string(), pick == Pick::Many)),
            The::Entry { .. } => None,
        })
        .collect()
}

/// The attribute each relation `claims` declare is kept under, by its name
/// as it is used: a claim is of its name with a star and without. A claim whose
/// relation has no stored form is an error of the rule that names it, and of no other.
pub(super) type Kept = BTreeMap<String, Result<String, Error>>;

pub(super) fn attributes(claims: &[Syntax]) -> Kept {
    let mut kept = Kept::new();
    for claim in claims {
        let read = in_head(claim);
        let parts = read
            .operand()
            .filter(|_| claim.applies() == Some("concept"));
        let Some([head, attribute]) = parts.map(|parts| parts.items.as_slice()) else {
            continue;
        };
        let (relation, kind) = match head {
            Syntax::Application(relation, kind) => (&**relation, Some(kind)),
            relation => (relation, None),
        };
        let Some(name) = relation.as_label() else {
            continue;
        };
        let any = kind.is_some_and(|kind| {
            kind.terms.is_empty()
                && matches!(kind.items.as_slice(), [Syntax::Reference(word)] if word == "any")
        });
        let said = match attribute {
            Syntax::Map(said) => match said.as_slice() {
                [(key, the)] if member(key) == Some("the") => the,
                _ => attribute,
            },
            the => the,
        };
        let attribute = match (said.as_label(), any) {
            (Some(attribute), true) => Ok(attribute.to_string()),
            _ => Err(unsupported(claim, "a concept of a type other than `any`")),
        };
        let bare = name.trim_end_matches('*');
        for name in [bare.to_string(), format!("{bare}*")] {
            // A name claimed twice is claimed for one of them only as `any` is.
            match kept.get(&name) {
                Some(Ok(known)) if attribute.as_ref() != Ok(known) => {
                    let twice = unsupported(claim, "a relation declared twice");
                    kept.insert(name, Err(twice));
                }
                Some(_) => {}
                None => {
                    kept.insert(name, attribute.clone());
                }
            }
        }
    }
    kept
}

/// `premise`, of three parts, with the name between its two shapes in full:
/// `dialog/math-sum` for `math-sum`, `dialog/=` for `=`. A name of another
/// namespace is no formula, and stays for the reader to refuse.
fn named_in_full(premise: &Value) -> Result<Value, Error> {
    let parts = items(premise);
    let Some([input, name, output]) = parts.as_deref() else {
        return Ok(premise.clone());
    };
    let name = match word(name).filter(|name| !name.contains('/')) {
        Some(short) => symbol(&format!("{NAMESPACE}{short}"))?,
        None => name.clone(),
    };
    list(vec![input.clone(), name, output.clone()])
}

/// A premise or a conclusion as it is stored.
fn premise(written: &Syntax, kept: &Kept) -> Result<Value, Error> {
    let fact = phase::fact_parts(written);
    let Some((subject, relation, value)) = fact.filter(|(_, the, _)| the.as_label().is_some())
    else {
        // A formula, a constraint or a test of a type stands as it is written.
        let sides = phase::formula_parts(written).map(|(input, _, output)| [input, output]);
        let asks = |kind: &str| TYPES.contains(&kind) || SHAPES.contains(&kind);
        let is_type = || {
            written.applies().is_some_and(asks)
                && matches!(
                    written.operand().map(|operand| operand.items.as_slice()),
                    Some([Syntax::Variable(_) | Syntax::Blank])
                )
        };
        return match &sides {
            Some(sides) if sides.iter().any(|side| side.applies() == Some(QUOTE)) => {
                Err(unsupported(written, "a tree written after `'`"))
            }
            Some(sides) if sides.iter().any(|side| names(side)) => {
                Err(unsupported(written, "a comparison with a name"))
            }
            None if !is_type() => Err(unsupported(written, "this premise")),
            _ => match data(&written.form())? {
                value if quotes_a_value(&value) => Err(unsupported(written, QUOTED_VALUE)),
                value if sides.is_some() => named_in_full(&value),
                value => Ok(value),
            },
        };
    };
    if phase::applied_layer(written).is_some() {
        return Err(unsupported(written, "the layer"));
    }
    let (Some(subject), Some(name)) = (subject, relation.as_label()) else {
        return Err(unsupported(
            written,
            "a fact with no subject or no named relation",
        ));
    };
    let (bare, many) = match name.strip_suffix('*') {
        Some(bare) => (bare, true),
        None => (name, false),
    };
    let attribute = match (kept.get(name), bare.strip_prefix(WRITTEN)) {
        (Some(attribute), _) => attribute.clone()?,
        (None, Some(of)) => format!("{KEPT}{of}"),
        (None, None) => {
            return Err(Error::Refused(format!(
                "{written}: no concept says what `:{name}` is kept under"
            )));
        }
    };
    let mut is = data(&value.form())?;
    if attribute == Conclusion::Expansion.attribute()
        && let Some((QUASIQUOTE, held)) = after_mark(&is)
        && !matches!(&held, Value::Composite(held) if held.is_list() || held.is_set())
    {
        is = shape(&held)?.ok_or_else(|| unsupported(written, BETWEEN))?;
    }
    if holds_marked(&is) {
        return Err(unsupported(written, MARKED));
    }
    if !attribute.starts_with(KEPT) && quotes_a_value(&is) {
        return Err(unsupported(written, QUOTED_VALUE));
    }
    let pick = if many {
        "dialog/claim-many"
    } else {
        "dialog/claim-one"
    };
    list(vec![
        symbol("_")?,
        symbol(pick)?,
        map(vec![
            ("the", data(&Form::Label(attribute))?),
            ("of", data(&subject.form())?),
            ("is", is),
        ])?,
    ])
}

/// The value a form is where it stands in a stored rule: a call a list, a
/// vector a tuple, a map a map and a set a set, a name a symbol. `... form`
/// is two items of a list or a tuple, and one member of a set.
fn data(form: &Form) -> Result<Value, Error> {
    let run = |held: &mut Vec<Value>, form: &Form| -> Result<(), Error> {
        match form.as_rest() {
            Some(taken) => held.extend([symbol(REST)?, data(taken)?]),
            None => held.push(data(form)?),
        }
        Ok(())
    };
    Ok(match form {
        Form::Text(text) => Value::String(text.clone()),
        Form::Number(text) => number(text)?,
        Form::Variable(name) => symbol(&format!("?{name}"))?,
        Form::Blank => symbol("_")?,
        Form::Vector(parts) => {
            let mut held = Vec::new();
            for part in parts {
                run(&mut held, part)?;
            }
            composite(Composite::tuple(held))?
        }
        Form::Application(head, parts) => {
            let mut held = Vec::new();
            run(&mut held, head)?;
            let mut named = Vec::new();
            for part in parts {
                match part {
                    Part::Bare(form) => run(&mut held, form)?,
                    Part::Field(name, form) => {
                        named.push((Value::String(name.clone()), data(form)?));
                    }
                    Part::Said(key, _) => {
                        return Err(Error::Unsupported(format!(
                            "{form}: `@{key}` in a rule about syntax is not stored yet"
                        )));
                    }
                }
            }
            if !named.is_empty() {
                held.push(composite(Composite::map(named))?);
            }
            list(held)?
        }
        // The empty set is read as one blank member.
        Form::Map(entries) if is_set(entries) && matches!(entries[..], [(_, Form::Blank)]) => {
            set(Vec::new())?
        }
        Form::Map(entries) if is_set(entries) => {
            let member = |form: &Form| match form.as_rest() {
                Some(taken) => list(vec![symbol(REST)?, data(taken)?]),
                None => data(form),
            };
            set(entries
                .iter()
                .map(|(_, form)| member(form))
                .collect::<Result<_, _>>()?)?
        }
        Form::Map(entries) => {
            let mut held = Vec::new();
            for (key, value) in entries {
                let key = match (key, key.field_name()) {
                    (Form::Symbol(word), _) if word == REST => symbol(REST)?,
                    (_, Some(name)) => Value::String(name.to_string()),
                    // A name that is also a type's word is read as a label.
                    (Form::Label(name), _) if is_name(name) => Value::String(name.clone()),
                    (Form::Variable(name), _) => symbol(&format!("?{name}"))?,
                    (Form::Blank, _) => symbol("_")?,
                    // One key is stored of `:a` and `"a"`, and a rule tells
                    // them apart: the name is what is read back.
                    (Form::Text(text), _) if !is_name(text) => Value::String(text.clone()),
                    _ => {
                        return Err(Error::Unsupported(format!(
                            "{form}: the key {key} in a rule about syntax is not stored yet"
                        )));
                    }
                };
                held.push((key, data(value)?));
            }
            composite(Composite::map(held))?
        }
        atom => match Syntax::try_from(atom)? {
            Syntax::Constant(value) => value,
            Syntax::Reference(name) => symbol(&name)?,
            other => return Err(unsupported(&other, "this part")),
        },
    })
}

/// Whether a map's key of the text `text` is written as a name, `:text`,
/// which reads back as that name alone.
fn is_name(text: &str) -> bool {
    !text.is_empty()
        && Form::Symbol(text.to_string()).field_name().is_some()
        && matches!(
            read(&format!(":{text}")).as_deref(),
            Ok([Form::Label(name)]) if name == text
        )
}

/// Whether the entries are a set's members, each under the empty name.
fn is_set(entries: &[(Form, Form)]) -> bool {
    let empty = |key: &Form| matches!(key, Form::Symbol(name) if name.is_empty());
    !entries.is_empty() && entries.iter().all(|(key, _)| empty(key))
}

fn composite(made: Result<Composite, dialog_corpus::CompositeError>) -> Result<Value, Error> {
    made.map(Value::Composite)
        .map_err(|error| Error::Refused(error.to_string()))
}

fn list(items: Vec<Value>) -> Result<Value, Error> {
    composite(Composite::list(items))
}

fn set(members: Vec<Value>) -> Result<Value, Error> {
    composite(Composite::set(members))
}

fn map(entries: Vec<(&str, Value)>) -> Result<Value, Error> {
    let entries = entries.into_iter();
    composite(Composite::map(
        entries.map(|(key, value)| (Value::String(key.into()), value)),
    ))
}

/// The symbol `name` is: one with a domain as it is, any other of none.
fn symbol(name: &str) -> Result<Value, Error> {
    crate::data::symbol(name).map_err(|error| Error::Refused(format!("{name}: {error}")))
}

fn items(value: &Value) -> Option<Vec<Value>> {
    match value {
        Value::Composite(held) if held.is_list() => Some(held.items().collect()),
        _ => None,
    }
}

fn word(value: &Value) -> Option<&str> {
    match value {
        Value::Symbol(symbol) => Some(symbol.as_str().trim_start_matches('/')),
        _ => None,
    }
}

/// A member of a stored rule as the driver reads one: a fact in short form,
/// its relation called by its attribute, or a spelling of it. `None` for what has no such form.
fn fact(value: &Value) -> Option<String> {
    let parts = items(value)?;
    if let [opens, held] = parts.as_slice()
        && word(opens) == Some("unless")
    {
        return Some(format!("(unless {})", fact(held)?));
    }
    let [_, pick, held] = parts.as_slice() else {
        return text(value);
    };
    let many = match word(pick) {
        Some("dialog/claim-many") => true,
        Some("dialog/claim-one") => false,
        _ => return compared(&parts),
    };
    let Value::Composite(body) = held else {
        return None;
    };
    let part = |key: &str| body.first(&Value::String(key.into()));
    let (Some(Value::Entity(the)), Some(of), Some(is), 3) =
        (part("the"), part("of"), part("is"), body.len())
    else {
        return None;
    };
    if word(&parts[0]) != Some("_") {
        return None;
    }
    let the = keyword(&the)?;
    let is = match the.starts_with(KEPT) {
        true => tree(&is),
        false => operand(&is),
    };
    Some(format!("({} :{} {})", text(&of)?, called(the, many), is?))
}

/// The text of a formula or a constraint of three parts, its name short, as an
/// author writes it. An `=` is stored with its sides in an order of the
/// grammar's, and the driver reads the variable it takes apart on the left.
fn compared(parts: &[Value]) -> Option<String> {
    let [left, name, right] = parts else {
        return None;
    };
    let name = short(word(name)?);
    let (first, last) = match name == "=" && items(left).is_some() {
        true => (right, left),
        false => (left, right),
    };
    Some(format!("({} {name} {})", operand(first)?, operand(last)?))
}

/// What the driver is given a relation kept under `the` as, with a star where
/// every value is meant.
fn called(the: &str, many: bool) -> String {
    let name = short_of(the);
    match many {
        true => format!("{name}*"),
        false => name,
    }
}

/// The short name of a relation kept under `the`: one of syntax by the name it
/// is written by, any other by its attribute with no `.` in the domain, as a
/// claim refuses an attribute for a name, and in a way that tells every two
/// apart.
fn short_of(the: &str) -> String {
    match (the.strip_prefix(KEPT), the.split_once('/')) {
        (Some(name), _) => format!("{WRITTEN}{name}"),
        (None, Some((domain, name))) => {
            let domain = domain.replace('-', "-0").replace('.', "-1");
            // A claim's name holds no `--`, and an attribute's may.
            match name.contains("--") {
                true => format!("{domain}-2/{}", name.replace('-', "-0")),
                false => format!("{domain}/{name}"),
            }
        }
        (None, None) => the.to_string(),
    }
}

/// The text of what a relation of syntax holds. A tree with no variable is
/// stored as a constant, `(quote tree)`, and written after a backtick, as the
/// driver reads a tree. `None` where a name in it would be a variable there.
fn tree(value: &Value) -> Option<String> {
    match items(value).as_deref() {
        Some([opens, tree]) if word(opens) == Some(QUOTE) => {
            let written = text(tree).filter(|_| !holds_variable(tree))?;
            Some(format!("`{written}"))
        }
        _ => text(value),
    }
}

/// The text of what any other member names, or a side of a comparison.
/// Stored, a constant is quoted wherever it stands: one that is a value,
/// `[4 5]`, is written as the value, since [`stored`] takes no such tree
/// after a backtick or a quote. One that holds a list or a name, which no
/// value does unquoted, is a tree.
fn operand(value: &Value) -> Option<String> {
    tree(&unquoted(value).ok()?)
}

/// `value` with each value in it that is quoted as it is without the quote.
fn unquoted(value: &Value) -> Result<Value, Error> {
    let Value::Composite(held) = value else {
        return Ok(value.clone());
    };
    if let Some([opens, quoted]) = items(value).as_deref() {
        match word(opens) {
            Some(QUOTE) if is_plain(quoted) => return Ok(quoted.clone()),
            Some(QUOTE | QUASIQUOTE) => return Ok(value.clone()),
            _ => {}
        }
    }
    each(held, &mut |part| unquoted(part))
}

/// `held` with what `made` gives for each item, each member or the value of
/// each entry of it.
fn each(
    held: &Composite,
    made: &mut dyn FnMut(&Value) -> Result<Value, Error>,
) -> Result<Value, Error> {
    if held.is_map() {
        let entries: Result<Vec<_>, Error> = held
            .entries()
            .map(|(key, value)| Ok((key, made(&value)?)))
            .collect();
        return composite(Composite::map(entries?));
    }
    let parts: Result<Vec<_>, Error> = held.items().map(|part| made(&part)).collect();
    match (held.is_list(), held.is_tuple()) {
        (true, _) => list(parts?),
        (_, true) => composite(Composite::tuple(parts?)),
        _ => set(parts?),
    }
}

/// What a rule says that has no stored form of its own: see
/// [`quotes_a_value`].
const QUOTED_VALUE: &str = "a value written after `'`";

/// What an expansion says that has no stored form: see [`shape`].
const BETWEEN: &str = "an element with a part after its `... ?rest`, or a map with a variable for \
                       a key,";

/// What only an expansion says and has stored: see [`holds_marked`].
const MARKED: &str = "a value after a backtick that is no call and no set";

/// `held`, an element, a map or a value alone that an expansion has after a
/// backtick, as it is stored: with no backtick, which says no more there, and
/// with one before each call and each set in it. A part that names no variable
/// is a constant. `None` for what is said after a backtick alone.
fn shape(held: &Value) -> Result<Option<Value>, Error> {
    let marked = |mark: &str| list(vec![symbol(mark)?, held.clone()]).map(Some);
    let Value::Composite(parts) = held else {
        return Ok(Some(held.clone()));
    };
    if !holds_variable(held) {
        return marked(QUOTE);
    }
    let is_rest = |value: &Value| word(value) == Some(REST);
    let takes = |value: &Value| word(value).is_some() && holds_variable(value) && !is_rest(value);
    if parts.is_map() {
        let mut entries = Vec::new();
        for (key, value) in parts.entries() {
            let value = match is_rest(&key) {
                true => Some(value).filter(takes),
                false if holds_variable(&key) => None,
                false => shape(&value)?,
            };
            let Some(value) = value else {
                return Ok(None);
            };
            entries.push((key, value));
        }
        return composite(Composite::map(entries)).map(Some);
    }
    if !parts.is_tuple() {
        return marked(QUASIQUOTE);
    }
    let items: Vec<Value> = parts.items().collect();
    let mut shapes = Vec::with_capacity(items.len());
    for (at, item) in items.iter().enumerate() {
        let rest_ends = at + 2 == items.len() && items.last().is_some_and(takes);
        let shape = match is_rest(item) {
            true => rest_ends.then(|| item.clone()),
            false => shape(item)?,
        };
        let Some(shape) = shape else {
            return Ok(None);
        };
        shapes.push(shape);
    }
    composite(Composite::tuple(shapes)).map(Some)
}

/// Whether a value that is no call and no set stands after a backtick in
/// `value`, `{:at `[:p ?x]}`. Stored it would have none, and be another value.
fn holds_marked(value: &Value) -> bool {
    match (after_mark(value), value) {
        (Some((QUOTE, _)), _) => false,
        (Some((_, held)), _) => {
            !matches!(held, Value::Composite(held) if held.is_list() || held.is_set())
        }
        (None, Value::Composite(held)) => parts(held).iter().any(holds_marked),
        (None, _) => false,
    }
}

/// Whether a value stands after a quote in `value`, `'[4 5]`, or a form does
/// in a part of it that names no variable, `['(a 4) 5]`. A stored constant is
/// quoted as a whole, so the one would be stored as `[4 5]` and the other as
/// `'[(a 4) 5]`, which they do not equal.
fn quotes_a_value(value: &Value) -> bool {
    let Value::Composite(held) = value else {
        return false;
    };
    if let Some([opens, quoted]) = items(value).as_deref() {
        match word(opens) {
            Some(QUOTE) => return is_plain(quoted),
            Some(QUASIQUOTE) => return false,
            _ => {}
        }
    }
    parts(held).iter().any(quotes_a_value)
        || (!held.is_list() && holds_quote(value) && !names_a_variable(value))
}

/// What `held` holds: of a map its keys as well.
fn parts(held: &Composite) -> Vec<Value> {
    match held.is_map() {
        true => (held.entries())
            .flat_map(|(key, value)| [key, value])
            .collect(),
        false => held.items().collect(),
    }
}

/// What a quote or a backtick holds, with which it is.
fn after_mark(value: &Value) -> Option<(&'static str, Value)> {
    match items(value)?.as_slice() {
        [opens, held] if word(opens) == Some(QUOTE) => Some((QUOTE, held.clone())),
        [opens, held] if word(opens) == Some(QUASIQUOTE) => Some((QUASIQUOTE, held.clone())),
        _ => None,
    }
}

/// Whether a form stands after a quote or a backtick in `value`.
fn holds_quote(value: &Value) -> bool {
    after_mark(value).is_some()
        || matches!(value, Value::Composite(held) if parts(held).iter().any(holds_quote))
}

/// Whether `value` holds a variable or a blank, and not as data after a
/// quote.
fn names_a_variable(value: &Value) -> bool {
    match (after_mark(value), value) {
        (Some((QUOTE, _)), _) => false,
        (Some((_, held)), _) => holds_variable(&held),
        (None, Value::Composite(held)) => parts(held).iter().any(names_a_variable),
        (None, value) => holds_variable(value),
    }
}

/// Whether `value` holds no list and no name.
fn is_plain(value: &Value) -> bool {
    match value {
        Value::Composite(held) if held.is_map() => held
            .entries()
            .all(|(key, value)| is_plain(&key) && is_plain(&value)),
        Value::Composite(held) => !held.is_list() && held.items().all(|item| is_plain(&item)),
        value => word(value).is_none(),
    }
}

/// Whether a name in `value` is a variable, a blank or the rest after a
/// backtick.
fn holds_variable(value: &Value) -> bool {
    match value {
        Value::Composite(held) if held.is_map() => held
            .entries()
            .any(|(key, value)| holds_variable(&key) || holds_variable(&value)),
        Value::Composite(held) => held.items().any(|item| holds_variable(&item)),
        value => {
            word(value).is_some_and(|word| word.starts_with('?') || word == "_" || word == REST)
        }
    }
}

fn keyword(entity: &Entity) -> Option<&str> {
    entity.as_str().strip_suffix(':')
}

/// The text a value of a stored rule is written as. `None` for one that has
/// none, or whose text would be read as something else.
fn text(value: &Value) -> Option<String> {
    let run = |held: &Composite| -> Option<String> {
        let parts: Option<Vec<String>> = held.items().map(|part| text(&part)).collect();
        Some(parts?.join(" "))
    };
    let written = match value {
        Value::Composite(held) if held.is_map() => {
            let mut parts = Vec::new();
            let mut rest = None;
            for (key, value) in held.entries() {
                match &key {
                    Value::String(name) => {
                        let key = match is_name(name) {
                            true => format!(":{name}"),
                            false => Syntax::Constant(key.clone()).printed().ok()?,
                        };
                        parts.push(format!("{key} {}", text(&value)?));
                    }
                    key if word(key) == Some(REST) => {
                        rest = Some(format!("{REST} {}", text(&value)?));
                    }
                    // A variable, or a blank.
                    key => parts.push(format!("{} {}", text(key)?, text(&value)?)),
                }
            }
            parts.extend(rest);
            return Some(format!("{{{}}}", parts.join(" ")));
        }
        Value::Composite(held) if held.is_set() => {
            let member = |value: &Value| match items(value)?.as_slice() {
                [opens, taken] if word(opens) == Some(REST) => {
                    Some(format!("{REST} {}", text(taken)?))
                }
                _ => None,
            };
            let parts: Option<Vec<String>> = held
                .items()
                .map(|value| member(&value).or_else(|| text(&value)))
                .collect();
            return Some(format!("#{{{}}}", parts?.join(" ")));
        }
        Value::Composite(held) if held.is_tuple() => return Some(format!("[{}]", run(held)?)),
        Value::Composite(held) => {
            let items = items(value)?;
            return match items.as_slice() {
                [] => None,
                [opens, taken] if word(opens) == Some(QUASIQUOTE) => {
                    Some(format!("`{}", text(taken)?))
                }
                _ => Some(format!("({})", run(held)?)),
            };
        }
        Value::Symbol(symbol) => symbol.as_str().trim_start_matches('/').to_string(),
        value => Syntax::Constant(value.clone()).printed().ok()?,
    };
    let same = word(value) == Some(REST)
        || matches!(read(&written).as_deref(), Ok([form]) if data(form).as_ref() == Ok(value));
    same.then_some(written)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    /// A rule as a peer may store it: not asked whether the driver reads it.
    fn peers(text: &str) -> Result<SyntaxRule, Error> {
        let read = lower::read(&one(text)?, &phase::Words::new())?;
        defined(&read, &attributes(&[]))
    }

    /// A stored rule holds a form as the value the form is anywhere else
    /// ([`Syntax::value`]).
    #[dialog_common::test]
    fn it_stores_a_form_as_the_value_it_is() -> Result<(), Error> {
        for text in [
            "(app/greet ?who \"Hello\" 1 1.5 -2 true :open item:1 _)",
            "(f [1 (g ?x)] {:a 1 \"b c\" 2 ?key 3} #{1 (g ?x)} #{} {})",
            "(f ... ?rest)",
            "[?first ... ?between ?last]",
            "(f #{... (g ?x) ... ?rest} {:a ?a ... ?others})",
            "(f {:of ?x :a 1})",
            "((f 1) 2)",
        ] {
            assert_eq!(data(&one(text)?.form())?, one(text)?.value()?, "{text}");
        }
        Ok(())
    }

    /// Each thing a rule may say that the engine does not take yet, one of
    /// `design/macros/engine-gaps.md`: refused where a rule that says it is
    /// written, and one a peer stored is left out by itself, with why, where
    /// the other rules are read.
    #[dialog_common::test]
    fn it_leaves_out_a_peers_rule_that_the_engine_cannot_say() -> Result<(), Error> {
        let good = "(deduce {:when   #{(?f :syntax-form `(app/greet ?who))}
                             :assert #{(?f :syntax-expansion* `(app/met ?who))}})";
        for (when, assert) in [
            ("(app/two (in {:a (option [?a ?b])}))", "(app/out)"),
            (
                "(app/any 1 {?key ?value ... ?rest})",
                "(app/out ?key ?value {... ?rest})",
            ),
            ("(app/each ?x ... {:a ?a ... _})", "(app/out ?x [... ?a])"),
            ("(app/set #{... {:a ?a ... _}})", "(app/out #{... ?a})"),
            (
                "(app/set #{... (in #{... ?a}) ... ?rest})",
                "(app/out #{... ?rest})",
            ),
        ] {
            let text = format!(
                "(deduce {{:when #{{(?f :syntax-form `{when})}}
                          :assert #{{(?f :syntax-expansion* `{assert})}}}})"
            );
            let refused = stored(&one(&text)?, &[]).map(|_| ());
            assert!(
                matches!(&refused, Err(Error::Refused(why)) if why.contains("not yet supported on the engine")),
                "{when}: {refused:?}"
            );
            let (good, odd) = (peers(good)?, peers(&text)?);
            let mut alone = BTreeMap::new();
            let (rules, beside) = together(vec![&good, &odd], &mut alone)?;
            assert!(beside.is_empty(), "{when}: {beside:?}");
            assert!(
                matches!(alone.get(odd.entity()), Some(Some(why)) if why.contains("not yet supported on the engine")),
                "{when}: {alone:?}"
            );
            assert_eq!(alone.get(good.entity()), Some(&None), "{when}");
            assert_eq!(rules.told(), [good.entity().clone()], "{when}");
        }
        Ok(())
    }
}
