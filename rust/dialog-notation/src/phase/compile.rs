//! Compiling: a primitive `deduce` or `induce` to the rules and facts
//! Dialog-DB runs (`guide/src/definitions.md`, "The way down").
//!
//! Each fact of the form is put as the engine reads one, an attribute
//! premise of its relation, and each formula and constraint as its
//! proposition, a record standing in the cell it was written in. A
//! form is one engine rule: every fact it asserts and retracts is a
//! write of it, each about its own entity and landing in the layer its
//! fact names (`rust/dialog-query/src/rule/write.rs`, body format 6),
//! built over the premises ([`crate::compile::rule_of`]).
//!
//! What lives here and nowhere else:
//!
//! - **A send as data.** A send's entity is derived in its `:when`
//!   ([`super::claim::invocation`]); where that derivation is all a
//!   write's premises are and it derives from constants alone, the
//!   entity is worked out here by the engine's own `entity-from`
//!   (`dialog_query::formula::entity::record`), and the write is made once, as any
//!   write of data is: a rule of no fact premise would never be woken.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use dialog_corpus::tree::{APPROVED_WITH, is_answered};
use dialog_corpus::{Entity, Relation, Value};
use dialog_query::definition::{
    Definition as Defines, Lowered, Member, Premise as Whether, The as Reads,
};
use dialog_query::rule::canonical::{Label, Trigger};
use dialog_query::rule::{DeductiveRule, InductiveRule};

use crate::Error;
use crate::compile::{Defined, ENGINE_FORMULAS, Step, Written};
use crate::primitive::{self, Keyed};
use crate::syntax::{self, Parameters, Syntax};
use crate::view::shape::{self, ShapeError, spread};

use super::core::Kind;
use super::defined::defined;
use super::primitive::{Definition, Fact, Premise, Selector, The};
use super::{arguments, claim, keyword, member, option, typed};

/// What a primitive form compiles to.
#[derive(Debug, Clone)]
pub struct Compiled {
    /// The rules and facts, in order.
    pub steps: Vec<Step>,
    /// The `:name` of a `deduce`: a concept's is named by its relation.
    /// It is kept out of what the rule is. An `induce` has none
    /// ([`Error::NameWithin`]).
    pub name: Option<Syntax>,
    /// The `:description`.
    pub description: Option<String>,
}

/// Compile `definition`. How many values a read gives of its subject is
/// what the read says, `claim-one` or `claim-many`, whatever is claimed of
/// its relation: one relation may be claimed both ways.
pub fn compile(definition: &Definition) -> Result<Compiled, Error> {
    compile_with(definition, &Shapes::new(), Lowers::Now)
}

/// The rules whose value is structured, by their relation: what a rule
/// that reads one's value and places it in its own calls.
pub(crate) type Shapes = std::collections::BTreeMap<String, crate::view::shape::Shaped>;

/// When the levels of a shape are lowered, to find whether they can be
/// ([`Shaped::lowerable`](crate::view::shape::Shaped::lowerable)).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Lowers {
    /// As it is compiled, which refuses one that cannot be.
    Now,
    /// By the caller, of what it draws: a shape placed in another is drawn by
    /// the levels of that one alone.
    #[cfg(feature = "repository")]
    Later,
}

/// Compile `definition`, a read of a relation of `shapes` placed whole in
/// its value a call of that rule.
pub(crate) fn compile_with(
    definition: &Definition,
    shapes: &Shapes,
    lowers: Lowers,
) -> Result<Compiled, Error> {
    let description = described(definition);
    let name = definition.key("name").cloned();
    // A relation read `:in` a layer nothing else binds is read in every
    // layer, one value a layer: many a subject, star or none (R45). The
    // shape's own count of a read (`view::shape::one`) takes the read so,
    // premise by premise, for a view and for `singular` alike.
    if let Some(shaped) = shaped(definition, shapes, lowers)? {
        return Ok(Compiled {
            steps: vec![Step::Shaped(Box::new(shaped))],
            name,
            description,
        });
    }
    if let Some(repeat) = definition
        .when
        .iter()
        .map(Premise::form)
        .chain(definition.assert.iter().filter_map(|fact| {
            // What only counts is a condition of its own, and so is a list
            // beside another fact ([`grouped`]).
            let lists = spread::collapsed(&fact.form()).is_ok_and(|head| lists(&head));
            (lists && listed(definition, fact).is_none()).then(|| fact.form())
        }))
        .find_map(|form| spread_in(&form))
    {
        return Err(Error::Unsupported(format!(
            "{} repeats once per row its premises match, in a premise: a value that \
             repeats is written in the rule's head, `(rule (?l :app/list {{:html [:ul ... \
             (list [:li ?title] :by ?at)]}}) …)`, and kept as the shape of that value. A `view` puts its \
             markup there as it is expanded",
            spread::said(&repeat)
        )));
    }
    let steps = ordinary(definition)?;
    Ok(Compiled {
        steps,
        name,
        description,
    })
}

/// The `:description` written on `definition`.
fn described(definition: &Definition) -> Option<String> {
    match definition.key("description") {
        Some(Syntax::Constant(Value::String(text))) => Some(text.clone()),
        _ => None,
    }
}

/// The rules `definition` compiles to where its value is kept as no shape.
fn ordinary(definition: &Definition) -> Result<Vec<Step>, Error> {
    let description = described(definition);
    singular(definition)?;
    dialog_owned(definition)?;
    let label = label(definition)?;
    let grouped = grouped(definition)?;
    let mut sent = sent(definition)?;
    if grouped.is_some() {
        // A value that is no count, but holds one, says a fact no engine rule
        // concludes: what it holds stands in the place of the count here, and
        // the rule is the one that gathers.
        let list = |fact: &Fact| listed(definition, fact);
        let lists = sent.assert.iter().any(|fact| list(fact).is_some());
        // The engine picks beside variables alone.
        let picks = sent.assert.iter().any(|fact| {
            let mut heads = Heads::default();
            heads.apart(&fact.is);
            list(fact).is_none() && !heads.picked.is_empty()
        });
        for fact in &mut sent.assert {
            if let Some(value) = list(fact) {
                fact.is = ungathered(&value);
                let mut shows = Vec::new();
                fact.is.variables(&mut shows);
                if picks && let Some(shown) = shows.pop() {
                    fact.is = Syntax::Variable(shown);
                }
            } else if let Some(gather) = spread::Gather::node(&fact.is).filter(|_| lists) {
                // A count can't stand beside a value the engine finds no
                // variable in.
                fact.is = match spread::Gather::of(&gather) {
                    Some(spread::Gather::Count) => Syntax::Constant(Value::UnsignedInt(0)),
                    _ if picks => super::set(Vec::new()),
                    _ => super::set(vec![ungathered(&gather)]),
                };
            } else if spread::Gather::node(&fact.is).is_none() {
                fact.is = ungathered(&fact.is);
            }
        }
    }
    let mut steps = rules(&sent, description.as_deref(), label)?;
    let mut deduced = steps.iter_mut().filter_map(|step| match step {
        Step::Deduce(rule) => Some(rule),
        _ => None,
    });
    if let (Some(rule), None, Some(grouped)) = (deduced.next(), deduced.next(), grouped) {
        **rule = grouped;
    }
    let folds = folds(definition)?;
    for step in &mut steps {
        match step {
            Step::Deduce(rule) => gathering(rule, &folds)?,
            Step::Induce(rule) => gathering(rule, &folds)?,
            _ => {}
        }
    }
    for step in &steps {
        match step {
            // One that no definition says is the lowering's own, and no branch
            // stores it.
            Step::Deduce(rule) if rule.named_definition().is_some() => {
                let read = DeductiveRule::restore(&rule.stored());
                let read = read.map_err(|error| error.to_string());
                kept(&rule.this(), read.map(|read| read.this()))?;
            }
            Step::Induce(rule) => {
                let read = InductiveRule::restore(&rule.stored());
                let read = read.map_err(|error| error.to_string());
                kept(&rule.this(), read.map(|read| read.this()))?;
            }
            _ => {}
        }
    }
    Ok(steps)
}

/// The rule `definition` is, a deduction whose facts count, `(count ?x)`, or
/// gather a set, `(distinct ?x)`: each is a query of its own over the premises
/// that lead to `?x`, one value for each value of what its fact names beside,
/// and 0 or the empty set where it finds nothing. `None` where none does.
///
/// A fact that picks the greatest or the least, `(max ?p)`, is there of what
/// has one alone. Where what is counted leads to `?p` as well, so is each of
/// them, and the engine folds the two as one.
fn grouped(definition: &Definition) -> Result<Option<Defined<DeductiveRule>>, Error> {
    // A fold a premise reads is asked of what other premises find.
    let is_fold =
        |fact: &Fact| matches!(&fact.the, The::Attribute(the) if super::fold::is_folded(the));
    if definition.kind != Kind::Deduce || definition.assert.iter().any(is_fold) {
        return Ok(None);
    }
    let mut heads = Heads::default();
    let mut facts = definition.assert.clone();
    // What each fact names beside what it counts, and which counts it holds.
    let mut groups: Vec<(BTreeSet<String>, BTreeSet<usize>)> = Vec::new();
    for fact in &mut facts {
        heads.held.clear();
        // What a list shows beside its rows is told by what the list is of.
        fact.is = match listed(definition, fact) {
            Some(value) => heads.gathered(value),
            None => heads.apart(&fact.is),
        };
        for tree in [&fact.of, &fact.layer] {
            tree.variables(&mut heads.group);
        }
        if let The::Entry { key, .. } = &fact.the {
            key.variables(&mut heads.group);
        }
        groups.push((heads.group.drain(..).collect(), heads.held.clone()));
    }
    if heads.counted.is_empty() {
        return Ok(None);
    }
    let premises = engine_premises(definition)?;
    let mut whole = premises.clone();
    whole.extend(definition.assert.iter().map(|fact| fact.is.clone()));
    let mut given = crate::view::stored::Given::default();
    let mut counted = |group: BTreeSet<String>, held: &BTreeSet<usize>| {
        let group = crate::view::shape::placed(group, &[], &premises, &whole);
        let group: Vec<Syntax> = group.into_iter().map(Syntax::Variable).collect();
        let entries = held.iter().map(|at| {
            let (name, gather) = &heads.counted[*at];
            let name = Syntax::Constant(Value::String(name.clone()));
            (name, gather.clone())
        });
        let value = Syntax::Map(entries.collect());
        let subject = match group.as_slice() {
            [one] => one.clone(),
            _ => Syntax::Tuple(group),
        };
        // A count of nothing is `0`, so what it is of has to be said apart. There
        // is no greatest of nothing: where all are such, what leads to them says
        // it.
        let elects = |at: &usize| {
            spread::Gather::of(&heads.counted[*at].1).is_some_and(spread::Gather::elects)
        };
        let elected = held.iter().all(elects);
        let mut read = premises.clone();
        let shaped = loop {
            let refused = match counts_over(&subject, &value, &read) {
                Ok(shaped) => break shaped,
                Err(refused) => refused,
            };
            let root = match &refused {
                shape::ShapeError::Unrooted { free, .. } if elected => shape::root(&read, free),
                _ => None,
            };
            match root.filter(|root| !read.contains(root)) {
                Some(root) => read.push(root),
                None => return Err(shape::explained(refused, &value, &premises).into()),
            }
        };
        crate::view::stored::gathers(&shaped, &mut given)
    };
    // What a fact counts is told by what that fact names beside, and the rule
    // holds of what all of them name.
    let mut each: BTreeMap<BTreeSet<String>, BTreeSet<usize>> = BTreeMap::new();
    for (group, held) in &groups {
        if !held.is_empty() {
            each.entry(group.clone()).or_default().extend(held);
        }
    }
    let mut of_all: BTreeSet<String> = groups.iter().flat_map(|(group, _)| group.clone()).collect();
    // Beside a list, what is picked by is read for that alone.
    let lists = facts.len() > 1
        && heads
            .counted
            .iter()
            .any(|(_, held)| spread::Gather::of(held).is_none());
    if lists {
        of_all.extend(heads.picked.iter().cloned());
    }
    let (mut when, mut beside, mut within) = (None, Vec::new(), Vec::new());
    let mut gives: BTreeMap<BTreeSet<String>, BTreeMap<String, Syntax>> = BTreeMap::new();
    for (group, held) in each {
        let made = counted(group.clone(), &held)?;
        if group == of_all {
            when = Some(made.when);
        }
        beside.extend(made.beside);
        within.extend(made.within);
        let names = held.iter().map(|at| heads.counted[*at].0.clone());
        gives.insert(group, names.zip(made.gives).collect());
    }
    let mut when = match when {
        Some(when) => when,
        // One that gathers what another fact names reads nothing the rule
        // doesn't read for that one.
        None => {
            let apart = |at: &usize| {
                let mut of = Vec::new();
                heads.counted[*at].1.variables(&mut of);
                of.iter().all(|name| !of_all.contains(name))
            };
            let held = (0..heads.counted.len()).filter(apart).collect();
            counted(of_all.clone(), &held)?.when
        }
    };
    let mut read = Vec::new();
    when.iter().for_each(|form| form.variables(&mut read));
    if heads.picked.iter().any(|name| !read.contains(name)) {
        return Ok(None);
    }
    when.extend(beside);
    for (fact, (group, _)) in facts.iter_mut().zip(&groups) {
        let Some(gives) = gives.get(group) else {
            continue;
        };
        fact.is = crate::pattern::replaced(&fact.is, gives);
        // The engine picks beside variables alone.
        let word = fact.is.applies();
        let picks = word.is_some_and(|word| primitive::FOLDS.contains(&word));
        if lists && !heads.picked.is_empty() && !picks && !matches!(fact.is, Syntax::Variable(_)) {
            let value = Syntax::Variable(syntax::tagged("listed", &when.len().to_string()));
            when.push(engine_premise(&Premise::Constraint {
                left: value.clone(),
                name: "=".into(),
                right: std::mem::replace(&mut fact.is, value),
            })?);
        }
    }
    let made = super::defined::gathering(&when, within, &facts, given.taken)?;
    crate::view::stored::deduced(made).map(Some)
}

/// What `value` of `subject` gathers over `premises`, in its parts.
fn counts_over(
    subject: &Syntax,
    value: &Syntax,
    premises: &[Syntax],
) -> Result<shape::Shaped, shape::ShapeError> {
    let (shown, read, needed) =
        shape::elided(subject, value, premises.to_vec(), shape::For::Rules)?;
    let beside = shape::Beside {
        needed,
        ..Default::default()
    };
    shape::Shaped::new("app/counted", subject, &shown, read, &beside)
}

/// The value of `fact`, which `definition` deduces beside another, where it
/// lists rows: what it lists is a condition of its own, as a count is. That of
/// a page is not, which is drawn by its shape.
fn listed(definition: &Definition, fact: &Fact) -> Option<Syntax> {
    let beside = definition.kind == Kind::Deduce && definition.assert.len() > 1;
    if !beside || shape::is_view(&fact.is) {
        return None;
    }
    spread::collapsed(&fact.is).ok().filter(lists)
}

/// `value` with what each count, set and list in it is of in its place.
fn ungathered(value: &Syntax) -> Syntax {
    if let Some((row, _)) = spread::parts(value).filter(|_| spread::Gather::of(value).is_none()) {
        return ungathered(row);
    }
    if let Some(Syntax::Application(_, held)) = spread::Gather::node(value) {
        return held.items[0].clone();
    }
    // A set gathered among other members is one member of it here.
    if let Some(set) =
        crate::pattern::rest_of(value).filter(|set| spread::Gather::node(set).is_some())
    {
        return ungathered(set);
    }
    // The greatest and the least gather as a part of a value alone.
    let part = |held: &Syntax| match spread::Gather::elected(held) {
        Some(gather) => ungathered(&gather),
        None => ungathered(held),
    };
    match value {
        Syntax::Map(entries) => Syntax::Map(
            (entries.iter())
                .map(|(key, held)| (key.clone(), part(held)))
                .collect(),
        ),
        Syntax::Tuple(items) => Syntax::Tuple(items.iter().map(part).collect()),
        other => other.clone(),
    }
}

/// What the facts of a rule say of what its premises find.
#[derive(Default)]
struct Heads {
    /// Each count and set they hold, once, beside the variable that stands in
    /// its place.
    counted: Vec<(String, Syntax)>,
    /// Which of them the fact being read holds.
    held: BTreeSet<usize>,
    /// The variables it names beside those.
    group: Vec<String>,
    /// The variables of what they pick by, `?p` of `(max ?p)`, or add up.
    picked: Vec<String>,
}

impl Heads {
    /// The variable that stands in the place of `gather`.
    fn gathered(&mut self, gather: Syntax) -> Syntax {
        let known = self.counted.iter().position(|(_, held)| *held == gather);
        let at = known.unwrap_or(self.counted.len());
        if known.is_none() {
            let name = syntax::tagged("counted", &at.to_string());
            self.counted.push((name, gather));
        }
        self.held.insert(at);
        Syntax::Variable(self.counted[at].0.clone())
    }

    /// `value` with a variable in the place of each count and set, and of each
    /// greatest and least a field of it is. One that is the whole value is
    /// picked by the engine.
    fn apart(&mut self, value: &Syntax) -> Syntax {
        match value {
            Syntax::Map(entries) => {
                let held = entries.iter();
                Syntax::Map(
                    held.map(|(key, held)| (key.clone(), self.part(held)))
                        .collect(),
                )
            }
            Syntax::Tuple(items) => {
                Syntax::Tuple(items.iter().map(|item| self.part(item)).collect())
            }
            other => self.apart_whole(other),
        }
    }

    /// [`Self::apart`] of a field of a record or an item of a list.
    fn part(&mut self, held: &Syntax) -> Syntax {
        match spread::Gather::elected(held) {
            Some(gather) => self.gathered(gather),
            None => self.apart(held),
        }
    }

    fn apart_whole(&mut self, value: &Syntax) -> Syntax {
        if let Some(gather) = spread::Gather::node(value) {
            return self.gathered(gather);
        }
        if value
            .applies()
            .is_some_and(|word| primitive::FOLDS.contains(&word))
        {
            value.variables(&mut self.picked);
            return value.clone();
        }
        match value {
            Syntax::Application(operator, operand) if !super::is_data(value) => {
                Syntax::Application(
                    operator.clone(),
                    Parameters {
                        items: operand.items.iter().map(|item| self.apart(item)).collect(),
                        terms: operand
                            .terms
                            .iter()
                            .map(|(name, term)| (name.clone(), self.apart(term)))
                            .collect(),
                    },
                )
            }
            other => {
                other.variables(&mut self.group);
                other.clone()
            }
        }
    }
}

/// The premises of `definition`, each as the engine reads one.
fn engine_premises(definition: &Definition) -> Result<Vec<Syntax>, Error> {
    let mut keys = Keys::default();
    let mut premises = Vec::new();
    for premise in &definition.when {
        premises.push(match premise {
            Premise::Fact(fact) => engine_read(&keys.apart(fact))?,
            other => engine_premise(other)?,
        });
    }
    for premise in &definition.unless {
        let read = premise.iter().map(absent_read).collect::<Result<_, _>>()?;
        premises.push(super::apply("unless", vec![one_read(read)?]));
    }
    Ok(premises)
}

/// The key a rule's form holds the rules of the folds its premises read under
/// ([`super::fold`]): a rule is stored whole, and what its premises fold is
/// part of it.
pub(crate) const FOLDS: &str = "folds";

/// Whether `form` is a rule, `deduce` or `induce`.
pub(crate) fn is_rule(form: &Syntax) -> bool {
    matches!(form.applies(), Some("deduce" | "induce"))
}

/// `form`, a rule, with the rules `folds` of what its premises fold in it.
pub(crate) fn with_folds(form: &Syntax, folds: &[Syntax]) -> Result<Syntax, Error> {
    let mut definition = Definition::read(form).map_err(|(_, error)| error)?;
    let folds = Syntax::Tuple(folds.to_vec());
    definition.keys.push((FOLDS.into(), folds));
    Ok(definition.form())
}

/// The rules `definition` holds of what its premises fold, by the relation
/// each premise reads one by.
fn folds(definition: &Definition) -> Result<BTreeMap<Relation, Defines>, Error> {
    let Some(Syntax::Tuple(forms)) = definition.key(FOLDS) else {
        return Ok(BTreeMap::new());
    };
    let mut folds = BTreeMap::new();
    for form in forms {
        let fold = Definition::read(form).map_err(|(_, error)| error)?;
        if let [
            Fact {
                the: The::Attribute(the),
                ..
            },
        ] = fold.assert.as_slice()
            && let Ok(the) = the.parse()
        {
            folds.insert(the, defined(&fold)?);
        }
    }
    Ok(folds)
}

/// A rule the engine runs, made of its definition.
pub(crate) trait Whole: Sized {
    fn of(definition: &Defines) -> Result<Self, Error>;
}

impl Whole for DeductiveRule {
    fn of(definition: &Defines) -> Result<Self, Error> {
        match definition.lower() {
            Ok(Lowered::Deduce(rule)) => Ok(*rule),
            Ok(Lowered::Induce(_)) => Err(Error::Refused("it writes, and deduces nothing".into())),
            Err(error) => Err(Error::Refused(error.to_string())),
        }
    }
}

impl Whole for InductiveRule {
    fn of(definition: &Defines) -> Result<Self, Error> {
        match definition.lower() {
            Ok(Lowered::Induce(rule)) => Ok(*rule),
            Ok(Lowered::Deduce(_)) => Err(Error::Refused("it deduces, and writes nothing".into())),
            Err(error) => Err(Error::Refused(error.to_string())),
        }
    }
}

/// `rule` with what its premises read of `folds` gathered by itself.
fn gathering<R: Whole>(
    rule: &mut Defined<R>,
    folds: &BTreeMap<Relation, Defines>,
) -> Result<(), Error> {
    if !folds.is_empty()
        && let Some(written) = rule.definition.take()
    {
        let whole = written.gathering(folds);
        split(&whole)?;
        rule.rule = R::of(&whole)?;
        rule.definition = Some(whole);
    }
    Ok(())
}

/// Refuse `rule` where it still reads a fold that is stored nowhere, so that
/// it would find nothing for good.
fn split(rule: &Defines) -> Result<(), Error> {
    let when = match rule {
        Defines::Deduce(rule) => &rule.when,
        Defines::Induce(rule) => &rule.when,
    };
    let folded = |premise: &Whether| {
        matches!(premise, Whether::Fact(fact)
            if matches!(&fact.the, Reads::Relation(the) if super::fold::is_folded(&the.to_string())))
    };
    match when.iter().flat_map(Member::premises).any(folded) {
        true => Err(Error::Unsupported(
            "what a condition names of all that others find is read in a way that no one rule \
             says: conclude it in a rule of its own, and read what that concludes"
                .into(),
        )),
        false => Ok(()),
    }
}

/// Refuse the rule `entity` where `read`, what the body a branch would store
/// of it reads back as, is another rule or none ([`Error::Unkept`]): a commit
/// refuses it, and a branch that holds it sets it aside.
fn kept(entity: &Entity, read: Result<Entity, String>) -> Result<(), Error> {
    let found = match read {
        Ok(read) if read == *entity => return Ok(()),
        Ok(read) => read.to_string(),
        Err(reason) => format!("no rule ({reason})"),
    };
    Err(Error::Unkept(entity.to_string(), found))
}

/// Refuse a write, asserted or retracted by an `induce` or at the top
/// level, of an attribute Dialog-DB keeps for itself
/// ([`Error::DialogOwned`]), as the engine's own predicate says, and a
/// rule's body (`dialog.rule/source`), which a document writes with
/// `deduce` or `induce` alone: what the check accepts, the commit takes. An entry keyed by a variable writes
/// any attribute of its domain, and is refused where the domain holds
/// any the engine keeps. A deduction's head is held to the same: what it
/// concludes every reader of the relation sees, so one concluding
/// `dialog.rule/invalid` would forge the reports a branch answers of its
/// rules. In every layer, a session layer's included, where a branch keeps
/// what it set aside (`dialog.rule/set-aside`).
///
/// An `induce` invokes the commands the engine answers for anyone
/// ([`is_answered`]), a probe and a fetch of a node, into the channel, where
/// the engine takes them. It asserts one, by its attribute: a retraction
/// invokes nothing, and an entry of a dictionary over the domain,
/// `{"node" ?n}`, is no command. Nothing else of `dialog.` is written there,
/// nor these by anything else.
fn dialog_owned(definition: &Definition) -> Result<(), Error> {
    let invoked = |fact: &Fact| {
        definition.kind == Kind::Induce
            && matches!(&fact.the, The::Attribute(attribute) if is_answered(attribute))
            && fact.layer.as_label() == Some(primitive::CHANNEL)
    };
    let asserted = definition.assert.iter().map(|fact| (fact, invoked(fact)));
    let retracted = definition.retract.iter().map(|fact| (fact, false));
    for (fact, invokes) in asserted.chain(retracted) {
        let attribute = match &fact.the {
            The::Attribute(attribute) => attribute.clone(),
            The::Entry {
                domain,
                key: Syntax::Constant(Value::String(name)),
                ..
            } => format!("{domain}/{name}"),
            // No stored name begins with `_`: it stands for a name the
            // engine keeps no carve-out for.
            The::Entry { domain, .. } => format!("{domain}/_"),
            The::Variable(_) => continue,
        };
        // What the notation derives under its own namespace, a field a
        // concept elects, is its own rule's conclusion, and stored by none.
        let notation = definition.kind == Kind::Deduce
            && attribute
                .strip_prefix(dialog_query::notation::NAMESPACE)
                .is_some_and(|rest| rest.starts_with('.'));
        if crate::compile::writes_into_dialog(&attribute) && !notation && !invokes {
            return Err(Error::DialogOwned(attribute));
        }
        // That two rules are approved together is a member's to write,
        // and no rule's to conclude.
        if attribute == APPROVED_WITH && matches!(definition.kind, Kind::Deduce | Kind::Induce) {
            return Err(Error::Approves);
        }
    }
    Ok(())
}

/// Whether the variable `name` stands in the premise `tree`, where it may be
/// given a value: under `unless` it is not.
fn holds(tree: &Syntax, name: &str) -> bool {
    if tree.applies() == Some("unless") {
        return false;
    }
    let mut names = Vec::new();
    tree.variables(&mut names);
    names.iter().any(|held| held == name)
}

/// Refuse a deduction of a relation holding one value a subject whose
/// one definition would give a subject several candidates: a head field
/// its premises do not determine from the subject and its layer is
/// [`ShapeError::Undetermined`], as it is for a view, which is such a rule;
/// an entry of a keyed collection has its key beside them, and is
/// [`ShapeError::UndeterminedEntry`]. Its candidates would be several
/// winners of one definition, where the author meant one: an election or
/// an aggregate in the head says which. An `induce`'s head is asked the
/// same of what its command brings ([`several`]), and only where its text is checked: one that is stored
/// writes, once a match, and two writes of one cell in one commit are
/// settled by that commit's election, the same on every replica.
fn singular(definition: &Definition) -> Result<(), Error> {
    if definition.kind != Kind::Deduce {
        return Ok(());
    }
    let premises = read(definition)?;
    for fact in &definition.assert {
        if fact.selector != Selector::One {
            continue;
        }
        // An entry of a keyed collection is one value a key.
        let mut given = vec![&fact.of, &fact.layer];
        let entry = match &fact.the {
            The::Entry { key, .. } => {
                given.push(key);
                true
            }
            _ => false,
        };
        let hole = shape::undetermined(&given, &fact.is, &premises);
        match hole {
            Some(hole) if entry => return Err(ShapeError::UndeterminedEntry(hole).into()),
            Some(hole) if spread::taken(&fact.is).contains(&hole.as_str()) => {
                return Err(ShapeError::Scattered(hole).into());
            }
            // One no condition gives a value has none, not several, which the
            // engine refuses.
            Some(hole) if !premises.iter().any(|premise| holds(premise, &hole)) => {}
            Some(hole) => {
                let refused = match picked_whole(&fact.is) {
                    Some((gather, pick)) => {
                        ShapeError::Unpicked(hole, gather.to_string(), pick.to_string())
                    }
                    None => ShapeError::Undetermined(hole),
                };
                return Err(refused.into());
            }
            None => {}
        }
    }
    Ok(())
}

/// Whether a part of `value` is the greatest or the least of something: a field
/// of a record or an item of a list, however deep. `(max ?age)` by itself is
/// none, which the engine picks by.
fn elects_within(value: &Syntax) -> bool {
    let part = |held: &Syntax| spread::Gather::elected(held).is_some() || elects_within(held);
    match value {
        Syntax::Map(entries) => entries.iter().any(|(_, held)| part(held)),
        Syntax::Tuple(items) => items.iter().any(part),
        _ => false,
    }
}

/// The one field of the record `value` that is the greatest or the least of
/// something, and the record picked whole by it, `(max {:age ?age :name ?name}
/// :by ?age)`. `None` where there is no such field, or where another gathers too
/// and is none of what a record picks.
fn picked_whole(value: &Syntax) -> Option<(&Syntax, Syntax)> {
    let Syntax::Map(entries) = value else {
        return None;
    };
    let gathers = |held: &Syntax| {
        spread::Gather::elected(held).is_some() || spread::Gather::node(held).is_some()
    };
    let mut gathered = entries.iter().filter(|(_, held)| gathers(held));
    let (Some((_, gather)), None) = (gathered.next(), gathered.next()) else {
        return None;
    };
    let word = gather
        .applies()
        .filter(|word| primitive::FOLDS.contains(word))?;
    let by = gather.operand()?.items.first()?;
    let record = entries.iter().map(|(key, held)| {
        let held = if held == gather { by } else { held };
        (key.clone(), held.clone())
    });
    let items = vec![
        Syntax::Map(record.collect()),
        super::keyword("by"),
        by.clone(),
    ];
    Some((gather, super::apply(word, items)))
}

/// The premises of `definition` as the engine reads them.
fn read(definition: &Definition) -> Result<Vec<Syntax>, Error> {
    let mut keys = Keys::default();
    (definition.when.iter())
        .map(|premise| match premise {
            Premise::Fact(fact) => engine_read(&keys.apart(fact)),
            other => engine_premise(other),
        })
        .collect()
}

/// The facts a rule asserts under a name with no star, which says one value,
/// and gives several values of each time it is fired, by their place in
/// `:assert`.
#[derive(Debug, Default)]
pub(crate) struct Several {
    /// A variable that what is given of the fact does not determine
    /// ([`shape::undetermined`]).
    pub(crate) undetermined: Vec<(usize, String)>,
    /// A fact that says another constant than one before it does.
    pub(crate) constants: Vec<(usize, usize)>,
}

/// What `definition` asserts several values of under a name for one, judged as a
/// deduction's head is ([`singular`]), with what a command brings given beside the
/// subject: each command is one, and the rule fires for each.
pub(crate) fn several(definition: &Definition) -> Result<Several, Error> {
    let mut several = Several::default();
    let mut asserted: Vec<(usize, &Fact)> = Vec::new();
    for (at, fact) in definition.assert.iter().enumerate() {
        if fact.selector != Selector::One {
            continue;
        }
        let other = asserted.iter().find(|(_, other)| {
            (&other.the, &other.of, &other.layer) == (&fact.the, &fact.of, &fact.layer)
                && matches!((&other.is, &fact.is), (Syntax::Constant(one), Syntax::Constant(two)) if one != two)
        });
        several
            .constants
            .extend(other.map(|(other, _)| (*other, at)));
        asserted.push((at, fact));
    }
    if definition.kind != Kind::Induce || asserted.is_empty() {
        return Ok(several);
    }
    let premises = read(definition)?;
    let commands: Vec<&Syntax> = (definition.when.iter())
        .filter_map(|premise| match premise {
            Premise::Fact(fact) if super::resolve::is_channel(&fact.layer) => Some(fact),
            _ => None,
        })
        .flat_map(|fact| [&fact.of, &fact.is])
        .collect();
    for (at, fact) in asserted {
        let mut given = commands.clone();
        given.extend([&fact.of, &fact.layer]);
        if let The::Entry { key, .. } = &fact.the {
            given.push(key);
        }
        let hole = shape::undetermined(&given, &fact.is, &premises);
        // One that no condition names is refused as that, where it is compiled.
        let hole = hole.filter(|hole| {
            premises
                .iter()
                .any(|premise| shape::names(premise).contains(hole))
        });
        several.undetermined.extend(hole.map(|hole| (at, hole)));
    }
    Ok(several)
}

/// What `definition` gathers in a head that has one value alone of what it
/// gathers, by the place of the fact in `:assert`: the word, `count`, `distinct`,
/// `list`, `max` or `min`, and what it gathers.
///
/// The values gathered are those of each subject, and of what the head says
/// beside ([`shape::Gathered`]). Where those determine each variable of what is
/// gathered ([`shape::determined`]), as a read of a plain name does, and a chain
/// of them, there is one value or none. What is determined without them is the
/// same everywhere, a constant say, and says nothing of a forgotten star.
pub(crate) fn gathers_one(definition: &Definition) -> Result<Vec<(usize, String, Syntax)>, Error> {
    if definition.kind != Kind::Deduce {
        return Ok(Vec::new());
    }
    let mut premises = None;
    let mut found = Vec::new();
    for (at, fact) in definition.assert.iter().enumerate() {
        let gathers = shape::gathers_of(&fact.is);
        if gathers.is_empty() {
            continue;
        }
        let premises = match &premises {
            Some(premises) => premises,
            None => premises.insert(read(definition)?),
        };
        let mut given = vec![&fact.of, &fact.layer];
        if let The::Entry { key, .. } = &fact.the {
            given.push(key);
        }
        // Beside what has several values under a name for one, which is refused as
        // that ([`singular`]), how many are gathered is not the mistake to tell.
        let one = fact.selector == Selector::One;
        if one && shape::undetermined(&given, &fact.is, premises).is_some() {
            continue;
        }
        let given: BTreeSet<String> = given.into_iter().flat_map(shape::names).collect();
        let anywhere = shape::determined(&BTreeSet::new(), premises);
        for gathered in gathers {
            let (mut beside, names) = (gathered.beside, gathered.names);
            // `{:t ?t :n (count ?t)}` of each `?t` says it beside its count, and
            // so does `(?t :app/n (count ?t))`: refused as that
            // ([`shape::ShapeError::Beside`]).
            if let Syntax::Variable(of) = &gathered.of {
                if given.contains(of) && !matches!(&*gathered.word, "max" | "min") {
                    continue;
                }
                beside.remove(of);
            }
            let one = shape::determined(&given.union(&beside).cloned().collect(), premises);
            let is_one = names.iter().all(|name| one.contains(name));
            if is_one && !names.iter().all(|name| anywhere.contains(name)) {
                found.push((at, gathered.word, gathered.of));
            }
        }
    }
    Ok(found)
}

/// The steps the primitive form `form` compiles to, its `description:`
/// term, where the check gave it the comment above it, its description.
/// A read of a relation of `shapes` placed whole in its value is a call
/// of that rule ([`compile_with`]).
pub(crate) fn compiled_with(
    form: &Syntax,
    shapes: &Shapes,
    lowers: Lowers,
) -> Result<Vec<Step>, Error> {
    let mut definition = Definition::read(form).map_err(|(_, error)| error)?;
    if definition.key("description").is_none()
        && let Some(said) = form
            .operand()
            .and_then(|operand| operand.terms.get("description"))
    {
        definition.keys.push(("description".into(), said.clone()));
    }
    compile_with(&definition, shapes, lowers).map(|compiled| compiled.steps)
}

/// `definition`, where it is a send as data, with the entity of each
/// write worked out: its premises are each the derivation of an entity,
/// `({:relation :app.todo/create :payload {:title "Buy milk"}} entity-from ?invocation)`,
/// from constants alone. Any other definition is as it is.
fn sent(definition: &Definition) -> Result<Definition, Error> {
    if definition.when.is_empty() || !definition.writes_once() {
        return Ok(definition.clone());
    }
    let mut sent = definition.clone();
    for premise in std::mem::take(&mut sent.when) {
        let Premise::Formula {
            output: Syntax::Variable(variable),
            ..
        } = &premise
        else {
            return Ok(definition.clone());
        };
        let Some(entity) = derived(&premise)? else {
            return Ok(definition.clone());
        };
        let by = Syntax::Constant(Value::Entity(entity));
        let fact = |fact: &Fact| match Fact::read(&substitute(&fact.form(), variable, &by)) {
            Ok(Some(fact)) => fact,
            _ => fact.clone(),
        };
        sent.assert = sent.assert.iter().map(fact).collect();
        sent.retract = sent.retract.iter().map(fact).collect();
    }
    Ok(sent)
}

/// `definition`, where it is a rule deducing one relation whose value
/// holds a repeat, is a view's markup, or the value of a rule of `shapes`
/// it calls, and whose
/// premises hold no repeat, laid out as the shape its value is kept by;
/// `None` for any other definition.
fn shaped(
    definition: &Definition,
    shapes: &Shapes,
    lowers: Lowers,
) -> Result<Option<crate::view::shape::Shaped>, Error> {
    use crate::view::shape::For;
    let [fact] = definition.assert.as_slice() else {
        return Ok(None);
    };
    if definition.kind != Kind::Deduce
        || !definition.retract.is_empty()
        || definition
            .when
            .iter()
            .chain(definition.unless.iter().flatten())
            .any(|premise| spread_in(&premise.form()).is_some())
    {
        return Ok(None);
    }
    let The::Attribute(relation) = &fact.the else {
        return Ok(None);
    };
    // A starred head holds many values a subject, each a match: with no
    // list inside it, its value is the record each match derives, read
    // as any starred concept's is, and no shape is kept for it. One that
    // counts holds a record for each value of what stands beside
    // ([`grouped`]).
    let value = spread::collapsed(&fact.is)?;
    if fact.selector != Selector::One && !lists(&value) {
        return Ok(None);
    }
    // One with the greatest or the least of something in a field is gathered by
    // its rule too, and no page draws it.
    if elects_within(&value) && !lists(&value) {
        return Ok(None);
    }
    // A form after a backtick is built and taken apart by the engine: a
    // variable stands in its place, and a premise says it is the form.
    let mut forms = Vec::new();
    let value = crate::view::shape::apart(&value, &mut forms)?;
    // Each premise as written, a read of another shape a read: what the rule is
    // stored as reads that relation as any rule does, and holds nothing of what
    // this program knows of the other shape.
    let mut reads = Vec::new();
    // The same premises for the page, a form another shape holds taken apart.
    let mut premises = Vec::new();
    let mut held_forms = forms.clone();
    let mut keys = Keys::default();
    let mut read = BTreeSet::new();
    for premise in &definition.when {
        let Premise::Fact(fact) = premise else {
            let premise = engine_premise(premise)?;
            reads.push(premise.clone());
            premises.push(premise);
            continue;
        };
        let mut fact = keys.apart(fact);
        reads.push(engine_read(&fact)?);
        if let The::Attribute(shape) = &fact.the
            && shapes.contains_key(shape)
        {
            read.insert(shape.clone());
            fact.is = crate::view::shape::apart(&fact.is, &mut held_forms)?;
            // The view put in its place may show what it is of, which has to
            // have a name there: `_` is a thing with none, and so is a variable
            // nothing else names once the rule is stored.
            if fact.of == Syntax::Blank {
                let name = syntax::tagged("of", &premises.len().to_string());
                fact.of = Syntax::Variable(name);
            }
        }
        premises.push(engine_read(&fact)?);
    }
    for (premises, forms) in [(&mut reads, forms), (&mut premises, held_forms)] {
        for (name, form) in forms {
            premises.push(engine_premise(&Premise::Constraint {
                left: Syntax::Variable(name),
                name: "=".into(),
                right: form,
            })?);
        }
    }
    for fact in &definition.unless {
        let read = one_read(fact.iter().map(absent_read).collect::<Result<_, _>>()?)?;
        let unless = Syntax::Application(
            Box::new(Syntax::Reference("unless".into())),
            Parameters {
                items: vec![read],
                ..Parameters::default()
            },
        );
        reads.push(unless.clone());
        premises.push(unless);
    }
    let whole = value;
    crate::view::shape::unmarked(&whole, &premises)?;
    // What it comes to follows from its value, its premises and the fact it
    // concludes alone.
    let of = |value: &Syntax, premises: Vec<Syntax>, to: For, mut beside: shape::Beside| {
        let (shown, reads, needed) =
            crate::view::shape::elided(&fact.of, value, premises.clone(), to)?;
        beside.needed.extend(needed);
        beside.many = fact.selector != Selector::One;
        crate::view::shape::Shaped::new(relation, &fact.of, &shown, reads, &beside)
            .map_err(|refused| crate::view::shape::explained(refused, value, &premises))
    };
    // A check compiles a form several times over, and a session checks one it
    // has checked before: the same form is stored as the same rules, and to
    // make them takes most of the time.
    let stored_of = (whole.clone(), reads.clone(), definition.bare());
    let kept = shapes
        .get(relation)
        .filter(|kept| kept.stored_of.as_deref() == Some(&stored_of));
    // A rule that reads its own value, directly or through the rules it reads, is
    // what it says alone: the one of its relation known here is the one it is
    // written in place of, and no part of it.
    if shapes.contains_key(relation) && shape::reached(&reads, shapes).contains(relation) {
        let mut shaped = match shaped(
            definition,
            &without(relation, &reads, shapes, lowers),
            lowers,
        )? {
            Some(shaped) => shaped,
            // An ordinary rule. It takes the place of the one known, so it is
            // kept as it did, and its page reads what the branch holds.
            None => {
                let mut shaped = of(&whole, reads.clone(), For::Page, shape::Beside::default())?;
                if lowers == Lowers::Now {
                    shaped.lowerable()?;
                }
                shaped.stored = deduced(definition)?;
                shaped.stored_of = Some(Arc::new(stored_of));
                shaped.held = true;
                shaped
            }
        };
        shaped.reads = read;
        return Ok(Some(shaped));
    }
    // The shape, with the rules it places put in but for those its premises at
    // `held` read, and whether it places any.
    let laid_with = |held: &BTreeSet<usize>| {
        let placed = crate::view::shape::called(&whole, premises.clone(), shapes, held)?;
        let Some((value, premises, placed)) = placed else {
            return Ok(None);
        };
        crate::view::shape::recursive(relation, &premises)?;
        let calls = premises != reads || value != whole;
        let shaped = of(&value, premises, For::Page, placed)?;
        if lowers == Lowers::Now && !kept.is_some_and(|kept| kept.same_rule(&shaped)) {
            shaped.lowerable()?;
        }
        Ok(Some((shaped, calls)))
    };
    let mut held = BTreeSet::new();
    let laid = match laid_with(&held) {
        Err(refused) if !matches!(refused, ShapeError::Recursive { .. }) => {
            // A list or a record can hold another rule's value as it is read,
            // which every program does that never saw the rule: it is refused
            // for nothing that comes of putting the rule in its place. A page
            // can where the rule it reads holds one so and it asks for a part of
            // that. The rest is put in.
            let page = crate::view::shape::is_view(&whole);
            if page && !matches!(refused, ShapeError::Called { .. }) {
                return Err(refused.into());
            }
            held = crate::view::shape::calls(&premises, shapes, |rule| !page || rule.held);
            if held.is_empty() {
                return Err(refused.into());
            }
            for at in &held {
                crate::view::shape::circular(relation, &premises[*at], shapes)?;
            }
            // What is still refused is refused of the text itself.
            let mut laid = laid_with(&held).map_err(|own| if page { refused } else { own })?;
            for at in held.clone() {
                let mut fewer = held.clone();
                fewer.remove(&at);
                if let Ok(with) = laid_with(&fewer) {
                    (laid, held) = (with, fewer);
                }
            }
            laid
        }
        laid => laid?,
    };
    let Some((mut shaped, calls)) = laid else {
        return Ok(None);
    };
    let folds = folds(definition)?;
    // A page reads what its premises fold of rules laid while it is watched.
    let laid = folds.values().map(<DeductiveRule as Whole>::of);
    shaped.laid = laid.collect::<Result<_, _>>()?;
    // So does one that places another, whose premises are among its own.
    for rule in read.iter().filter_map(|name| shapes.get(name)) {
        for laid in &rule.laid {
            if !shaped.laid.iter().any(|held| held.this() == laid.this()) {
                shaped.laid.push(laid.clone());
            }
        }
    }
    match kept {
        Some(kept) => {
            shaped.stored = kept.stored.clone();
            shaped.stored_of = kept.stored_of.clone();
        }
        None => {
            // What may be missing in text, an attribute or a handler is a part
            // of its own in a rule, and a hole of its row to the page.
            let (whole, reads, _) = &stored_of;
            // A value that has a shape only for the rules it reads is stored as
            // it is by a program that knows none of them: as an ordinary rule.
            let borrowed = !read.is_empty()
                && crate::view::shape::called(
                    whole,
                    reads.clone(),
                    &Shapes::new(),
                    &BTreeSet::new(),
                )?
                .is_none();
            shaped.stored = if borrowed {
                deduced(definition)?
            } else if calls || crate::view::shape::marked(whole) {
                let laid = of(whole, reads.clone(), For::Rules, shape::Beside::default())?;
                vec![crate::view::stored::rule(&laid, fact)?]
            } else {
                vec![crate::view::stored::rule(&shaped, fact)?]
            };
            for rule in &mut shaped.stored {
                gathering(rule, &folds)?;
            }
            shaped.stored_of = Some(Arc::new(stored_of));
        }
    }
    shaped.held = !held.is_empty()
        || read
            .iter()
            .any(|name| shapes.get(name).is_some_and(|rule| rule.held));
    shaped.reads = read;
    Ok(Some(shaped))
}

/// The rules `definition` deduces by where its value is kept as no shape.
fn deduced(definition: &Definition) -> Result<Vec<Defined<DeductiveRule>>, Error> {
    let steps = ordinary(definition)?.into_iter();
    let deduced = steps.filter_map(|step| match step {
        Step::Deduce(rule) => Some(*rule),
        _ => None,
    });
    Ok(deduced.collect())
}

/// The rules of `shapes` that one of `relation` made of `premises` comes to, as a
/// program keeps them that knows no rule of `relation`: each that its rule was
/// put in is laid out again without it, after those it reads. One that is
/// refused so is none of them: that is said where it is checked.
///
/// The rest are left out. The rule reads none of them, and to lay each out
/// again would make an edit cost as much as every rule that reads this one.
fn without(relation: &str, premises: &[Syntax], shapes: &Shapes, lowers: Lowers) -> Shapes {
    let mut others = shapes.clone();
    others.remove(relation);
    let reached = shape::reached(premises, &others);
    others.retain(|name, _| reached.contains(name));
    let (mut waiting, mut known): (Shapes, Shapes) = others
        .into_iter()
        .partition(|(_, shaped)| shape::reached(shaped.stored_reads(), shapes).contains(relation));
    let none = Shapes::new();
    let mut reads: BTreeMap<String, BTreeSet<String>> = waiting
        .iter()
        .map(|(name, shaped)| (name.clone(), shape::reached(shaped.stored_reads(), &none)))
        .collect();
    // Of those that read each other the first by name is laid out first.
    while let Some(next) = reads
        .iter()
        .find(|(_, read)| !read.iter().any(|name| waiting.contains_key(name)))
        .or(reads.first_key_value())
        .map(|(name, _)| name.clone())
        && let Some(before) = waiting.remove(&next)
    {
        reads.remove(&next);
        if let Some(stored_of) = before.stored_of.as_deref()
            && let Ok(Some(shaped)) = shaped(&stored_of.2, &known, lowers)
        {
            known.insert(next, shaped);
        }
    }
    known
}

/// The first spread of rows in `tree`, read as the check reads one
/// whether `tree` was read so or not; a tree whose spreads cannot be
/// read has its refusal said where its value is shaped.
fn spread_in(tree: &Syntax) -> Option<Syntax> {
    spread::collapsed(tree)
        .ok()
        .and_then(|tree| repeated(&tree))
}

/// Whether `tree` holds rows, not only a count or a set.
fn lists(tree: &Syntax) -> bool {
    if spread::is_rows(tree) && spread::Gather::of(tree).is_none() {
        return true;
    }
    match tree {
        Syntax::Application(operator, operand) => {
            lists(operator)
                || operand
                    .items
                    .iter()
                    .chain(operand.terms.values())
                    .any(lists)
        }
        Syntax::Tuple(items) => items.iter().any(lists),
        Syntax::Map(entries) => entries
            .iter()
            .any(|(key, value)| lists(key) || lists(value)),
        _ => false,
    }
}

/// The first spread of rows in `tree`, as the check reads one.
fn repeated(tree: &Syntax) -> Option<Syntax> {
    match tree {
        _ if spread::is_rows(tree) => Some(tree.clone()),
        Syntax::Application(operator, operand) => repeated(operator)
            .or_else(|| operand.items.iter().find_map(repeated))
            .or_else(|| operand.terms.values().find_map(repeated)),
        Syntax::Tuple(items) => items.iter().find_map(repeated),
        Syntax::Map(entries) => entries
            .iter()
            .find_map(|(key, value)| repeated(key).or_else(|| repeated(value))),
        _ => None,
    }
}

/// The entity the derivation `premise` gives, where it derives from
/// constants alone: what the engine's `entity-from` gives the record
/// (`dialog_query::formula::entity::record`).
pub(crate) fn derived(premise: &Premise) -> Result<Option<dialog_corpus::Entity>, Error> {
    match primitive::premise(&engine_premise(premise)?)? {
        primitive::Premise::Formula(formula) if formula.name == "entity-from" => {
            match &formula.subject {
                Some(subject) => Ok(crate::compile::value(subject, None)?
                    .as_ref()
                    .and_then(dialog_query::formula::entity::record)),
                None => Ok(None),
            }
        }
        primitive::Premise::Formula(_) | primitive::Premise::Read(_) => Ok(None),
    }
}

/// `tree` with the variable `name` replaced by `by`.
pub(super) fn substitute(tree: &Syntax, name: &str, by: &Syntax) -> Syntax {
    match tree {
        Syntax::Variable(variable) if variable == name => by.clone(),
        Syntax::Application(..) if tree.applies() == Some(crate::primitive::QUOTE) => tree.clone(),
        Syntax::Application(operator, operand) => Syntax::Application(
            Box::new(substitute(operator, name, by)),
            Parameters {
                items: operand
                    .items
                    .iter()
                    .map(|item| substitute(item, name, by))
                    .collect(),
                terms: operand
                    .terms
                    .iter()
                    .map(|(label, term)| (label.clone(), substitute(term, name, by)))
                    .collect(),
            },
        ),
        Syntax::Tuple(items) => Syntax::Tuple(
            items
                .iter()
                .map(|item| substitute(item, name, by))
                .collect(),
        ),
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, value)| (substitute(key, name, by), substitute(value, name, by)))
                .collect(),
        ),
        other => other.clone(),
    }
}

/// The keys of one rule's reads of a keyed collection's entry at any key,
/// `(?a :list/item {_ ?x})`: the engine reads such an entry at a key
/// variable named for its domain ([`engine_read`]), so two reads of one
/// domain would share it, and a list's entry at "a" would never meet
/// another's at "b". The first read of a domain keeps that name; each
/// after it is given one of its own, tagged as no document can write.
#[derive(Default)]
pub(crate) struct Keys {
    read: BTreeMap<String, usize>,
}

impl Keys {
    /// `fact` with its key, where it is any key, `_`, a variable of its
    /// own after the first read of its domain.
    pub(crate) fn apart(&mut self, fact: &Fact) -> Fact {
        let The::Entry { domain, key, by } = &fact.the else {
            return fact.clone();
        };
        if *key != Syntax::Blank {
            return fact.clone();
        }
        let read = self.read.entry(domain.clone()).or_default();
        *read += 1;
        if *read == 1 {
            return fact.clone();
        }
        Fact {
            the: The::Entry {
                domain: domain.clone(),
                key: Syntax::Variable(syntax::tagged(
                    &format!("{domain}-key"),
                    &(*read - 1).to_string(),
                )),
                by: *by,
            },
            ..fact.clone()
        }
    }
}

/// The one rule of one definition: every fact it writes or concludes a
/// write of it, over all its premises ([`crate::compile::rule_of`]).
/// With no premise it is a write made once.
fn rules(
    definition: &Definition,
    description: Option<&str>,
    label: Label,
) -> Result<Vec<Step>, Error> {
    let form = definition.bare().form();
    let mut keys = Keys::default();
    let mut apart = |premise: &Premise| match premise {
        Premise::Fact(fact) => Premise::Fact(Box::new(keys.apart(fact))),
        other => other.clone(),
    };
    let when = definition
        .when
        .iter()
        .map(&mut apart)
        .collect::<Vec<_>>()
        .iter()
        .map(premise)
        .collect::<Result<Vec<_>, _>>()?;
    let unless = definition
        .unless
        .iter()
        .map(|fact| absent(fact))
        .collect::<Result<Vec<_>, _>>()?;
    // How a number is spelled types no conclusion and no write: one a claim of
    // a number type types stands typed by it, and any other is as it is,
    // compared with nothing but itself (#1510). A conclusion typed by its
    // spelling would name `1` and `1.0` as two rules (#1045).
    let write = |fact: &Fact| -> Result<_, Error> {
        let mut read = head(fact)?;
        if bare_number(&fact.is) {
            for field in &mut read.fields {
                field.kind = None;
            }
        }
        Ok(read)
    };
    let mut heads = Vec::new();
    for fact in &definition.assert {
        heads.push(Written {
            retract: false,
            read: write(fact)?,
        });
    }
    for fact in &definition.retract {
        if control(fact) {
            return Err(retracts_a_command(&form));
        }
        heads.push(Written {
            retract: true,
            read: write(fact)?,
        });
    }
    let kind = match definition.kind {
        Kind::Deduce => crate::compile::Kind::Deduce,
        Kind::Induce | Kind::Assert | Kind::Retract => crate::compile::Kind::Induce,
    };
    let steps = crate::compile::rule_of(kind, description, label, when, unless, heads, &form)?;
    with_definition(steps, definition)
}

/// `steps`, which install the rule `written` is, with its definition beside the
/// engine's rule. A rule is refused for that last, so that what else is wrong
/// with it is said first.
pub(crate) fn with_definition(
    mut steps: Vec<Step>,
    written: &Definition,
) -> Result<Vec<Step>, Error> {
    for step in &mut steps {
        let made = match step {
            Step::Deduce(rule) => &mut rule.definition,
            Step::Induce(rule) => &mut rule.definition,
            _ => continue,
        };
        *made = Some(defined(written)?);
    }
    Ok(steps)
}

/// The attribute an effect fires on, as `definition` says it, `:on`: an
/// `induce` written with `:on` is an effect, and its trigger is part of
/// what it is ([`dialog_query::InductiveRule::labeled`]). A rule written
/// with no `:on` is labeled with nothing, and so is the rule it was
/// before an effect could be.
///
/// The trigger is the attribute, as the resolve phase gives it, which a
/// premise under `:when` reads ([`Error::Untriggered`]); it is a
/// relation's name, `domain/name` ([`Error::Unnamed`]); and a `deduce`
/// fires on nothing ([`Error::Untriggerable`]). What a rule is called is
/// said beside it, `@name`, so an `induce` with a `:name` is refused
/// ([`Error::NameWithin`]).
fn label(definition: &Definition) -> Result<Label, Error> {
    if definition.kind == Kind::Induce
        && let Some(name) = definition.key("name")
    {
        return Err(Error::NameWithin(name.to_string()));
    }
    let Some(on) = definition.key("on") else {
        return Ok(Label::default());
    };
    if definition.kind == Kind::Deduce {
        return Err(Error::Untriggerable(on.to_string()));
    }
    let relations = super::members(on).unwrap_or_else(|| vec![on]);
    let mut fires = Vec::with_capacity(relations.len());
    for relation in relations {
        let trigger = relation
            .as_label()
            .filter(|name| name.parse::<dialog_query::attribute::Relation>().is_ok())
            .ok_or_else(|| Error::Unnamed("on".into(), on.to_string()))?;
        let read = definition.when.iter().any(|premise| {
            matches!(premise, Premise::Fact(fact)
                if matches!(&fact.the, The::Attribute(attribute) if attribute == trigger))
        });
        if !read {
            return Err(Error::Untriggered(relation.to_string()));
        }
        fires.push(trigger.to_string());
    }
    let trigger = Trigger::new(fires);
    match trigger {
        Some(_) => Ok(Label { trigger }),
        None => Err(Error::Unnamed("on".into(), on.to_string())),
    }
}

/// The refusal of `form`, which retracts a command.
pub(super) fn retracts_a_command(form: &impl std::fmt::Display) -> Error {
    Error::Unsupported(format!(
        "{form} retracts a command: what that means is not decided, since a command holds for \
         one tick and nothing keeps it"
    ))
}

/// Whether `fact` is on the channel, a command's: the channel or a
/// named one, `channel:outbox`, which an inductive rule may assert a
/// command into (the command contract of 2026-12-14).
pub(super) fn control(fact: &Fact) -> bool {
    fact.layer.as_label() == Some(primitive::CHANNEL)
        || matches!(&fact.layer, Syntax::Constant(Value::Entity(layer))
            if layer.as_str().strip_prefix("channel:").is_some_and(|name| !name.is_empty()))
}

/// A fact as the engine writes it: one field of one entity, with its
/// type, cardinality, layer and optionality. A head written `(option
/// ?x)` writes when `?x` has a value and is left out when it has none
/// (`design/relations/haiku/guide.md`, "assert"): an optional write,
/// made only where the body binds its value, beside the rule's others.
fn head(fact: &Fact) -> Result<primitive::Read, Error> {
    primitive::read(&engine_write(fact)?)
}

/// A premise as the engine reads it: a fact one attribute premise,
/// asking `deduced` where the fact does ([`crate::compile::rule_of`]).
fn premise(premise: &Premise) -> Result<primitive::Premise, Error> {
    match premise {
        Premise::Fact(fact) => Ok(primitive::Premise::Read(primitive::read(&engine_read(
            fact,
        )?)?)),
        other => primitive::premise(&engine_premise(other)?),
    }
}

/// The one read of `reads`, the relations of one fact that must not hold
/// together: Dialog-DB negates one proposition, and a read of one entity
/// is one, whatever domains its fields are of. Each field is named by its
/// attribute in full, and a relation read twice by which of its values it
/// is, so the read is the same in whatever order the fact was written. One
/// read is as it is.
///
/// Only reads of one entity are one read: a formula beside them, or a
/// count, which is a comparison by here, is refused.
pub(crate) fn one_read(reads: Vec<Syntax>) -> Result<Syntax, Error> {
    if let [one] = reads.as_slice() {
        return Ok(one.clone());
    }
    let mut entity: Option<Syntax> = None;
    let mut fields: Vec<(String, Syntax)> = Vec::new();
    for read in &reads {
        let apart = || {
            Error::Unsupported(format!(
                "{read} stands with others in one premise of `unless`, and is no read of the \
                 same entity: what must not hold together is one fact, `(unless (?t :todo/done \
                 true :todo/hidden true))`; else conclude what holds together by a rule of its \
                 own, and write that under `unless`"
            ))
        };
        let (Some(domain), Some(operand), true) = (read.applies(), read.operand(), read.is_read())
        else {
            return Err(apart());
        };
        let [of] = operand.items.as_slice() else {
            return Err(apart());
        };
        if entity.get_or_insert_with(|| of.clone()) != of {
            return Err(apart());
        }
        for (label, term) in &operand.terms {
            if super::wrapped(term, "distinct").is_some() {
                return Err(apart());
            }
            fields.push((format!("{domain}/{label}"), term.clone()));
        }
    }
    fields.sort_by_cached_key(|(label, term)| (label.clone(), term.to_string()));
    fields.dedup();
    let domain = fields
        .first()
        .and_then(|(label, _)| label.rsplit_once('/'))
        .map(|(domain, _)| domain.to_string())
        .unwrap_or_default();
    let mut terms = BTreeMap::new();
    for (label, term) in fields {
        let mut named = label.clone();
        let mut again = 1;
        while terms.contains_key(&named) {
            again += 1;
            named = format!("{label}{}{again}", primitive::AGAIN);
        }
        terms.insert(named, term);
    }
    Ok(Syntax::Application(
        Box::new(Syntax::Reference(domain)),
        Parameters {
            items: entity.into_iter().collect(),
            terms,
        },
    ))
}

/// [`engine_absent`] of `fact`, as an author wrote it under `unless`. A value
/// that may be missing is refused: `(option …)` marks what a rule goes on
/// without, and an `unless` goes on with nothing.
pub(crate) fn written_absent(fact: &Fact) -> Result<Syntax, Error> {
    never_missing(fact)?;
    engine_absent(fact)
}

/// [`written_absent`] of `fact` in a select, a symbol typed as
/// [`engine_asked`] types it.
pub(crate) fn asked_absent(fact: &Fact) -> Result<Syntax, Error> {
    never_missing(fact)?;
    engine_fact(fact, |_| Syntax::Blank, For::Select)
}

/// That the value of `fact`, which stands under `unless`, may not be missing.
fn never_missing(fact: &Fact) -> Result<(), Error> {
    if option(&fact.is).is_some() {
        let mut names = Vec::new();
        fact.is.variables(&mut names);
        let held = names
            .first()
            .map_or("_".to_string(), |name| format!("?{name}"));
        return Err(Error::Unsupported(format!(
            "`(option {held})` under `unless`: what stands there has to be missing, so nothing in \
             it may be. Write `{held}` for it, or `_` for any value"
        )));
    }
    Ok(())
}

/// What must not hold, `premise`, as the engine reads it
/// ([`written_absent`]).
fn absent_read(premise: &Premise) -> Result<Syntax, Error> {
    match premise {
        Premise::Fact(fact) => written_absent(fact),
        other => engine_premise(other),
    }
}

/// The one proposition of `fact`, a premise of `unless`: the premise it is,
/// or the relations of one fact, which must not hold together
/// ([`one_read`]).
fn absent(fact: &[Premise]) -> Result<primitive::Premise, Error> {
    match fact {
        [one @ Premise::Fact(_)] => Ok(primitive::Premise::Read(primitive::read(&absent_read(
            one,
        )?)?)),
        [other] => premise(other),
        several => primitive::premise(&one_read(
            several.iter().map(absent_read).collect::<Result<_, _>>()?,
        )?),
    }
}

/// `(:word inner)`.
fn wrap(word: &str, inner: Syntax) -> Result<Syntax, Error> {
    Ok(Syntax::Application(
        Box::new(Syntax::Constant(syntax::entity(&format!("{word}:"))?)),
        Parameters {
            items: vec![inner],
            terms: Default::default(),
        },
    ))
}

/// The type a constant carries, by its word: `false` is a boolean. All
/// numbers are one band; a whole number not below zero is a natural.
pub(super) fn carried(constant: &Value) -> Option<&'static str> {
    match constant {
        Value::String(_) => Some("text"),
        Value::Boolean(_) => Some("boolean"),
        Value::Entity(_) => Some("entity"),
        Value::UnsignedInt(_) => Some("natural"),
        Value::SignedInt(_) => Some("integer"),
        Value::Float(_) => Some("float"),
        _ => None,
    }
}

/// Whether `is` is a number written out and typed by nothing.
fn bare_number(is: &Syntax) -> bool {
    let is = option(is).unwrap_or(is);
    matches!(is, Syntax::Constant(number) if number.data_type().is_number())
}

/// A value's term, its type and whether it may be missing: `(option
/// (boolean ?x))` is `?x`, boolean, optional. A record is the record as
/// written, each member's type, `(boolean ?done)`, and `(option …)` kept
/// in its pattern.
fn value(is: &Syntax) -> (Syntax, Option<String>, bool) {
    if let Some(inner) = option(is) {
        let (term, kind, _) = value(inner);
        return (term, kind, true);
    }
    if let Some(inner) = super::wrapped(is, "distinct") {
        let (term, kind, optional) = value(inner);
        return (super::apply("distinct", vec![term]), kind, optional);
    }
    if let Some((word, term)) = typed(is) {
        return (term.clone(), Some(word.to_string()), false);
    }
    // What the record says of it goes beside ([`primitive::ONLY`]).
    if let Some((_, term)) = super::recorded(is) {
        return (term.clone(), None, false);
    }
    // A number typed by its claim is the value of that type, a float's
    // nearest, however the number came to stand there (written in, or put
    // in for a variable `=` ties to it).
    if let Some((word, number)) = super::typed_number(is) {
        let near = super::resolve::nearest(number, &super::claim::Type::Word(word.to_string()));
        return (near, Some(word.to_string()), false);
    }
    match is {
        Syntax::Constant(constant) => (is.clone(), carried(constant).map(str::to_string), false),
        other => (other.clone(), None, false),
    }
}

/// A key as the name half of an attribute: text as it is, a keyword its
/// name. A keyword holding `/` or `.` is no name half of an attribute,
/// which is a symbol with neither (`dialog-corpus/src/model/symbol.rs`),
/// and is refused, not rewritten into one.
pub(super) fn key_name(key: &Syntax) -> Result<Option<String>, Error> {
    let name = match key {
        Syntax::Constant(Value::String(text)) => return Ok(Some(text.clone())),
        // A keyword written as a map's key reads as a name.
        Syntax::Reference(name) if name != crate::pattern::REST => name.as_str(),
        other => match other.as_label() {
            Some(name) => name,
            None => return Ok(None),
        },
    };
    if name.contains(['/', '.']) {
        return Err(Error::Unsupported(format!(
            "the key :{name}: a keyword key is stored as the name of an attribute, a name with \
             no `/` or `.`"
        )));
    }
    Ok(Some(name.to_string()))
}

/// A position written where a positional relation's key goes: text that
/// is a fractional position (`dialog_corpus::position`), as the
/// `position` formula makes one. Anything else is refused where it
/// is written, so no write stores a member at a key no read orders.
pub(crate) fn position(key: &Syntax) -> Option<String> {
    match key {
        Syntax::Constant(Value::String(text))
            if dialog_corpus::position::Position::try_from(text.as_str()).is_ok() =>
        {
            Some(text.clone())
        }
        _ => None,
    }
}

/// The fact `fact`, read, as the engine reads one:
/// `(demo.grocery {:of ?item :done (:one (:boolean ?done))})`. An
/// entry at any key, `{_ ?x}`, is read at a variable named for its domain,
/// so that a row can say which.
pub(crate) fn engine_read(fact: &Fact) -> Result<Syntax, Error> {
    engine_fact(fact, any_key, For::Rule)
}

/// `fact`, read by a select, as the engine reads one. A symbol is typed, so
/// that it is looked for among the symbols, as a text is among the texts. In a
/// rule it stands untyped, which the rule's name is made of, and the engine
/// types it there.
pub(crate) fn engine_asked(fact: &Fact) -> Result<Syntax, Error> {
    engine_fact(fact, any_key, For::Select)
}

/// [`engine_read`] of a fact written: concluded or stored.
fn engine_write(fact: &Fact) -> Result<Syntax, Error> {
    engine_fact(fact, any_key, For::Store)
}

/// `fact` under `unless`, as the engine reads one ([`engine_read`]). What
/// must not hold binds nothing, so any key, `_`, stays blank.
pub(crate) fn engine_absent(fact: &Fact) -> Result<Syntax, Error> {
    engine_fact(fact, |_| Syntax::Blank, For::Rule)
}

/// The variable a key left blank is read at, in the collection of `domain`.
fn any_key(domain: &str) -> Syntax {
    Syntax::Variable(format!("{domain}-key"))
}

/// What a fact is put into the engine's words for.
#[derive(Clone, Copy)]
enum For {
    /// To be read by a stored rule.
    Rule,
    /// To be read by a select.
    Select,
    /// To be concluded or stored.
    Store,
}

/// `fact` as the engine reads one, a key left blank as `any` says it of the
/// collection's domain, for what `reader` says.
fn engine_fact(fact: &Fact, any: impl Fn(&str) -> Syntax, reader: For) -> Result<Syntax, Error> {
    let (operator, label, key) = match &fact.the {
        The::Attribute(attribute) => {
            let (domain, name) = attribute.split_once('/').ok_or_else(|| {
                Error::Refused(format!("{attribute} is no attribute: `domain/name`"))
            })?;
            if !super::claim::attribute_shape(attribute) {
                return Err(Error::Refused(format!(
                    "{} keeps its facts under {attribute}: an attribute is `domain/name`, its \
                     domain holding a `.`, `:demo.grocery/done`",
                    fact.form()
                )));
            }
            (domain.to_string(), name.to_string(), None)
        }
        The::Entry { domain, key, by } => {
            let key = match (key, by) {
                (Syntax::Variable(_), _) => key.clone(),
                (Syntax::Blank, _) => any(domain),
                (other, Keyed::Position) => {
                    Syntax::Constant(Value::String(position(other).ok_or_else(|| {
                        Error::Unpositioned(fact.form().to_string(), other.to_string())
                    })?))
                }
                (other, Keyed::Name) => {
                    Syntax::Constant(Value::String(key_name(other)?.ok_or_else(|| {
                        Error::Refused(format!("{other} keys an entry: a key is text or a keyword"))
                    })?))
                }
            };
            (domain.clone(), "entry".to_string(), Some((key, *by)))
        }
        The::Variable(name) => {
            return Err(Error::Unsupported(format!(
                "{} reads a relation named by ?{name}: Dialog-DB reads no relation a variable \
                 names in a stored rule",
                fact.form()
            )));
        }
    };
    let (term, kind, optional) = value(&fact.is);
    // How a number is spelled types no read: one under a claim of a number
    // type stands typed by it ([`super::typed_number`]), and any other is
    // read as it is stored (#1145).
    let bare =
        |is: &Syntax| matches!(is, Syntax::Constant(number) if number.data_type().is_number());
    let said = option(&fact.is).unwrap_or(&fact.is);
    let kind = match reader {
        For::Rule | For::Select if bare(said) => Some(primitive::NUMBER.to_string()),
        For::Select if super::is_symbol(said) => Some("symbol".to_string()),
        _ => kind,
    };
    // What a query gathers, `(distinct ?tags)`, is the field's whole
    // value, as the query machinery reads it: every claim of it, so no
    // cardinality, and of whatever type the claims are.
    if super::wrapped(&term, "distinct").is_some() && key.is_none() {
        if let Some(deduced) = &fact.deduced {
            return Err(Error::Unsupported(format!(
                "{} gathers every claim and asks `:deduced {deduced}`: a gathered value is \
                 every claim the read finds, and asks nothing of each",
                fact.form()
            )));
        }
        return Ok(Syntax::Application(
            Box::new(Syntax::Reference(operator)),
            Parameters {
                items: vec![fact.of.clone()],
                terms: BTreeMap::from([(label, term)]),
            },
        ));
    }
    let mut held = term;
    if let Some(kind) = kind {
        held = wrap(&kind, held)?;
    }
    if let Some((said, _)) = super::stating(option(&fact.is).unwrap_or(&fact.is)) {
        held = Syntax::Application(
            Box::new(Syntax::Constant(syntax::entity(&format!(
                "{}:",
                primitive::ONLY
            ))?)),
            Parameters {
                items: vec![held],
                terms: BTreeMap::from([("cases".into(), said.cell())]),
            },
        );
    }
    let (cardinality, elector) = match fact.selector {
        Selector::One => ("one", None),
        Selector::Many => ("many", None),
        Selector::Max => ("many", Some("max")),
        Selector::Min => ("many", Some("min")),
    };
    held = wrap(cardinality, held)?;
    if optional {
        held = wrap(primitive::OPTIONAL, held)?;
    }
    if let Some(elector) = elector {
        held = wrap(elector, held)?;
    }
    // What the read asks of `deduced`: the engine's attribute premise
    // reads what a rule deduced, what was written, or both.
    if let Some(deduced) = &fact.deduced {
        held = Syntax::Application(
            Box::new(Syntax::Constant(syntax::entity(&format!(
                "{}:",
                primitive::DEDUCED
            ))?)),
            Parameters {
                items: vec![held],
                terms: BTreeMap::from([("is".into(), deduced.clone())]),
            },
        );
    }
    held = match &fact.layer {
        Syntax::Blank => held,
        layer if layer.as_label() == Some(primitive::CHANNEL) => wrap(primitive::CHANNEL, held)?,
        layer => Syntax::Application(
            Box::new(Syntax::Constant(syntax::entity(&format!(
                "{}:",
                primitive::IN
            ))?)),
            Parameters {
                items: vec![held],
                terms: BTreeMap::from([("at".into(), layer.clone())]),
            },
        ),
    };
    if let Some((key, by)) = key {
        let by = match by {
            Keyed::Name => "name",
            Keyed::Position => "position",
        };
        held = Syntax::Application(
            Box::new(Syntax::Constant(syntax::entity("entry:")?)),
            Parameters {
                items: vec![held],
                terms: BTreeMap::from([("key".into(), key), ("by".into(), keyword(by))]),
            },
        );
    }
    Ok(Syntax::Application(
        Box::new(Syntax::Reference(operator)),
        Parameters {
            items: vec![fact.of.clone()],
            terms: BTreeMap::from([(label, held)]),
        },
    ))
}

/// What a row says of `fact`'s value, as a report's field holds it: the
/// value as [`engine_read`] reads it, with what only the read asks
/// (its cardinality, an elector, its layer, whether it was deduced, its
/// type) taken off, and whether it may be missing and the key of an
/// entry kept. `None` for a value gathered or folded, which a row of
/// several relations does not say.
pub(crate) fn engine_reported(fact: &Fact) -> Result<Option<Syntax>, Error> {
    let read = engine_read(fact)?;
    let Some(held) = read
        .operand()
        .and_then(|operand| operand.terms.values().next())
    else {
        return Ok(None);
    };
    Ok(reported(held))
}

/// `held`, a read's term, as a row says it ([`engine_reported`]).
fn reported(held: &Syntax) -> Option<Syntax> {
    let Syntax::Application(operator, operand) = held else {
        return Some(held.clone());
    };
    let word = match &**operator {
        Syntax::Constant(_) => operator.as_label(),
        _ => None,
    };
    let inner = || operand.items.first().and_then(reported);
    match word {
        Some("one" | "many" | "max" | "min") => inner(),
        Some(word) if [primitive::IN, primitive::DEDUCED, primitive::ONLY].contains(&word) => {
            inner()
        }
        Some(word) if word == primitive::CHANNEL => inner(),
        Some(word) if word == primitive::OPTIONAL => {
            let inner = inner()?;
            wrap(primitive::OPTIONAL, inner).ok()
        }
        Some("entry") => {
            let inner = inner()?;
            Some(Syntax::Application(
                operator.clone(),
                Parameters {
                    items: vec![inner],
                    terms: operand.terms.clone(),
                },
            ))
        }
        Some(word) if crate::phase::is_type_word(word) => inner(),
        _ if super::wrapped(held, "distinct").is_some() => None,
        _ => Some(held.clone()),
    }
}

/// The variables a `coalesce` of `given`, `{:value ?a :default ?b}`, reads
/// as its source and its fallback, where both are variables.
pub(crate) fn coalesced_of(given: &Syntax) -> Option<(&String, &String)> {
    let Syntax::Map(entries) = given else {
        return None;
    };
    let cell = |cell: &str| {
        let mut parts = entries.iter();
        match parts.find(|(key, _)| member(key) == Some(cell)) {
            Some((_, Syntax::Variable(name))) => Some(name),
            _ => None,
        }
    };
    Some((cell("value")?, cell("default")?))
}

/// A formula, a constraint or a type as the engine reads one:
/// `(?d boolean-not ?f)` is `(:boolean-not {:of ?d :is ?f})`.
pub(crate) fn engine_premise(premise: &Premise) -> Result<Syntax, Error> {
    let tree = premise.form();
    let label = |word: &str| syntax::entity(&format!("{word}:")).map(Syntax::Constant);
    let application = |operator: Syntax, items: Vec<Syntax>, terms: BTreeMap<String, Syntax>| {
        Syntax::Application(Box::new(operator), Parameters { items, terms })
    };
    match premise {
        Premise::Fact(fact) => engine_read(fact),
        // A choice is the entity each of its cases is, and which they are.
        Premise::Type { kind, of } => {
            let (word, terms) = match super::cases(kind) {
                Some(_) => {
                    let cases = super::claim::Type::read(kind)?.cell();
                    (
                        "entity".to_string(),
                        BTreeMap::from([("cases".into(), cases)]),
                    )
                }
                None => (kind.to_string(), BTreeMap::new()),
            };
            Ok(application(label(&word)?, vec![of.clone()], terms))
        }
        Premise::Constraint { left, name, right } => match name.as_str() {
            "=" => Ok(application(
                Syntax::Reference("==".into()),
                vec![left.clone()],
                BTreeMap::from([("is".into(), super::handler::encoded(right)?)]),
            )),
            "<" | "<=" | ">" | ">=" => Ok(application(
                Syntax::Reference(name.clone()),
                vec![left.clone()],
                BTreeMap::from([(String::new(), right.clone())]),
            )),
            // `({:value ?found :default ?none} coalesce ?rows)`: the
            // engine's `coalesce`, its cells the record's members.
            "coalesce" => {
                let mut terms = match super::written_type(right) {
                    Some((word, given)) => BTreeMap::from([
                        ("is".to_string(), given.clone()),
                        ("as".to_string(), Syntax::Reference(word.to_string())),
                    ]),
                    None => BTreeMap::from([("is".to_string(), right.clone())]),
                };
                if let Some((said, given)) = super::recorded(right) {
                    terms.insert("is".into(), given.clone());
                    terms.insert("cases".into(), said.clone());
                }
                if let Some((cases, _)) = super::listing(right) {
                    let cases = cases.into_iter().map(str::to_string).collect();
                    terms.insert("as".into(), Syntax::Reference("entity".into()));
                    terms.insert("cases".into(), super::claim::Type::Enum(cases).cell());
                }
                if let Some((source, fallback)) = coalesced_of(left)
                    && source == fallback
                {
                    return Err(Error::OwnFallback(tree.to_string(), source.clone()));
                }
                for (cell, part) in arguments::in_cells(&tree, left, name)?
                    .into_iter()
                    .flatten()
                {
                    // Dialog-DB drops the rows whose source has no value,
                    // which a premise that asks for one says.
                    if cell == "fallback" && part == Syntax::Blank {
                        let called = arguments::called(name, cell);
                        return Err(Error::BlankInput(tree.to_string(), called));
                    }
                    terms.insert(cell.to_string(), part);
                }
                Ok(application(label("coalesce")?, Vec::new(), terms))
            }
            // `({:of ?effects :by [:assert _]} PARTITION {:match ?asserts :rest
            // ?others})`: the engine's partition, its cells the members of the
            // two records.
            crate::compile::PARTITION => {
                let (Syntax::Map(given), Syntax::Map(made)) = (left, right) else {
                    return Err(Error::Refused(format!(
                        "{tree}: a partition takes a record and gives one"
                    )));
                };
                let mut terms = BTreeMap::new();
                for (entries, cells) in [(given, ["of", "by"]), (made, ["match", "rest"])] {
                    for (key, part) in entries {
                        match member(key) {
                            Some(cell) if cells.contains(&cell) => {
                                terms.insert(cell.to_string(), part.clone());
                            }
                            _ => {
                                return Err(Error::Refused(format!(
                                    "{tree}: a partition takes `:{}` and `:{}` there, and {key} \
                                     is neither",
                                    cells[0], cells[1]
                                )));
                            }
                        }
                    }
                }
                Ok(application(
                    label(crate::compile::PARTITION_LABEL)?,
                    Vec::new(),
                    terms,
                ))
            }
            "starts-with" => Err(Error::Unsupported(format!(
                "{tree} asks how a text begins: write `({{:text {left} :pattern \"A*\"}} text-like \
                 _)`, with your text before the `*`"
            ))),
            other => Err(Error::Unsupported(format!(
                "{tree}: `{other}` can't be asked in a rule yet"
            ))),
        },
        Premise::Resolver {
            input,
            name,
            output,
        } => source_read(&tree, input, name, output),
        Premise::Formula {
            input,
            name,
            output,
        } if crate::compile::cells(name).is_some() => source_read(&tree, input, name, output),
        Premise::Formula {
            input,
            name,
            output,
        } => {
            super::resolve::formula(premise)?;
            let record = |what: &str| -> Result<Vec<(String, Syntax)>, Error> {
                let Syntax::Map(entries) = input else {
                    return Ok(Vec::new());
                };
                entries
                    .iter()
                    .map(|(key, value)| {
                        let name = match key {
                            Syntax::Constant(Value::String(text)) => Some(text.clone()),
                            other => member(other).map(str::to_string).or_else(|| match other {
                                Syntax::Reference(name) if name != crate::pattern::REST => {
                                    Some(name.clone())
                                }
                                _ => None,
                            }),
                        };
                        name.map(|name| (name, value.clone())).ok_or_else(|| {
                            Error::Unsupported(format!(
                                "{tree} gives {what} a record whose key is not a name: a key a \
                                 variable gives is a later step"
                            ))
                        })
                    })
                    .collect()
            };
            match name.as_str() {
                // The engine's `entity-from`, of the record as written: its
                // keys are names, which hold no `/` or `.`.
                "entity-from" => {
                    let record = record("`entity-from`")?;
                    if let Some((key, _)) = record.iter().find(|(key, _)| key.contains(['/', '.']))
                    {
                        return Err(Error::Unsupported(format!(
                            "{tree} derives from the key :{key}: a key of what an entity is \
                             derived from is a name, with no `/` or `.`"
                        )));
                    }
                    Ok(application(
                        label("entity-from")?,
                        vec![input.clone()],
                        BTreeMap::from([("is".into(), output.clone())]),
                    ))
                }
                engine if ENGINE_FORMULAS.iter().any(|(known, _)| *known == engine) => {
                    let given = arguments::in_cells(&tree, input, engine)?;
                    let named = given.is_some();
                    let mut parts: BTreeMap<String, Syntax> = match given {
                        Some(given) => given
                            .into_iter()
                            .map(|(cell, part)| (cell.to_string(), part))
                            .collect(),
                        None => record(&format!("`{engine}`"))?.into_iter().collect(),
                    };
                    parts.insert("is".into(), super::defined::given(engine, output));
                    let items = match input {
                        _ if named => Vec::new(),
                        Syntax::Map(_) => Vec::new(),
                        single => vec![single.clone()],
                    };
                    Ok(application(label(engine)?, items, parts))
                }
                _ => Err(Error::Unsupported(format!("{tree}: no such formula"))),
            }
        }
    }
}

/// `value` as a cell of the type `kind`, the word of a cell's type
/// ([`crate::compile::cells`]), holds it: a number written in any form that is
/// a natural is that natural. `None` where no cell of the type holds it.
fn held_as(value: &Value, kind: &str) -> Option<Value> {
    match (kind, value) {
        ("text", Value::String(_))
        | ("entity", Value::Entity(_))
        | ("bytes", Value::Bytes(_))
        | ("boolean", Value::Boolean(_)) => Some(value.clone()),
        ("natural", _) => claim::as_number(kind, value),
        _ => None,
    }
}

/// The engine's read of one of its sources of rows, a node of a search
/// tree or the parts of a key ([`crate::compile::cells`]): `(?node
/// tree-node {:kind ?kind})`, or `({:of ?node} tree-node {:kind ?kind})`.
/// What it reads is one value, and what it gives a record of its cells,
/// any of them. A node is read only where it is named, so a `_` there is
/// refused, as a variable no premise binds is where the premises are
/// planned.
fn source_read(
    tree: &Syntax,
    input: &Syntax,
    name: &str,
    output: &Syntax,
) -> Result<Syntax, Error> {
    let of = match input {
        Syntax::Map(entries) => match entries.as_slice() {
            [(key, of)] if member(key) == Some("of") => of,
            _ => {
                return Err(Error::Refused(format!(
                    "{tree}: `{name}` reads one value, `:of`, `({{:of ?of}} {name} {output})`"
                )));
            }
        },
        of => of,
    };
    if *of == Syntax::Blank {
        return Err(Error::BlankInput(tree.to_string(), "what it reads".into()));
    }
    let known = crate::compile::cells(name).ok_or_else(|| {
        Error::Unsupported(format!("{tree}: `{name}` is no source of rows known here"))
    })?;
    // The engine holds a cell to the value given it and says nothing of one it
    // never is.
    let held = |cell: &str, kind: &str, part: &Syntax| match part {
        Syntax::Constant(value) => held_as(value, kind).map(Syntax::Constant).ok_or_else(|| {
            Error::Refused(format!(
                "{tree}: `:{cell}` is a value of the type `{kind}`, and {part} is none"
            ))
        }),
        _ => Ok(part.clone()),
    };
    let gives = || {
        let given = known.keys().filter(|cell| *cell != "of");
        given
            .map(|cell| format!("`:{cell}`"))
            .collect::<Vec<_>>()
            .join(", ")
    };
    let Syntax::Map(entries) = output else {
        return Err(Error::Refused(format!(
            "{tree}: `{name}` gives a record of its cells, `(?of {name} {{:cell ?value}})`: {}",
            gives()
        )));
    };
    let mut terms = BTreeMap::new();
    for (key, part) in entries {
        let cell = member(key).filter(|cell| *cell != "of");
        let Some((cell, kind)) = cell.and_then(|cell| known.get_key_value(cell)) else {
            let said = member(key).map_or_else(|| key.to_string(), |cell| format!(":{cell}"));
            return Err(Error::Refused(format!(
                "{tree}: `{said}` is no cell `{name}` gives: it gives {}",
                gives()
            )));
        };
        if !matches!(
            part,
            Syntax::Variable(_) | Syntax::Blank | Syntax::Constant(_)
        ) {
            return Err(Error::Unsupported(format!(
                "{tree}: :{cell} {part}: a cell is a variable, `_` or a value"
            )));
        }
        if terms
            .insert(cell.clone(), held(cell, kind, part)?)
            .is_some()
        {
            return Err(Error::Refused(format!(
                "{tree} gives `:{cell}` twice: name it once, and tie another variable to it \
                 by `=`"
            )));
        }
    }
    let label = syntax::entity(&format!("{name}:")).map(Syntax::Constant)?;
    let kind = known.get("of").copied().unwrap_or("entity");
    let items = vec![held("of", kind, of)?];
    Ok(Syntax::Application(
        Box::new(label),
        Parameters { items, terms },
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parse::parse;
    use dialog_query::rule::DeductiveRuleDescriptor;

    /// Of the rules that read a rule, only those that its new text comes to
    /// are laid out again: an edit costs nothing for each of the others.
    #[dialog_common::test]
    fn it_lays_out_only_the_rules_an_edit_comes_to() -> Result<(), Error> {
        let mut analyzer = crate::Analyzer::new()?;
        let mut document = String::new();
        for name in ["a", "b", "c", "d"] {
            document += &format!(
                "(concept :{name}/value :the app.{name}/value :as any)
                 (concept :{name}/of :the app.{name}/of :as entity)"
            );
        }
        // `b` and `c` read `a`, `d` reads `c`.
        document += "(concept :a/name :the app.a/name :as text)
            (rule (deduce (?x :a/value {:r (distinct ?t)}))
              (?x :a/name _) (?i :a/of ?x) (?i :a/name ?t))";
        for (name, read) in [("b", "a"), ("c", "a"), ("d", "c")] {
            document += &format!(
                "(rule (deduce (?x :{name}/value {{:r (distinct ?t) :up ?v}}))
                   (?x :{name}/of ?o) (?o :{read}/value ?v)
                   (?i :a/of ?x) (?i :a/name ?t))"
            );
        }
        let checked = crate::check::check(&analyzer, &document);
        assert_eq!(checked.refusals().next(), None);
        analyzer.applied(&checked);
        let shapes = analyzer.shapes();
        assert_eq!(shapes.len(), 4);

        let after = |premise: &str| -> Vec<String> {
            let premises = crate::parse_document(premise).trees;
            let known = without("app.a/value", &premises, shapes, Lowers::Now);
            known.into_keys().collect()
        };
        assert_eq!(after("(?y :app.a/value _)"), Vec::<String>::new());
        assert_eq!(after("(?y :app.b/value ?v)"), ["app.b/value"]);
        assert_eq!(
            after("(?y :app.d/value ?v)"),
            ["app.c/value", "app.d/value"]
        );
        Ok(())
    }

    /// The check refuses a rule whose stored body is another rule's, or no
    /// rule's, and takes one whose body is its own.
    #[dialog_common::test]
    fn it_refuses_a_rule_whose_body_is_not_its_own() -> Result<(), String> {
        let rule = |read: &str| -> Result<DeductiveRule, String> {
            let field = |the: &str| serde_json::json!({ "with": { "is": { "the": the } } });
            let variable = |name: &str| serde_json::json!({ "?": { "name": name } });
            let descriptor: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
                "deduce": field("xyz.s/e"),
                "when": [{
                    "assert": field(read),
                    "where": { "this": variable("this"), "is": variable("is") }
                }]
            }))
            .map_err(|error| error.to_string())?;
            descriptor.compile().map_err(|error| error.to_string())
        };
        let (one, other) = (rule("xyz.s/a")?, rule("xyz.s/b")?);
        let read = |body: &Value| match DeductiveRule::restore(body) {
            Ok(rule) => Ok(rule.this()),
            Err(error) => Err(error.to_string()),
        };
        assert!(kept(&one.this(), read(&one.stored())).is_ok());
        let refused = kept(&one.this(), read(&other.stored()));
        assert!(
            matches!(&refused, Err(Error::Unkept(_, read)) if *read == other.this().to_string()),
            "{refused:?}"
        );
        let refused = kept(&one.this(), read(&Value::Bytes(b"no body".to_vec())));
        assert!(matches!(refused, Err(Error::Unkept(..))), "{refused:?}");
        Ok(())
    }

    /// The notation and the engine derive one entity from one record: a
    /// send's invocation worked out here and the engine's `entity-from`
    /// a rule runs (`dialog_query::formula::entity::record`) name the
    /// same entity, so a command the host sends and a rule that reads it
    /// agree.
    #[dialog_common::test]
    fn it_derives_one_entity_in_the_notation_and_the_engine() -> Result<(), Error> {
        for record in [
            "{:relation :demo.grocery/toggle :payload {:item item:1}}",
            r#"{:relation :app.todo/create :payload {:title "Buy milk" :position "a"}}"#,
            "{:todo todo:1}",
            r#"{:list list:1 :title "Oats"}"#,
        ] {
            let premise = Premise::Formula {
                input: parse(record)?.remove(0),
                name: "entity-from".into(),
                output: Syntax::Variable("e".into()),
            };
            let sent = derived(&premise)?.expect("an entity from constants");
            let engine = crate::compile::value(&primitive::term(&parse(record)?.remove(0))?, None)?
                .as_ref()
                .and_then(dialog_query::formula::entity::record)
                .expect("the engine's entity of a record");
            assert_eq!(sent, engine, "{record}: a send and the engine");
        }
        Ok(())
    }
}
