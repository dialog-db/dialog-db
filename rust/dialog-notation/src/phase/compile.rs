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
//!   entity is worked out here by the engine's own `entity/from`
//!   (`dialog_query::formula::entity::record`), and the write is made once, as any
//!   write of data is: a rule of no fact premise would never be woken.

use std::collections::BTreeMap;

use dialog_corpus::Value;

use crate::Error;
use crate::compile::Written;
use crate::compile::{ENGINE_FORMULAS, Step};
use crate::primitive::{self, Keyed};
use crate::syntax::{self, Parameters, Syntax};

use super::core::Kind;
use super::primitive::{Definition, Fact, Premise, Selector, The};
use super::{keyword, member, option, typed};

/// What a primitive form compiles to.
#[derive(Debug, Clone)]
pub struct Compiled {
    /// The rules and facts, in order.
    pub steps: Vec<Step>,
    /// The `:name` written after the head: a fact about the rule, kept
    /// out of what it is, for a later step to bind. Nothing stores it
    /// yet.
    pub name: Option<Syntax>,
    /// The `:description`.
    pub description: Option<String>,
}

/// Compile `definition`, knowing of no relation: a shape's read `(:many
/// …)` holds many values a subject, as no claim says otherwise. A view
/// that shows a value of an unstarred concept or record claim at its
/// root is compiled by [`compile_declared`].
pub fn compile(definition: &Definition) -> Result<Compiled, Error> {
    compile_with(
        definition,
        &Shapes::new(),
        &std::collections::BTreeSet::new(),
    )
}

/// Compile `definition` over what `relations` declare: a shape's read of
/// an unstarred concept or record claim holds one value a subject
/// (`design/views/differential-subscriptions.md`, §3.1).
pub fn compile_declared(
    definition: &Definition,
    relations: &super::claim::Relations,
) -> Result<Compiled, Error> {
    compile_with(definition, &Shapes::new(), &relations.functional())
}

/// The rules whose value is structured, by their relation: what a rule
/// that reads one's value and places it in its own calls.
pub(crate) type Shapes = std::collections::BTreeMap<String, crate::view::shape::Shaped>;

/// Compile `definition`, a read of a relation of `shapes` placed whole in
/// its value a call of that rule.
/// `functional` holds the relations read `(:many …)` that hold one value
/// a subject, unstarred concepts and claims of a record, by attribute:
/// what a shape's rows are told apart by
/// (`design/views/differential-subscriptions.md`, §3.1).
pub(crate) fn compile_with(
    definition: &Definition,
    shapes: &Shapes,
    functional: &std::collections::BTreeSet<String>,
) -> Result<Compiled, Error> {
    let description = match definition.key("description") {
        Some(Syntax::Constant(Value::String(text))) => Some(text.clone()),
        _ => None,
    };
    let name = definition.key("name").cloned();
    one_layer(definition, functional)?;
    if let Some(shaped) = shaped(definition, shapes, functional)? {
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
        .chain(definition.assert.iter().map(Fact::form))
        .find_map(|form| spread_in(&form))
    {
        return Err(Error::Unsupported(format!(
            "{} repeats once per row its premises match, in a premise: a value that \
             repeats is written in the rule's head, `(rule (?l :app/list {{:html [:ul ... \
             {{?at [:li ?title]}}]}}) …)`, and kept as the shape of that value. A `view` puts its \
             markup there as it is expanded",
            crate::view::shape::spread::said(&repeat)
        )));
    }
    singular(definition, functional)?;
    dialog_owned(definition)?;
    let steps = rules(&sent(definition)?, description.as_deref())?;
    Ok(Compiled {
        steps,
        name,
        description,
    })
}

/// Refuse a read of a relation holding one value a subject `:in` a layer
/// variable no premise produces, whatever order the premises are written
/// in ([`Error::EveryLayer`]): a read without a star is single-valued,
/// elected across layers, or the value of the one layer something else
/// names.
///
/// A variable is produced by a fact read in any place but its layer (its
/// subject, its value, a field), by a formula or a resolver whose inputs
/// are all produced, and by an equality one side of which is produced or
/// constant. A read is checked against what the other premises produce:
/// it never binds its own layer, whether it names the layer as its own
/// value, `(?t :todo/route ?layer :in ?layer)`, or through an equality
/// leading back to itself, `(?t :todo/route ?r :in ?layer) (?r = ?layer)`.
/// Nothing else produces one: a value read `(option …)`, which may be
/// absent; a read's own `:in`, a starred
/// read's included, ranges over every layer holding a match; a type
/// premise, an order or inequality, and an equality between two free
/// variables only check; a premise that must not hold binds nothing; and
/// a head that names the layer is what the rule concludes, not what it
/// reads. Accepted, any of these would leave the layer to range over
/// every layer the stack holds, one row a layer, which is the reading of
/// "every layer's value of an unstarred claim" that is not built
/// (`design/notation-integration.md` §3).
fn one_layer(
    definition: &Definition,
    functional: &std::collections::BTreeSet<String>,
) -> Result<(), Error> {
    use std::collections::BTreeSet;
    let variables = |form: &Syntax| {
        let mut found = Vec::new();
        form.variables(&mut found);
        found.into_iter().collect::<BTreeSet<String>>()
    };
    // The single-valued read `fact` names its layer by.
    let read_in = |fact: &Fact| match (&fact.layer, &fact.the) {
        (Syntax::Variable(layer), The::Attribute(relation))
            if fact.selector == Selector::One || functional.contains(relation) =>
        {
            Some((layer.clone(), relation.clone()))
        }
        _ => None,
    };
    // What a fact read produces: every variable it names but its layer
    // and what it reads as `(option …)`, which may be absent.
    let reads: Vec<BTreeSet<String>> = definition
        .when
        .iter()
        .map(|premise| match premise {
            Premise::Fact(fact) => variables(
                &Fact {
                    layer: Syntax::Blank,
                    is: required(&fact.is),
                    ..(**fact).clone()
                }
                .form(),
            ),
            _ => BTreeSet::new(),
        })
        .collect();
    // What the premises but the one at `skipped` produce: what their fact
    // reads produce, then what formulas, resolvers and equalities produce
    // from it, until nothing more is. A read is checked against what the
    // others produce, so it never binds its own layer, directly or through
    // an equality leading back to itself.
    let produced_without = |skipped: usize| {
        let mut produced: BTreeSet<String> = reads
            .iter()
            .enumerate()
            .filter(|(at, _)| *at != skipped)
            .flat_map(|(_, read)| read.iter().cloned())
            .collect();
        loop {
            let before = produced.len();
            for premise in &definition.when {
                match premise {
                    Premise::Formula { input, output, .. }
                    | Premise::Resolver { input, output, .. }
                        if variables(input).is_subset(&produced) =>
                    {
                        produced.extend(variables(output));
                    }
                    Premise::Constraint { left, name, right } if name == "=" => {
                        let (left, right) = (variables(left), variables(right));
                        if left.is_subset(&produced) || right.is_subset(&produced) {
                            produced.extend(left);
                            produced.extend(right);
                        }
                    }
                    _ => {}
                }
            }
            if produced.len() == before {
                break;
            }
        }
        produced
    };
    for (at, premise) in definition.when.iter().enumerate() {
        let Premise::Fact(fact) = premise else {
            continue;
        };
        if let Some((layer, relation)) = read_in(fact)
            && !produced_without(at).contains(&layer)
        {
            return Err(Error::EveryLayer(relation, layer));
        }
    }
    Ok(())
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
fn dialog_owned(definition: &Definition) -> Result<(), Error> {
    for fact in definition.assert.iter().chain(&definition.retract) {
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
        if crate::compile::writes_into_dialog(&attribute) && !notation {
            return Err(Error::DialogOwned(attribute));
        }
    }
    Ok(())
}

/// `is`, a fact read's value, with each part read as `(option …)` blanked:
/// what the read binds whenever it matches. A record's members are
/// looked at one by one.
fn required(is: &Syntax) -> Syntax {
    if super::option(is).is_some() {
        return Syntax::Blank;
    }
    match is {
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, value)| (key.clone(), required(value)))
                .collect(),
        ),
        other => other.clone(),
    }
}

/// Refuse a deduction of a relation holding one value a subject whose
/// one definition would give a subject several candidates: a head field
/// its premises do not determine from the subject is
/// [`ShapeError::Undetermined`](crate::view::shape::ShapeError), as it is
/// for a view, which is such a rule. Its candidates would be several
/// winners of one definition, where the author meant one: an election or
/// an aggregate in the head says which. An `induce`'s head is not asked
/// this: it writes, once a match, and two writes of one cell in one
/// commit are settled by that commit's election, the same on every
/// replica.
fn singular(
    definition: &Definition,
    functional: &std::collections::BTreeSet<String>,
) -> Result<(), Error> {
    if definition.kind != Kind::Deduce {
        return Ok(());
    }
    let mut keys = Keys::default();
    let mut premises = Vec::new();
    for premise in &definition.when {
        premises.push(match premise {
            Premise::Fact(fact) => engine_read(&keys.apart(fact))?,
            other => engine_premise(other)?,
        });
    }
    for fact in &definition.assert {
        if fact.selector != Selector::One {
            continue;
        }
        if let Some(hole) =
            crate::view::shape::undetermined(&fact.of, &fact.is, &premises, &|relation| {
                functional.contains(relation)
            })
        {
            return Err(crate::view::shape::ShapeError::Undetermined(hole).into());
        }
    }
    Ok(())
}

/// The steps the primitive form `form` compiles to, its `description:`
/// term, where the check gave it the comment above it, its description.
/// A read of a relation of `shapes` placed whole in its value is a call
/// of that rule ([`compile_with`]).
pub(crate) fn compiled_with(
    form: &Syntax,
    shapes: &Shapes,
    functional: &std::collections::BTreeSet<String>,
) -> Result<Vec<Step>, Error> {
    let mut definition = Definition::read(form).map_err(|(_, error)| error)?;
    if definition.key("description").is_none()
        && let Some(said) = form
            .operand()
            .and_then(|operand| operand.terms.get("description"))
    {
        definition.keys.push(("description".into(), said.clone()));
    }
    compile_with(&definition, shapes, functional).map(|compiled| compiled.steps)
}

/// `definition`, where it is a send as data, with the entity of each
/// write worked out: its premises are each the derivation of an entity,
/// `({:relation :app.todo/create :payload {:title "Buy milk"}} entity/from ?invocation)`,
/// from constants alone. Any other definition is as it is.
fn sent(definition: &Definition) -> Result<Definition, Error> {
    let derivation = |premise: &Premise| {
        matches!(premise, Premise::Formula { name, output: Syntax::Variable(_), .. }
            if name == "entity/from")
    };
    if definition.when.is_empty()
        || !definition.unless.is_empty()
        || !definition.when.iter().all(derivation)
    {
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
    functional: &std::collections::BTreeSet<String>,
) -> Result<Option<crate::view::shape::Shaped>, Error> {
    let [fact] = definition.assert.as_slice() else {
        return Ok(None);
    };
    if definition.kind != Kind::Deduce
        || !definition.retract.is_empty()
        || definition
            .when
            .iter()
            .chain(&definition.unless)
            .any(|premise| spread_in(&premise.form()).is_some())
    {
        return Ok(None);
    }
    let The::Attribute(relation) = &fact.the else {
        return Ok(None);
    };
    // A starred head holds many values a subject, each a match: with no
    // repeat inside it, its value is the record each match derives, read
    // as any starred concept's is, and no shape is kept for it.
    let value = crate::view::shape::spread::collapsed(&fact.is)?;
    if fact.selector != Selector::One && repeated(&value).is_none() {
        return Ok(None);
    }
    let mut keys = Keys::default();
    let mut premises = Vec::new();
    for premise in &definition.when {
        premises.push(match premise {
            Premise::Fact(fact) => engine_read(&keys.apart(fact))?,
            other => engine_premise(other)?,
        });
    }
    for premise in &definition.unless {
        let read = match premise {
            Premise::Fact(fact) => engine_read(&keys.apart(fact))?,
            other => engine_premise(other)?,
        };
        premises.push(Syntax::Application(
            Box::new(Syntax::Reference("unless".into())),
            Parameters {
                items: vec![read],
                ..Parameters::default()
            },
        ));
    }
    let Some((value, premises)) = crate::view::shape::called(&value, premises, shapes)? else {
        return Ok(None);
    };
    crate::view::shape::recursive(relation, &premises)?;
    let (value, premises) = crate::view::shape::elided(&value, premises);
    let shaped =
        crate::view::shape::Shaped::new(relation, &fact.of, &value, premises, &|relation| {
            functional.contains(relation)
        })?;
    shaped.lowerable()?;
    Ok(Some(shaped))
}

/// The first spread of rows in `tree`, read as the check reads one
/// whether `tree` was read so or not; a tree whose spreads cannot be
/// read has its refusal said where its value is shaped.
fn spread_in(tree: &Syntax) -> Option<Syntax> {
    crate::view::shape::spread::collapsed(tree)
        .ok()
        .and_then(|tree| repeated(&tree))
}

/// The first spread of rows in `tree`, as the check reads one.
fn repeated(tree: &Syntax) -> Option<Syntax> {
    match tree {
        _ if crate::view::shape::spread::is_rows(tree) => Some(tree.clone()),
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
/// constants alone: what the engine's `entity/from` gives the record
/// (`dialog_query::formula::entity::record`).
pub(crate) fn derived(premise: &Premise) -> Result<Option<dialog_corpus::Entity>, Error> {
    match primitive::premise(&engine_premise(premise)?)? {
        primitive::Premise::Formula(formula) if formula.name == "entity/from" => {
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
fn substitute(tree: &Syntax, name: &str, by: &Syntax) -> Syntax {
    match tree {
        Syntax::Variable(variable) if variable == name => by.clone(),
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
fn rules(definition: &Definition, description: Option<&str>) -> Result<Vec<Step>, Error> {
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
        .map(&mut apart)
        .collect::<Vec<_>>()
        .iter()
        .map(premise)
        .collect::<Result<Vec<_>, _>>()?;
    let mut heads = Vec::new();
    for fact in &definition.assert {
        heads.push(Written {
            retract: false,
            read: head(fact)?,
        });
    }
    for fact in &definition.retract {
        if control(fact) {
            return Err(Error::Unsupported(format!(
                "{form} retracts a command: what that means is not decided, since a command \
                 holds for one tick and nothing keeps it"
            )));
        }
        heads.push(Written {
            retract: true,
            read: head(fact)?,
        });
    }
    let kind = match definition.kind {
        Kind::Deduce => crate::compile::Kind::Deduce,
        Kind::Induce => crate::compile::Kind::Induce,
    };
    crate::compile::rule_of(kind, description, when, unless, heads, &form)
}

/// Whether `fact` is on the channel, a command's: the channel or a
/// named one, `channel:outbox`, which an inductive rule may assert a
/// command into (the command contract of 2026-12-14).
fn control(fact: &Fact) -> bool {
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
    primitive::read(&engine_read(fact)?)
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
fn carried(constant: &Value) -> Option<&'static str> {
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
    // A number a sized float reads is its nearest value of the type,
    // however the number came to stand there (written in, or put in for
    // a variable `=` ties to it).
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
fn key_name(key: &Syntax) -> Result<Option<String>, Error> {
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
/// `dialog/position` formula makes one. Anything else is refused where it
/// is written, so no write stores a member at a key no read orders.
fn position(key: &Syntax) -> Option<String> {
    match key {
        Syntax::Constant(Value::String(text))
            if dialog_corpus::position::Position::try_from(text.as_str()).is_ok() =>
        {
            Some(text.clone())
        }
        _ => None,
    }
}

/// The fact `fact`, a read or a write, as the engine
/// reads one: `(demo.grocery ?item done: (:one (:boolean ?done)))`.
pub(crate) fn engine_read(fact: &Fact) -> Result<Syntax, Error> {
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
                (Syntax::Blank, _) => Syntax::Variable(format!("{domain}-key")),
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
        Some(word) if word == primitive::IN || word == primitive::DEDUCED => inner(),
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

/// A formula, a constraint or a type as the engine reads one:
/// `(?d boolean/not ?f)` is `(:boolean/not ?d is: ?f)`.
pub(crate) fn engine_premise(premise: &Premise) -> Result<Syntax, Error> {
    let tree = premise.form();
    let label = |word: &str| syntax::entity(&format!("{word}:")).map(Syntax::Constant);
    let application = |operator: Syntax, items: Vec<Syntax>, terms: BTreeMap<String, Syntax>| {
        Syntax::Application(Box::new(operator), Parameters { items, terms })
    };
    match premise {
        Premise::Fact(fact) => engine_read(fact),
        Premise::Type { kind, of } => {
            Ok(application(label(kind)?, vec![of.clone()], BTreeMap::new()))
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
            // `({:source ?found :fallback ?none} coalesce ?rows)`: the
            // engine's `coalesce`, its cells the record's members.
            "coalesce" => {
                let Syntax::Map(entries) = left else {
                    return Err(Error::Refused(format!(
                        "{tree}: coalesce takes a record, `{{:source ?a :fallback ?b}}`"
                    )));
                };
                let mut terms = BTreeMap::from([("is".to_string(), right.clone())]);
                for (key, part) in entries {
                    match member(key) {
                        Some(cell @ ("source" | "fallback")) => {
                            terms.insert(cell.to_string(), part.clone());
                        }
                        _ => {
                            return Err(Error::Refused(format!(
                                "{tree}: coalesce takes `:source` and `:fallback`, and {key} is \
                                 neither"
                            )));
                        }
                    }
                }
                Ok(application(label("coalesce")?, Vec::new(), terms))
            }
            other => Err(Error::Unsupported(format!(
                "{tree}: the constraint `{other}` has no spelling in a rule of the notation yet"
            ))),
        },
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
                // The engine's `entity/from`, of the record as written: its
                // keys are names, which hold no `/` or `.`.
                "entity/from" => {
                    let record = record("`entity/from`")?;
                    if let Some((key, _)) = record.iter().find(|(key, _)| key.contains(['/', '.']))
                    {
                        return Err(Error::Unsupported(format!(
                            "{tree} derives from the key :{key}: a key of what an entity is \
                             derived from is a name, with no `/` or `.`"
                        )));
                    }
                    Ok(application(
                        label("entity/from")?,
                        vec![input.clone()],
                        BTreeMap::from([("is".into(), output.clone())]),
                    ))
                }
                engine if ENGINE_FORMULAS.iter().any(|(known, _)| *known == engine) => {
                    let mut parts: BTreeMap<String, Syntax> =
                        record(&format!("`{engine}`"))?.into_iter().collect();
                    parts.insert("is".into(), output.clone());
                    let items = match input {
                        Syntax::Map(_) => Vec::new(),
                        single => vec![single.clone()],
                    };
                    Ok(application(label(engine)?, items, parts))
                }
                supplied if crate::supplied::NAMES.contains(&supplied) => {
                    let mut parts: BTreeMap<String, Syntax> =
                        record(&format!("`{supplied}`"))?.into_iter().collect();
                    if let Syntax::Map(entries) = output {
                        for (key, value) in entries {
                            let name = match key {
                                Syntax::Constant(Value::String(text)) => Some(text.clone()),
                                other => {
                                    member(other).map(str::to_string).or_else(|| match other {
                                        Syntax::Reference(name) if name != crate::pattern::REST => {
                                            Some(name.clone())
                                        }
                                        _ => None,
                                    })
                                }
                            }
                            .ok_or_else(|| {
                                Error::Refused(format!(
                                    "{tree} gives `{supplied}` an output key {key} that is not a \
                                     field name"
                                ))
                            })?;
                            parts.insert(name, value.clone());
                        }
                    }
                    Ok(application(
                        label(&crate::supplied::keyword(supplied))?,
                        Vec::new(),
                        parts,
                    ))
                }
                _ => Err(Error::Unsupported(format!("{tree}: no such formula"))),
            }
        }
        Premise::Resolver { name, .. } => Err(Error::Unsupported(format!(
            "{tree}: the resolver `{name}` is read in a query, and a rule of the notation \
             reads none yet"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parse::parse;

    /// The notation and the engine derive one entity from one record: a
    /// send's invocation worked out here and the engine's `entity/from`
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
                name: "entity/from".into(),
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
