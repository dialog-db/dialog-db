//! Resolving: each short name of a core form replaced by what its claim
//! declares, giving the primitive form, and for each use, what it
//! referred to and which part it produced (`guide/src/definitions.md`,
//! "Resolving and inlining").
//!
//! ```clj
//! (?item :grocery/done ?done)
//! ; resolves, through (claim (entity :grocery/done boolean)
//! ;                     {:the :demo.grocery/done :cardinality :one}), to
//! (_ claim/one {:the :demo.grocery/done :of ?item :is (boolean ?done)})
//! ```
//!
//! - The layer is the claim's, `:control` for a command; with none, a
//!   read is of any layer, `_`, a write of an `induce` lands in
//!   `:memory`, and a deduction takes the layer of what it was deduced
//!   from, `_`.
//! - The relation is `claim/one` or `claim/many`, as the claim's
//!   cardinality says.
//! - A read types a variable or a hole by the claim, `(boolean ?done)`;
//!   a constant carries its own type, and a write's value is what binds
//!   it.
//! - A record is one value (the maintainer, 2026-12-06: "it is spelled
//!   as one value so it should be stored as such"). A read of one names
//!   the members it wants and holds others, `{:done false ... _}`;
//!   `(option ?x)` reads a member that may be missing.
//! - A keyed collection's entry is a relation of the collection's
//!   domain at the key: `{:domain :app.list.item :name ?position}`.
//! - A relation named by a variable on a named subject,
//!   `(:invoke! ?name ?payload)`, is a fact whose `:the` is the variable.
//! - Formulas and constraints are kept as they are written.
//!
//! A refusal says the part of the form as written it is about.

use dialog_corpus::Value;

use crate::Error;
use crate::compile::ENGINE_FORMULAS;
use crate::syntax::Syntax;
use crate::written::Segment;

use super::claim::{Claim, Field, Relations, Type};
use super::core::{Core, Kind, Member};
use super::primitive::{CONSTRAINTS, Definition, Fact, Premise, Selector, The};
use super::{Refusal, formula_parts, is_fact, keyword, member, option, typed};

/// A use of a short name: the name written, what it referred to, its
/// arguments where it is a concept's, and the part of the core form it
/// produced.
#[derive(Clone, Debug, PartialEq)]
pub struct Use {
    /// The name as written, `:grocery/toggle`, or the variable that
    /// names it.
    pub name: Syntax,
    /// What it referred to: `claim:` or `concept:` and the reference of
    /// the form that declared it; every claim it ranges over, for a
    /// variable.
    pub refers: Vec<String>,
    /// The set and the place in it of the part it produced: `[:when 0]`.
    pub produced: (String, usize),
    /// The record a use of a concept names.
    pub args: Option<Syntax>,
}

impl Use {
    /// The use, printed: `{:name :grocery/toggle :refers claim:… :produced [:when 0]}`.
    pub fn form(&self) -> Syntax {
        let refers = match self.refers.as_slice() {
            [one] => Syntax::Reference(one.clone()),
            several => Syntax::Tuple(
                several
                    .iter()
                    .map(|refers| Syntax::Reference(refers.clone()))
                    .collect(),
            ),
        };
        let mut entries = vec![
            (Syntax::Reference("name".into()), self.name.clone()),
            (Syntax::Reference("refers".into()), refers),
            (
                Syntax::Reference("produced".into()),
                Syntax::Tuple(vec![
                    keyword(&self.produced.0),
                    Syntax::Constant(Value::UnsignedInt((self.produced.1 as u64).into())),
                ]),
            ),
        ];
        if let Some(args) = &self.args {
            entries.push((Syntax::Reference("args".into()), args.clone()));
        }
        Syntax::Map(entries)
    }
}

/// What resolving a core form gives.
#[derive(Clone, Debug, PartialEq)]
pub struct Resolved {
    /// The primitive form.
    pub primitive: Definition,
    /// The uses, in the order of the sets and their members.
    pub uses: Vec<Use>,
}

/// How a fact is used.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Role {
    /// Read, in `:when` or `:unless`.
    Read,
    /// Asserted or retracted by an `induce`.
    Write,
    /// Concluded by a `deduce`.
    Conclude,
}

/// Resolve `core` through the claims `relations` declares.
pub fn resolve(core: &Core, relations: &Relations) -> Result<Resolved, Refusal> {
    let mut uses = Vec::new();
    let mut primitive = Definition {
        kind: core.kind,
        when: Vec::new(),
        unless: Vec::new(),
        assert: Vec::new(),
        retract: Vec::new(),
        keys: core.keys.clone(),
    };
    for (set, members, into) in [
        ("when", &core.when, &mut primitive.when),
        ("unless", &core.unless, &mut primitive.unless),
    ] {
        for (at, member) in members.iter().enumerate() {
            let (premise, used) = premise(member, relations)?;
            if let Some(mut used) = used {
                used.produced = (set.into(), at);
                uses.push(used);
            }
            into.push(premise);
        }
    }
    let role = match core.kind {
        Kind::Deduce => Role::Conclude,
        Kind::Induce => Role::Write,
    };
    for (set, members, into) in [
        ("assert", &core.assert, &mut primitive.assert),
        ("retract", &core.retract, &mut primitive.retract),
    ] {
        for (at, member) in members.iter().enumerate() {
            if let Some(fact) = primitive_fact(member)? {
                into.push(fact);
                continue;
            }
            if !is_fact(&member.form) {
                return Err((
                    member.written(&[]),
                    Error::Refused(format!(
                        "{} is no fact: what a rule writes is written `(subject :relation value)`",
                        member.form
                    )),
                ));
            }
            let (fact, mut used) = fact(member, relations, role)?;
            used.produced = (set.into(), at);
            uses.push(used);
            into.push(fact);
        }
    }
    Ok(Resolved { primitive, uses })
}

/// The primitive fact `member` already is, where it is one.
fn primitive_fact(member: &Member) -> Result<Option<Fact>, Refusal> {
    Fact::read(&member.form).map_err(|error| (member.written(&[]), error))
}

/// A premise of `:when` or `:unless`, and its use where it names a
/// relation.
pub(crate) fn premise(
    member: &Member,
    relations: &Relations,
) -> Result<(Premise, Option<Use>), Refusal> {
    if let Some(fact) = primitive_fact(member)? {
        return Ok((Premise::Fact(Box::new(fact)), None));
    }
    if is_fact(&member.form) {
        let (fact, used) = fact(member, relations, Role::Read)?;
        return Ok((Premise::Fact(Box::new(fact)), Some(used)));
    }
    if typed(&member.form).is_some() || formula_parts(&member.form).is_some() {
        let premise = Premise::read(&member.form).map_err(|error| (member.written(&[]), error))?;
        formula(&premise).map_err(|error| (member.written(&[]), error))?;
        return Ok((premise, None));
    }
    Err((
        member.written(&[]),
        Error::Refused(format!(
            "{} is no fact, formula or constraint: a premise is `(subject :relation value)`, \
             `(input name output)` or `(term name term)`",
            member.form
        )),
    ))
}

/// Whether the formula or constraint `premise` names one there is.
pub(crate) fn formula(premise: &Premise) -> Result<(), Error> {
    let Premise::Formula { name, .. } = premise else {
        return Ok(());
    };
    let tree = premise.form();
    match name.as_str() {
        "entity/from" => match premise {
            Premise::Formula {
                input: Syntax::Map(_),
                ..
            } => Ok(()),
            Premise::Formula { input, .. } => Err(Error::Refused(format!(
                "{tree} derives an entity from {input}: `entity/from` takes a record, \
                 `({{:todo ?t}} entity/from ?e)`"
            ))),
            _ => Ok(()),
        },
        engine if ENGINE_FORMULAS.iter().any(|(known, _)| *known == engine) => Ok(()),
        "count" => Err(Error::Unsupported(format!(
            "{tree} counts the rows its premises match: what is counted is a set a query \
             gathers, `(?x :rel (distinct ?all))`, counted inside a record, `(is ?n {{:count \
             (count ?all)}})`; a count of rows is a later step"
        ))),
        other => Err(Error::Unsupported(format!(
            "{tree} applies the formula {other}: the formulas are {}, `entity/from` and {}",
            CONSTRAINTS
                .iter()
                .map(|name| format!("`{name}`"))
                .collect::<Vec<_>>()
                .join(", "),
            ENGINE_FORMULAS
                .iter()
                .map(|(name, _)| format!("`{name}`"))
                .collect::<Vec<_>>()
                .join(", ")
        ))),
    }
}

/// The parts of a fact of one relation: its subject, its relation and
/// its value.
fn parts(form: &Syntax) -> Option<(&Syntax, &Syntax, &Syntax)> {
    match form {
        Syntax::Application(subject, operand) => match operand.items.as_slice() {
            [relation, value] => Some((subject, relation, value)),
            _ => None,
        },
        _ => None,
    }
}

/// The fact `member`, a fact of one relation in short names, resolves
/// to as `role`, and its use.
pub(crate) fn fact(
    member: &Member,
    relations: &Relations,
    role: Role,
) -> Result<(Fact, Use), Refusal> {
    let form = &member.form;
    let Some((subject, relation, value)) = parts(form) else {
        return Err((
            member.written(&[]),
            Error::Refused(format!("{form} is no fact of one relation")),
        ));
    };
    if let Syntax::Variable(name) = relation {
        return ranging(member, relations, role, subject, name, value);
    }
    let Some(name) = relation.as_label() else {
        return Err((
            member.written(&[Segment::Item(0)]),
            Error::Refused(format!(
                "{form} names the relation {relation}: it is a keyword"
            )),
        ));
    };
    if relations.query(name).is_some() {
        return Err((
            member.written(&[Segment::Item(0)]),
            match role {
                Role::Read => Error::Unsupported(format!(
                    "{form} reads `:{name}`, a query: a query is asked in a `select` or read in \
                     another query; a rule reads no query yet, since a query has no primitive \
                     form"
                )),
                _ => Error::Refused(format!(
                    "{form} writes `:{name}`, which a query computes: a query's answer is not \
                     written"
                )),
            },
        ));
    }
    let claim = relations
        .fitting(name, subject, value)
        .map_err(|(part, error)| {
            let inside = match part {
                Some(0) => vec![Segment::Operator],
                Some(_) => vec![Segment::Item(1)],
                None => vec![Segment::Item(0)],
            };
            (member.written(&inside), error)
        })?;
    let at_value = || member.written(&[Segment::Item(1)]);
    if role != Role::Read {
        written(form, name, value, claim).map_err(|error| (at_value(), error))?;
    }
    let layer = match (&claim.layer, role) {
        (Some(layer), _) => keyword(layer),
        (None, Role::Write) => keyword("memory"),
        (None, _) => Syntax::Blank,
    };
    let (the, is) = match &claim.value {
        Type::Keyed { value: kind, .. } => {
            let Syntax::Map(entries) = value else {
                return Err((
                    at_value(),
                    Error::Unsupported(format!(
                        "{form} gives `:{name}` {value}: an entry of a keyed collection is \
                         written `{{key value}}`; the collection bound whole is a later step"
                    )),
                ));
            };
            let [(key, entry)] = entries.as_slice() else {
                return Err((
                    at_value(),
                    Error::Refused(format!(
                        "{form} gives `:{name}` {value}: a fact names one entry, `{{key value}}`"
                    )),
                ));
            };
            // A keyword written as a map's key reads as a name,
            // `{:todo/create …}`.
            if !matches!(
                key,
                Syntax::Variable(_)
                    | Syntax::Blank
                    | Syntax::Constant(Value::String(_))
                    | Syntax::Reference(_)
            ) && key.as_label().is_none()
            {
                return Err((
                    at_value(),
                    Error::Refused(format!(
                        "{form} keys an entry by {key}: a key is text, a keyword or a variable"
                    )),
                ));
            }
            (
                The::Entry {
                    domain: member_domain(&claim.the),
                    // A keyword written as a map's key reads as a name:
                    // it is the keyword it was written as.
                    key: match key {
                        Syntax::Reference(name) => keyword(name),
                        other => other.clone(),
                    },
                },
                annotate(entry, kind, role),
            )
        }
        kind => (
            The::Attribute(claim.the.clone()),
            annotate(value, kind, role),
        ),
    };
    let fact = Fact {
        layer,
        selector: claim.selector(),
        the,
        of: subject.clone(),
        is,
        deduced: None,
    };
    let used = Use {
        name: keyword(name),
        refers: vec![claim.refers()],
        produced: (String::new(), 0),
        args: claim.concept.then(|| value.clone()),
    };
    Ok((fact, used))
}

/// What a write of `claim` must give: a record names every member not
/// typed `(option …)`.
fn written(form: &Syntax, name: &str, value: &Syntax, claim: &Claim) -> Result<(), Error> {
    let (Type::Record(members), Syntax::Map(entries)) = (&claim.value, value) else {
        return Ok(());
    };
    let named: Vec<&str> = entries.iter().filter_map(|(key, _)| member(key)).collect();
    if let Some((missing, _)) = members
        .iter()
        .find(|(label, field)| !field.optional && !named.contains(&label.as_str()))
    {
        return Err(Error::Refused(format!(
            "{form} writes `:{name}` with no `:{missing}`, and only a member typed `(option …)` \
             may be left out"
        )));
    }
    Ok(())
}

/// A fact whose relation is the variable `name`, on a named subject:
/// it reads every claim on the subject, and is held to what each says.
fn ranging(
    member: &Member,
    relations: &Relations,
    role: Role,
    subject: &Syntax,
    name: &str,
    value: &Syntax,
) -> Result<(Fact, Use), Refusal> {
    let form = &member.form;
    if role != Role::Read {
        return Err((
            member.written(&[Segment::Item(0)]),
            Error::Unsupported(format!(
                "{form} writes a relation named by a variable: what it writes is not one \
                 relation"
            )),
        ));
    }
    let claims = match subject {
        Syntax::Constant(Value::Entity(_)) => relations.on(subject),
        _ => Vec::new(),
    };
    if claims.is_empty() {
        return Err((
            member.written(&[Segment::Item(0)]),
            Error::Refused(format!(
                "{form} names its relation by ?{name}, and no claim is declared on {subject}: a \
                 relation named by a variable ranges over the claims on its subject"
            )),
        ));
    }
    for claim in &claims {
        if let Some(why) = claim.value.misfit(value) {
            return Err((
                member.written(&[Segment::Item(1)]),
                Error::Refused(format!("{form}, as `:{}`, gives {why}", claim.name)),
            ));
        }
    }
    let one = |of: &dyn Fn(&Claim) -> Syntax| {
        let first = of(claims[0]);
        claims
            .iter()
            .all(|claim| of(claim) == first)
            .then_some(first)
    };
    let layer = one(&|claim: &Claim| claim.layer.as_deref().map_or(Syntax::Blank, keyword))
        .unwrap_or(Syntax::Blank);
    let selector = match one(&|claim: &Claim| Syntax::Reference(claim.selector().name().into())) {
        Some(Syntax::Reference(name)) => Selector::of(&name).unwrap_or(Selector::Many),
        _ => Selector::Many,
    };
    Ok((
        Fact {
            layer,
            selector,
            the: The::Variable(name.to_string()),
            of: subject.clone(),
            is: value.clone(),
            deduced: None,
        },
        Use {
            name: Syntax::Variable(name.to_string()),
            refers: claims.iter().map(|claim| claim.refers()).collect(),
            produced: (String::new(), 0),
            args: None,
        },
    ))
}

/// `value` typed as a value of `kind` is, where `role` reads it: a
/// variable or a hole gets the type, a record its members theirs, and a
/// read of a record holds members it does not name, `... _`. A write's
/// value, and a constant, is as written.
fn annotate(value: &Syntax, kind: &Type, role: Role) -> Syntax {
    // A value that may be missing is typed wherever it stands: the
    // engine tells a member that may be missing by its type.
    if let Some(inner) = option(value) {
        return super::apply("option", vec![annotate(inner, kind, Role::Read)]);
    }
    if role != Role::Read {
        return match (value, kind) {
            (Syntax::Map(entries), Type::Record(members)) => Syntax::Map(
                entries
                    .iter()
                    .map(|(key, member_value)| {
                        let field = member(key)
                            .and_then(|name| members.iter().find(|(known, _)| known == name))
                            .map(|(_, field)| field.kind.clone())
                            .unwrap_or(Type::Any);
                        (key.clone(), annotate(member_value, &field, role))
                    })
                    .collect(),
            ),
            _ => value.clone(),
        };
    }
    if let Some(inner) = super::wrapped(value, "distinct") {
        return super::apply("distinct", vec![annotate(inner, kind, role)]);
    }
    match (value, kind) {
        (Syntax::Variable(_) | Syntax::Blank, kind) => match kind.word() {
            Some(word) => super::apply(word, vec![value.clone()]),
            None => value.clone(),
        },
        (Syntax::Map(entries), Type::Record(members)) => {
            let rest = |key: &Syntax| matches!(key, Syntax::Reference(name) if name == crate::pattern::REST);
            let mut typed: Vec<(Syntax, Syntax)> = entries
                .iter()
                .map(|(key, member_value)| {
                    let field = member(key)
                        .and_then(|name| members.iter().find(|(known, _)| known == name))
                        .map(|(_, field)| field.kind.clone())
                        .unwrap_or(Type::Any);
                    match rest(key) {
                        true => (key.clone(), member_value.clone()),
                        false => (key.clone(), annotate(member_value, &field, role)),
                    }
                })
                .collect();
            if !entries.iter().any(|(key, _)| rest(key)) {
                typed.push((
                    Syntax::Reference(crate::pattern::REST.into()),
                    Syntax::Blank,
                ));
            }
            Syntax::Map(typed)
        }
        _ => value.clone(),
    }
}

/// The domain the entries of a keyed collection kept under `the` are
/// kept in: `app.list/item` gives `app.list.item`.
pub(crate) fn member_domain(the: &str) -> String {
    let (domain, name) = the.split_once('/').unwrap_or((the, ""));
    format!("{domain}.{name}")
}

/// The members of a concept's record, typed as `when`, the concept's
/// body resolved, types the variables each holds: what
/// [`Relations::concept`] declares.
pub(crate) fn concept_members(head: &Syntax, when: &[Premise]) -> Vec<(String, Field)> {
    let mut members = typed_members(head, when);
    members.sort_by(|(a, _), (b, _)| a.cmp(b));
    members
}

/// The members of a concept's record, in the order its head writes them.
fn typed_members(head: &Syntax, when: &[Premise]) -> Vec<(String, Field)> {
    let mut known: Vec<(String, Type, bool)> = Vec::new();
    fn learn(value: &Syntax, optional: bool, known: &mut Vec<(String, Type, bool)>) {
        if let Some(inner) = option(value) {
            return learn(inner, true, known);
        }
        if let Some((word, Syntax::Variable(name))) = typed(value) {
            known.push((name.clone(), Type::Word(word.to_string()), optional));
        }
        if let Syntax::Map(entries) = value {
            for (_, member_value) in entries {
                learn(member_value, optional, known);
            }
        }
    }
    for premise in when {
        if let Premise::Fact(fact) = premise {
            learn(&fact.is, false, &mut known);
            if let Syntax::Variable(name) = &fact.of {
                known.push((name.clone(), Type::Word("entity".into()), false));
            }
        }
    }
    let Some((_, _, Syntax::Map(entries))) = parts(head) else {
        return Vec::new();
    };
    entries
        .iter()
        .filter_map(|(key, value)| {
            let name = member(key)?;
            let (variable, optional) = match option(value) {
                Some(Syntax::Variable(variable)) => (Some(variable), true),
                _ => match value {
                    Syntax::Variable(variable) => (Some(variable), false),
                    _ => (None, false),
                },
            };
            let found = variable.and_then(|variable| {
                known
                    .iter()
                    .find(|(name, _, _)| name == variable)
                    .map(|(_, kind, bound_optional)| (kind.clone(), *bound_optional))
            });
            let (kind, bound_optional) = match (found, value) {
                (Some(found), _) => found,
                (None, Syntax::Constant(constant)) => (constant_type(constant), false),
                (None, _) => (Type::Any, false),
            };
            Some((
                name.to_string(),
                Field {
                    kind,
                    optional: optional || bound_optional,
                },
            ))
        })
        .collect()
}

/// The type a constant carries.
pub(crate) fn constant_type(constant: &Value) -> Type {
    match constant {
        Value::String(_) => Type::Word("text".into()),
        Value::Boolean(_) => Type::Word("boolean".into()),
        Value::Entity(_) => Type::Word("entity".into()),
        Value::UnsignedInt(_) => Type::Word("natural".into()),
        Value::SignedInt(_) => Type::Word("integer".into()),
        Value::Float(_) => Type::Word("float".into()),
        Value::Symbol(_) => Type::Word("symbol".into()),
        Value::Bytes(_) => Type::Word("bytes".into()),
        _ => Type::Any,
    }
}

/// Resolve the facts of a body that is asked, a `select`'s or a
/// `query`'s: each relation of a fact read. A query named in it is
/// given back as `Err(None)`, for the caller to read as a query.
pub(crate) fn body(
    member: &Member,
    relations: &Relations,
) -> Result<Result<Fact, Option<String>>, Refusal> {
    if let Some((_, Syntax::Variable(_), _)) = parts(&member.form) {
        return Err((
            member.written(&[Segment::Item(0)]),
            Error::Unsupported(format!(
                "{} names its relation by a variable: a relation named by a variable is read \
                 only as a premise of a rule on a named subject, `(:invoke! ?name ?payload)`, \
                 where it ranges over the claims on it",
                member.form
            )),
        ));
    }
    if let Some((_, relation, _)) = parts(&member.form)
        && let Some(name) = relation.as_label()
        && relations.query(name).is_some()
    {
        return Ok(Err(Some(name.to_string())));
    }
    fact(member, relations, Role::Read).map(|(fact, _)| Ok(fact))
}
