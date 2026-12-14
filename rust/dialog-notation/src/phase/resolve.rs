//! Resolving: each short name of a core form replaced by what its claim
//! declares, giving the primitive form, and for each use, what it
//! referred to and which part it produced (`guide/src/definitions.md`,
//! "Resolving and inlining").
//!
//! ```clj
//! (?item :grocery/done ?done)
//! ; resolves, through (claim (:grocery/done boolean)
//! ;                     {:the :demo.grocery/done :cardinality :one}), to
//! (_ claim/one {:the :demo.grocery/done :of ?item :is (boolean ?done)})
//! ```
//!
//! - The layer is the claim's, `:channel` for a command; with none, a
//!   read is of any layer, `_`, a write of an `induce` names `:memory`,
//!   the primary, where the engine puts a write that names no layer, and
//!   a deduction takes the layer of what it was deduced from, `_`. A
//!   layer the author wrote is kept.
//! - A fact an `induce` asserts or retracts names one layer: `_` there is
//!   refused, [`Error::Unplaced`]. A layer named by a constant is one
//!   whose name says it is a layer, `memory:`, `session:` or `channel:`
//!   or a name under one of them: any other names no layer, which the
//!   engine refuses a rule for at install, and is refused here, read or
//!   written, [`Error::UnknownLayer`].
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
//! - Every fact names its entity. A send, a command written as its name
//!   and its payload, is gone by the time a form gets here: the
//!   expansion wrote it as a fact of the invocation and the derivation
//!   of that entity (`prelude.clj`, [`super::expand`]). A premise that
//!   reads a command may leave its entity out, `(:todo/toggle! {:item
//!   ?todo})`, read as `(_ :todo/toggle! {:item ?todo})`; any other fact
//!   still written with no entity is refused, [`Error::Subjectless`], or
//!   [`Error::Undeclared`] where no claim declares its relation.
//! - The derivation of an invocation, `({:relation :todo/create
//!   :payload {…}} entity/from ?invocation)`, names its relation by its
//!   short name; it resolves to the attribute of the claim the payload
//!   fits, and the payload is typed as the write's value is
//!   ([`super::claim::invocation`]):
//!
//!   ```clj
//!   (induce {:when   #{({:relation :todo/create :payload {:list list:home
//!                        :title "Buy milk" :position "a"}} entity/from ?invocation[0])}
//!            :assert #{(?invocation[0] :todo/create
//!                        {:list list:home :title "Buy milk" :position "a"})}})
//!   ; resolves to
//!   (induce {:when   #{({:relation :app.todo/create :payload {:list list:home
//!                        :title "Buy milk" :position "a"}} entity/from ?invocation[0])}
//!            :assert #{(:channel claim/many
//!                        {:the :app.todo/create :of ?invocation[0]
//!                         :is {:list list:home :title "Buy milk" :position "a"}})}})
//!   ```
//!
//! - A relation is named by a keyword; one named by a variable is
//!   refused.
//! - Formulas and constraints are kept as they are written, but for a
//!   fact an `=` constraint's value holds, a handler in markup: it is
//!   resolved as a fact a rule writes is, in its place ([`sends`]):
//!
//!   ```clj
//!   (?view = [:input {:onchange (?invocation :grocery/toggle {:item ?item})}])
//!   ; resolves to
//!   (?view = [:input {:onchange (:channel claim/many
//!                                 {:the :demo.grocery/toggle :of ?invocation
//!                                  :is {:item ?item}})}])
//!   ```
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
use super::{Refusal, fact_parts, formula_parts, is_fact, keyword, member, option, typed};

/// A use of a short name: the name written, what it referred to, its
/// arguments where it is a concept's, and the part of the core form it
/// produced.
#[derive(Clone, Debug, PartialEq)]
pub struct Use {
    /// The name as written, `:grocery/toggle`.
    pub name: Syntax,
    /// What it referred to: `claim:` or `concept:` and the reference of
    /// the form that declared it.
    pub refers: Vec<String>,
    /// The set and the place in it of the part it produced: `[:when 0]`.
    pub produced: (String, usize),
    /// Where inside that part, for a send inside a value, a handler in
    /// markup: the part of the constraint, `2` for its value, then each
    /// place in the markup down to the attribute that holds it, `[2 1 1
    /// :onchange]`. Empty for a use that produced the whole part.
    pub inside: Vec<Syntax>,
    /// The record a use of a concept names.
    pub args: Option<Syntax>,
}

impl Use {
    /// The use, printed: `{:name :grocery/toggle :refers claim:… :produced
    /// [:when 0]}`, or, for a handler, `:produced [:when 1 2 1 1 :onchange]`.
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
                Syntax::Tuple(
                    [
                        keyword(&self.produced.0),
                        Syntax::Constant(Value::UnsignedInt((self.produced.1 as u64).into())),
                    ]
                    .into_iter()
                    .chain(self.inside.iter().cloned())
                    .collect(),
                ),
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
    /// Asserted by an `induce`.
    Write,
    /// Retracted by an `induce`: a value is taken back whatever type the
    /// claim gives it, since what is stored may be what a peer, a release
    /// or a rule wrote before the claim said otherwise.
    Retract,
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
            let (premise, sent) = sends(premise, member, relations)?;
            if !sent.is_empty() && set == "unless" {
                return Err((
                    member.written(&[]),
                    Error::Refused(format!(
                        "{} holds a handler under `:unless`, which binds nothing: markup is \
                         bound in `:when`",
                        member.form
                    )),
                ));
            }
            for mut used in sent {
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
    for written in [&core.assert, &core.retract] {
        if let Some(refused) = mistyped(written, &primitive.when, relations) {
            return Err(refused);
        }
    }
    if let Some(refused) = unlisted(&core.assert, &primitive.when, relations) {
        return Err(refused);
    }
    for (set, members, into) in [
        ("assert", &core.assert, &mut primitive.assert),
        ("retract", &core.retract, &mut primitive.retract),
    ] {
        for (at, member) in members.iter().enumerate() {
            if let Some(fact) = primitive_fact(member)? {
                if matches!(role, Role::Write | Role::Retract) && fact.layer == Syntax::Blank {
                    return Err((
                        member.written(&[Segment::Operator]),
                        Error::Unplaced(member.form.to_string()),
                    ));
                }
                placed(&fact, member)?;
                if set == "assert" {
                    commanded(&fact, member, core.kind, &primitive.when, relations)?;
                }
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
            let role = match (role, set) {
                (Role::Write, "retract") => Role::Retract,
                (role, _) => role,
            };
            let (fact, mut used) = fact(member, relations, role)?;
            placed(&fact, member)?;
            if set == "assert" {
                commanded(&fact, member, core.kind, &primitive.when, relations)?;
            }
            used.produced = (set.into(), at);
            uses.push(used);
            into.push(fact);
        }
    }
    Ok(Resolved { primitive, uses })
}

/// Refuse `fact`, asserted by `member` in a definition of `kind` over the
/// premises `when`, where it is a fact of a command's attribute, through
/// whichever claim, cardinality or selector it was written: a command's
/// attribute holds only invocations, each a send. A deduction does not
/// conclude one ([`Error::Concluded`]): it would hold a command standing
/// for as long as its premises do. An `induce` writes one only as a send's
/// expansion does, into the channel through `claim/many`, of the entity
/// an `entity/from` among its premises derives from exactly the
/// attribute and payload ([`Error::Forged`]). A second claim over a
/// command's attribute, `(claim (:todo/fake {…}) {:the :xyz.todo/add
/// :cardinality :one :in :channel})`, writes nothing a send would not.
fn commanded(
    fact: &Fact,
    member: &Member,
    kind: Kind,
    when: &[Premise],
    relations: &Relations,
) -> Result<(), Refusal> {
    let The::Attribute(the) = &fact.the else {
        return Ok(());
    };
    if !relations.kept_under(the).iter().any(|claim| claim.command) {
        return Ok(());
    }
    if kind == Kind::Deduce {
        return Err((
            member.written(&[]),
            Error::Concluded(member.form.to_string()),
        ));
    }
    let sent = fact.layer.as_label() == Some(crate::primitive::CHANNEL)
        && fact.selector == Selector::Many
        && matches!(fact.of, Syntax::Variable(_))
        && when.contains(&super::claim::invocation(the, &fact.is, &fact.of));
    if sent {
        return Ok(());
    }
    Err((member.written(&[]), Error::Forged(member.form.to_string())))
}

/// The first write of `asserted` (or retracted) whose value, or a collection's key,
/// is a variable the premises `when` bind to a type no value of which is
/// of the type the write's claim gives it, `(?m :message/t ?n)` with `t`
/// text and `?n` read `(?m :message/n ?n)`, an integer: the rule would
/// conclude nothing, so it is refused at the check. A type that is
/// `any`, or not known on either side, refuses nothing, and a number of
/// any kind or size can be of another: the engine converts it, and a
/// value that does not fit, `300` into `integer8`, concludes nothing for
/// that entity, which is data, not the rule.
fn mistyped(asserted: &[Member], when: &[Premise], relations: &Relations) -> Option<Refusal> {
    // The type words the premises read each variable as.
    let mut known: Vec<(String, String)> = Vec::new();
    fn learn(value: &Syntax, known: &mut Vec<(String, String)>) {
        if let Some(inner) = option(value) {
            return learn(inner, known);
        }
        if let Some((word, Syntax::Variable(name))) = typed(value) {
            known.push((name.clone(), word.to_string()));
        }
        if let Syntax::Map(entries) = value {
            for (_, member_value) in entries {
                learn(member_value, known);
            }
        }
    }
    for premise in when {
        if let Premise::Fact(fact) = premise {
            learn(&fact.is, &mut known);
        }
    }
    // A sized number is a number of its kind: `integer64` an integer.
    fn numeric(word: &str) -> bool {
        matches!(
            crate::primitive::sized(word).0,
            "natural" | "integer" | "float"
        )
    }
    // The variable of `value`, and the type words it is read as that
    // `declared` holds no value of.
    let clash = |value: &Syntax, declared: &str| -> Option<(String, String)> {
        let value = option(value).unwrap_or(value);
        let Syntax::Variable(name) = value else {
            return None;
        };
        known
            .iter()
            .find(|(variable, word)| {
                variable == name
                    && word != "any"
                    && word != declared
                    && !(numeric(word) && numeric(declared))
            })
            .map(|(_, word)| (format!("?{name}"), word.clone()))
    };
    fn walk<'a>(value: &'a Syntax, kind: &'a Type, found: &mut Vec<(&'a Syntax, String)>) {
        let value = option(value).unwrap_or(value);
        match (value, kind) {
            (Syntax::Map(entries), Type::Record(members)) => {
                for (key, member_value) in entries {
                    if let Some((_, field)) =
                        member(key).and_then(|name| members.iter().find(|(known, _)| known == name))
                    {
                        walk(member_value, &field.kind, found);
                    }
                }
            }
            (Syntax::Map(entries), Type::Keyed { key, value: kind }) => {
                for (entry_key, entry_value) in entries {
                    // A key names the attribute an entry is kept under:
                    // text, of a text or a positional collection.
                    if key == "text" || key == super::claim::POSITION {
                        found.push((entry_key, "text".into()));
                    }
                    walk(entry_value, kind, found);
                }
            }
            (value, kind) => {
                if let Some(word) = kind.word().filter(|word| *word != "any") {
                    found.push((value, word.to_string()));
                }
            }
        }
    }
    for member in asserted {
        let Some((Some(subject), relation, value)) = fact_parts(&member.form) else {
            continue;
        };
        let Some(claim) = relation
            .as_label()
            .and_then(|name| relations.fitting(name, subject, &value, false).ok())
        else {
            continue;
        };
        let mut found = Vec::new();
        walk(&value, &claim.value, &mut found);
        for (written, declared) in found {
            if let Some((variable, bound)) = clash(written, &declared) {
                return Some((
                    member.written(&[]),
                    Error::Mistyped(Box::new(crate::Mistyped {
                        write: member.form.to_string(),
                        variable,
                        declared,
                        bound,
                    })),
                ));
            }
        }
    }
    None
}

/// The first write of `asserted` whose value, or a member of its record,
/// is a variable its claim types with a listing, `[:low :mid :high]`, and
/// which the premises `when` do not bind to a listed case
/// ([`Error::Unlisted`]): a case the listing does not list, `:huge`,
/// would be stored under the listed type, which no write of a constant
/// may do. A variable is bound to a listed case by a fact read through a
/// listing within the claim's, or by an equality with a listed case or
/// with a variable so bound; one bound otherwise, by a read of a wider
/// type (an `entity` field of a command), an equality with such a
/// variable, or a formula's or a resolver's output, is refused. It
/// holds of an `induce`'s writes and of what a `deduce` concludes alike.
fn unlisted(asserted: &[Member], when: &[Premise], relations: &Relations) -> Option<Refusal> {
    // Each variable a value of `kind` holds in `value`, with that kind.
    fn kinds<'a>(value: &'a Syntax, kind: &'a Type, found: &mut Vec<(String, &'a Type)>) {
        let value = option(value).unwrap_or(value);
        let value = typed(value).map_or(value, |(_, inner)| inner);
        match (value, kind) {
            (Syntax::Variable(name), kind) => found.push((name.clone(), kind)),
            (Syntax::Map(entries), Type::Record(members)) => {
                for (key, member_value) in entries {
                    if let Some((_, field)) =
                        member(key).and_then(|name| members.iter().find(|(known, _)| known == name))
                    {
                        kinds(member_value, &field.kind, found);
                    }
                }
            }
            _ => {}
        }
    }
    // What binds a variable.
    #[derive(Clone, PartialEq)]
    enum Bound {
        // A fact read of this type.
        Read(Type),
        // A constant an equality gives.
        Constant(Syntax),
        // The output of the formula or resolver named.
        Output(String),
    }
    let mut bound: Vec<(String, Bound)> = Vec::new();
    let add = |bound: &mut Vec<(String, Bound)>, name: &str, by: Bound| {
        if !bound.iter().any(|(held, was)| held == name && *was == by) {
            bound.push((name.to_string(), by));
        }
    };
    for premise in when {
        match premise {
            Premise::Fact(fact) => {
                let super::primitive::The::Attribute(attribute) = &fact.the else {
                    continue;
                };
                for claim in relations.kept_under(attribute) {
                    let mut found = Vec::new();
                    kinds(&fact.is, &claim.value, &mut found);
                    for (name, kind) in found {
                        add(&mut bound, &name, Bound::Read(kind.clone()));
                    }
                }
            }
            Premise::Formula { name, output, .. } | Premise::Resolver { name, output, .. } => {
                let mut found = Vec::new();
                output.variables(&mut found);
                for variable in found {
                    add(&mut bound, &variable, Bound::Output(name.clone()));
                }
            }
            _ => {}
        }
    }
    // An equality binds each side as the other is bound, until nothing
    // more is.
    loop {
        let before = bound.len();
        for premise in when {
            let Premise::Constraint { left, name, right } = premise else {
                continue;
            };
            if name != "=" {
                continue;
            }
            for (one, other) in [(left, right), (right, left)] {
                let Syntax::Variable(variable) = one else {
                    continue;
                };
                match other {
                    Syntax::Variable(from) => {
                        let from: Vec<Bound> = bound
                            .iter()
                            .filter(|(held, _)| held == from)
                            .map(|(_, by)| by.clone())
                            .collect();
                        for by in from {
                            add(&mut bound, variable, by);
                        }
                    }
                    Syntax::Constant(_) => {
                        add(&mut bound, variable, Bound::Constant(other.clone()))
                    }
                    _ => {}
                }
            }
        }
        if bound.len() == before {
            break;
        }
    }
    for member in asserted {
        let Some((Some(subject), relation, value)) = fact_parts(&member.form) else {
            continue;
        };
        let Some(claim) = relation
            .as_label()
            .and_then(|name| relations.fitting(name, subject, &value, false).ok())
        else {
            continue;
        };
        let mut written = Vec::new();
        kinds(&value, &claim.value, &mut written);
        for (variable, kind) in written {
            let Type::Enum(listing) = kind else {
                continue;
            };
            let bindings: Vec<&Bound> = bound
                .iter()
                .filter(|(name, _)| *name == variable)
                .map(|(_, by)| by)
                .collect();
            let listed = |by: &&Bound| match by {
                Bound::Read(Type::Enum(cases)) => cases.iter().all(|case| listing.contains(case)),
                Bound::Constant(constant) => constant
                    .as_label()
                    .is_some_and(|case| listing.iter().any(|listed| listed == case)),
                _ => false,
            };
            if bindings.is_empty() || bindings.iter().any(listed) {
                continue;
            }
            let said = match bindings[0] {
                Bound::Read(kind) => kind.form().to_string(),
                Bound::Constant(constant) => constant.to_string(),
                Bound::Output(name) if name == "entity/from" => "entity".to_string(),
                Bound::Output(name) => format!("the output of `{name}`"),
            };
            return Some((
                member.written(&[]),
                Error::Unlisted(Box::new(crate::Unlisted {
                    write: member.form.to_string(),
                    variable: format!("?{variable}"),
                    listing: kind.form().to_string(),
                    bound: said,
                })),
            ));
        }
    }
    None
}

/// `premise`, a premise of `:when` resolved, with each fact its value
/// holds resolved: a handler in markup, `(?view = [:input {:onchange
/// (?invocation :grocery/toggle {:item ?item})}])`, is a fact to
/// assert when the event fires, a fact inside a value
/// (`guide/src/definitions.md`, "Resolving and inlining", E3). It
/// resolves through its claim as a fact a rule writes does: the write,
/// `(:channel claim/many {:the :demo.grocery/toggle :of ?invocation
/// :is {:item ?item}})`, stands where the handler was written. What
/// derives its entity, when it was written as a send, the expansion put
/// in `:when` ([`super::expand`]). A refusal of a handler is said at the
/// handler as written. How a handler is kept in a stored value is
/// [`super::handler`]'s.
fn sends(
    premise: Premise,
    member: &Member,
    relations: &Relations,
) -> Result<(Premise, Vec<Use>), Refusal> {
    let Premise::Constraint { left, name, right } = premise else {
        return Ok((premise, Vec::new()));
    };
    let mut sent = Vec::new();
    let right = match name.as_str() {
        "=" => within(
            &right,
            member,
            vec![Segment::Item(1)],
            vec![Syntax::Constant(Value::UnsignedInt(2u64.into()))],
            relations,
            &mut sent,
        )?,
        _ => right,
    };
    Ok((Premise::Constraint { left, name, right }, sent))
}

/// `value`, written at `at` inside `member` and at `inside` inside the
/// part it produced, with each fact an attribute of it holds resolved
/// as a write ([`sends`]).
fn within(
    value: &Syntax,
    member: &Member,
    at: Vec<Segment>,
    inside: Vec<Syntax>,
    relations: &Relations,
    sent: &mut Vec<Use>,
) -> Result<Syntax, Refusal> {
    let place = |at: usize| Syntax::Constant(Value::UnsignedInt((at as u64).into()));
    // A spread of rows, as the check reads it (`view/shape/spread.rs`),
    // holds markup as an element does: a handler in its row is resolved
    // where it stands. What repeats it is the asking's (`super::ask`) or,
    // in a rule, refused where it is compiled.
    // A query's markup still writes its repeat `(... X)`, until the
    // query goes.
    if let Syntax::Application(operator, operand) = value
        && (crate::view::shape::spread::is_rows(value)
            || matches!(&**operator, Syntax::Reference(word) if word == crate::pattern::REST)
                && operand.terms.is_empty())
    {
        let items = operand
            .items
            .iter()
            .enumerate()
            .map(|(index, item)| {
                within(
                    item,
                    member,
                    super::joined(&at, [Segment::Item(index)]),
                    [inside.clone(), vec![place(index)]].concat(),
                    relations,
                    sent,
                )
            })
            .collect::<Result<_, _>>()?;
        return Ok(Syntax::Application(
            operator.clone(),
            crate::syntax::Parameters {
                items,
                terms: Default::default(),
            },
        ));
    }
    Ok(match value {
        Syntax::Tuple(items) => Syntax::Tuple(
            items
                .iter()
                .enumerate()
                .map(|(index, item)| {
                    within(
                        item,
                        member,
                        super::joined(&at, [Segment::Item(index)]),
                        [inside.clone(), vec![place(index)]].concat(),
                        relations,
                        sent,
                    )
                })
                .collect::<Result<_, _>>()?,
        ),
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .enumerate()
                .map(|(index, (key, entry))| {
                    let path = super::joined(&at, [Segment::Value(index)]);
                    let named = super::member(key).map_or_else(|| key.clone(), keyword);
                    let inside = [inside.clone(), vec![named]].concat();
                    if is_fact(entry) && matches!(Fact::read(entry), Ok(None)) {
                        let handler = Member::at(entry.clone(), member.written(&path));
                        // A handler is refused at the handler as
                        // written: one written as a send, `(:relation
                        // {…})`, the expansion made the fact of its
                        // invocation, so its parts are not where the
                        // fact has them.
                        let (fact, mut used) = fact(&handler, relations, Role::Write)
                            .map_err(|(_, error)| (member.written(&path), error))?;
                        used.inside = inside;
                        sent.push(used);
                        return Ok((key.clone(), fact.form()));
                    }
                    Ok((
                        key.clone(),
                        within(entry, member, path, inside, relations, sent)?,
                    ))
                })
                .collect::<Result<_, Refusal>>()?,
        ),
        other => other.clone(),
    })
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
        placed(&fact, member)?;
        return Ok((Premise::Fact(Box::new(fact)), None));
    }
    if is_fact(&member.form) {
        let (fact, used) = fact(member, relations, Role::Read)?;
        placed(&fact, member)?;
        return Ok((Premise::Fact(Box::new(fact)), Some(used)));
    }
    if typed(&member.form).is_some() || formula_parts(&member.form).is_some() {
        let premise = Premise::read(&member.form).map_err(|error| (member.written(&[]), error))?;
        formula(&premise).map_err(|error| (member.written(&[]), error))?;
        return derivation(premise, member, relations);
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

/// `premise` with the relation the derivation of an invocation names,
/// `({:relation :todo/create :payload {…}} entity/from ?invocation)`,
/// resolved: its short name the attribute of the claim the payload fits,
/// and the payload typed as a write of that claim holds it
/// ([`super::claim::invocation`]), with the use of the relation. A
/// relation already written as an attribute, `:app.todo/create`, is
/// kept as it is.
fn derivation(
    premise: Premise,
    member: &Member,
    relations: &Relations,
) -> Result<(Premise, Option<Use>), Refusal> {
    let Premise::Formula {
        input: Syntax::Map(entries),
        name,
        output,
    } = &premise
    else {
        return Ok((premise, None));
    };
    if name != "entity/from" {
        return Ok((premise, None));
    }
    let get = |wanted: &str| {
        entries
            .iter()
            .position(|(key, _)| super::member(key) == Some(wanted))
    };
    let (Some(relation_at), Some(payload_at)) = (get("relation"), get("payload")) else {
        return Ok((premise, None));
    };
    let Some(short) = entries[relation_at]
        .1
        .as_label()
        .filter(|label| relations.query(label).is_none())
    else {
        return Ok((premise, None));
    };
    let attribute = short
        .split_once('/')
        .is_some_and(|(domain, _)| domain.contains('.'));
    if attribute && relations.claims(short).is_empty() {
        return Ok((premise, None));
    }
    let payload = &entries[payload_at].1;
    let claim = relations
        .fitting(short, output, payload, false)
        .map_err(|(_, error)| (member.written(&[]), error))?;
    let used = Use {
        name: keyword(short),
        refers: vec![claim.refers()],
        produced: (String::new(), 0),
        inside: Vec::new(),
        args: None,
    };
    let derived = super::claim::invocation(
        &claim.the,
        &annotate(payload, &claim.value, Role::Write),
        output,
    );
    Ok((derived, Some(used)))
}

/// Whether `fact`, read or written as `member` was written, names a
/// layer there can be: a constant layer's name says it is one,
/// `memory:`, `session:` or `channel:`, or a name under one of them.
/// Any other names no layer: the engine refuses a rule naming one at
/// install, so it is refused here, where the author wrote it
/// ([`Error::UnknownLayer`]).
fn placed(fact: &Fact, member: &Member) -> Result<(), Refusal> {
    match &fact.layer {
        Syntax::Constant(Value::Entity(layer)) if !crate::primitive::is_layer(layer.as_str()) => {
            Err((
                member.written(&[]),
                Error::UnknownLayer(member.form.to_string(), layer.to_string()),
            ))
        }
        _ => Ok(()),
    }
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

/// The fact `member`, a fact of one relation in short names, resolves
/// to as `role`, and its use. A fact written with no entity is a send
/// the expansion left where a rule reads, and is refused
/// ([`Error::Subjectless`]).
pub(crate) fn fact(
    member: &Member,
    relations: &Relations,
    role: Role,
) -> Result<(Fact, Use), Refusal> {
    resolved(member, relations, role).map(|(fact, used, _)| (fact, used))
}

/// [`fact`], and the claim it resolved through.
fn resolved(
    member: &Member,
    relations: &Relations,
    role: Role,
) -> Result<(Fact, Use, Claim), Refusal> {
    let form = &member.form;
    let Some((subject, relation, value)) = fact_parts(form) else {
        return Err((
            member.written(&[]),
            Error::Refused(format!("{form} is no fact of one relation")),
        ));
    };
    let value = &value;
    // Every fact names its entity: a send was written as a fact of its
    // invocation where it was expanded, and one left with none is no
    // fact, but for a premise that reads a command, `(:todo/toggle!
    // {:item ?todo})`, which reads as `(_ :todo/toggle! {:item ?todo})`:
    // whatever its invocation.
    let commanded = role == Role::Read
        && relation.as_label().is_some_and(|name| {
            let claims = relations.claims(name);
            !claims.is_empty() && claims.iter().all(|claim| claim.command)
        });
    let subject = match subject {
        Some(subject) => subject,
        None if commanded => &Syntax::Blank,
        // A relation no claim declares is said to be that first.
        None if relation.as_label().is_some_and(|name| {
            relations.claims(name).is_empty() && relations.query(name).is_none()
        }) =>
        {
            let name = relation.as_label().unwrap_or_default();
            return Err((
                member.written(&[Segment::Operator]),
                relations.undeclared(name),
            ));
        }
        None => {
            return Err((
                member.written(&[Segment::Operator]),
                Error::Subjectless(form.to_string()),
            ));
        }
    };
    let (relation_at, value_at) = (vec![Segment::Item(0)], vec![Segment::Item(1)]);
    if let Syntax::Variable(name) = relation {
        return Err((
            member.written(&relation_at),
            Error::Refused(format!(
                "{form} names its relation by ?{name}: a relation is named by a keyword, \
                 `:todo/title`"
            )),
        ));
    }
    let Some(name) = relation.as_label() else {
        return Err((
            member.written(&relation_at),
            Error::Refused(format!(
                "{form} names the relation {relation}: it is a keyword"
            )),
        ));
    };
    if relations.query(name).is_some() {
        return Err((
            member.written(&relation_at),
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
        .fitting(name, subject, value, role == Role::Retract)
        .map_err(|(part, error)| {
            let inside = match part {
                Some(_) => value_at.clone(),
                None => relation_at.clone(),
            };
            (member.written(&inside), error)
        })?;
    let at_value = || member.written(&value_at);
    if role != Role::Read {
        written(form, name, value, claim).map_err(|error| (at_value(), error))?;
    }
    let layer = if let Some(at) = super::applied_layer(form) {
        if !matches!(at, Syntax::Variable(_) | Syntax::Constant(Value::Entity(_)))
            || claim
                .layer
                .as_ref()
                .is_some_and(|fixed| at != &keyword(fixed))
        {
            return Err((
                member.written(&[Segment::Item(3)]),
                Error::Refused(format!(
                    "{form} needs a layer compatible with its declaration"
                )),
            ));
        }
        at.clone()
    } else {
        match (&claim.layer, role) {
            (Some(layer), _) => keyword(layer),
            (None, Role::Write | Role::Retract) => keyword(crate::primitive::MEMORY),
            (None, _) => Syntax::Blank,
        }
    };
    // A read that elects, `(?t :todo/label* (min ?label))`, reads the
    // relation's least or greatest value of its subject: one value a
    // subject, whatever the claim holds.
    let elected = match role {
        Role::Read => [("min", Selector::Min), ("max", Selector::Max)]
            .into_iter()
            .find_map(|(word, selector)| {
                super::wrapped(value, word)
                    .filter(|inner| matches!(inner, Syntax::Variable(_)))
                    .map(|inner| (inner, selector))
            }),
        _ => None,
    };
    let value = elected.map_or(value, |(inner, _)| inner);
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
            // A position is text or a variable: a keyword is no position.
            if claim.value.positional()
                && !matches!(
                    key,
                    Syntax::Variable(_) | Syntax::Blank | Syntax::Constant(Value::String(_))
                )
            {
                return Err((
                    at_value(),
                    Error::Unpositioned(form.to_string(), key.to_string()),
                ));
            }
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
                    domain: claim.the.clone(),
                    // A keyword written as a map's key reads as a name:
                    // it is the keyword it was written as.
                    key: match key {
                        Syntax::Reference(name) => keyword(name),
                        other => other.clone(),
                    },
                    by: match claim.value.positional() {
                        true => crate::primitive::Keyed::Position,
                        false => crate::primitive::Keyed::Name,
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
        selector: elected.map_or(claim.selector(), |(_, selector)| selector),
        the,
        of: subject.clone(),
        is,
        deduced: None,
    };
    let used = Use {
        name: keyword(name),
        refers: vec![claim.refers()],
        produced: (String::new(), 0),
        inside: Vec::new(),
        args: claim.concept.then(|| value.clone()),
    };
    Ok((fact, used, claim.clone()))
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

/// The members of a concept's record, typed as `when`, the concept's
/// body resolved, types the variables each holds: what
/// [`Relations::concept`] declares. A variable a fact of the body reads
/// is typed by the claim the fact fits, `written` the body as written
/// ([`claimed`]), so a member of an enum is the enum, `[:done :todo]`,
/// where the type word of its read would say `entity`.
pub(crate) fn concept_members(
    head: &Syntax,
    when: &[Premise],
    written: &[Member],
    relations: &Relations,
) -> Vec<(String, Field)> {
    let mut members = typed_members(head, when, claimed(written, relations));
    members.sort_by(|(a, _), (b, _)| a.cmp(b));
    members
}

/// The type each variable the facts of `written` read holds, by the
/// claim each fact fits in `relations`: a variable a fact's value is,
/// the claim's value; one a record's member is, the member's. A fact
/// that fits no one claim types nothing.
fn claimed(written: &[Member], relations: &Relations) -> Vec<(String, Type, bool)> {
    fn bind(value: &Syntax, kind: &Type, optional: bool, known: &mut Vec<(String, Type, bool)>) {
        if let Some(inner) = option(value) {
            return bind(inner, kind, true, known);
        }
        if let Some((_, inner)) = typed(value) {
            return bind(inner, kind, optional, known);
        }
        match (value, kind) {
            (Syntax::Variable(name), kind) => known.push((name.clone(), kind.clone(), optional)),
            (Syntax::Map(entries), Type::Record(fields)) => {
                for (key, value) in entries {
                    let field =
                        member(key).and_then(|name| fields.iter().find(|(field, _)| field == name));
                    if let Some((_, field)) = field {
                        bind(value, &field.kind, optional || field.optional, known);
                    }
                }
            }
            // An entry of a keyed collection, `{?k ?b}`: its key is of the
            // collection's key type, a position a text.
            (Syntax::Map(entries), Type::Keyed { key, value: kind }) => {
                if let [(at, value)] = entries.as_slice() {
                    let word = match key.as_str() {
                        super::claim::POSITION => "text",
                        word => word,
                    };
                    bind(at, &Type::Word(word.into()), optional, known);
                    bind(value, kind, optional, known);
                }
            }
            _ => {}
        }
    }
    let mut known = Vec::new();
    for member in written {
        let Some((Some(subject), relation, value)) = fact_parts(&member.form) else {
            continue;
        };
        let Some(claim) = relation
            .as_label()
            .and_then(|name| relations.fitting(name, subject, &value, false).ok())
        else {
            continue;
        };
        bind(&value, &claim.value, false, &mut known);
    }
    known
}

/// The members of a concept's record, in the order its head writes them,
/// `known` the types the claims its body fits say.
fn typed_members(
    head: &Syntax,
    when: &[Premise],
    known: Vec<(String, Type, bool)>,
) -> Vec<(String, Field)> {
    let mut known = known;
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
    let Some((_, _, Syntax::Map(entries))) = fact_parts(head) else {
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
    if let Some((_, relation, _)) = fact_parts(&member.form)
        && let Some(name) = relation.as_label()
        && relations.query(name).is_some()
    {
        return Ok(Err(Some(name.to_string())));
    }
    let (fact, _) = fact(member, relations, Role::Read)?;
    placed(&fact, member)?;
    Ok(Ok(fact))
}
