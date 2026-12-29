//! A definition that is about syntax, as a branch stores it: what it is found
//! by, and what it may say.
//!
//! A rule about syntax is an ordinary `deduce` that reads `:dialog.syntax/form`
//! by a pattern or concludes one of the relations of [`CONCLUDED`]. It is
//! stored as its value ([`NamedDefinition`]) and by three indexes, all worked
//! out of the value:
//!
//! | attribute | value | one for each |
//! |---|---|---|
//! | `dialog.rule/source` | the definition | rule |
//! | `dialog.rule/operator` | `operator:app/greet` | operator a pattern that must hold names |
//! | `dialog.rule/derives` | `on:app.do/assert` | relation of its author's it concludes |
//! | `dialog.rule/reads` | `on:app.do/effect` | relation it reads beside the form |
//!
//! A compile finds the rules of a form by its operator, and then by the
//! relations those read and conclude. A relation of syntax a rule concludes is
//! not indexed: every such rule concludes one, so its key would find them all.
//! One a rule reads is, but for the form ([`FOLLOWED`]): such a rule may name
//! no operator, as one that warns of every expansion, and takes part in every
//! compile.
//!
//! A peer can write an index entry a rule does not bear out, so a reader
//! compares what is stored with [`SyntaxRule::facts`].

use super::named::{NamedDefinition, NamedError, SIZE};
use super::word::word;
use super::{
    CanonicalError, Deduce, Definition, Fact, Gathered, Items, Member, Premise, Shape, Term, The,
    Write, Written,
};
use crate::corpus::{Entity, Value};
use crate::rule::statement::{derives_attr, on_entity, operator_attr, reads_attr, source_attr};
use crate::{Statement, Update};
use dialog_corpus::tree::{is_reserved, is_withheld_from_rules};
use dialog_corpus::{Cardinality, Relation};
use std::collections::BTreeSet;
use thiserror::Error;

/// The relation a form is read by.
pub const FORM: &str = "dialog.syntax/form";

/// The relations of syntax a rule may conclude.
pub const CONCLUDED: [&str; 6] = [
    "dialog.syntax/expansion",
    "dialog.syntax/concept",
    "dialog.syntax/induction",
    "dialog.syntax/deduction",
    "dialog.syntax/error",
    "dialog.syntax/warning",
];

/// The relations of syntax a rule may read beside [`FORM`]: what other rules
/// conclude of a form, and which rule concluded it.
pub const FOLLOWED: [&str; 7] = [
    "dialog.syntax/expansion",
    "dialog.syntax/concept",
    "dialog.syntax/induction",
    "dialog.syntax/deduction",
    "dialog.syntax/error",
    "dialog.syntax/warning",
    "dialog.syntax/origin",
];

/// The display macro every host has. Its name is a library's, as a macro of
/// anyone's is named, and it is no rule yet: a stored rule for it would take
/// every view of the space in its place, with nothing to say that two of them
/// met.
pub const VIEW: &str = "view/html";

/// Whether `operator` is one a rule of an author's may not be for: a name of
/// Dialog's, with no namespace or under `dialog/`, which the first is short
/// for, one in a domain the machinery keeps, or [`VIEW`]. Every other name is
/// its author's.
pub fn is_dialog_operator(operator: &str) -> bool {
    match operator.split_once('/') {
        Some((namespace, _)) => namespace == "dialog" || is_reserved(operator) || operator == VIEW,
        None => true,
    }
}

/// Whether `the` is a relation of syntax.
fn of_syntax(the: &Relation) -> bool {
    the.as_str().starts_with("dialog.syntax/")
}

/// A definition about syntax, and what it is found by.
#[derive(Clone, Debug, PartialEq)]
pub struct SyntaxRule {
    named: NamedDefinition,
    operators: BTreeSet<String>,
    concludes: BTreeSet<Relation>,
    reads: BTreeSet<Relation>,
    denies: BTreeSet<Relation>,
    opens: BTreeSet<Relation>,
    gathers: bool,
}

/// Why a definition is no rule about syntax a branch stores.
#[derive(Clone, Debug, PartialEq, Error)]
pub enum SyntaxRuleError {
    /// It is not the definition its entity names.
    #[error(transparent)]
    Named(#[from] NamedError),
    /// It has no canonical value.
    #[error("it has no canonical form: {0}")]
    Canonical(String),
    /// It is an `induce`, or a `deduce` that neither reads nor concludes a
    /// relation of syntax. Such a rule is stored as a rule body.
    #[error(
        "it says nothing of syntax: a rule stored so reads `:{FORM}` or concludes a relation such as `:dialog.syntax/expansion`"
    )]
    NotAboutSyntax,
    /// It concludes a relation Dialog-DB keeps to itself.
    #[error("it concludes `:{relation}`, which only Dialog-DB writes")]
    Reserved {
        /// The relation.
        relation: String,
    },
    /// It reads a relation of syntax there is none of.
    #[error("it reads `:{relation}`, which is no relation of syntax")]
    Unknown {
        /// The relation.
        relation: String,
    },
    /// It reads a form by a pattern that is not a list opening with an
    /// operator's name, so no form says that the rule is one of its own.
    #[error("it reads a form by a pattern that names no operator, such as `(app/greet ?who)`")]
    NoOperator,
    /// It is a rule for an operator that is Dialog's own
    /// ([`is_dialog_operator`]).
    #[error(
        "it is for the operator `{operator}`, which is Dialog-DB's own: a rule is for an operator of its author's, a name with a `/` that is not under `dialog/`, such as `app/greet`"
    )]
    DialogOperator {
        /// The operator.
        operator: String,
    },
    /// It reads no form that must be there and no relation of its author's:
    /// nothing leads to it.
    #[error("it is found by nothing: it reads no form and no relation of an author's")]
    Unfound,
}

impl From<CanonicalError> for SyntaxRuleError {
    fn from(error: CanonicalError) -> Self {
        SyntaxRuleError::Canonical(error.to_string())
    }
}

/// The entity the rules of `operator` are indexed under: `operator:` and the
/// name, each byte that is no letter, digit, `.`, `-`, `_` or `/` as `%xx`.
pub fn operator_entity(operator: &str) -> Option<Entity> {
    let mut name = String::from("operator:");
    for byte in operator.bytes() {
        match byte {
            b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'.' | b'-' | b'_' | b'/' => {
                name.push(byte as char);
            }
            other => name.push_str(&format!("%{other:02x}")),
        }
    }
    name.parse().ok()
}

/// The operator the pattern `shape` names, as its form is written.
fn operator(shape: &Shape) -> Option<String> {
    let opens = match shape {
        Shape::List(Items { first, .. }) => match first.first()? {
            Shape::Term(Term::Constant(opens)) => opens.clone(),
            _ => return None,
        },
        Shape::Term(Term::Constant(Value::Composite(form))) if form.is_list() => {
            form.items().next()?
        }
        _ => return None,
    };
    match (word(&opens), &opens) {
        (Some(word), _) => Some(word.to_string()),
        (None, Value::Symbol(name)) => Some(name.to_string()),
        _ => None,
    }
}

/// Each operator that a list in `shape` opens with, at any depth.
fn made(shape: &Shape, operators: &mut BTreeSet<String>) {
    operators.extend(operator(shape));
    match shape {
        Shape::Term(Term::Constant(value)) => made_in(value, operators),
        Shape::Term(_) => {}
        Shape::Record { entries, .. } => {
            for (_, part) in entries {
                made(part, operators);
            }
        }
        Shape::Tuple(Items { first, .. }) | Shape::List(Items { first, .. }) => {
            first.iter().for_each(|part| made(part, operators));
        }
        Shape::Optional(part) | Shape::Spread(part) => made(part, operators),
        Shape::Set(parts) => parts.iter().for_each(|part| made(part, operators)),
    }
}

/// [`made`], of the parts of a constant.
fn made_in(value: &Value, operators: &mut BTreeSet<String>) {
    let Value::Composite(held) = value else {
        return;
    };
    let parts: Vec<Value> = match held.is_map() {
        true => (held.entries())
            .flat_map(|(key, value)| [key.clone(), value])
            .collect(),
        false => held.items().collect(),
    };
    for part in parts {
        made(&Shape::Term(Term::Constant(part)), operators);
    }
}

/// The relation `the` names; for an entry of a keyed collection its domain
/// stands for each of them, which no rule about syntax reads.
fn relation(the: &The) -> Option<&Relation> {
    match the {
        The::Relation(relation) => Some(relation),
        The::Entry { .. } => None,
    }
}

impl Definition {
    /// Whether the rule is about syntax, of any version: it reads a form or
    /// says what one comes to. Every other rule is run over facts.
    pub fn is_about_syntax(&self) -> bool {
        let Definition::Deduce(Deduce {
            when,
            assert,
            names,
        }) = self
        else {
            return false;
        };
        let read = |member: &Member| {
            member.premises().iter().any(|premise| match premise {
                Premise::Fact(Fact { the, .. }) | Premise::Gathered(Gathered { the, .. }) => {
                    relation(the).is_some_and(of_syntax)
                }
                _ => false,
            })
        };
        let concluded = |write: &Write| matches!(&write.the, The::Relation(the) if CONCLUDED.contains(&the.as_str()));
        !names.is_empty() || when.iter().any(read) || assert.iter().any(concluded)
    }
}

impl SyntaxRule {
    /// `definition` as a branch stores it, where it is about syntax.
    pub fn new(definition: &Definition) -> Result<SyntaxRule, SyntaxRuleError> {
        let named = definition.named()?;
        let size = named.size();
        if size > SIZE {
            return Err(CanonicalError::Large { size }.into());
        }
        Self::of(named)
    }

    /// The rule stored as `value` under `entity`. Both may come from anyone.
    pub fn read(entity: &Entity, value: &Value) -> Result<SyntaxRule, SyntaxRuleError> {
        Self::of(NamedDefinition::read_canonical(entity, value)?)
    }

    fn of(named: NamedDefinition) -> Result<SyntaxRule, SyntaxRuleError> {
        let Definition::Deduce(Deduce { when, assert, .. }) = named.definition() else {
            return Err(SyntaxRuleError::NotAboutSyntax);
        };
        let mut about = false;
        let mut operators = BTreeSet::new();
        let mut reads = BTreeSet::new();
        let mut denies = BTreeSet::new();
        let mut opens = BTreeSet::new();
        let said = when.iter().flat_map(|member| {
            let premises = member.premises().iter();
            premises.map(move |premise| (member, premise))
        });
        for (member, premise) in said {
            let (the, is) = match premise {
                Premise::Fact(Fact { the, is, .. }) => (the, Some(is)),
                Premise::Gathered(Gathered { the, .. }) => (the, None),
                _ => continue,
            };
            let Some(the) = relation(the) else {
                continue;
            };
            about |= of_syntax(the);
            if the.as_str() == FORM {
                let operator = is.and_then(operator).ok_or(SyntaxRuleError::NoOperator)?;
                if is_dialog_operator(&operator) {
                    return Err(SyntaxRuleError::DialogOperator { operator });
                }
                if matches!(member, Member::Holds(_)) {
                    operators.insert(operator);
                }
            } else if of_syntax(the) && !FOLLOWED.contains(&the.as_str()) {
                return Err(SyntaxRuleError::Unknown {
                    relation: the.to_string(),
                });
            } else {
                reads.insert(the.clone());
                // To gather every value is to need them all, as `unless` does.
                if matches!(member, Member::Unless(_)) || is.is_none() {
                    denies.insert(the.clone());
                }
                if is.is_some_and(|is| !matches!(is, Shape::Term(_))) {
                    opens.insert(the.clone());
                }
            }
        }
        let mut concludes = BTreeSet::new();
        let mut gathers = false;
        for Write { the, is, .. } in assert {
            gathers |= matches!(is, Written::Fold(_));
            let the = match the {
                The::Relation(the) => the,
                The::Entry { domain, .. } => {
                    let relation = format!("{domain}/_");
                    if is_reserved(&relation) {
                        return Err(SyntaxRuleError::Reserved { relation });
                    }
                    continue;
                }
            };
            if CONCLUDED.contains(&the.as_str()) {
                about = true;
            } else if is_withheld_from_rules(the.as_str()) {
                return Err(SyntaxRuleError::Reserved {
                    relation: the.to_string(),
                });
            } else {
                concludes.insert(the.clone());
            }
        }
        if !about {
            return Err(SyntaxRuleError::NotAboutSyntax);
        }
        // One that concludes a relation of its author's is found by it.
        if operators.is_empty() && concludes.is_empty() && reads.is_empty() {
            return Err(SyntaxRuleError::Unfound);
        }
        Ok(SyntaxRule {
            named,
            operators,
            concludes,
            reads,
            denies,
            opens,
            gathers,
        })
    }

    /// The entity it is stored under.
    pub fn entity(&self) -> &Entity {
        self.named.entity()
    }

    /// The definition, its variables numbered.
    pub fn definition(&self) -> &Definition {
        self.named.definition()
    }

    /// The value it is stored as.
    pub fn value(&self) -> &Value {
        self.named.value()
    }

    /// The operators of the forms it reads that must be there.
    pub fn operators(&self) -> &BTreeSet<String> {
        &self.operators
    }

    /// The operators, Dialog's own left out, that the templates of what it
    /// concludes write. A form can come to one of another operator all the
    /// same: a part it was written with, or an operator a variable holds.
    pub fn makes(&self) -> BTreeSet<String> {
        let mut operators = BTreeSet::new();
        if let Definition::Deduce(Deduce { assert, .. }) = self.definition() {
            for Write { is, .. } in assert {
                if let Written::Each(shape) = is {
                    made(shape, &mut operators);
                }
            }
        }
        operators.retain(|operator| !is_dialog_operator(operator));
        operators
    }

    /// The relations of its author's it concludes.
    pub fn concludes(&self) -> &BTreeSet<Relation> {
        &self.concludes
    }

    /// The relations it reads beside the form: its author's, and those of
    /// [`FOLLOWED`].
    pub fn reads(&self) -> &BTreeSet<Relation> {
        &self.reads
    }

    /// The relations among [`reads`](Self::reads) it needs whole: those it says
    /// do not hold, and those it gathers every value of.
    pub fn denies(&self) -> &BTreeSet<Relation> {
        &self.denies
    }

    /// The relations among [`reads`](Self::reads) whose value it takes apart by
    /// a pattern.
    pub fn opens(&self) -> &BTreeSet<Relation> {
        &self.opens
    }

    /// Whether it concludes a fold, which needs all of what it reads.
    pub fn gathers(&self) -> bool {
        self.gathers
    }

    /// Every fact it is stored as, but for its name: the value, and what it is
    /// found by.
    pub fn facts(&self) -> Vec<(Relation, Value)> {
        let mut facts = vec![(source_attr(), self.value().clone())];
        let operators = self
            .operators
            .iter()
            .filter_map(|name| operator_entity(name));
        facts.extend(operators.map(|on| (operator_attr(), Value::Entity(on))));
        for (attribute, relations) in [
            (derives_attr(), &self.concludes),
            (reads_attr(), &self.reads),
        ] {
            let on = relations.iter().filter_map(on_entity);
            facts.extend(on.map(|on| (attribute.clone(), Value::Entity(on))));
        }
        facts
    }
}

/// Asserting a rule about syntax stores it, and retracting it takes it out.
impl Statement for SyntaxRule {
    fn assert(self, update: &mut impl Update) {
        for (the, is) in self.facts() {
            update.record(the, self.entity().clone(), is, Cardinality::Many);
        }
    }

    fn retract(self, update: &mut impl Update) {
        for (the, is) in self.facts() {
            update.unrecord(the, self.entity().clone(), is);
        }
    }
}
